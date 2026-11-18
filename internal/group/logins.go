/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package group

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/logins"
)

// Tenant login (design section 6) constants.
const (
	// AnnotationRotateLogin requests a rotation: any new value starts one (slot A <-> B).
	AnnotationRotateLogin = "sqlop.squiderp.net/rotate-login"
	// AnnotationLoginSlot and AnnotationLoginRotated are set on the tenant Secret (names, never values).
	AnnotationLoginSlot    = "sqlop.squiderp.net/login-slot"
	AnnotationLoginRotated = "sqlop.squiderp.net/login-rotated"
	// LabelGroupNamespace marks a tenant Secret with the namespace of the group that writes it.
	LabelGroupNamespace = "sqlop.squiderp.net/group-namespace"
	// CondLogins reports the tenant login.
	CondLogins = "LoginsReady"
	// userRecheck is how often the database user is verified on the primary without a reason.
	userRecheck = 5 * time.Minute
)

// Keys of the operator's credential Secret (group namespace, never handed to tenants).
const (
	credActive    = "ACTIVE"
	credToken     = "ROTATION_TOKEN"
	credPreparing = "PREPARING"
)

// Keys of the tenant Secret. The OMS container entrypoint uses DB_CONNECTION when it is set and
// otherwise builds a connection string as sa from MSSQL_HOST/MSSQL_PORT/OMS_DB_NAME/
// MSSQL_SA_PASSWORD; listed after the tenant env Secret in envFrom, DB_CONNECTION wins.
const (
	TenantKeyConnection = "DB_CONNECTION"
	TenantKeyHost       = "MSSQL_HOST"
	TenantKeyPort       = "MSSQL_PORT"
	TenantKeyDatabase   = "OMS_DB_NAME"
	TenantKeyUser       = "MSSQL_USER"
	TenantKeyPassword   = "MSSQL_PASSWORD"
)

// CredentialSecretName is the operator-only Secret holding both slots' SID, hash and password.
func CredentialSecretName(g *sqlv1alpha1.SQLDatabaseGroup) string { return "sqlop-login-" + g.Name }

// LoginBase returns the slot A login name: recorded in status once, else spec, else the slug.
func LoginBase(g *sqlv1alpha1.SQLDatabaseGroup) string {
	if g.Status.Login != nil && g.Status.Login.Name != "" {
		return g.Status.Login.Name
	}
	if g.Spec.Login != nil && g.Spec.Login.Name != "" {
		return g.Spec.Login.Name
	}
	return logins.Slug(g.Spec.DatabaseName)
}

type slotCred struct {
	sid, hash []byte
	password  string
}

type creds struct {
	secret                   *corev1.Secret
	slots                    map[string]*slotCred
	active, token, preparing string
}

func (c *creds) store() {
	d := map[string][]byte{credActive: []byte(c.active), credToken: []byte(c.token), credPreparing: []byte(c.preparing)}
	for slot, s := range c.slots {
		d[slot+"_SID"] = []byte(logins.Hex(s.sid))
		d[slot+"_HASH"] = []byte(logins.Hex(s.hash))
		d[slot+"_PASSWORD"] = []byte(s.password)
	}
	c.secret.Data = d
}

func newSlot() (*slotCred, error) {
	pw, err := logins.NewPassword()
	if err != nil {
		return nil, err
	}
	sid, err := logins.NewSID()
	if err != nil {
		return nil, err
	}
	h, err := logins.NewHash(pw)
	if err != nil {
		return nil, err
	}
	return &slotCred{sid: sid, hash: h, password: pw}, nil
}

// loadCreds reads the credential Secret or creates it with slot A. Values never leave this
// function except into SQL statements (hash and SID) and the tenant Secret (password).
func (r *Reconciler) loadCreds(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup) (*creds, error) {
	s := &corev1.Secret{}
	err := r.reader().Get(ctx, types.NamespacedName{Name: CredentialSecretName(g), Namespace: g.Namespace}, s)
	if apierrors.IsNotFound(err) {
		a, err := newSlot()
		if err != nil {
			return nil, err
		}
		c := &creds{secret: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: CredentialSecretName(g), Namespace: g.Namespace,
			Labels: map[string]string{LabelGroup: g.Name, "app.kubernetes.io/managed-by": instanceset.ManagedBy}}, Type: corev1.SecretTypeOpaque},
			slots: map[string]*slotCred{logins.SlotA: a}, active: logins.SlotA}
		c.store()
		if err := r.Create(ctx, c.secret); err != nil {
			return nil, err
		}
		return c, nil
	}
	if err != nil {
		return nil, err
	}
	if s.Labels[LabelGroup] != g.Name {
		return nil, fmt.Errorf("secret %s exists without this group's label; it is not used", s.Name)
	}
	c := &creds{secret: s, slots: map[string]*slotCred{}, active: string(s.Data[credActive]),
		token: string(s.Data[credToken]), preparing: string(s.Data[credPreparing])}
	for _, slot := range []string{logins.SlotA, logins.SlotB} {
		if len(s.Data[slot+"_SID"]) == 0 {
			continue
		}
		sid, err1 := logins.ParseHex(string(s.Data[slot+"_SID"]))
		hash, err2 := logins.ParseHex(string(s.Data[slot+"_HASH"]))
		pw := string(s.Data[slot+"_PASSWORD"])
		if err1 != nil || err2 != nil || len(sid) == 0 || !logins.Verify(pw, hash) {
			return nil, fmt.Errorf("secret %s: slot %s is not consistent (SID, hash and password); not used", s.Name, slot)
		}
		c.slots[slot] = &slotCred{sid: sid, hash: hash, password: pw}
	}
	if c.active == "" || c.slots[c.active] == nil {
		return nil, fmt.Errorf("secret %s: active slot %q has no credentials", s.Name, c.active)
	}
	return c, nil
}

func (r *Reconciler) saveCreds(ctx context.Context, c *creds) error {
	c.store()
	return r.Update(ctx, c.secret) // resourceVersion from the read: a concurrent writer conflicts
}

// loginSnaps returns a snapshot for every member of the set with a pod IP (logins go on every
// member, also those that hold no replica of this group), reusing the group's own reads.
func (r *Reconciler) loginSnaps(ctx context.Context, st *state) (map[string]*MemberSnapshot, []string) {
	out := map[string]*MemberSnapshot{}
	var missing []string
	ips := map[string]string{}
	for _, ms := range st.set.Status.Members {
		ips[ms.Name] = ms.PodIP
	}
	for _, m := range st.set.Spec.Members {
		if s, ok := st.snaps[m.Name]; ok {
			out[m.Name] = s
			continue
		}
		if ips[m.Name] == "" || st.pw == "" {
			missing = append(missing, m.Name)
			continue
		}
		t := instanceset.Target{Host: ips[m.Name], Port: SQLPort, User: "sa", Password: st.pw}
		st.targets[m.Name] = t
		s, err := r.Snapshots.Snapshot(ctx, t)
		if err != nil {
			missing = append(missing, m.Name)
			continue
		}
		out[m.Name] = s
	}
	return out, missing
}

// reconcileLogins brings the tenant login pair, the database user and the tenant Secret to the
// desired state. It never changes roles and never blocks the group; problems go to LoginsReady.
func (r *Reconciler) reconcileLogins(ctx context.Context, st *state) error {
	g := st.g
	if g.Spec.Login == nil {
		apimeta.RemoveStatusCondition(&g.Status.Conditions, CondLogins)
		return nil
	}
	ls := g.Status.Login
	if ls == nil {
		ls = &sqlv1alpha1.GroupLoginStatus{}
		g.Status.Login = ls
	}
	base := LoginBase(g)
	ls.Name = base
	ls.Secret = g.Spec.Login.Secret.Namespace + "/" + tenantSecretName(g)
	notReady := func(reason, msg string) error {
		setCond(g, CondLogins, metav1.ConditionFalse, reason, msg)
		return nil
	}
	c, err := r.loadCreds(ctx, g)
	if err != nil {
		if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) {
			return err
		}
		return notReady("CredentialsUnavailable", err.Error())
	}

	want := g.Annotations[AnnotationRotateLogin]
	if err := r.prepareRotation(ctx, g, c, base, want); err != nil {
		return err
	}
	preparing := c.preparing != "" && c.preparing == want
	other := logins.Other(c.active)
	if c.slots[other] != nil && ls.SwitchedAt == nil && c.token != "" && !preparing {
		now := metav1.NewTime(r.now())
		ls.SwitchedAt = &now // status lost: the grace starts again
	}
	snaps, missing := r.loginSnaps(ctx, st)
	disableOther := r.disableOther(g, c, base, preparing, snaps, missing)
	slots := []string{c.active}
	if c.slots[other] != nil {
		slots = append(slots, other)
	}
	readyAll, otherDisabledAll := r.applyLogins(ctx, st, c, base, slots, disableOther, snaps, missing)
	if disableOther && otherDisabledAll && readyAll {
		ls.PreviousSlotDisabled = true
	}

	// The database user, on the primary only (it replicates); re-checked after a role change, after
	// a login change, and every userRecheck.
	userOK, userMsg, err := r.ensureUsers(ctx, st, base, c, slots)
	if err != nil {
		return err
	}
	if !readyAll || !userOK {
		reason, msg := "Pending", ""
		switch {
		case len(missing) > 0:
			msg = "members not readable: " + strings.Join(missing, ", ")
		case !readyAll:
			msg = "logins are not in place on every member: see status.login.members"
		case userMsg != "":
			reason, msg = "UserNotReady", userMsg
		default:
			msg = "the database user is not verified on the primary yet"
		}
		return notReady(reason, msg)
	}

	// Switch the tenant to the prepared slot: the credential Secret first (authoritative), the
	// tenant Secret follows it on every pass.
	if preparing {
		c.active, c.token, c.preparing = other, want, ""
		if err := r.saveCreds(ctx, c); err != nil {
			return err
		}
		now := metav1.NewTime(r.now())
		ls.SwitchedAt, ls.PreviousSlotDisabled = &now, false
		r.event(g, corev1.EventTypeNormal, "LoginRotated", fmt.Sprintf("tenant Secret %s now uses slot %s (%s)", ls.Secret, c.active, logins.SlotName(base, c.active)))
	}
	ls.ActiveSlot, ls.ActiveLogin = c.active, logins.SlotName(base, c.active)
	if msg, err := r.ensureTenantSecret(ctx, st, base, c); err != nil {
		return err
	} else if msg != "" {
		return notReady("TenantSecret", msg)
	}
	setCond(g, CondLogins, metav1.ConditionTrue, "Ready", fmt.Sprintf("login %s (slot %s) on every member; Secret %s", ls.ActiveLogin, c.active, ls.Secret))
	return nil
}

// prepareRotation starts a requested rotation: the other slot gets a new password (its SID is
// kept, or created), saved before it is used anywhere.
func (r *Reconciler) prepareRotation(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup, c *creds, base, want string) error {
	if want == "" || want == c.token || c.preparing == want {
		return nil
	}
	other := logins.Other(c.active)
	ns, err := newSlot()
	if err != nil {
		return err
	}
	if old := c.slots[other]; old != nil {
		ns.sid = old.sid
	}
	c.slots[other] = ns
	c.preparing = want
	if err := r.saveCreds(ctx, c); err != nil {
		return err
	}
	r.event(g, corev1.EventTypeNormal, "LoginRotationStarted", fmt.Sprintf("preparing slot %s (%s)", other, logins.SlotName(base, other)))
	return nil
}

// disableOther decides whether the inactive slot is to be disabled: not while it is prepared, not
// during the grace period after a switch, not while any member has a session of it or cannot be
// read; once disabled everywhere it stays disabled.
func (r *Reconciler) disableOther(g *sqlv1alpha1.SQLDatabaseGroup, c *creds, base string, preparing bool, snaps map[string]*MemberSnapshot, missing []string) bool {
	ls := g.Status.Login
	other := logins.Other(c.active)
	if c.slots[other] == nil || preparing || ls.SwitchedAt == nil {
		return false
	}
	if ls.PreviousSlotDisabled {
		return true
	}
	grace := time.Duration(g.Spec.Login.GraceMinutes) * time.Minute
	if grace <= 0 {
		grace = time.Hour
	}
	if r.now().Sub(ls.SwitchedAt.Time) < grace || len(missing) > 0 {
		return false
	}
	for _, s := range snaps {
		if s.Sessions[strings.ToLower(logins.SlotName(base, other))] > 0 {
			return false
		}
	}
	return true
}

// applyLogins brings every slot's login to the desired state on every readable member, comparing
// before altering. It records per-member readiness and reports whether every member is ready and
// whether the inactive slot is observed disabled everywhere.
func (r *Reconciler) applyLogins(ctx context.Context, st *state, c *creds, base string, slots []string, disableOther bool,
	snaps map[string]*MemberSnapshot, missing []string) (bool, bool) {
	g := st.g
	hide := g.Spec.Login.HideOtherDatabases == nil || *g.Spec.Login.HideOtherDatabases
	other := logins.Other(c.active)
	members := make([]sqlv1alpha1.LoginMemberStatus, 0, len(st.set.Spec.Members))
	readyAll, otherDisabledAll := len(missing) == 0, len(missing) == 0
	for _, m := range st.set.Spec.Members {
		ms := sqlv1alpha1.LoginMemberStatus{Member: m.Name, Ready: true}
		snap := snaps[m.Name]
		if snap == nil {
			ms.Ready, ms.Message = false, "not readable"
			members = append(members, ms)
			continue
		}
		var problems []string
		for _, slot := range slots {
			sc := c.slots[slot]
			d := logins.Desired{Name: logins.SlotName(base, slot), SID: sc.sid, Hash: sc.hash, HideDBs: hide, Database: g.Spec.DatabaseName,
				Enabled: slot == c.active || !disableOther}
			var obs *logins.Observed
			if o, ok := snap.Logins[strings.ToLower(d.Name)]; ok {
				obs = &o
			}
			stmts, err := logins.Plan(d, obs)
			if errors.Is(err, logins.ErrSIDConflict) {
				problems = append(problems, fmt.Sprintf("login %s exists with another SID; the operator never alters or drops it, a person resolves it", d.Name))
				continue
			}
			if len(stmts) > 0 {
				if err := r.exec(ctx, st, m.Name, strings.Join(stmts, "\n")); err != nil {
					problems = append(problems, fmt.Sprintf("login %s: %s", d.Name, err))
					continue
				}
			}
			if slot == other && (obs == nil || !obs.Disabled) {
				otherDisabledAll = false // judged on the observation; a DISABLE sent now counts next pass
			}
		}
		if len(problems) > 0 {
			ms.Ready, ms.Message = false, strings.Join(problems, "; ")
			readyAll = false
		}
		members = append(members, ms)
	}
	g.Status.Login.Members = members
	return readyAll, otherDisabledAll
}

// ensureUsers maps each slot's login to a user in db_owner of the group database, on the primary
// only, when the database is ONLINE and READ_WRITE there.
func (r *Reconciler) ensureUsers(ctx context.Context, st *state, base string, c *creds, slots []string) (bool, string, error) {
	g := st.g
	ls := g.Status.Login
	prim := g.Status.Primary
	snap := st.snaps[prim]
	if prim == "" || snap == nil || snap.Groups[st.ag] == nil || snap.Groups[st.ag].LocalRole != rolePRIMARY {
		return ls.UserCheckedAt != nil, "", nil
	}
	db, ok := snap.Databases[g.Spec.DatabaseName]
	if !ok || db.State != stateONLINE || db.Updateability != "READ_WRITE" {
		return ls.UserCheckedAt != nil, "", nil
	}
	seq := snap.Groups[st.ag].Sequence
	for _, slot := range slots {
		if _, ok := snap.Logins[strings.ToLower(logins.SlotName(base, slot))]; !ok {
			return false, "", nil // the login is created first (this pass); the user next pass
		}
	}
	fresh := ls.UserCheckedAt != nil && ls.UserCheckedSequence == seq && r.now().Sub(ls.UserCheckedAt.Time) < userRecheck && c.preparing == ""
	if fresh {
		return true, "", nil
	}
	if r.Query == nil {
		return false, "", errors.New("no SQL query access configured")
	}
	names := make([]string, 0, len(slots))
	sids := make([][]byte, 0, len(slots))
	for _, slot := range slots {
		names = append(names, logins.SlotName(base, slot))
		sids = append(sids, c.slots[slot].sid)
	}
	rows, err := r.Query.Query(ctx, st.targets[prim], logins.UserQuerySQL(g.Spec.DatabaseName, names, sids))
	if err != nil {
		return false, "reading the database users on " + prim + " failed: " + err.Error(), nil
	}
	var users []logins.UserRow
	for _, row := range rows {
		if len(row) < 4 {
			continue
		}
		sid, _ := logins.ParseHex(row[1])
		owner, _ := strconv.Atoi(row[2])
		users = append(users, logins.UserRow{Name: row[0], SID: sid, DBOwner: owner == 1, LoginName: row[3]})
	}
	for _, slot := range slots {
		stmts, err := logins.UserPlan(g.Spec.DatabaseName, logins.SlotName(base, slot), c.slots[slot].sid, users)
		if err != nil {
			return false, err.Error(), nil
		}
		for _, s := range stmts {
			if err := r.exec(ctx, st, prim, s); err != nil {
				return false, "database user statement on " + prim + " failed: " + err.Error(), nil
			}
		}
	}
	now := metav1.NewTime(r.now())
	ls.UserCheckedAt, ls.UserCheckedSequence = &now, seq
	return true, "", nil
}

func tenantSecretName(g *sqlv1alpha1.SQLDatabaseGroup) string {
	if n := g.Spec.Login.Secret.Name; n != "" {
		return n
	}
	return "oms-sql-login"
}

// ensureTenantSecret writes the tenant Secret for the active slot, comparing before updating.
// It returns a message (not an error) when the Secret cannot be written for a reason a person fixes.
func (r *Reconciler) ensureTenantSecret(ctx context.Context, st *state, base string, c *creds) (string, error) {
	g := st.g
	ns, name := g.Spec.Login.Secret.Namespace, tenantSecretName(g)
	sc := c.slots[c.active]
	user := logins.SlotName(base, c.active)
	host := ServiceName(g) + "." + g.Namespace + ".svc.cluster.local"
	data := map[string][]byte{
		TenantKeyConnection: []byte(logins.ConnectionString(host, SQLPort, g.Spec.DatabaseName, user, sc.password)),
		TenantKeyHost:       []byte(host),
		TenantKeyPort:       []byte(strconv.Itoa(SQLPort)),
		TenantKeyDatabase:   []byte(g.Spec.DatabaseName),
		TenantKeyUser:       []byte(user),
		TenantKeyPassword:   []byte(sc.password),
	}
	ann := map[string]string{AnnotationLoginSlot: c.active}
	if ls := g.Status.Login; ls.SwitchedAt != nil {
		ann[AnnotationLoginRotated] = ls.SwitchedAt.UTC().Format(time.RFC3339)
	}
	s := &corev1.Secret{}
	err := r.reader().Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, s)
	needsWrite := apierrors.IsNotFound(err) || (err == nil && !sameSecret(s, data, ann))
	if needsWrite {
		// Before a tenant sees new credentials, SQL Server itself confirms the password against
		// the hash the operator computed (PWDCOMPARE on one member, password as a parameter).
		if msg := r.checkPassword(ctx, st, user, sc.password); msg != "" {
			return msg, nil
		}
	}
	switch {
	case apierrors.IsNotFound(err):
		s = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Annotations: ann,
			Labels: map[string]string{LabelGroup: g.Name, LabelGroupNamespace: g.Namespace, "app.kubernetes.io/managed-by": instanceset.ManagedBy}},
			Type: corev1.SecretTypeOpaque, Data: data}
		if err := r.Create(ctx, s); err != nil {
			if apierrors.IsForbidden(err) {
				return fmt.Sprintf("creating Secret %s/%s is forbidden: apply the tenant Role and RoleBinding (config/tenant-rbac) in namespace %s", ns, name, ns), nil
			}
			return "", err
		}
		r.event(g, corev1.EventTypeNormal, "TenantSecretCreated", fmt.Sprintf("Secret %s/%s (slot %s)", ns, name, c.active))
		return "", nil
	case apierrors.IsForbidden(err):
		return fmt.Sprintf("reading Secret %s/%s is forbidden: apply the tenant Role and RoleBinding (config/tenant-rbac) in namespace %s", ns, name, ns), nil
	case err != nil:
		return "", err
	}
	if s.Labels[LabelGroup] != g.Name || s.Labels[LabelGroupNamespace] != g.Namespace {
		return fmt.Sprintf("Secret %s/%s exists and is not this group's; it is not touched (AdoptionRequired)", ns, name), nil
	}
	if !needsWrite {
		return "", nil
	}
	s.Data = data
	if s.Annotations == nil {
		s.Annotations = map[string]string{}
	}
	keys := make([]string, 0, len(ann))
	for k := range ann {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		s.Annotations[k] = ann[k]
	}
	if err := r.Update(ctx, s); err != nil {
		if apierrors.IsForbidden(err) {
			return fmt.Sprintf("updating Secret %s/%s is forbidden: apply the tenant Role and RoleBinding (config/tenant-rbac) in namespace %s", ns, name, ns), nil
		}
		return "", err
	}
	r.event(g, corev1.EventTypeNormal, "TenantSecretUpdated", fmt.Sprintf("Secret %s/%s (slot %s)", ns, name, c.active))
	return "", nil
}

// loginOnMember reports whether the tenant login is in place on member (JOIN waits for it: a
// rebuilt member gets every login before any group joins it): the last login pass found the member
// ready and the member still reports the active login.
func (st *state) loginOnMember(m string) bool {
	g := st.g
	if g.Spec.Login == nil {
		return true
	}
	ls := g.Status.Login
	if ls == nil {
		return false
	}
	ready := false
	for _, ms := range ls.Members {
		if ms.Member == m && ms.Ready {
			ready = true
		}
	}
	snap := st.snaps[m]
	if !ready || snap == nil {
		return false
	}
	name := ls.ActiveLogin
	if name == "" {
		name = LoginBase(g)
	}
	_, ok := snap.Logins[strings.ToLower(name)]
	return ok
}

func sameSecret(s *corev1.Secret, data map[string][]byte, ann map[string]string) bool {
	if len(s.Data) != len(data) {
		return false
	}
	for k, v := range data {
		if string(s.Data[k]) != string(v) {
			return false
		}
	}
	for k, v := range ann {
		if s.Annotations[k] != v {
			return false
		}
	}
	return true
}

// checkPassword asks the primary (or any readable member) whether the password matches the stored
// hash; "" when it does. The message never contains the password.
func (r *Reconciler) checkPassword(ctx context.Context, st *state, login, password string) string {
	if r.Query == nil {
		return "no SQL query access configured"
	}
	members := []string{st.g.Status.Primary}
	for _, m := range st.set.Spec.Members {
		members = append(members, m.Name)
	}
	for _, m := range members {
		t, ok := st.targets[m]
		if !ok {
			continue
		}
		rows, err := r.Query.Query(ctx, t, logins.PasswordCheckSQL, password, login)
		if err != nil {
			continue
		}
		if len(rows) == 1 && len(rows[0]) == 1 && rows[0][0] == "1" {
			return ""
		}
		return fmt.Sprintf("SQL Server on %s does not accept the generated password for %s (PWDCOMPARE); the tenant Secret is not written", m, login)
	}
	return "no member answered the password check; the tenant Secret is not written yet"
}
