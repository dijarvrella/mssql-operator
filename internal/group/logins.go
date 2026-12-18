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
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/logins"
)

// Tenant login (design section 6) constants.
const (
	// AnnotationRotateLogin requests a rotation: any new value starts one (slot A <-> B).
	AnnotationRotateLogin = sqlv1alpha1.AnnotationRotateLogin
	// AnnotationLoginSlot and AnnotationLoginRotated are set on the tenant Secret (names, never values).
	AnnotationLoginSlot    = sqlv1alpha1.AnnotationLoginSlot
	AnnotationLoginRotated = sqlv1alpha1.AnnotationLoginRotated
	// LabelGroupNamespace marks a tenant Secret with the namespace of the group that writes it.
	LabelGroupNamespace = sqlv1alpha1.LabelGroupNamespace
	// AnnotationDisablePreviousLogin, set by a person to the current rotation token, confirms that
	// every pod reading the tenant Secret has restarted, so the previous slot may be disabled.
	AnnotationDisablePreviousLogin = sqlv1alpha1.AnnotationDisablePreviousLogin
	// AnnotationLoginFor is set on the tenant Role (config/tenant-rbac) to "<group namespace>/<group>":
	// the pairing a person makes at onboarding; no Secret is written into a namespace without it.
	AnnotationLoginFor = sqlv1alpha1.AnnotationLoginFor
	// TenantRoleName is the Role the operator reads in the tenant namespace to check the pairing.
	TenantRoleName = "mssql-operator-tenant-login"
	// CondLogins reports the tenant login.
	CondLogins = "LoginsReady"
	// CondPreviousLogin reports an inactive slot that is still enabled after a rotation.
	CondPreviousLogin = "PreviousLoginEnabled"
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

// credsMissingError: the credential Secret is gone (or cannot be created safely yet).
type credsMissingError struct{ msg string }

func (e *credsMissingError) Error() string { return e.msg }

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
func (r *Reconciler) loadCreds(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup, base string, snaps map[string]*MemberSnapshot, missing []string) (*creds, error) {
	s := &corev1.Secret{}
	err := r.reader().Get(ctx, types.NamespacedName{Name: CredentialSecretName(g), Namespace: g.Namespace}, s)
	if apierrors.IsNotFound(err) {
		// New credentials only when no member holds a login of these names: a lost credential
		// Secret must never silently produce a second SID next to logins that exist.
		if len(missing) > 0 {
			return nil, &credsMissingError{msg: fmt.Sprintf("members %s are not readable; the credential Secret %s is created only once every member shows no login %s",
				strings.Join(missing, ", "), CredentialSecretName(g), base)}
		}
		var found []string
		for m, sn := range snaps {
			for _, n := range []string{base, logins.SlotName(base, logins.SlotB)} {
				if _, ok := sn.Logins[strings.ToLower(n)]; ok {
					found = append(found, m+":"+n)
				}
			}
		}
		if len(found) > 0 {
			sort.Strings(found)
			return nil, &credsMissingError{msg: fmt.Sprintf("the credential Secret %s/%s does not exist but logins of these names exist (%s); no new SID is generated. "+
				"If this group's credential Secret was lost: Restore the Secret from the backup of the SQL namespace. If another principal owns the name: "+
				"give this group another spec.login.name. If no tenant uses these logins: drop them on every member (DROP LOGIN) after re-pointing or "+
				"dropping their database users; the operator then creates new ones (docs/design/13-deployment-notes.md 13.6)",
				g.Namespace, CredentialSecretName(g), strings.Join(found, ", "))}
		}
		a, err := newSlot()
		if err != nil {
			return nil, err
		}
		c := &creds{secret: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: CredentialSecretName(g), Namespace: g.Namespace,
			Labels: map[string]string{LabelGroup: g.Name, "app.kubernetes.io/managed-by": instanceset.ManagedBy}}, Type: corev1.SecretTypeOpaque},
			slots: map[string]*slotCred{logins.SlotA: a}, active: logins.SlotA}
		c.store()
		decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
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
	decide(ctx)                    // a write decided from the snapshots: never from a stale view (SQLOP-33)
	return r.Update(ctx, c.secret) // resourceVersion from the read: a concurrent writer conflicts
}

// loginSnaps returns a snapshot for every member of the set with a pod IP (logins go on every
// member, also those that hold no replica of this group), reusing the group's own reads. A member
// whose logins read was contended (#49) is waited for within the member-check grace (contendedOn);
// past it it is not readable (in missing, and in contendedPast for the reason; review of #57).
func (r *Reconciler) loginSnaps(ctx context.Context, st *state) (out map[string]*MemberSnapshot, missing, contendedOn, contendedPast []string) {
	out = map[string]*MemberSnapshot{}
	unknown := func(name string, s *MemberSnapshot) {
		if r.Snapshots.LoginsHeld(s) {
			contendedOn = append(contendedOn, name)
			return
		}
		missing = append(missing, name)
		contendedPast = append(contendedPast, name)
	}
	ips := map[string]string{}
	for _, ms := range st.set.Status.Members {
		ips[ms.Name] = ms.PodIP
	}
	for _, m := range instanceset.EffectiveMembers(st.set) {
		if instanceset.IsJoining(st.set, m.Name) {
			continue // logins arrive once the member is Active (design 18, 4.1)
		}
		if s, ok := st.snaps[m.Name]; ok {
			if s.LoginsUnknown {
				unknown(m.Name, s)
				continue
			}
			out[m.Name] = s
			continue
		}
		if ips[m.Name] == "" || st.pw == "" {
			missing = append(missing, m.Name)
			continue
		}
		t := instanceset.Target{Host: ips[m.Name], Port: SQLPort, User: "sa", Password: st.pw}
		st.targets[m.Name] = t
		s, err := r.Snapshots.SnapshotMember(ctx, t, st.memberID(m.Name))
		if err != nil {
			missing = append(missing, m.Name)
			continue
		}
		if s.LoginsUnknown {
			unknown(m.Name, s)
			continue
		}
		out[m.Name] = s
	}
	if len(out) == 0 && len(missing) == 0 {
		// No serving member (an empty or lost status): nothing was checked, so nothing is ready;
		// no credential is created and no rotation switches (review of PR #52).
		missing = append(missing, "(no serving member in the instance set's status)")
	}
	return out, missing, contendedOn, contendedPast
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
	if msg, err := r.loginConflict(ctx, g, base); err != nil {
		return err
	} else if msg != "" {
		// The newer group gets no login, no user and no Secret.
		return notReady("LoginConflict", msg)
	}
	snaps, missing, contendedOn, contendedPast := r.loginSnaps(ctx, st)
	if len(contendedOn) > 0 {
		// The logins read lost a lock on these members (#49), for less than the member-check
		// grace: nothing is judged or changed this pass and the status stays as it was; the next
		// pass reads again. Past the grace they are not readable (contendedPast, in missing).
		checkLog.Info("Logins not judged this pass: the logins read was contended", "group", g.Namespace+"/"+g.Name, "members", contendedOn)
		return nil
	}
	c, err := r.loadCreds(ctx, g, base, snaps, missing)
	if err != nil {
		if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) {
			return err
		}
		var cm *credsMissingError
		if errors.As(err, &cm) {
			return notReady("CredentialsMissing", err.Error())
		}
		return notReady("CredentialsUnavailable", err.Error())
	}

	want := g.Annotations[AnnotationRotateLogin]
	if err := r.prepareRotation(ctx, g, c, base, want); err != nil {
		return err
	}
	preparing := c.preparing != "" && c.preparing == want
	other := logins.Other(c.active)
	if c.slots[other] != nil && c.token != "" && !preparing && (ls.SwitchedAt == nil || ls.ConfirmToken == "") {
		// Status lost: the switch time and the confirmation token start again (a new token, so
		// no confirmation given before can match).
		now := metav1.NewTime(r.now())
		ls.SwitchedAt, ls.ConfirmToken = &now, newConfirmToken()
	}
	disableOther := r.disableOther(g, c, base, preparing, snaps, missing)
	slots := []string{c.active}
	if c.slots[other] != nil {
		slots = append(slots, other)
	}
	readyAll, otherDisabledAll := r.applyLogins(ctx, st, c, base, slots, disableOther, snaps, missing)
	if disableOther && otherDisabledAll && readyAll {
		ls.PreviousSlotDisabled = true
	}
	r.previousSlotCondition(g, c, base)

	// The database user, on the primary only (it replicates); re-checked after a role change, after
	// a login change, and every userRecheck.
	userOK, userMsg, err := r.ensureUsers(ctx, st, base, c, slots, snaps)
	if err != nil {
		return err
	}
	if !readyAll || !userOK {
		reason, msg := "Pending", ""
		switch {
		case len(contendedPast) > 0:
			// Review of #57: one member whose logins read keeps losing a lock does not stall the
			// group silently. The other members are reconciled; nothing is sent to that member and
			// no rotation switches until its logins are read.
			reason, msg = "LoginsReadContended", fmt.Sprintf(
				"the logins read on %s lost a lock (deadlock victim or lock timeout) on every check for the member-check grace or longer; logins are not judged there and no rotation switches until it is read",
				strings.Join(contendedPast, ", "))
			if others := len(missing) - len(contendedPast); others > 0 {
				msg += "; members not readable: " + strings.Join(missing, ", ")
			}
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
		ls.SwitchedAt, ls.PreviousSlotDisabled, ls.ConfirmToken = &now, false, newConfirmToken()
		r.event(g, corev1.EventTypeNormal, "LoginRotated", fmt.Sprintf("tenant Secret %s now uses slot %s (%s)", ls.Secret, c.active, logins.SlotName(base, c.active)))
	}
	ls.ActiveSlot, ls.ActiveLogin = c.active, logins.SlotName(base, c.active)
	if msg, err := r.ensureTenantSecret(ctx, st, base, c, snaps); err != nil {
		return err
	} else if msg != "" {
		return notReady("TenantSecret", msg)
	}
	setCond(g, CondLogins, metav1.ConditionTrue, "Ready", fmt.Sprintf("login %s (slot %s) on every member; Secret %s", ls.ActiveLogin, c.active, ls.Secret))
	return nil
}

// loginConflict refuses a login name or a tenant namespace that another group of the same set
// already uses (both slots derive from the base, and explicit names cannot contain "__", so equal
// bases are the only way two groups share a login). The bootstrapped, then older, then
// alphabetically first group wins; the other gets no login, no user and no Secret.
func (r *Reconciler) loginConflict(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup, base string) (string, error) {
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.reader().List(ctx, list, client.InNamespace(g.Namespace)); err != nil {
		return "", err
	}
	var msgs []string
	for i := range list.Items {
		o := &list.Items[i]
		if o.Name == g.Name || o.Spec.InstanceSet != g.Spec.InstanceSet || o.Spec.Login == nil || !groupBefore(o, g) {
			continue
		}
		if strings.EqualFold(LoginBase(o), base) {
			msgs = append(msgs, fmt.Sprintf("SQLDatabaseGroup %s already uses login %s", o.Name, base))
		}
		if o.Spec.Login.Secret.Namespace == g.Spec.Login.Secret.Namespace {
			msgs = append(msgs, fmt.Sprintf("SQLDatabaseGroup %s already writes its login Secret into namespace %s (one group per tenant namespace)", o.Name, o.Spec.Login.Secret.Namespace))
		}
	}
	if len(msgs) == 0 {
		return "", nil
	}
	sort.Strings(msgs)
	return strings.Join(msgs, "; ") + "; this group gets no login, no database user and no Secret until that is resolved", nil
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

// disableOther decides whether the inactive slot is to be disabled. Never on a timer alone: a person
// confirms with annotation AnnotationDisablePreviousLogin carrying the token the operator generated
// at the switch (shown only in the PreviousLoginEnabled condition, so a confirmation prepared before
// the switch can never match), and only once spec.login.confirmAfterMinutes (default 15: time for the
// tenant's pods to be restarted) have passed since the switch; then only while every member is
// readable and none shows a session of it. Once disabled everywhere it stays disabled.
func (r *Reconciler) disableOther(g *sqlv1alpha1.SQLDatabaseGroup, c *creds, base string, preparing bool, snaps map[string]*MemberSnapshot, missing []string) bool {
	ls := g.Status.Login
	other := logins.Other(c.active)
	if c.slots[other] == nil || preparing {
		return false
	}
	if ls.PreviousSlotDisabled {
		return true
	}
	if ls.ConfirmToken == "" || ls.SwitchedAt == nil || g.Annotations[AnnotationDisablePreviousLogin] != ls.ConfirmToken || len(missing) > 0 {
		return false
	}
	if r.now().Before(confirmNotBefore(g)) {
		return false
	}
	for _, s := range snaps {
		if s.Sessions[strings.ToLower(logins.SlotName(base, other))] > 0 {
			return false
		}
	}
	return true
}

// confirmNotBefore is the earliest time a confirmation is accepted.
func confirmNotBefore(g *sqlv1alpha1.SQLDatabaseGroup) time.Time {
	mins := int32(15)
	if p := g.Spec.Login.ConfirmAfterMinutes; p != nil {
		mins = *p
	}
	return g.Status.Login.SwitchedAt.Add(time.Duration(mins) * time.Minute)
}

// newConfirmToken returns a random token for confirming the previous login's disable.
func newConfirmToken() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// previousSlotCondition reports an inactive slot that is still enabled and what a person does.
func (r *Reconciler) previousSlotCondition(g *sqlv1alpha1.SQLDatabaseGroup, c *creds, base string) {
	ls := g.Status.Login
	other := logins.Other(c.active)
	if c.slots[other] == nil || ls.PreviousSlotDisabled || c.preparing != "" || ls.SwitchedAt == nil {
		setCond(g, CondPreviousLogin, metav1.ConditionFalse, "None", "")
		return
	}
	setCond(g, CondPreviousLogin, metav1.ConditionTrue, "AwaitingConfirmation", fmt.Sprintf(
		"login %s (slot %s) is still enabled since %s. Once every pod that reads Secret %s has restarted after that time, "+
			"set annotation %s=%s on this group (accepted from %s on); it is then disabled on every member as soon as no session of it remains",
		logins.SlotName(base, other), other, ls.SwitchedAt.UTC().Format(time.RFC3339), ls.Secret, AnnotationDisablePreviousLogin, ls.ConfirmToken,
		confirmNotBefore(g).UTC().Format(time.RFC3339)))
}

// applyLogins brings every slot's login to the desired state on every readable member, comparing
// before altering. It records per-member readiness and reports whether every member is ready and
// whether the inactive slot is observed disabled everywhere.
func (r *Reconciler) applyLogins(ctx context.Context, st *state, c *creds, base string, slots []string, disableOther bool,
	snaps map[string]*MemberSnapshot, missing []string) (bool, bool) {
	g := st.g
	hide := g.Spec.Login.HideOtherDatabases != nil && *g.Spec.Login.HideOtherDatabases
	other := logins.Other(c.active)
	members := make([]sqlv1alpha1.LoginMemberStatus, 0, len(st.set.Spec.Members))
	readyAll, otherDisabledAll := len(missing) == 0, len(missing) == 0
	seen := map[string]bool{} // kept hash answers used this pass; the rest are dropped at the end
	defer r.pruneHashes(g.Namespace+"/"+g.Name, seen)
	for _, m := range instanceset.EffectiveMembers(st.set) {
		if instanceset.IsJoining(st.set, m.Name) {
			continue
		}
		ms := sqlv1alpha1.LoginMemberStatus{Member: m.Name, Ready: true}
		snap := snaps[m.Name]
		if snap == nil {
			ms.Ready, ms.Message = false, notReadable
			members = append(members, ms)
			continue
		}
		var problems []string
		for _, slot := range slots {
			sc := c.slots[slot]
			d := logins.Desired{Name: logins.SlotName(base, slot), SID: sc.sid, Hash: sc.hash, HideDBs: hide, Database: g.Spec.DatabaseName,
				Enabled: slot == c.active || !disableOther}
			var verifyErr error
			d.SamePassword = func(stored []byte) bool {
				same, err := r.samePassword(st, g, seen, m.Name, d.Name, sc.password, stored)
				if err != nil {
					// Not known whether the stored hash is the slot's password: it is not
					// rewritten (a rewrite of an upgraded hash is what looped, #58), the member is
					// not ready, and the other steps (ENABLE, DISABLE, DENY, REVOKE) still run.
					verifyErr = err
					return true
				}
				return same
			}
			var obs *logins.Observed
			if o, ok := snap.Logins[strings.ToLower(d.Name)]; ok {
				obs = &o
			}
			steps, err := logins.PlanSteps(d, obs)
			if errors.Is(err, logins.ErrSIDConflict) {
				problems = append(problems, fmt.Sprintf("login %s exists with another SID; the operator never alters or drops it, a person resolves it", d.Name))
				continue
			}
			if verifyErr != nil {
				problems = append(problems, fmt.Sprintf("login %s: the stored password hash could not be checked: %s", d.Name, verifyErr))
			}
			if len(steps) > 0 {
				sqls := make([]string, 0, len(steps))
				for _, step := range steps {
					sqls = append(sqls, step.SQL)
				}
				err := r.exec(ctx, st, m.Name, strings.Join(sqls, "\n"))
				for _, step := range steps {
					// Every login statement the operator sends, with its reason; never the hash.
					kv := []any{"group", g.Namespace + "/" + g.Name, "member", m.Name, "login", d.Name, "statement", step.Kind, "reason", step.Reason}
					if err != nil {
						kv = append(kv, "error", err.Error())
					}
					loginLog.Info("Login statement sent", kv...)
				}
				if err != nil {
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

var loginLog = ctrl.Log.WithName("logins")

// samePassword says whether stored, a member's hash of login that is not the slot's own hash, was
// made from password. It is computed here (logins.VerifyStored: 0x0200 SHA2-512, 0x0300
// PBKDF2-SHA512 that SQL Server 2025 upgrades 0x0200 to at a login), never by the server: the
// password is not sent. A 0x0300 check costs 100k SHA-512 rounds, so answers are kept per group,
// member, login and stored hash: a hash is checked once, not every pass (SQL Server 2025 keeps the
// same 0x0300 bytes across logins: TestSQLServerTenantLoginHashUpgrade). A format above 0x0300 is
// an error (not rewritten: a server that upgrades to it would loop as #58 did).
func (r *Reconciler) samePassword(st *state, g *sqlv1alpha1.SQLDatabaseGroup, seen map[string]bool, member, login, password string, stored []byte) (bool, error) {
	if logins.HashVersion(stored) != 0x0300 {
		same, err := logins.VerifyStored(password, stored)
		if err != nil {
			return false, fmt.Errorf("format 0x%04X: %w", logins.HashVersion(stored), err)
		}
		return same, nil
	}
	mac := hmac.New(sha256.New, hashCacheKey)
	mac.Write([]byte(password))
	mac.Write([]byte{0})
	mac.Write(stored)
	var sum [32]byte
	copy(sum[:], mac.Sum(nil))
	gk := g.Namespace + "/" + g.Name
	key := st.memberID(member) + "|" + strings.ToLower(login)
	seen[key] = true
	r.hashMu.Lock()
	if v, ok := r.hashSeen[gk][key]; ok && hmac.Equal(v.sum[:], sum[:]) {
		r.hashMu.Unlock()
		return v.same, nil
	}
	r.hashMu.Unlock()
	same, err := logins.VerifyStored(password, stored)
	if err != nil {
		return false, fmt.Errorf("format 0x%04X: %w", logins.HashVersion(stored), err)
	}
	r.hashMu.Lock()
	if r.hashSeen == nil {
		r.hashSeen = map[string]map[string]hashCheck{}
	}
	if r.hashSeen[gk] == nil {
		r.hashSeen[gk] = map[string]hashCheck{}
	}
	r.hashSeen[gk][key] = hashCheck{sum: sum, same: same}
	r.hashMu.Unlock()
	return same, nil
}

// hashCacheKey keys the kept answers: HMAC-SHA256 with a random per-process key, so the map holds
// nothing an offline guess of the password could be checked against.
var hashCacheKey = func() []byte {
	k := make([]byte, 32)
	if _, err := rand.Read(k); err != nil {
		panic(err)
	}
	return k
}()

// pruneHashes drops a group's kept answers that this pass did not use (a hash that changed, a slot
// or member gone).
func (r *Reconciler) pruneHashes(group string, seen map[string]bool) {
	r.hashMu.Lock()
	defer r.hashMu.Unlock()
	for k := range r.hashSeen[group] {
		if !seen[k] {
			delete(r.hashSeen[group], k)
		}
	}
	if len(r.hashSeen[group]) == 0 {
		delete(r.hashSeen, group)
	}
}

// forgetHashes drops the kept hash answers of a group (deleted, or gone).
func (r *Reconciler) forgetHashes(key types.NamespacedName) {
	r.hashMu.Lock()
	delete(r.hashSeen, key.Namespace+"/"+key.Name)
	r.hashMu.Unlock()
	r.forgetPassState(key)
}

// hashCheck is a hash answer for one stored hash (sum: HMAC of password and hash under
// hashCacheKey, so the map holds neither).
type hashCheck struct {
	sum  [32]byte
	same bool
}

// ensureUsers maps each slot's login to a user in db_owner of the group database, on the primary
// only. Nothing is created, re-mapped or granted unless, in THIS reconcile, the primary was found
// ready by applyLogins and reports each slot's login with OUR SID, the database is ONLINE and
// READ_WRITE there, and neither TRUSTWORTHY nor cross-database ownership chaining is on (with either,
// a db_owner can reach other databases). The role is granted only to the user whose SID, read back
// after mapping, is ours.
func (r *Reconciler) ensureUsers(ctx context.Context, st *state, base string, c *creds, slots []string, snaps map[string]*MemberSnapshot) (bool, string, error) {
	g := st.g
	ls := g.Status.Login
	prim := g.Status.Primary
	snap := snaps[prim]
	if prim == "" || snap == nil || snap.Groups[st.ag] == nil || snap.Groups[st.ag].LocalRole != rolePRIMARY {
		return ls.UserCheckedAt != nil, "", nil
	}
	db, ok := snap.Databases[g.Spec.DatabaseName]
	if !ok || db.State != stateONLINE || db.Updateability != "READ_WRITE" {
		return ls.UserCheckedAt != nil, "", nil
	}
	if msg, wait := userPreconditions(st, base, c, slots, snap, db); msg != "" || wait {
		return false, msg, nil
	}
	seq := snap.Groups[st.ag].Sequence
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
	read := func() ([]logins.UserRow, string) {
		rows, err := r.Query.Query(ctx, st.targets[prim], logins.UserQuerySQL(g.Spec.DatabaseName, names, sids))
		if err != nil {
			return nil, "reading the database users on " + prim + " failed: " + err.Error()
		}
		out := make([]logins.UserRow, 0, len(rows))
		for _, row := range rows {
			if len(row) < 4 {
				continue
			}
			sid, _ := logins.ParseHex(row[1])
			owner, _ := strconv.Atoi(row[2])
			out = append(out, logins.UserRow{Name: row[0], SID: sid, DBOwner: owner == 1, LoginName: row[3]})
		}
		return out, ""
	}
	users, msg := read()
	if msg != "" {
		return false, msg, nil
	}
	mapped := false
	for _, slot := range slots {
		stmts, err := logins.UserMapPlan(g.Spec.DatabaseName, logins.SlotName(base, slot), c.slots[slot].sid, users)
		if err != nil {
			return false, err.Error(), nil
		}
		for _, s := range stmts {
			if err := r.exec(ctx, st, prim, s); err != nil {
				return false, "database user statement on " + prim + " failed: " + err.Error(), nil
			}
			mapped = true
		}
	}
	if mapped {
		if users, msg = read(); msg != "" {
			return false, msg, nil
		}
		// Verify the mapping before anything else: the user named after each slot's login must now
		// carry our SID. If not, nothing is granted and the condition stays until a person acts.
		for _, slot := range slots {
			name := logins.SlotName(base, slot)
			for _, u := range users {
				if strings.EqualFold(u.Name, name) && !bytes.Equal(u.SID, c.slots[slot].sid) {
					return false, fmt.Sprintf("database user %s in %s is mapped to login %q, not to this group's login (SID differs); nothing is granted. "+
						"The operator never drops a user: a person checks whom it belongs to and either drops it (DROP USER) or gives this group another spec.login.name",
						u.Name, g.Spec.DatabaseName, u.LoginName), nil
				}
			}
		}
	}
	for _, slot := range slots {
		stmts, err := logins.RolePlan(g.Spec.DatabaseName, c.slots[slot].sid, users)
		if err != nil {
			return false, err.Error(), nil
		}
		for _, s := range stmts {
			if err := r.exec(ctx, st, prim, s); err != nil {
				return false, "granting db_owner on " + prim + " failed: " + err.Error(), nil
			}
		}
	}
	now := metav1.NewTime(r.now())
	ls.UserCheckedAt, ls.UserCheckedSequence = &now, seq
	return true, "", nil
}

// userPreconditions returns a message (or wait=true) when no user may be created or granted now:
// TRUSTWORTHY or DB_CHAINING on, the primary not found ready this pass, or a slot's login on the
// primary missing (created this pass: wait) or not carrying our SID.
func userPreconditions(st *state, base string, c *creds, slots []string, snap *MemberSnapshot, db DatabaseInfo) (string, bool) {
	g := st.g
	ls := g.Status.Login
	prim := g.Status.Primary
	if db.Trustworthy || db.DBChaining {
		var on []string
		if db.Trustworthy {
			on = append(on, "TRUSTWORTHY")
		}
		if db.DBChaining {
			on = append(on, "DB_CHAINING")
		}
		return fmt.Sprintf("database %s has %s ON (owner %s): a db_owner could reach other databases, so no tenant user is created or granted. "+
			"The operator never changes it; a person decides (ALTER DATABASE %s SET %s OFF)", g.Spec.DatabaseName, strings.Join(on, " and "), db.Owner,
			g.Spec.DatabaseName, strings.Join(on, " OFF, ")), false
	}
	primReady := false
	for _, ms := range ls.Members {
		if ms.Member == prim && ms.Ready {
			primReady = true
		}
	}
	if !primReady {
		return "the login on the primary " + prim + " is not in place; no user is created", false
	}
	for _, slot := range slots {
		o, ok := snap.Logins[strings.ToLower(logins.SlotName(base, slot))]
		if !ok {
			return "", true // the login is created this pass; the user next pass
		}
		if !bytes.Equal(o.SID, c.slots[slot].sid) {
			return fmt.Sprintf("login %s on %s does not carry this group's SID; no user is created", logins.SlotName(base, slot), prim), false
		}
	}
	return "", false
}

// checkPairing reads the tenant Role (config/tenant-rbac) in the target namespace: see
// PairingProblem. A person makes this pairing at onboarding; a copy-paste mistake in
// spec.login.secret.namespace then finds no matching Role and nothing is written.
func (r *Reconciler) checkPairing(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup) string {
	return PairingProblem(ctx, r.reader(), g.Namespace, g.Name, g.Spec.Login)
}

// PairingProblem says why the tenant namespace of login is not paired with the group
// <groupNamespace>/<groupName> ("" = paired). The tenant Role (config/tenant-rbac) must exist there,
// carry annotation AnnotationLoginFor = "<group namespace>/<group>" and grant update on the login's
// Secret name. Only that namespaced Role grants the operator the read, so a Role that is missing or
// not readable both mean "not paired". The move controller asks the same question before a cutover
// (SQLOP-21): the group writes the tenant Secret only once the namespace is paired.
func PairingProblem(ctx context.Context, rd client.Reader, groupNamespace, groupName string, login *sqlv1alpha1.GroupLoginSpec) string {
	if login == nil {
		return ""
	}
	ns, name := login.Secret.Namespace, loginSecretName(login)
	role := &rbacv1.Role{}
	err := rd.Get(ctx, types.NamespacedName{Name: TenantRoleName, Namespace: ns}, role)
	switch {
	case apierrors.IsNotFound(err), apierrors.IsForbidden(err):
		return fmt.Sprintf("namespace %s is not paired with this group: apply config/tenant-rbac there (Role %s with annotation %s=%s/%s)",
			ns, TenantRoleName, AnnotationLoginFor, groupNamespace, groupName)
	case err != nil:
		return "reading Role " + ns + "/" + TenantRoleName + " failed: " + err.Error()
	}
	if want := groupNamespace + "/" + groupName; role.Annotations[AnnotationLoginFor] != want {
		return fmt.Sprintf("Role %s/%s pairs the namespace with %q, not with %s; nothing is written there", ns, TenantRoleName, role.Annotations[AnnotationLoginFor], want)
	}
	for _, rule := range role.Rules {
		if slices.Contains(rule.Resources, "secrets") && slices.Contains(rule.Verbs, "update") && slices.Contains(rule.ResourceNames, name) {
			return ""
		}
	}
	return fmt.Sprintf("Role %s/%s does not grant update on Secret %s (spec.login.secret.name): regenerate it from config/tenant-rbac with that name", ns, TenantRoleName, name)
}

func tenantSecretName(g *sqlv1alpha1.SQLDatabaseGroup) string {
	return loginSecretName(g.Spec.Login)
}

func loginSecretName(l *sqlv1alpha1.GroupLoginSpec) string {
	if n := l.Secret.Name; n != "" {
		return n
	}
	return "oms-sql-login"
}

// ensureTenantSecret writes the tenant Secret for the active slot, comparing before updating.
// It returns a message (not an error) when the Secret cannot be written for a reason a person fixes.
func (r *Reconciler) ensureTenantSecret(ctx context.Context, st *state, base string, c *creds, snaps map[string]*MemberSnapshot) (string, error) {
	g := st.g
	if msg := r.checkPairing(ctx, g); msg != "" {
		return msg, nil
	}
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
		// Before a tenant sees new credentials, the hash a member reports for the login is checked
		// against the password, here: the password is never sent to SQL Server (#60).
		if msg := checkPassword(st, snaps, user, sc.password); msg != "" {
			return msg, nil
		}
	}
	switch {
	case apierrors.IsNotFound(err):
		s = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Annotations: ann,
			Labels: map[string]string{LabelGroup: g.Name, LabelGroupNamespace: g.Namespace, "app.kubernetes.io/managed-by": instanceset.ManagedBy}},
			Type: corev1.SecretTypeOpaque, Data: data}
		decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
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
	decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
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
	if !ready || snap == nil || snap.LoginsUnknown {
		return false // logins not read this pass (contended): JOIN waits for the next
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

// checkPassword checks the password against the hash the primary (or the first readable member)
// reported for login in this pass (snaps, as read by loginSnaps), locally (logins.VerifyStored); ""
// when it matches. The password is never sent to SQL Server (#60). This is a local consistency
// check (the member holds a hash of this password), not the server accepting a login: that SQL
// Server accepts the operator's hash for the password is covered by the real-SQL tests
// (TestSQLServerTenantLogin: CREATE LOGIN ... HASHED, then a login with the password;
// TestSQLServerTenantLoginHashUpgrade: the same after the server's 0x0300 upgrade). The message
// never contains the password or the hash.
func checkPassword(st *state, snaps map[string]*MemberSnapshot, login, password string) string {
	members := []string{st.g.Status.Primary}
	for _, m := range instanceset.EffectiveMembers(st.set) {
		if !instanceset.IsJoining(st.set, m.Name) {
			members = append(members, m.Name)
		}
	}
	for _, m := range members {
		snap := snaps[m]
		if snap == nil {
			continue
		}
		o, ok := snap.Logins[strings.ToLower(login)]
		if !ok {
			continue
		}
		same, err := logins.VerifyStored(password, o.Hash)
		switch {
		case err != nil:
			return fmt.Sprintf("the password hash %s reports for %s cannot be checked (format 0x%04X: %s); the tenant Secret is not written", m, login, logins.HashVersion(o.Hash), err)
		case !same:
			return fmt.Sprintf("the password hash %s reports for %s does not match the generated password; the tenant Secret is not written", m, login)
		}
		return ""
	}
	return "no member reports the login yet; the tenant Secret is not written yet"
}
