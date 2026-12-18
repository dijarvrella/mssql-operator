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
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/placement"
)

// Rebalancer is the planner's runner (docs/design/18-scale-out.md 6.1): triggered by the set's
// changes and every 30 s, it builds the layout from recorded state only (the set's status, the
// groups' recorded placements and primaries, the SQLDatabaseMoves), runs the pure planner, records
// the layout in the set's status and writes at most one request per pass: a placement-request
// annotation (a copy change, executed by the group's own reconciler under its generation) or a
// move-primary-to annotation (the existing planned move). It never sends SQL.
type Rebalancer struct {
	client.Client
	// APIReader reads the set, the groups and the moves from the API server (no cache).
	APIReader client.Reader
	Recorder  events.EventRecorder
	Now       func() time.Time
	// Query reads each member's data volume use (read-only, sys.dm_os_volume_stats), so the
	// planner's maxDataVolumePercent works on real numbers; nil = unknown (the group's own check
	// still refuses a target whose free space is unknown).
	Query Querier
	// AllowCopyMoves is --allow-copy-moves, AllowPlannedMoves --allow-planned-moves.
	AllowCopyMoves, AllowPlannedMoves bool
}

const rebalanceEvery = 30 * time.Second

func (b *Rebalancer) now() time.Time {
	if b.Now != nil {
		return b.Now()
	}
	return time.Now()
}

func (b *Rebalancer) reader() client.Reader {
	if b.APIReader != nil {
		return b.APIReader
	}
	return b.Client
}

// SetupWithManager registers the runner as its own controller over SQLInstanceSet.
func (b *Rebalancer) SetupWithManager(mgr ctrl.Manager) error {
	if b.Query == nil {
		b.Query = &Pool{}
	}
	if b.Client == nil {
		b.Client = mgr.GetClient()
	}
	if b.APIReader == nil {
		b.APIReader = mgr.GetAPIReader()
	}
	if b.Recorder == nil {
		b.Recorder = mgr.GetEventRecorder("sqlop-rebalance")
	}
	return ctrl.NewControllerManagedBy(mgr).Named("rebalance").For(&sqlv1alpha1.SQLInstanceSet{}).Complete(b)
}

// groupEligible: the group may be the subject of a new action (its own reconciler checks again
// from a fresh read when it takes the request).
func groupEligible(g *sqlv1alpha1.SQLDatabaseGroup, now time.Time) bool {
	switch {
	case g.Status.Placement == nil || len(g.Status.Placement.Members) == 0 || g.Status.Placement.Change != nil:
		return false
	case g.Status.Transition != nil || len(g.Status.Resync) > 0 || g.Status.Phase != PhaseHealthy:
		return false
	case g.Status.LastObserved == nil || now.Sub(g.Status.LastObserved.Time) > observedFresh:
		return false
	case g.Annotations[sqlv1alpha1.AnnotationPlacementRequest] != "" || g.Annotations[AnnotationMovePrimaryTo] != "" || g.Annotations[AnnotationMovePrimaryOff] != "":
		return false
	case g.Status.RequiredSynchronizedSecondaries != Required(g):
		return false
	}
	if c := findCond(g, CondResyncIncomplete); c != nil && c.Status == metav1.ConditionTrue {
		return false
	}
	if at, _ := lastAbort(g); !at.IsZero() && now.Sub(at) < rebalanceAbortPause {
		return false // its last planned move was aborted: not asked again for a while (SQLOP-50, SC-09)
	}
	for _, rs := range g.Status.Replicas {
		if rs.Member != g.Status.Primary && (!rs.Joined || !rs.Connected || rs.SynchronizationState != stateSYNCED) {
			return false
		}
	}
	return true
}

// groupOpen: the group has a copy change or a planned move open or requested, as a layout action
// (kind AddCopy, MoveCopy, RemoveCopy or MovePrimary).
func groupOpen(g *sqlv1alpha1.SQLDatabaseGroup) (sqlv1alpha1.LayoutAction, bool) {
	la := sqlv1alpha1.LayoutAction{Group: g.Name}
	switch {
	case g.Status.Placement != nil && g.Status.Placement.Change != nil:
		c := g.Status.Placement.Change
		la.Kind, la.From, la.To = c.Kind, c.From, c.To
		if c.StartedAt != nil {
			la.Since = *c.StartedAt
		}
	case g.Annotations[sqlv1alpha1.AnnotationPlacementRequest] != "":
		kind, from, to, _, ok := parseCopyRequest(g.Annotations[sqlv1alpha1.AnnotationPlacementRequest])
		if !ok {
			kind = sqlv1alpha1.CopyChangeMove
		}
		la.Kind, la.From, la.To = kind, from, to
	case g.Status.Transition != nil && g.Status.Transition.Kind == KindPlannedMove:
		la.Kind, la.From, la.To = placement.KindMovePrimary, g.Status.Transition.From, g.Status.Transition.To
		if g.Status.Transition.StartedAt != nil {
			la.Since = *g.Status.Transition.StartedAt
		}
	case g.Annotations[AnnotationMovePrimaryTo] != "":
		la.Kind, la.From, la.To = placement.KindMovePrimary, g.Status.Primary, g.Annotations[AnnotationMovePrimaryTo]
	default:
		return la, false
	}
	return la, true
}

// volumeReadBound bounds one member's volume read; the reads run in parallel, so a pass waits at
// most this long for disk numbers (a member that does not answer is "unknown").
const volumeReadBound = 5 * time.Second

// memberReadings is what the planner reads from the members over SQL before it acts: each
// member's data volume use in percent and the size of each database it holds (MB, as
// DatabaseInfo.SizeMB of the member check: data and log files). Absent = unknown.
type memberReadings struct {
	volumes map[string]int32
	sizes   map[string]map[string]int64
	// pressure: the members' seed-pressure records (Leases; read every pass, no SQL)
	pressure map[string]SeedPressureRecord
}

// readings reads each reachable member's data volume use and database sizes, in parallel, each
// member bounded. Read only; called only when the planner is about to act.
func (b *Rebalancer) readings(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) memberReadings {
	out := map[string]int32{}
	sizes := map[string]map[string]int64{}
	res := memberReadings{volumes: out, sizes: sizes}
	if b.Query == nil {
		return res
	}
	ref := set.Spec.SAPasswordSecretRef
	sec := &corev1.Secret{}
	if err := b.reader().Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: ref.Name}, sec); err != nil {
		return res
	}
	pw := string(sec.Data[ref.Key])
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, ms := range set.Status.Members {
		if ms.PodIP == "" || !ms.Reachable {
			continue
		}
		wg.Add(1)
		go func(name, ip string) {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, volumeReadBound)
			defer cancel()
			t := instanceset.Target{Host: ip, Port: SQLPort, User: "sa", Password: pw}
			total, avail, ok := ReadVolume(cctx, b.Query, t)
			dbs := ReadDatabaseSizes(cctx, b.Query, t)
			mu.Lock()
			if ok {
				out[name] = int32((total - avail) * 100 / total)
			}
			if dbs != nil {
				sizes[name] = dbs
			}
			mu.Unlock()
		}(ms.Name, ms.PodIP)
	}
	wg.Wait()
	return res
}

// DatabaseSizesSQL reads the size of every user database of an instance in MB (data and log
// files, sys.master_files: the SizeMB of the member check's databases).
const DatabaseSizesSQL = `SET NOCOUNT ON;
SELECT d.name, CAST(SUM(CAST(mf.size AS bigint)) * 8 / 1024 AS nvarchar(30))
FROM sys.databases d JOIN sys.master_files mf ON mf.database_id = d.database_id
WHERE d.database_id > 4 GROUP BY d.name;`

// ReadDatabaseSizes returns database name -> size in MB of a member (nil when unknown).
func ReadDatabaseSizes(ctx context.Context, q Querier, t instanceset.Target) map[string]int64 {
	if q == nil {
		return nil
	}
	rows, err := q.Query(ctx, t, DatabaseSizesSQL)
	if err != nil {
		return nil
	}
	out := map[string]int64{}
	for _, r := range rows {
		if len(r) < 2 {
			continue
		}
		if mb, err := strconv.ParseInt(r[1], 10, 64); err == nil && mb > 0 {
			out[r[0]] = mb
		}
	}
	return out
}

func volumePercent(v map[string]int32, m string) int32 {
	if p, ok := v[m]; ok {
		return p
	}
	return -1
}

// planInput builds the planner's members and groups from recorded state.
func planInput(set *sqlv1alpha1.SQLInstanceSet, groups []sqlv1alpha1.SQLDatabaseGroup, rd memberReadings, now time.Time) ([]placement.Member, []placement.Group, []string) {
	volumes := rd.volumes
	status := map[string]sqlv1alpha1.MemberStatus{}
	for _, ms := range set.Status.Members {
		status[ms.Name] = ms
	}
	effective := instanceset.EffectiveMembers(set)
	members := make([]placement.Member, 0, len(effective))
	var notReady []string
	// one rule for phases and eligibility: instanceset.IsJoining / Placeable (design 18, 4.2)
	for _, m := range effective {
		ms, ok := status[m.Name]
		phase := instanceset.PhaseOf(set, m.Name)
		joining := instanceset.IsJoining(set, m.Name)
		drained := phase == sqlv1alpha1.MemberDrained
		healthy := ok && ms.PodIP != "" && ms.Ready && ms.Reachable && ms.Configured
		// drain is asked by a person (spec.members[].drain, phase Draining); the planner is the one
		// that moves primaries and copies off such a member (the set controller only reports and
		// decides Drained)
		draining := !joining && !drained && (m.Drain || phase == sqlv1alpha1.MemberDraining)
		pm := placement.Member{Name: m.Name, Active: !joining && !drained, Healthy: healthy, Draining: draining,
			Placeable: instanceset.Placeable(set, m.Name), DataVolumePercent: volumePercent(volumes, m.Name)}
		if rec, ok := rd.pressure[m.Name]; ok {
			pm.SeedPressureAborts, pm.SeedPressureLast = rec.Aborts, rec.Last
			pm.SeedPressureReset = fmt.Sprintf("kubectl -n %s delete lease %s", set.Namespace, rec.Lease)
		}
		members = append(members, pm)
		switch {
		case drained:
		case joining:
			notReady = append(notReady, m.Name+" (Joining)")
		case !healthy:
			notReady = append(notReady, m.Name+" (not ready, reachable and configured)")
		}
	}
	out := make([]placement.Group, 0, len(groups))
	for i := range groups {
		g := &groups[i]
		pg := placement.Group{Name: g.Name, Primary: g.Status.Primary, Spec: g.Spec.Placement.Members, Eligible: groupEligible(g, now)}
		// the database size as its recorded primary reports it (0 = unknown: ordered after every
		// known size, then by name; the first, read-free pass knows no size)
		pg.SizeMB = rd.sizes[g.Status.Primary][g.Spec.DatabaseName]
		if p := g.Status.Placement; p != nil {
			pg.Members = append(pg.Members, p.Members...)
			if p.Change != nil && p.Change.To != "" && !contains(pg.Members, p.Change.To) && !copyAborting(p.Change.Step) {
				pg.Members = append(pg.Members, p.Change.To) // a copy on its way counts
			}
			if p.Change != nil && p.Change.To != "" && !copyAborting(p.Change.Step) {
				pg.ChangeTo = p.Change.To // no primary moves onto it meanwhile (SQLOP-24)
			}
			if a := p.LastAbort; a != nil {
				pg.LastAbortTo, pg.LastAbortAt, pg.LastRefused = a.To, a.At.Time, strings.HasPrefix(a.Reason, refusedPrefix)
			}
			if rf := p.LastRefusal; rf != nil {
				pg.RefusalTo, pg.RefusalAt = rf.To, rf.At.Time
			}
		}
		if pg.ChangeTo == "" {
			// a request not taken yet is a pending change too
			if _, _, to, _, ok := parseCopyRequest(g.Annotations[sqlv1alpha1.AnnotationPlacementRequest]); ok && to != "" {
				pg.ChangeTo = to
			}
		}
		out = append(out, pg)
	}
	return members, out, notReady
}

func int32Map(m map[string]int) map[string]int32 {
	out := map[string]int32{}
	for k, v := range m {
		out[k] = int32(v)
	}
	return out
}

// Reconcile runs one planner pass for a set.
func (b *Rebalancer) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := b.reader().Get(ctx, req.NamespacedName, set); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !set.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	now := b.now()
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := b.reader().List(ctx, list, client.InNamespace(set.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	var groups []sqlv1alpha1.SQLDatabaseGroup
	for _, g := range list.Items {
		if g.Spec.InstanceSet == set.Name && g.DeletionTimestamp.IsZero() {
			groups = append(groups, g)
		}
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].Name < groups[j].Name })
	moves := &sqlv1alpha1.SQLDatabaseMoveList{}
	if err := b.reader().List(ctx, moves, client.InNamespace(set.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	var holding []string
	for _, mv := range moves.Items {
		if mv.Spec.InstanceSet == set.Name && placement.HoldingMovePhases[mv.Status.Phase] {
			holding = append(holding, fmt.Sprintf("%s (%s)", mv.Name, mv.Status.Phase))
		}
	}
	sort.Strings(holding)

	// Plan first without disk numbers: only when the switches are on and the gates pass is any
	// member read over SQL (review of #53: the planner sends nothing to SQL while it is off or
	// held), then plan again with them.
	pressure, err := ReadSeedPressure(ctx, b.reader(), set)
	if err != nil {
		return ctrl.Result{}, err
	}
	pass := b.plan(set, groups, holding, memberReadings{pressure: pressure}, now)
	if pass.gate == "" && pass.result.Action != nil {
		rd := b.readings(ctx, set)
		rd.pressure = pressure
		pass = b.plan(set, groups, holding, rd, now)
	}
	// the request first: a window slot and lastAction are recorded only for a request really sent
	sent := false
	if a := pass.request; a != nil {
		var err error
		if sent, err = b.request(ctx, set, a, now); err != nil && !apierrors.IsConflict(err) {
			return ctrl.Result{}, err
		}
	}
	if err := b.writeStatus(ctx, set, pass, sent); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: rebalanceEvery}, nil
}

// rebalancePass is what one pass decided.
type rebalancePass struct {
	result  placement.Result
	gate    string // reason code ("" = gates pass)
	gateMsg string
	request *placement.Action
	current []sqlv1alpha1.LayoutAction
	window  *sqlv1alpha1.LayoutWindow
	nowNote string
}

// plan decides one pass: gates, window, planner (design 6.3-6.5). Pure apart from the clock.
func (b *Rebalancer) plan(set *sqlv1alpha1.SQLInstanceSet, groups []sqlv1alpha1.SQLDatabaseGroup, holding []string, rd memberReadings, now time.Time) rebalancePass {
	members, pgroups, notReady := planInput(set, groups, rd, now)
	standard := instanceset.Edition(set).IsStandard()
	rb := set.Spec.Rebalance
	if rb == nil {
		rb = &sqlv1alpha1.RebalanceSpec{}
	}
	pass := rebalancePass{}
	open := 0
	for i := range groups {
		if la, ok := groupOpen(&groups[i]); ok {
			open++
			if la.Since.IsZero() {
				la.Since = metav1.NewTime(now)
				if set.Status.Layout != nil { // a request already listed keeps its time (no write per pass)
					for _, prev := range set.Status.Layout.Current {
						if prev.Group == la.Group && prev.Kind == la.Kind && prev.To == la.To {
							la.Since = prev.Since
						}
					}
				}
			}
			pass.current = append(pass.current, la)
		}
	}
	maxConc := int(rb.MaxConcurrentMoves)
	if maxConc <= 0 {
		maxConc = 1
	}
	pass.gate, pass.gateMsg = placement.Gate(placement.GateInput{
		AllowCopyMoves: b.AllowCopyMoves, Enabled: rb.Enabled, Standard: standard, NotReady: notReady,
		RolloutOpen: set.Status.Rollout != nil, HoldingMoves: holding, Open: open, MaxConcurrent: maxConc,
	})

	// window or rebalance-now
	winOpen, _, end, problems := placement.Window(set.Spec.Maintenance.Windows, now)
	nowOK, nowWhy := placement.RebalanceNow(set.Annotations[sqlv1alpha1.AnnotationRebalanceNow], now)
	// The annotation is not removed by the operator: the group package never writes a set's
	// metadata (instance sets are read only here, TestRBACMarkers); a stale one is reported and
	// ignored.
	if _, has := set.Annotations[sqlv1alpha1.AnnotationRebalanceNow]; has && !nowOK {
		pass.nowNote = nowWhy + " (ignored; remove it)"
	}
	var prev *sqlv1alpha1.LayoutWindow
	if set.Status.Layout != nil {
		prev = set.Status.Layout.Window
	}
	w := &sqlv1alpha1.LayoutWindow{}
	switch {
	case winOpen:
		u := metav1.NewTime(end.UTC())
		w.Open, w.Until = true, &u
	case nowOK:
		t, _ := time.Parse(time.RFC3339, set.Annotations[sqlv1alpha1.AnnotationRebalanceNow])
		u := metav1.NewTime(t.Add(time.Hour).UTC())
		w.Open, w.Until = true, &u
	}
	if w.Open && prev != nil && prev.Open && prev.Until != nil && w.Until.Equal(prev.Until) {
		w.CopyMoves, w.PrimaryMoves = prev.CopyMoves, prev.PrimaryMoves
	}
	pass.window = w
	if len(problems) > 0 {
		pass.nowNote = strings.TrimSpace(pass.nowNote + " " + strings.Join(problems, "; "))
	}
	copyCap, primCap := int32(100), int32(30)
	if v := set.Spec.Maintenance.MaxCopyMovesPerWindow; v != nil {
		copyCap = *v
	}
	if v := set.Spec.Maintenance.MaxPrimaryMovesPerWindow; v != nil {
		primCap = *v
	}
	primOK, primWhy := true, ""
	switch {
	case standard:
		primOK, primWhy = false, StandardNoGuarantee
	case !set.Spec.Failover.PlannedMoves:
		primOK, primWhy = false, "spec.failover.plannedMoves is false"
	case !b.AllowPlannedMoves:
		primOK, primWhy = false, instanceset.PlannedMovesRefusedMessage
	default:
		if why := abortPause(groups, now); why != "" {
			primOK, primWhy = false, why
		}
	}
	in := placement.Input{Members: members, Groups: pgroups, Now: now, Standard: standard,
		MaxCopiesPerMember: int(rb.MaxCopiesPerMember), MaxDataVolumePercent: rb.MaxDataVolumePercent,
		InWindow: w.Open, CopyMovesLeft: int(copyCap - w.CopyMoves), PrimaryMovesLeft: int(primCap - w.PrimaryMoves),
		PrimaryMoves: primOK, PrimaryMovesOff: primWhy}
	pass.result = placement.Plan(in)
	if pass.gate == "" && pass.result.Action != nil {
		pass.request = pass.result.Action
	}
	return pass
}

// writeStatus records the layout and the conditions LayoutUneven and RebalanceOff on a fresh read
// of the set, with the optimistic lock (the set controller owns the rest of the status).
func (b *Rebalancer) writeStatus(ctx context.Context, read *sqlv1alpha1.SQLInstanceSet, pass rebalancePass, sent bool) error {
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := b.reader().Get(ctx, client.ObjectKeyFromObject(read), set); err != nil {
		return client.IgnoreNotFound(err)
	}
	orig := set.DeepCopy()
	lay := &sqlv1alpha1.LayoutStatus{Copies: int32Map(pass.result.Copies), Primaries: int32Map(pass.result.Primaries), Current: pass.current, Window: pass.window}
	if set.Status.Layout != nil {
		lay.LastAction = set.Status.Layout.LastAction
	}
	if a := pass.request; a != nil && sent {
		lay.LastAction = b.now().UTC().Format(time.RFC3339) + " " + a.String()
		if a.Rule == placement.RuleCopies {
			lay.Window.CopyMoves++
		}
		if a.Rule == placement.RulePrimaries {
			lay.Window.PrimaryMoves++
		}
	}
	set.Status.Layout = lay
	cond := func(typ string, s metav1.ConditionStatus, reason, msg string) {
		apimeta.SetStatusCondition(&set.Status.Conditions, metav1.Condition{Type: typ, Status: s, Reason: reason, Message: msg, ObservedGeneration: set.Generation})
	}
	res := pass.result
	wouldAct := res.Action != nil || !res.Even
	switch {
	case placement.SwitchReason(pass.gate) && wouldAct:
		cond(sqlv1alpha1.ConditionRebalanceOff, metav1.ConditionTrue, pass.gate, pass.gateMsg)
	default:
		cond(sqlv1alpha1.ConditionRebalanceOff, metav1.ConditionFalse, "On", "")
	}
	if res.Even {
		cond(sqlv1alpha1.ConditionLayoutUneven, metav1.ConditionFalse, "Even", "")
	} else {
		reason, msg := res.Reason, res.Uneven
		switch {
		case pass.gate != "":
			reason, msg = pass.gate, msg+"; held: "+pass.gateMsg
		case res.Action != nil && sent:
			reason, msg = "Moving", msg+"; requested: "+res.Action.String()
		case res.Action != nil:
			reason, msg = "Moving", msg+"; next: "+res.Action.String()
		case res.Reason == placement.ReasonPrimaryMovesOff:
			msg += "; primary moves need spec.failover.plannedMoves and --allow-planned-moves"
		}
		if pass.nowNote != "" {
			msg += "; " + pass.nowNote
		}
		cond(sqlv1alpha1.ConditionLayoutUneven, metav1.ConditionTrue, nz(reason, placement.ReasonNoCandidate), msg)
	}
	if apimeta.IsStatusConditionTrue(orig.Status.Conditions, sqlv1alpha1.ConditionLayoutUneven) != apimeta.IsStatusConditionTrue(set.Status.Conditions, sqlv1alpha1.ConditionLayoutUneven) && b.Recorder != nil {
		c := apimeta.FindStatusCondition(set.Status.Conditions, sqlv1alpha1.ConditionLayoutUneven)
		b.Recorder.Eventf(set, nil, corev1.EventTypeNormal, "Layout"+c.Reason, "Rebalance", "%s", c.Message)
	}
	if equality.Semantic.DeepEqual(orig.Status, set.Status) {
		return nil // nothing changed: no write (the planner runs every 30 s)
	}
	return b.Status().Patch(ctx, set, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
}

// request writes the action's annotation on its group (fresh read; a group that changed since the
// pass is left for the next one).
func (b *Rebalancer) request(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, a *placement.Action, now time.Time) (bool, error) {
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	if err := b.reader().Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: a.Group}, g); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if !groupEligible(g, now) {
		return false, nil
	}
	cp := g.DeepCopy()
	if cp.Annotations == nil {
		cp.Annotations = map[string]string{}
	}
	switch a.Kind {
	case placement.KindMovePrimary:
		cp.Annotations[AnnotationMovePrimaryTo] = a.To
	default:
		by := "planner"
		switch a.Rule {
		case placement.RuleDrain:
			by = "drain"
		case placement.RuleFixed:
			by = "spec"
		}
		cp.Annotations[sqlv1alpha1.AnnotationPlacementRequest] = CopyRequest(a.Kind, a.From, a.To, fmt.Sprintf("%s-%d", by, now.Unix()))
	}
	if err := b.Patch(ctx, cp, client.MergeFromWithOptions(g, client.MergeFromWithOptimisticLock{})); err != nil {
		return false, err
	}
	if b.Recorder != nil {
		b.Recorder.Eventf(set, nil, corev1.EventTypeNormal, "RebalanceRequested", "Rebalance", "%s", a.String())
	}
	return true, nil
}

// abortPause: a planned move of the set was aborted less than rebalanceAbortPause ago; the planner
// then requests no primary move in the set (SQLOP-50, SC-09/SC-10: aborts come from a member that
// cannot be relied on, and the next request would hit it again). "" means none.
func abortPause(groups []sqlv1alpha1.SQLDatabaseGroup, now time.Time) string {
	var last time.Time
	name := ""
	for i := range groups {
		if at, _ := lastAbort(&groups[i]); !at.IsZero() && now.Sub(at) < rebalanceAbortPause && at.After(last) {
			last, name = at, groups[i].Name
		}
	}
	if name == "" {
		return ""
	}
	return fmt.Sprintf("the planned move of %s was aborted at %s; automatic primary moves wait until %s",
		name, last.UTC().Format(time.RFC3339), last.Add(rebalanceAbortPause).UTC().Format(time.RFC3339))
}
