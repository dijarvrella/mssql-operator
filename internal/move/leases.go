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

package move

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
)

// Restore slots. A full or differential restore writes as much as an automatic seed, so it takes
// one of the same per-member seeding slot Leases the group controller uses before it JOINs with
// automatic seeding (group.SeedSlotLeaseName, spec.seeding.maxConcurrentPerInstance of the set).
// Seeds and big restores onto one member are therefore bounded together; log restores take no
// slot. The holder identity is "move:<name>", which can never equal a group name, so the group
// controller treats the slot as busy and never renews or deletes it.

func holder(mv *sqlv1alpha1.SQLDatabaseMove) string { return "move:" + mv.Name }

func maxSlots(set *sqlv1alpha1.SQLInstanceSet) int {
	if n := int(set.Spec.Seeding.MaxConcurrentPerInstance); n > 0 {
		return n
	}
	return 2
}

func (r *Reconciler) leaseValid(l *coordinationv1.Lease, now time.Time) bool {
	if l.Spec.RenewTime == nil || l.Spec.LeaseDurationSeconds == nil {
		return false
	}
	return now.Before(l.Spec.RenewTime.Add(time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second))
}

// slotState reads the member's slots: whether this move holds one, and the bytes other valid move
// restores have reserved on the member.
func (r *Reconciler) slotState(ctx context.Context, st *state, member string) (mine *coordinationv1.Lease, reservedByOthers int64, err error) {
	for i := range maxSlots(st.set) {
		name := group.SeedSlotLeaseName(st.set.Name, member, i)
		l := &coordinationv1.Lease{}
		err := r.reader().Get(ctx, types.NamespacedName{Name: name, Namespace: st.mv.Namespace}, l)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, 0, err
		}
		h := ""
		if l.Spec.HolderIdentity != nil {
			h = *l.Spec.HolderIdentity
		}
		if h == holder(st.mv) {
			mine = l
			continue
		}
		if r.leaseValid(l, st.now) {
			if n, err := strconv.ParseInt(l.Annotations[annotationRestoreBytes], 10, 64); err == nil {
				reservedByOthers += n
			}
		}
	}
	return mine, reservedByOthers, nil
}

// takeSlot creates or takes over an expired slot Lease for this move on member (the API server
// serialises concurrent takers). ok=false when every slot is busy.
func (r *Reconciler) takeSlot(ctx context.Context, st *state, member string, bytes int64) (bool, string, error) {
	now := metav1.NewMicroTime(st.now)
	dur := int32(restoreSlotDuration / time.Second)
	h := holder(st.mv)
	labels := map[string]string{LabelMove: st.mv.Name, labelMember: member, labelSeedSlot: "true"}
	ann := map[string]string{annotationRestoreBytes: strconv.FormatInt(bytes, 10)}
	var busy []string
	for i := range maxSlots(st.set) {
		name := group.SeedSlotLeaseName(st.set.Name, member, i)
		l := &coordinationv1.Lease{}
		err := r.reader().Get(ctx, types.NamespacedName{Name: name, Namespace: st.mv.Namespace}, l)
		switch {
		case apierrors.IsNotFound(err):
			l = &coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: st.mv.Namespace, Labels: labels, Annotations: ann},
				Spec:       coordinationv1.LeaseSpec{HolderIdentity: &h, LeaseDurationSeconds: &dur, AcquireTime: &now, RenewTime: &now},
			}
			if err := r.Create(ctx, l); err == nil {
				return true, "", nil
			} else if !apierrors.IsAlreadyExists(err) {
				return false, "", err
			}
			busy = append(busy, name+" (just taken)")
		case err != nil:
			return false, "", err
		case l.Spec.HolderIdentity != nil && *l.Spec.HolderIdentity == h:
			return true, "", nil
		case !r.leaseValid(l, st.now):
			l.Labels, l.Annotations = labels, ann
			l.Spec = coordinationv1.LeaseSpec{HolderIdentity: &h, LeaseDurationSeconds: &dur, AcquireTime: &now, RenewTime: &now}
			if err := r.Update(ctx, l); err == nil {
				return true, "", nil
			} else if !apierrors.IsConflict(err) {
				return false, "", err
			}
			busy = append(busy, name+" (just taken)")
		default:
			who := ""
			if l.Spec.HolderIdentity != nil {
				who = *l.Spec.HolderIdentity
			}
			busy = append(busy, name+" held by "+who)
		}
	}
	return false, fmt.Sprintf("all %d seeding/restore slots of member %s are taken: %v", maxSlots(st.set), member, busy), nil
}

// renewSlot keeps this move's slot on member valid while its big restore runs.
func (r *Reconciler) renewSlot(ctx context.Context, st *state, member string) error {
	mine, _, err := r.slotState(ctx, st, member)
	if err != nil || mine == nil {
		return err
	}
	now := metav1.NewMicroTime(st.now)
	mine.Spec.RenewTime = &now
	if err := r.Update(ctx, mine); err != nil && !apierrors.IsConflict(err) {
		return err
	}
	return nil
}

// releaseSlots deletes this move's slot Leases (of one member, or all when member is "").
func (r *Reconciler) releaseSlots(ctx context.Context, mv *sqlv1alpha1.SQLDatabaseMove, member string) error {
	list := &coordinationv1.LeaseList{}
	sel := client.MatchingLabels{LabelMove: mv.Name, labelSeedSlot: "true"}
	if member != "" {
		sel[labelMember] = member
	}
	if err := r.reader().List(ctx, list, client.InNamespace(mv.Namespace), sel); err != nil {
		return err
	}
	for i := range list.Items {
		l := &list.Items[i]
		if l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != holder(mv) {
			continue
		}
		if err := r.Delete(ctx, l, client.Preconditions{ResourceVersion: &l.ResourceVersion}); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return err
		}
	}
	return nil
}

// reserveRestore checks the member's disk budget and takes a restore slot for need bytes as ONE
// step per member (SQLOP-33): with --move-concurrency above 1, two moves' passes restoring a full
// onto the same member would otherwise both read the same reservations, both pass budget() and
// overcommit the volume. The step holds this process's lock of the member (set/member) from the
// read of the other restores' reservations until this move's slot (with its reservation) is
// written; the slot Leases still serialise against the group controller's seeds. why non-empty:
// the budget refuses (no slot taken); ok=false with busy: every slot is taken.
func (r *Reconciler) reserveRestore(ctx context.Context, st *state, member string, sp *Space, files []FileInfo, moves []FileMove, existing map[string]int64) (why string, ok bool, busy string, err error) {
	defer r.lockMember(st, member)()
	_, reserved, err := r.slotState(ctx, st, member)
	if err != nil {
		return "", false, "", err
	}
	need, why := budget(sp, files, moves, existing, reserved, st.mv.Spec.MinFreeGiB)
	if why != "" {
		return why, false, "", nil
	}
	ok, busy, err = r.takeSlot(ctx, st, member, need)
	return "", ok, busy, err
}

// takeSlotLocked takes a restore slot (a differential's, no disk check) under the member's lock:
// its reservation is never written between another move's read of the reservations and its slot
// (reserveRestore).
func (r *Reconciler) takeSlotLocked(ctx context.Context, st *state, member string, bytes int64) (bool, string, error) {
	defer r.lockMember(st, member)()
	return r.takeSlot(ctx, st, member, bytes)
}

// lockMember takes this process's lock of a member of the move's set and returns its release.
func (r *Reconciler) lockMember(st *state, member string) func() {
	v, _ := r.memberLocks.LoadOrStore(st.mv.Namespace+"/"+st.set.Name+"/"+member, &sync.Mutex{})
	mu := v.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// budget checks that the member can hold the restored files and still keep MinFreeGiB free,
// counting what other moves' running restores have reserved there. existing (lower-cased path ->
// bytes, nil = none) are the files of the move's own copy that a restore WITH REPLACE overwrites:
// a backup file restored to the same path (moves[i] of files[i]) needs only what it grows beyond
// the file already there (SQLOP-32).
func budget(sp *Space, files []FileInfo, moves []FileMove, existing map[string]int64, reservedByOthers int64, minFreeGiB int32) (int64, string) {
	var data, log int64
	for i, f := range files {
		size := f.Size
		if i < len(moves) {
			size = max(0, size-existing[strings.ToLower(moves[i].To)])
		}
		if f.Type == "L" {
			log += size
		} else {
			data += size
		}
	}
	reserve := int64(minFreeGiB) << 30
	need := data + log
	if sp.SameVolume {
		if free := sp.DataFree - reservedByOthers; free-need < reserve {
			return need, fmt.Sprintf("the member needs %s for data and log (+%d GiB kept free, %s reserved by other restores) but its volume has %s free",
				gib(need), minFreeGiB, gib(reservedByOthers), gib(sp.DataFree))
		}
		return need, ""
	}
	if sp.DataFree-reservedByOthers-data < reserve {
		return need, fmt.Sprintf("the member needs %s for data (+%d GiB kept free, %s reserved by other restores) but the data volume has %s free", gib(data), minFreeGiB, gib(reservedByOthers), gib(sp.DataFree))
	}
	if sp.LogFree-log < reserve {
		return need, fmt.Sprintf("the member needs %s for the log (+%d GiB kept free) but the log volume has %s free", gib(log), minFreeGiB, gib(sp.LogFree))
	}
	return need, ""
}

func gib(b int64) string { return fmt.Sprintf("%.1f GiB", float64(b)/(1<<30)) }
