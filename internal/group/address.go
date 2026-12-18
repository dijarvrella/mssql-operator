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

// The client address and the EndpointSlice that holds it (SQLOP-50, issue #90). The slice is what
// clients use, so it is read on every pass that publishes or keeps an address: status.endpointTarget
// is the operator's note of it and is reconciled from the slice, never trusted alone. An address is
// withdrawn only on positive evidence (desiredEndpoint); a published address that the slice lost
// (deleted, emptied by a person, a pass whose status write failed) is written back while the
// recorded primary still has that IP; an address a person put on the slice for the recorded
// primary's current pod IP is adopted, not reverted.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

const (
	// AnnotationWithdrawn is written by the operator on the group's own EndpointSlice when it
	// withdraws a published address on evidence (two primaries, another primary, the recorded
	// primary answering not PRIMARY, a changed pod IP): "<member>=<ip>". With it, an empty slice is
	// the operator's own decision, and a status that still records that address (a pass whose status
	// write failed) is corrected from the slice instead of the address being written back. It is
	// removed with the next address the operator writes.
	AnnotationWithdrawn = sqlv1alpha1.KeyPrefix + "withdrawn"

	// reasonAddressAdopted: the slice held the recorded primary's current pod IP while no address
	// was recorded (a person's repair, or a pass whose status write failed): it is kept.
	reasonAddressAdopted = "AddressAdopted"
	// reasonAddressMismatch: the slice holds an address other than the recorded one.
	reasonAddressMismatch = "AddressMismatch"
	// reasonDatabaseNotWritable: the recorded primary answers PRIMARY, its database is not ONLINE
	// and READ_WRITE.
	reasonDatabaseNotWritable = "PrimaryDatabaseNotWritable"
	// reasonNoPodIP: the recorded primary has no pod IP.
	reasonNoPodIP = "NoPodIP"

	// foreignSliceEvery bounds the uncached list of the Service's EndpointSlices to one per group
	// and interval.
	foreignSliceEvery = time.Minute
)

// sliceState is the group's own EndpointSlice as one pass read it.
type sliceState struct {
	read    bool
	exists  bool
	foreign bool
	addrs   []string
	notes   map[string]string
}

// holdsOnly: the slice exists, is ours, and holds exactly the one address ip.
func (s sliceState) holdsOnly(ip string) bool {
	return s.exists && !s.foreign && ip != "" && slices.Equal(s.addrs, []string{ip})
}

// withdrawnFrom: the slice is empty and carries an operator note that it withdrew ip from member m.
func (s sliceState) withdrawnFrom(m, ip string) bool {
	if !s.exists || s.foreign || len(s.addrs) > 0 {
		return false
	}
	for _, k := range []string{AnnotationWithdrawn, AnnotationWithdrawnForMove} {
		if nm, nip, _ := strings.Cut(s.notes[k], "="); nm == m && nip == ip {
			return true
		}
	}
	return false
}

func sliceAddresses(es *discoveryv1.EndpointSlice) []string {
	out := make([]string, 0, len(es.Endpoints))
	for _, e := range es.Endpoints {
		out = append(out, e.Addresses...)
	}
	return out
}

// addAdoption records an object that is not this group's (once per pass and message).
func (st *state) addAdoption(msg string) {
	if !slices.Contains(st.adoption, msg) {
		st.adoption = append(st.adoption, msg)
	}
}

func sliceForeignMsg(name string) string {
	return "EndpointSlice " + name + " exists and is not this group's"
}

// readSlice reads the group's own EndpointSlice into st.slice. A slice with the name but not the
// operator's labels is foreign: AdoptionRequired, and nothing is written to it. A slice stripped
// of the group label is not in the operator's label-filtered cache: it is looked for with the
// uncached reader when the cache has none (SQLOP-50 SC-85: Create then failed AlreadyExists on
// every pass and AdoptionRequired was never reported).
func (r *Reconciler) readSlice(ctx context.Context, st *state) error {
	st.slice = sliceState{read: true}
	if !st.serviceOurs {
		return nil
	}
	es := &discoveryv1.EndpointSlice{}
	key := types.NamespacedName{Name: EndpointSliceName(st.g), Namespace: st.g.Namespace}
	err := r.Get(ctx, key, es)
	if apierrors.IsNotFound(err) && r.APIReader != nil {
		err = r.APIReader.Get(ctx, key, es)
	}
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	st.slice.exists = true
	if es.Labels[LabelGroup] != st.g.Name || es.Labels[discoveryv1.LabelManagedBy] != EndpointSliceManager {
		st.slice.foreign = true
		st.addAdoption(sliceForeignMsg(es.Name))
		return nil
	}
	st.slice.addrs = sliceAddresses(es)
	st.slice.notes = map[string]string{}
	for _, k := range []string{AnnotationWithdrawn, AnnotationWithdrawnForMove} {
		if v, ok := es.Annotations[k]; ok {
			st.slice.notes[k] = v
		}
	}
	return nil
}

// endpointMatches: es holds exactly the desired endpoints: one endpoint with exactly the one
// address, Ready and Serving true and the expected pod reference, or none (SQLOP-50 SC-87: a
// second address in the same endpoint, or a Ready=false hand edit, passed the old comparison of
// the endpoint count and the first address).
func endpointMatches(es *discoveryv1.EndpointSlice, desired []discoveryv1.Endpoint) bool {
	if len(es.Endpoints) != len(desired) {
		return false
	}
	for i, d := range desired {
		e := es.Endpoints[i]
		if !slices.Equal(e.Addresses, d.Addresses) {
			return false
		}
		if e.Conditions.Ready == nil || !*e.Conditions.Ready || e.Conditions.Serving == nil || !*e.Conditions.Serving {
			return false
		}
		if e.TargetRef == nil || d.TargetRef == nil || e.TargetRef.Name != d.TargetRef.Name || e.TargetRef.Namespace != d.TargetRef.Namespace {
			return false
		}
	}
	return true
}

// keepEndpoint keeps the published address pub of a recorded primary that does not answer and
// still has that pod IP. The slice is checked, not only status (SQLOP-50 SC-03/SC-79/SC-84):
//   - it holds pub: recorded (and normalized if a person's edit changed its conditions or pod);
//   - it is empty with the operator's own withdrawal note for that address: the slice is the
//     decision (a pass that withdrew it could not write its status); status follows the slice;
//   - it is missing, empty without a note, or holds several addresses: pub is written back (the
//     same address, no new decision; a person or a script removed it);
//   - it holds one other address: a person pointed it elsewhere; nothing is written and Ready says
//     so (AddressMismatch).
//
// again reports that the decision must be taken again (status was corrected from the slice).
func (r *Reconciler) keepEndpoint(ctx context.Context, st *state, pub string) (again bool, err error) {
	g := st.g
	s := st.slice
	switch {
	case !st.serviceOurs || s.foreign:
		return false, nil
	case s.holdsOnly(pub):
		return false, r.setEndpoint(ctx, st, pub) // writes only when conditions or pod differ
	case s.withdrawnFrom(g.Status.Primary, pub):
		g.Status.EndpointTarget = ""
		return true, nil
	case s.exists && len(s.addrs) == 1:
		st.addressReason = reasonAddressMismatch
		st.addressWhy = fmt.Sprintf("the client EndpointSlice holds %s, not the recorded address %s of %s; the operator does not overwrite it while %s does not answer. Make them agree (status.endpointTarget and the slice) or wait until %s answers",
			s.addrs[0], pub, g.Status.Primary, g.Status.Primary, g.Status.Primary)
		return false, nil
	}
	return false, r.setEndpoint(ctx, st, pub)
}

// withdrawEndpoint empties the slice on evidence and notes what it withdrew: the recorded address,
// when the slice still held it (AnnotationWithdrawn). An already empty slice keeps its notes (the
// move's note stays until an address is written again).
func (r *Reconciler) withdrawEndpoint(ctx context.Context, st *state) error {
	g := st.g
	s := st.slice
	notes := map[string]string{}
	if len(s.addrs) == 0 {
		maps.Copy(notes, s.notes)
	} else if g.Status.Primary != "" && g.Status.EndpointTarget != "" {
		notes[AnnotationWithdrawn] = g.Status.Primary + "=" + g.Status.EndpointTarget
	}
	return r.writeEndpoint(ctx, st, "", notes)
}

// heldAddress runs in a held pass (SQLOP-21), which otherwise decides nothing: it only keeps or
// restores the address of a recorded primary that did not answer and still has its IP, never
// withdraws one, and never decides for a recorded primary that answered (SQLOP-50 SC-05: a
// held pass after an abort, or after a person's repair, froze the slice empty for the grace).
func (r *Reconciler) heldAddress(ctx context.Context, st *state) error {
	g := st.g
	rec := g.Status.Primary
	if !st.serviceOurs || rec == "" || g.Status.Transition != nil {
		return nil
	}
	if _, answered := st.snaps[rec]; answered || len(st.primaries()) > 0 {
		return nil
	}
	if err := r.readWithdrawn(ctx, st); err != nil {
		return err
	}
	if err := r.readSlice(ctx, st); err != nil {
		return err
	}
	for range 2 {
		ip, keep, _, _ := st.desiredEndpoint()
		if ip == "" || ip != st.podIP[rec] {
			return nil
		}
		if !keep {
			return r.setEndpoint(ctx, st, ip)
		}
		again, err := r.keepEndpoint(ctx, st, ip)
		if err != nil || !again {
			return err
		}
		if err := r.readWithdrawn(ctx, st); err != nil {
			return err
		}
	}
	return nil
}

// noPodIPDetail says why the recorded primary has no pod IP: the pod's phase and why it is not
// scheduled (SQLOP-50 SC-60: ECP-2 2026-12-07 sat Pending on a hostname pin and the condition said
// only "no pod"). Read only when the address is withdrawn for it; "" when nothing more is known.
func (r *Reconciler) noPodIPDetail(ctx context.Context, st *state, m string) string {
	if st.set == nil {
		return ""
	}
	name := instanceset.PodName(st.set, m)
	pod := &corev1.Pod{}
	if err := r.reader().Get(ctx, types.NamespacedName{Name: name, Namespace: st.set.Namespace}, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return "pod " + name + " does not exist"
		}
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "pod %s is %s", name, nz(string(pod.Status.Phase), "without a phase"))
	if pod.Spec.NodeName != "" {
		b.WriteString(" on node " + pod.Spec.NodeName)
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status != corev1.ConditionTrue {
			fmt.Fprintf(&b, ", not scheduled (%s: %s)", c.Reason, c.Message)
		}
	}
	if len(pod.Spec.NodeSelector) > 0 {
		keys := make([]string, 0, len(pod.Spec.NodeSelector))
		for k := range pod.Spec.NodeSelector {
			keys = append(keys, k+"="+pod.Spec.NodeSelector[k])
		}
		sort.Strings(keys)
		b.WriteString("; node selector " + strings.Join(keys, ", "))
	}
	if pod.Status.Phase == corev1.PodPending {
		b.WriteString(". Check that a node matching the selector is schedulable (cordoned, gone, or a hostname pin); nothing is promoted")
	}
	return b.String()
}

// foreignSlices reports EndpointSlices of the group's Service other than its own (another
// controller's, a person's copy): clients are balanced over every slice of a Service, so a second
// one can send them to a server that is not the primary (SQLOP-50 SC-87). Nothing is written to or
// deleted from them; the result is reported as AdoptionRequired. The list is uncached (the cache
// holds only slices labelled with a group) and runs at most once per foreignSliceEvery per group.
func (r *Reconciler) foreignSlices(ctx context.Context, st *state) {
	if !st.serviceOurs || r.APIReader == nil {
		return
	}
	g := st.g
	key := g.Namespace + "/" + g.Name
	now := r.now()
	r.notWrittenMu.Lock()
	if r.foreignAt == nil {
		r.foreignAt = map[string]time.Time{}
		r.foreignMsgs = map[string][]string{}
	}
	last, seen := r.foreignAt[key]
	msgs := r.foreignMsgs[key]
	r.notWrittenMu.Unlock()
	if !seen || now.Sub(last) >= foreignSliceEvery || now.Before(last) {
		list := &discoveryv1.EndpointSliceList{}
		if err := r.APIReader.List(ctx, list, client.InNamespace(g.Namespace),
			client.MatchingLabels{discoveryv1.LabelServiceName: ServiceName(g)}); err != nil {
			return // transient: reported on a later pass
		}
		msgs = nil
		for i := range list.Items {
			es := &list.Items[i]
			if es.Name == EndpointSliceName(g) {
				continue
			}
			msgs = append(msgs, fmt.Sprintf("EndpointSlice %s also serves Service %s (addresses %v); clients may be sent to it. The operator does not write or delete it: remove it",
				es.Name, ServiceName(g), sliceAddresses(es)))
		}
		sort.Strings(msgs)
		r.notWrittenMu.Lock()
		r.foreignAt[key] = now
		r.foreignMsgs[key] = msgs
		r.notWrittenMu.Unlock()
	}
	for _, m := range msgs {
		st.addAdoption(m)
	}
}

// addressNotOurs says why the operator cannot move the client address now: the Service or the
// slice is not this group's (SQLOP-50 SC-85: a move then kept clients on the old primary through
// OFFLINE and FORCE, or stopped at its first step). "" when both are ours.
func (st *state) addressNotOurs() string {
	if !st.serviceOurs || st.slice.foreign {
		return "the client address cannot be moved: " + strings.Join(st.adoption, "; ") + " (AdoptionRequired)"
	}
	return ""
}
