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
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// The ledger is an operator-owned ConfigMap (sqlop-move-<name>, no secret in it) that keeps the
// facts the safety rules depend on: the pinned source identity, the recorded preferred primary and
// members, and that REMOVE, the tail and RECOVER were sent. Facts are only ever added. Every pass
// compares the move's status with it; a status that lost or changed a recorded fact (an edit of
// the status subresource) makes the move Blocked (StatusMismatch): it never unlocks a step and a
// lost identity is never pinned again.

const ledgerKey = "record"

type ledgerRecord struct {
	Identity         *sqlv1alpha1.MoveSourceIdentity `json:"identity,omitempty"`
	PreferredPrimary string                          `json:"preferredPrimary,omitempty"`
	Members          []string                        `json:"members,omitempty"`
	RemoveSent       bool                            `json:"removeSent,omitempty"`
	TailURL          string                          `json:"tailURL,omitempty"`
	RecoverSentTo    string                          `json:"recoverSentTo,omitempty"`
}

func ledgerName(mv *sqlv1alpha1.SQLDatabaseMove) string { return "sqlop-move-" + mv.Name }

func recordOf(mv *sqlv1alpha1.SQLDatabaseMove) ledgerRecord {
	rec := ledgerRecord{Identity: mv.Status.SourceIdentity}
	if c := mv.Status.Cutover; c != nil {
		rec.PreferredPrimary, rec.Members = c.PreferredPrimary, c.Members
		rec.RemoveSent, rec.TailURL, rec.RecoverSentTo = c.RemoveSentAt != nil, c.TailURL, c.RecoverSentTo
	}
	return rec
}

func (r *Reconciler) readLedger(ctx context.Context, mv *sqlv1alpha1.SQLDatabaseMove) (*corev1.ConfigMap, *ledgerRecord, error) {
	cm := &corev1.ConfigMap{}
	err := r.reader().Get(ctx, types.NamespacedName{Name: ledgerName(mv), Namespace: mv.Namespace}, cm)
	if apierrors.IsNotFound(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	rec := &ledgerRecord{}
	if err := json.Unmarshal([]byte(cm.Data[ledgerKey]), rec); err != nil {
		return cm, nil, fmt.Errorf("ledger %s is unreadable: %w", cm.Name, err)
	}
	return cm, rec, nil
}

// checkLedger returns a non-empty message when the status lost or changed a recorded fact.
func (r *Reconciler) checkLedger(ctx context.Context, mv *sqlv1alpha1.SQLDatabaseMove) (string, error) {
	_, rec, err := r.readLedger(ctx, mv)
	if err != nil || rec == nil {
		return "", err
	}
	now := recordOf(mv)
	var d []string
	if rec.Identity != nil && (now.Identity == nil || !sameIdentity(rec.Identity, now.Identity)) {
		d = append(d, "status.sourceIdentity")
	}
	if rec.PreferredPrimary != "" && now.PreferredPrimary != rec.PreferredPrimary {
		d = append(d, "status.cutover.preferredPrimary")
	}
	if len(rec.Members) > 0 && !slices.Equal(now.Members, rec.Members) {
		d = append(d, "status.cutover.members")
	}
	if rec.RemoveSent && !now.RemoveSent {
		d = append(d, "status.cutover.removeSentAt")
	}
	if rec.TailURL != "" && now.TailURL != rec.TailURL {
		d = append(d, "status.cutover.tailURL")
	}
	if rec.RecoverSentTo != "" && now.RecoverSentTo != rec.RecoverSentTo {
		d = append(d, "status.cutover.recoverSentTo")
	}
	if len(d) == 0 {
		return "", nil
	}
	return fmt.Sprintf("the status no longer matches the operator's record (ConfigMap %s): %s. Nothing is sent and nothing is unlocked; "+
		"restore the status from the record, or a person decides by hand", ledgerName(mv), strings.Join(d, ", ")), nil
}

func sameIdentity(a, b *sqlv1alpha1.MoveSourceIdentity) bool {
	return strings.EqualFold(a.Server, b.Server) && strings.EqualFold(a.BrokerGUID, b.BrokerGUID) && strings.EqualFold(a.FamilyGUID, b.FamilyGUID) &&
		strings.EqualFold(a.GroupID, b.GroupID) && a.Address == b.Address && a.Endpoint == b.Endpoint
}

// writeLedger adds the status's facts to the record (never removes one).
func (r *Reconciler) writeLedger(ctx context.Context, mv *sqlv1alpha1.SQLDatabaseMove) error {
	cm, rec, err := r.readLedger(ctx, mv)
	if err != nil {
		return err
	}
	now := recordOf(mv)
	merged := ledgerRecord{}
	if rec != nil {
		merged = *rec
	}
	if merged.Identity == nil {
		merged.Identity = now.Identity
	}
	if merged.PreferredPrimary == "" {
		merged.PreferredPrimary = now.PreferredPrimary
	}
	if len(merged.Members) == 0 {
		merged.Members = now.Members
	}
	merged.RemoveSent = merged.RemoveSent || now.RemoveSent
	if merged.TailURL == "" {
		merged.TailURL = now.TailURL
	}
	if merged.RecoverSentTo == "" {
		merged.RecoverSentTo = now.RecoverSentTo
	}
	raw, err := json.Marshal(merged)
	if err != nil {
		return err
	}
	if cm == nil {
		if merged.Identity == nil && merged.PreferredPrimary == "" {
			return nil
		}
		cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ledgerName(mv), Namespace: mv.Namespace, Labels: map[string]string{LabelMove: mv.Name}},
			Data: map[string]string{ledgerKey: string(raw)}}
		return r.Create(ctx, cm)
	}
	if cm.Data[ledgerKey] == string(raw) {
		return nil
	}
	cm.Data = map[string]string{ledgerKey: string(raw)}
	return r.Update(ctx, cm)
}
