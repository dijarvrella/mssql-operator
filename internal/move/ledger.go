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
	"crypto/sha256"
	"encoding/hex"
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

// The record is an operator-owned ConfigMap (sqlop-move-<name>, no secret in it), created with the
// move before any progress, carrying the move's UID and an owner reference to it. It keeps the
// facts the safety rules depend on: the pinned source identity and, per cutover attempt, the
// recorded preferred primary and members, that REMOVE, the tail and RECOVER were sent, and the
// members a person declared lost. Facts are only added within an attempt; an attempt that ended
// without touching the source is closed with a note and the next one starts clean.
//
// Every pass compares the move's status with it. A status that lost or changed a recorded fact,
// a missing record while the move has progress, or a record of another (deleted) move with the
// same name makes the move Blocked: nothing is sent and nothing is unlocked. The record guards
// against accidents and status edits, not against a namespace admin: whoever may delete or edit
// ConfigMaps in the move's namespace can still do harm.

const ledgerKey = "record"

type ledgerRecord struct {
	UID              types.UID                       `json:"uid"`
	Identity         *sqlv1alpha1.MoveSourceIdentity `json:"identity,omitempty"`
	Attempt          int32                           `json:"attempt"`
	Notes            []string                        `json:"notes,omitempty"`
	PreferredPrimary string                          `json:"preferredPrimary,omitempty"`
	Members          []string                        `json:"members,omitempty"`
	RemoveSent       bool                            `json:"removeSent,omitempty"`
	TailURL          string                          `json:"tailURL,omitempty"`
	RecoverSentTo    string                          `json:"recoverSentTo,omitempty"`
	LostMembers      []string                        `json:"lostMembers,omitempty"`
	// Entry is the non-secret part of the allowlist entry held at the cutover gate (audit only;
	// it is never used to connect).
	Entry string `json:"entry,omitempty"`
	// EntryHash fingerprints that entry (addresses, pins, production flag, Secret name): after an
	// operator restart a valid but different entry is recognised as a person's stop.
	EntryHash string `json:"entryHash,omitempty"`
}

// entryHash fingerprints the non-secret part of an allowlist entry.
func entryHash(note string) string {
	if note == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(note))
	return hex.EncodeToString(sum[:])
}

func (l *ledgerRecord) touched() bool {
	return l.RemoveSent || l.TailURL != "" || l.RecoverSentTo != ""
}

func ledgerName(mv *sqlv1alpha1.SQLDatabaseMove) string { return "sqlop-move-" + mv.Name }

// recordOf derives the record's facts from the status.
func recordOf(mv *sqlv1alpha1.SQLDatabaseMove) ledgerRecord {
	rec := ledgerRecord{UID: mv.UID, Identity: mv.Status.SourceIdentity, Attempt: mv.Status.CutoverAttempt}
	if c := mv.Status.Cutover; c != nil {
		rec.PreferredPrimary, rec.Members = c.PreferredPrimary, c.Members
		rec.RemoveSent, rec.TailURL, rec.RecoverSentTo = c.RemoveSentAt != nil, c.TailURL, c.RecoverSentTo
	}
	if rb := mv.Status.Rollback; rb != nil {
		rec.LostMembers = rb.LostMembers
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
		return cm, nil, fmt.Errorf("record %s is unreadable: %w", cm.Name, err)
	}
	return cm, rec, nil
}

func (r *Reconciler) newLedger(mv *sqlv1alpha1.SQLDatabaseMove, rec ledgerRecord) (*corev1.ConfigMap, error) {
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	no := false
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: ledgerName(mv), Namespace: mv.Namespace, Labels: map[string]string{LabelMove: mv.Name},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: sqlv1alpha1.GroupVersion.String(), Kind: "SQLDatabaseMove", Name: mv.Name, UID: mv.UID, BlockOwnerDeletion: &no}}},
		Data: map[string]string{ledgerKey: string(raw)},
	}, nil
}

// ensureLedger creates the record of a move without progress, replaces the record of a deleted
// move of the same name when this one has no progress, and otherwise checks the status against
// it. reason/msg are non-empty when the move must stop.
func (r *Reconciler) ensureLedger(ctx context.Context, mv *sqlv1alpha1.SQLDatabaseMove) (reason, msg string, err error) {
	cm, rec, err := r.readLedger(ctx, mv)
	if err != nil {
		return "", "", err
	}
	progressed := moveProgressed(mv)
	switch {
	case cm == nil && progressed:
		return "RecordMissing", fmt.Sprintf("the operator's record (ConfigMap %s) is missing although the move has made progress; it is never rebuilt from the status. "+
			"Nothing is sent; a person must look at the move and the source before deciding by hand", ledgerName(mv)), nil
	case cm == nil:
		ncm, err := r.newLedger(mv, ledgerRecord{UID: mv.UID, Attempt: mv.Status.CutoverAttempt})
		if err != nil {
			return "", "", err
		}
		return "", "", r.Create(ctx, ncm)
	case rec == nil || rec.UID != mv.UID:
		if progressed {
			return "RecordMismatch", fmt.Sprintf("the operator's record (ConfigMap %s) belongs to another (deleted) move of this name or is unreadable; nothing is sent", ledgerName(mv)), nil
		}
		ncm, err := r.newLedger(mv, ledgerRecord{UID: mv.UID, Attempt: mv.Status.CutoverAttempt})
		if err != nil {
			return "", "", err
		}
		cm.Data, cm.OwnerReferences, cm.Labels = ncm.Data, ncm.OwnerReferences, ncm.Labels
		return "", "", r.Update(ctx, cm)
	}
	if d := ledgerDiff(rec, recordOf(mv)); d != "" {
		return "StatusMismatch", fmt.Sprintf("the status no longer matches the operator's record (ConfigMap %s): %s. Nothing is sent and nothing is unlocked; a person must look at the move and decide by hand",
			ledgerName(mv), d), nil
	}
	return "", "", nil
}

// ledgerDiff lists the recorded facts the status lost or changed ("" = none).
func ledgerDiff(rec *ledgerRecord, now ledgerRecord) string {
	var d []string
	if rec.Identity != nil && (now.Identity == nil || !sameIdentity(rec.Identity, now.Identity)) {
		d = append(d, "status.sourceIdentity")
	}
	switch {
	case now.Attempt < rec.Attempt:
		d = append(d, "status.cutoverAttempt")
	case now.Attempt > rec.Attempt:
		// Only an attempt that touched nothing can be closed.
		if rec.touched() {
			d = append(d, "status.cutoverAttempt (the recorded attempt touched the source)")
		}
	default:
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
		for _, m := range now.LostMembers {
			if !slices.Contains(rec.LostMembers, m) {
				d = append(d, "status.rollback.lostMembers ("+m+" was never recorded)")
			}
		}
	}
	return strings.Join(d, ", ")
}

func sameIdentity(a, b *sqlv1alpha1.MoveSourceIdentity) bool {
	return strings.EqualFold(a.Server, b.Server) && strings.EqualFold(a.BrokerGUID, b.BrokerGUID) && strings.EqualFold(a.FamilyGUID, b.FamilyGUID) &&
		strings.EqualFold(a.GroupID, b.GroupID) && strings.EqualFold(a.GroupDatabaseID, b.GroupDatabaseID) && a.Address == b.Address && a.Endpoint == b.Endpoint
}

// writeLedger adds the status's facts to the record of the current attempt (never removes one);
// a new attempt after an untouched one closes it with a note.
func (r *Reconciler) writeLedger(ctx context.Context, mv *sqlv1alpha1.SQLDatabaseMove, entry string) error {
	cm, rec, err := r.readLedger(ctx, mv)
	if err != nil {
		return err
	}
	if cm == nil || rec == nil || rec.UID != mv.UID {
		return fmt.Errorf("the operator's record %s is missing or belongs to another move; nothing is sent", ledgerName(mv))
	}
	now := recordOf(mv)
	merged := *rec
	if merged.Identity == nil {
		merged.Identity = now.Identity
	}
	if now.Attempt > merged.Attempt {
		if merged.touched() {
			return fmt.Errorf("the recorded cutover attempt touched the source; it cannot be closed")
		}
		merged.Notes = append(merged.Notes, fmt.Sprintf("attempt %d ended untouched", merged.Attempt))
		merged.Attempt = now.Attempt
		merged.PreferredPrimary, merged.Members, merged.Entry, merged.EntryHash = "", nil, "", ""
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
	for _, m := range now.LostMembers {
		if !slices.Contains(merged.LostMembers, m) {
			merged.LostMembers = append(merged.LostMembers, m)
		}
	}
	if merged.Entry == "" && entry != "" && now.PreferredPrimary != "" {
		// Recorded at the cutover gate (the first write of the attempt's facts).
		merged.Entry, merged.EntryHash = entry, entryHash(entry)
	}
	raw, err := json.Marshal(merged)
	if err != nil {
		return err
	}
	if cm.Data[ledgerKey] == string(raw) {
		return nil
	}
	cm.Data = map[string]string{ledgerKey: string(raw)}
	return r.Update(ctx, cm)
}

// entryNote is the non-secret description of an allowlist entry kept in the record.
func entryNote(e SourceEndpoint) string {
	if e.Name == "" {
		return ""
	}
	return fmt.Sprintf("%s %v pins %v production %v secret %s/%s", e.Name, e.Addresses(), e.Pins(), e.Production != nil && *e.Production,
		e.CredentialsSecret.Namespace, e.CredentialsSecret.Name)
}
