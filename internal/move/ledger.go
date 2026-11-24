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
	"time"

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

// ReasonStatusMismatch: the status lost or changed a fact of the operator's record.
const ReasonStatusMismatch = "StatusMismatch"

type ledgerRecord struct {
	UID              types.UID                       `json:"uid"`
	Identity         *sqlv1alpha1.MoveSourceIdentity `json:"identity,omitempty"`
	Attempt          int32                           `json:"attempt"`
	Notes            []string                        `json:"notes,omitempty"`
	PreferredPrimary string                          `json:"preferredPrimary,omitempty"`
	Members          []string                        `json:"members,omitempty"`
	RemoveSent       bool                            `json:"removeSent,omitempty"`
	TailURL          string                          `json:"tailURL,omitempty"`
	// TailURLs are the devices of every tail-log backup attempt of this cutover attempt, in order,
	// each written before its statement was sent (TailURL is the first; SQLOP-21: a retry's new
	// device was never recorded and the next pass stopped the cutover with StatusMismatch).
	TailURLs []string `json:"tailURLs,omitempty"`
	// ChainExtras are log backups msdb does not know that this cutover found complete and
	// continuing the chain: a tail-log backup attempt that wrote its whole file and then failed
	// (dev 2026-11-24 15:53Z: msg 3013 after a deadlock, the file complete on S3, no backupset
	// row; the next tail started where it ended). They are part of the chain the members apply.
	ChainExtras []BackupSet `json:"chainExtras,omitempty"`
	// TailExamined are tail devices whose failed attempt was read and found to hold no backup.
	TailExamined  []string `json:"tailExamined,omitempty"`
	RecoverSentTo string   `json:"recoverSentTo,omitempty"`
	LostMembers   []string `json:"lostMembers,omitempty"`
	// Entry is the non-secret part of the allowlist entry held at the cutover gate (audit only;
	// it is never used to connect).
	Entry string `json:"entry,omitempty"`
	// EntryHash fingerprints that entry (addresses, pins, production flag, Secret name): after an
	// operator restart a valid but different entry is recognised as a person's stop.
	EntryHash string `json:"entryHash,omitempty"`
	// CopySeen are the members on which this move has seen a copy of the database (kept across
	// attempts: the copies stay).
	CopySeen []string `json:"copySeen,omitempty"`
	// Hardened and Removal: the hardened positions read in the new group immediately before this
	// move's own REMOVE on the new primary, and that REMOVE (written before it is sent).
	Hardened []sqlv1alpha1.MoveHardenedReading `json:"hardened,omitempty"`
	Removal  *sqlv1alpha1.MoveGroupRemoval     `json:"removal,omitempty"`
	// Lost are the lost-member statements for unreadable members that the way back honoured, with
	// the member's last readable observation.
	Lost []lostRec `json:"lost,omitempty"`
	// Restores are, per member, the restores of the current chain this move sent and saw succeed
	// (count and digest), the basis of the "never recovered" proof.
	Restores []restoreRec `json:"restores,omitempty"`
}

type restoreRec struct {
	Member string `json:"member"`
	Chain  string `json:"chain"`
	Count  int32  `json:"count"`
	Digest string `json:"digest"`
	// The copy's identity (database_id, create_date, database_guid) once read.
	DatabaseID   int32  `json:"databaseID,omitempty"`
	Created      string `json:"created,omitempty"`
	DatabaseGUID string `json:"databaseGUID,omitempty"`
}

func restoreRecOf(ms *sqlv1alpha1.MoveMemberStatus) restoreRec {
	chain := ""
	if ms.ChainStartedAt != nil {
		chain = ms.ChainStartedAt.UTC().Format(time.RFC3339)
	}
	out := restoreRec{Member: ms.Member, Chain: chain, Count: ms.RestoresConfirmed, Digest: ms.RestoreDigest}
	if id := ms.CopyIdentity; id != nil {
		out.DatabaseID, out.Created, out.DatabaseGUID = id.DatabaseID, id.Created, id.DatabaseGUID
	}
	return out
}

type lostRec struct {
	Member      string                          `json:"member"`
	Declaration sqlv1alpha1.MoveLostDeclaration `json:"declaration"`
}

// entryHash fingerprints the non-secret part of an allowlist entry.
func entryHash(note string) string {
	if note == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(note))
	return hex.EncodeToString(sum[:])
}

// tails returns every recorded tail device, first attempt first.
func (l *ledgerRecord) tails() []string {
	out := slices.Clone(l.TailURLs)
	if l.TailURL != "" && !slices.Contains(out, l.TailURL) {
		out = append([]string{l.TailURL}, out...)
	}
	return out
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
		rec.Hardened, rec.Removal = rb.HardenedReadings, rb.NewGroupRemoval
	}
	rec.CopySeen = mv.Status.MembersSeenWithCopy
	for i := range mv.Status.Members {
		if mv.Status.Members[i].ChainStartedAt != nil {
			rec.Restores = append(rec.Restores, restoreRecOf(&mv.Status.Members[i]))
		}
	}
	for _, w := range mv.Status.WayBackMembers {
		if d := w.Declaration; d != nil && d.HonouredAt != nil {
			rec.Lost = append(rec.Lost, lostRec{Member: w.Member, Declaration: *d})
		}
	}
	return rec
}

// recordFor returns the operator's record as last read or written in this pass.
func (r *Reconciler) recordFor(ctx context.Context, st *state) (*ledgerRecord, error) {
	if st.rec != nil {
		return st.rec, nil
	}
	_, rec, err := r.readLedger(ctx, st.mv)
	if err != nil {
		return nil, err
	}
	if rec == nil || rec.UID != st.mv.UID {
		return nil, fmt.Errorf("the operator's record %s is missing or belongs to another move", ledgerName(st.mv))
	}
	st.rec = rec
	return rec, nil
}

// lostKey identifies one honoured statement.
func lostKey(member string, d *sqlv1alpha1.MoveLostDeclaration) string {
	return member + "|" + d.Fingerprint + "|" + d.HonouredAt.UTC().Format(time.RFC3339)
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
		return ReasonStatusMismatch, fmt.Sprintf("the status no longer matches the operator's record (ConfigMap %s): %s. Nothing is sent and nothing is unlocked; a person must look at the move and decide by hand",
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
	d = append(d, wayBackDiff(rec, now)...)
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
		if t := rec.tails(); len(t) > 0 && !slices.Contains(t, now.TailURL) {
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

// wayBackDiff lists the way back's recorded facts the status lost or changed.
func wayBackDiff(rec *ledgerRecord, now ledgerRecord) []string {
	var d []string
	for _, m := range rec.CopySeen {
		if !slices.Contains(now.CopySeen, m) {
			d = append(d, "status.membersSeenWithCopy ("+m+")")
		}
	}
	if rec.Removal != nil && rec.Removal.DoneAt != nil && (now.Removal == nil || now.Removal.DoneAt == nil || !now.Removal.SentAt.Equal(&rec.Removal.SentAt)) {
		d = append(d, "status.rollback.newGroupRemoval")
	}
	if rec.Removal != nil && now.Removal != nil && now.Removal.SentAt.Equal(&rec.Removal.SentAt) && !slices.EqualFunc(rec.Hardened, now.Hardened, sameReading) {
		d = append(d, "status.rollback.hardenedReadings")
	}
	for _, r := range rec.Restores {
		for _, n := range now.Restores {
			if n.Member == r.Member && n.Chain == r.Chain && (n.Count < r.Count || (n.Count == r.Count && n.Digest != r.Digest) ||
				(r.Created != "" && (n.Created != r.Created || n.DatabaseID != r.DatabaseID || n.DatabaseGUID != r.DatabaseGUID))) {
				d = append(d, "status.members["+r.Member+"].restoreDigest")
			}
		}
	}
	for _, l := range rec.Lost {
		if l.Declaration.LapsedAt == nil {
			continue
		}
		for _, n := range now.Lost {
			if n.Member == l.Member && n.Declaration.Fingerprint == l.Declaration.Fingerprint && n.Declaration.LapsedAt == nil {
				d = append(d, "status.wayBackMembers ("+l.Member+"'s lapsed statement)")
			}
		}
	}
	return d
}

func sameReading(a, b sqlv1alpha1.MoveHardenedReading) bool {
	return a.Member == b.Member && a.Group == b.Group && a.Role == b.Role && a.LSN == b.LSN && a.At.Equal(&b.At)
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
	if now.TailURL != "" && !slices.Contains(merged.tails(), now.TailURL) {
		merged.TailURLs = append(merged.tails(), now.TailURL)
	}
	if merged.RecoverSentTo == "" {
		merged.RecoverSentTo = now.RecoverSentTo
	}
	for _, m := range now.LostMembers {
		if !slices.Contains(merged.LostMembers, m) {
			merged.LostMembers = append(merged.LostMembers, m)
		}
	}
	mergeWayBack(&merged, now)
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

// updateLedger changes the record of the move with fn and writes it (the record leads: callers
// write it before the status and before any statement that depends on it).
func (r *Reconciler) updateLedger(ctx context.Context, mv *sqlv1alpha1.SQLDatabaseMove, fn func(*ledgerRecord)) error {
	cm, rec, err := r.readLedger(ctx, mv)
	if err != nil {
		return err
	}
	if cm == nil || rec == nil || rec.UID != mv.UID {
		return fmt.Errorf("the operator's record %s is missing or belongs to another move; nothing is sent", ledgerName(mv))
	}
	fn(rec)
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	cm.Data = map[string]string{ledgerKey: string(raw)}
	return r.Update(ctx, cm)
}

// mergeWayBack adds the way back's facts (copies seen, readings and removal, honoured statements,
// restores sent) to the record; none is ever removed.
func mergeWayBack(merged *ledgerRecord, now ledgerRecord) {
	for _, m := range now.CopySeen {
		if !slices.Contains(merged.CopySeen, m) {
			merged.CopySeen = append(merged.CopySeen, m)
		}
	}
	if now.Removal != nil {
		// A retried REMOVE re-reads the positions: the record keeps the readings of the latest
		// REMOVE sent (and never loses one that is done).
		if merged.Removal == nil || (merged.Removal.DoneAt == nil && now.Removal.SentAt.After(merged.Removal.SentAt.Time)) {
			merged.Removal, merged.Hardened = now.Removal.DeepCopy(), now.Hardened
		} else if now.Removal.SentAt.Equal(&merged.Removal.SentAt) && merged.Removal.DoneAt == nil && now.Removal.DoneAt != nil {
			merged.Removal = now.Removal.DeepCopy()
		}
	}
	for _, n := range now.Lost {
		found := false
		for i := range merged.Lost {
			if lostKey(merged.Lost[i].Member, &merged.Lost[i].Declaration) == lostKey(n.Member, &n.Declaration) {
				found = true
				if merged.Lost[i].Declaration.LapsedAt == nil && n.Declaration.LapsedAt != nil {
					merged.Lost[i].Declaration.LapsedAt = n.Declaration.LapsedAt
				}
			}
		}
		if !found {
			merged.Lost = append(merged.Lost, n)
		}
	}
	for _, n := range now.Restores {
		i := slices.IndexFunc(merged.Restores, func(x restoreRec) bool { return x.Member == n.Member })
		switch {
		case i < 0:
			merged.Restores = append(merged.Restores, n)
		case n.Chain > merged.Restores[i].Chain || (n.Chain == merged.Restores[i].Chain && n.Count >= merged.Restores[i].Count):
			merged.Restores[i] = n
		}
	}
}

// entryNote is the non-secret description of an allowlist entry kept in the record.
func entryNote(e SourceEndpoint) string {
	if e.Name == "" {
		return ""
	}
	return fmt.Sprintf("%s %v pins %v production %v secret %s/%s", e.Name, e.Addresses(), e.Pins(), e.Production != nil && *e.Production,
		e.CredentialsSecret.Namespace, e.CredentialsSecret.Name)
}
