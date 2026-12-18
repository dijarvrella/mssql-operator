# 3. Correctness: at most one writable primary per database

## 3.1 The rule

> A database may have committed writes on at most one replica per generation, and a replica is promoted
> only if it provably holds every write that was ever acknowledged to a client.

It rests on four mechanisms, each of which is checkable:

1. **Commit needs a partner (SQL Server enforces it).** Steady state `REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1`.
   In synchronous-commit mode the primary waits for every SYNCHRONIZED synchronous secondary to harden the
   log; REQUIRED sets the minimum below which commits are refused: "If the minimum number of replicas
   isn't available, then commits on the primary fail." [verified: ALTER AVAILABILITY GROUP reference]
2. **Promotable set (operator records it).** `status.replicas[].promotable` is true only for a replica that
   has been SYNCHRONIZED under REQUIRED >= 1 continuously since the last generation change. Anything
   that could make it miss a commit (disconnect, seeding, REQUIRED lowered to 0, suspend) sets it false
   in the same status write that precedes the action.
3. **Generation lease (API server enforces it).** Before any change of who is primary (OFFLINE,
   FORCE_FAILOVER, CREATE) or of the membership (JOIN, REMOVE / ADD REPLICA, DROP AVAILABILITY GROUP
   on a member, attach) the operator writes `status.generation = g+1` with an update conditioned on
   the object's `resourceVersion` (with `status.transition` for the one-step and planned changes). If
   the write fails (conflict, API unreachable, not leader) no SQL statement is sent. One writer per
   group per generation, even if two operator processes ever run. SET (ROLE = SECONDARY) on a
   RESOLVING or SECONDARY replica makes no replica primary: inside a planned move it runs under that
   move's generation and transition; outside one it is preceded only by its rung saved with the same
   optimistic lock (`status.resync`), not by a new generation (3.5.2).
4. **A restarted replica never promotes itself.** `CLUSTER_TYPE = EXTERNAL`: after a restart a replica is
   RESOLVING until the cluster manager sets its role [verified: v0.46 relies on it,
   `sqlserveravailabilitygroup_controller.go:236-250`; incident 2026-10-01: "restarting the old primary is
   what demoted it"]. With `CLUSTER_TYPE = NONE` a recovered old primary "will assume the primary role"
   [verified: planned manual failover doc], which is why NONE is not used.

The operator is the only component that issues role-changing statements. It runs with leader election
(controller-runtime Lease, 15 s lease / 10 s renew / 2 s retry), and the generation write is the
per-database guard on top, so a deposed leader that still has a request in flight cannot act on stale
state: its conditional status write fails first.

## 3.2 REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT

### Main case: three synchronous replicas (Enterprise, default)

One primary and two synchronous secondaries, one replica per member. A commit is acknowledged when every
secondary that is currently SYNCHRONIZED has hardened it; a secondary that stops responding is marked
NOT SYNCHRONIZING after the session timeout (10 s) and is no longer waited for [verified: ALTER AVAILABILITY
GROUP reference]. REQUIRED decides how few synchronized secondaries are still enough.

| Value | All 3 up | One secondary out (e.g. a node lost) | Both secondaries out | Primary lost: can automatic failover lose committed data? |
|---|---|---|---|---|
| 0 | writes OK | writes OK | **writes continue on the primary alone** (one copy) | **Yes**, if the primary was committing alone and then dies, or is cut off while still serving some clients |
| **1 (recommended)** | writes OK | **writes OK** (the other secondary carries every commit) | writes fail until a secondary returns or the operator lowers the value (it does, after marking both lost copies not promotable: ~15-30 s pause [estimate], then one copy) | **No**, provided the promoted secondary has the highest hardened LSN of all promotable secondaries (rule below) |
| 2 | writes OK | **writes fail** on every group whose secondary was on the lost node, about 2/3 of all groups after one node loss, until the value is lowered | writes fail | No; any synchronized secondary is complete |

Microsoft's table for three synchronous replicas on EXTERNAL groups gives the same picture: value 1 is the
default, "primary outage: automatic failover, new primary is R/W"; value 2 makes the primary unavailable
while any secondary is out [verified: HA and data protection doc].

**Recommendation: 1.** Cost in write availability:
- With three members up: none beyond synchronous commit itself. Commit latency is that of the slower of the
  two synchronized secondaries [estimate; T18 measures it against today's two-replica latency].
- One member lost or restarting (node death, drain, image upgrade): no write impact on any group; every
  group still has a promotable synchronous secondary. This is the property the owner asked for.
- Two members lost at the same time: groups whose primary is on the last member pause writes about
  15-30 s, then run on one copy (Exposed) until a member returns; groups whose primary was on a lost member
  wait for a human (no complete copy is reachable to promote), see P3.
- Value 2 would turn every single-node event into a write pause for about two thirds of the tenants, and
  value 0 gives up the no-loss guarantee; neither is used.

Promotion rule with value 1: a secondary that dropped out a few seconds before the primary died may still
believe it is SYNCHRONIZED while the primary went on committing with the other secondary. So the operator
reads `last_hardened_lsn` on **every** promotable secondary and promotes the highest. If a promotable
secondary does not answer, no automatic promotion (Pacemaker's rule: `total - required` replicas must answer
the pre-promote check [verified: HA doc]). A secondary already marked `promotable: false` (observed out
earlier, generation bumped) does not need to answer, because every commit since then was hardened by the
remaining one.

Lowering to 0 (both secondaries lost): the operator (a) marks both lost secondaries `promotable: false`
(generation +1), and only after that write succeeds (b) sets the value to 0 on the primary. The group is
then **Exposed** (one copy). When a secondary is SYNCHRONIZED again: value back to 1, then mark it promotable
(in that order).

### Secondary mode: two replicas (Standard basic groups; Enterprise with `replicas: 2`)

| Value | Primary keeps writing when the standby is lost? | Automatic failover can lose committed data? | Split brain with committed writes on both sides possible? |
|---|---|---|---|
| 0 (today's live value on OMS_AG) | Yes, alone, after the session timeout (10 s) | **Yes.** The primary commits alone once it marks the standby NOT SYNCHRONIZED; the standby does not know and still looks failover-ready. | **Yes**, if the primary is cut off from the standby and the operator but alive for some clients. |
| 1 | No. Commits fail until the standby returns or the operator lowers the value. | **No.** Every acknowledged commit is on the standby. | **No.** Once the standby is promoted it no longer hardens log for the old primary, so the old primary cannot commit. |

Microsoft: two synchronous replicas with value 1 give "no data loss", and a secondary outage makes the primary
reject writes [verified: HA doc]. The operator uses 1 and handles a lost standby exactly as the
"both secondaries out" case above (mark not promotable, then 0, Exposed). With two replicas the write fence is
complete without the instance fence (P4c below); with three it is not, because the old primary can keep
committing with the other secondary.

## 3.3 Promotion preconditions (all must hold)

```
P1 leader:      this process holds the operator leader Lease
P2 generation:  conditional status write of generation g+1 with transition{to: T} succeeded
P3 candidate:   T.promotable == true in generation g
                AND T.sequence_number == status.sequenceNumber (equal; higher => Blocked, human)
                AND T has the max last_hardened_lsn of all promotable secondaries, all of which answered
P4 old primary: one of
   (a) demoted: old primary reachable and its group role is RESOLVING or SECONDARY (after OFFLINE), or
   (b) stopped: pod deleted and its container reported terminated by the kubelet; or Node object deleted;
       or the fence Lease of that member expired >= leaseDuration + safetyMargin ago and is not renewed, or
   (c) two-replica groups only (Standard mode): the old primary had REQUIRED >= 1 in generation g and T is its only
       data partner. (Write fence by construction, 3.2. Stale reads on old sessions remain possible until (a) or (b).)
P5 not blocked: status condition Blocked is False
```

If P3 fails the group goes to `Blocked` and the operator does nothing more for it. A human can force
with data loss by annotating `sqlop.digitaldisruptors.tech/force-promote: "<member>/<generation>"`; the operator
then records the loss window (LSN difference) in an Event.

## 3.4 Fencing

Two layers, independent of each other:

1. **Instance fence (required for every unplanned promotion in the default three-replica mode).** A `fence-agent` sidecar in each SQL pod:
   - Renews Lease `sqlop-fence-<pod>` in `sqlop` every 3 s (duration 15 s).
   - Serves `GET /peer` on port 8090 to other members: "can you renew your lease?".
   - If it cannot renew for 10 s, it asks its peers. If any peer answers "I can renew" (API is up, I am
     the isolated one), or no peer answers at all (I am fully isolated), it sends SIGKILL to `sqlservr`
     and keeps the container from restarting it until its own lease renews again. If a peer answers
     "I cannot renew either" (API server down for everyone), it does nothing: no promotion can happen
     while the API server is down, because P2 cannot be satisfied.
   - It arms only after its first successful renewal after pod start, so a broken network rule at start
     cannot kill SQL in a loop.
   - The operator treats a member as stopped (P4b) only when its Lease `renewTime` is older than
     `leaseDuration + safetyMargin` = 20 s by the API server's clock (no cross-node clock comparison:
     the operator measures elapsed time since it last saw `renewTime` change, with its own monotonic clock).
2. **SQL-level write fence (two-replica groups, Standard mode).** REQUIRED = 1 plus promotion of the only
   partner (3.2). Needs no extra component; the instance fence then only bounds stale reads.
3. **Also for three replicas:** after the promotion the remaining secondary is resumed against the new
   primary, so the old primary has no synchronized partner left and REQUIRED = 1 refuses its commits even if
   the fence acted late. This is a second line, not a replacement for P4.

v0.46 has no fencing; its single operator pod is the only arbiter and nothing stops a deposed primary
(`reference_sql_operator_facts.md`). Microsoft's Pacemaker setup uses STONITH and the sequence-number
pre-promote check for the same purpose [verified: HA doc].

## 3.5 Planned failover sequence (one group, both editions)

Statement prefix for every cluster-manager statement: `EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes';`
in the same batch [verified: v0.46 `internal/sqlutil/agscripts.go:84`; upstream `docs/LESSONS.md` L14].

```mermaid
sequenceDiagram
  participant Op as operator
  participant API as API server
  participant Old as old primary (b)
  participant New as target (c)
  participant Third as third replica (a)
  Op->>API: status gen g+1, transition Planned b->c (conditional on resourceVersion)
  Op->>New: check SYNCHRONIZED, REQUIRED=1, sequence_number equal
  Op->>API: EndpointSlice endpoints = []
  Op->>Old: ALTER AVAILABILITY GROUP [ag] OFFLINE
  Op->>Old: verify role RESOLVING (group no longer PRIMARY)
  Op->>New: ALTER AVAILABILITY GROUP [ag] FORCE_FAILOVER_ALLOW_DATA_LOSS
  Op->>API: status primary=c, step Resynchronize
  Op->>Old: SET (ROLE = SECONDARY), then RESUME at once (works on the old primary)
  Op->>Old: after 5 s: RESUME again (persisted wait, requeue)
  Op->>New: read the primary's view until b is SYNCHRONIZED
  Op->>API: EndpointSlice endpoints = [c] (c accepts writes: one secondary SYNCHRONIZED, REQUIRED 1)
  Op->>Third: SET (ROLE = SECONDARY); wait 5 s (persisted); RESUME; verify on c; rounds 5/10/20 s; then guarded re-seed
  Op->>New: exit condition: every replica CONNECTED, SYNCHRONIZED, not suspended on c
  Op->>API: transition=null (Done)
```

Notes:
- Target choice with three replicas: the preferred or requested member, provided it is SYNCHRONIZED; the
  third replica must also be SYNCHRONIZED or already marked not promotable, so no complete copy is left behind.
- This is Microsoft's documented manual failover without data loss for groups without a cluster manager
  (REQUIRED 1, OFFLINE on the primary, FORCE_FAILOVER on the target, SET ROLE = SECONDARY on the old
  primary, RESUME) [verified: planned manual failover doc]. For EXTERNAL groups the same statements with the
  session-context prefix are what a cluster manager would do; that equivalence is [unverified] and is test T01.
- `FORCE_FAILOVER_ALLOW_DATA_LOSS` loses nothing here: with REQUIRED 1 and the old primary OFFLINE,
  every committed transaction is already hardened on the target. The operator still logs the
  `last_hardened_lsn` of both sides before and after.
- OFFLINE on a group with one database is expected to return in seconds. v0.46 notes an OFFLINE that hung
  for minutes on a 30-database group in a broken state (`project_oms_ag_fts_and_failover_lessons_oct2026.md`);
  T01/T02 measure it and the operator times out after 60 s, leaving the group Blocked with the endpoint
  empty only if the old primary is still PRIMARY (then it restores the endpoint to the old primary: no
  role change happened).
- The non-forced `ALTER AVAILABILITY GROUP ... FAILOVER` is never sent. On EXTERNAL groups it promoted the
  target without demoting the old primary (incident 2026-10-01). v0.46 sends it from the preStop hook
  (`internal/controller/ag_helpers.go:94-96`) and from automatic failover (`sqlserveravailabilitygroup_controller.go:2639-2640`).
  **Tested and rejected as a planned-move sequence (SQLOP-6, 2026-11-18; confirmed over a 16-case
  matrix in run 44235077160: two PRIMARY replicas in five cases, once with the stale primary
  acknowledging a write after the promotion).** On a fully SYNCHRONIZED,
  healthy three-replica EXTERNAL group (REQUIRED 1, every row CONNECTED / SYNCHRONIZED / HEALTHY, every
  member on the same sequence number) it once demoted the old primary cleanly (run 44231864816, case
  TR4: all SYNCHRONIZED at once, first write after 90 ms) and once reproduced the 2026-10-01 incident
  (run 44233465469, case RS-F1: returned ok in 140 ms and left two PRIMARY replicas, the old one still
  READ_WRITE on the old sequence number, the target one epoch ahead, no write acknowledged on the
  target within 30 s). The only difference was the group's history; nothing in the DMVs before the
  statement told the two apart, so there is no precondition the operator could check. The operator
  keeps the detection of two PRIMARY rows (each member's own row, plus the epoch in the high 32 bits
  of `sequence_number`) and the recovery of 3.7, since a person can still run FAILOVER by hand.

### 3.5.1 As built (SQLOP-5): the promotion rule after OFFLINE, and its limits

The decision to promote the target after OFFLINE rests on two things only:

1. **The fresh check immediately before every OFFLINE** (also when a restarted operator resends it):
   the old primary is observed PRIMARY; the target is a placement member with its endpoint
   configured, seen by the primary as connected, SYNCHRONIZED and not suspended; REQUIRED >= 1 is in
   effect on the primary; both report the same sequence number. The other SYNCHRONIZED secondaries
   at that moment are recorded as candidates.
2. **A secondary-to-secondary comparison after OFFLINE**: the target's own `last_hardened_lsn`
   (`sys.dm_hadr_database_replica_states`, `is_local = 1`) must be readable and not lower than that of
   any candidate. A candidate that cannot be read or is ahead keeps the move waiting; after 60 s from
   the step start it blocks (`TargetBehind`) with nothing promoted.

The old primary's own values are **evidence only**: its `end_of_log_lsn` and `last_hardened_lsn` are
recorded in `status.transition.evidence` and an Event, NULL recorded as NULL, and never decide. Reason:
on a synchronous-commit primary `last_hardened_lsn` is documented as the minimum across the
secondaries rather than the primary's own end of log, and its value on a replica that has just gone
RESOLVING is undocumented. The old primary must, however, be **observed** out of PRIMARY (RESOLVING or
SECONDARY) before anything is promoted; if it cannot be read after OFFLINE, nothing is promoted
(`OldPrimaryUnobserved`), because OFFLINE may not have taken effect.

Limits, stated plainly: (a) the protection against losing commits is synchronous commit with REQUIRED
>= 1 plus a target that was SYNCHRONIZED immediately before OFFLINE; nothing compares the target with
the old primary's own log end. (b) Between the check and OFFLINE (one statement, sub-second) the
target could drop out of SYNCHRONIZED; with three replicas and REQUIRED = 1 the primary could then
commit with only the third replica, and that third replica is a candidate, so the comparison catches
it if the third replica is readable; with two replicas a drop makes the primary stop committing
(REQUIRED = 1 cannot be met). (c) Whether `last_hardened_lsn` on two secondaries is comparable
byte-for-byte right after OFFLINE, and what the old primary reports when RESOLVING, is settled only by
the first real run: the T01 test records every member's role, `last_hardened_lsn` and `end_of_log_lsn`
(and the primary's view of each replica) at every step.

Settled on real SQL Server (T01, run 44225792820, `14-real-sql-findings.md` 14.1): right after OFFLINE
the old primary is RESOLVING and the three replicas' own `last_hardened_lsn` were equal, so the
secondary-to-secondary comparison is meaningful; the old primary's `end_of_log_lsn` was **lower** than
its `last_hardened_lsn`, which confirms it must stay evidence only. The candidates are the replicas the
**primary** shows connected, SYNCHRONIZED and not suspended (never a replica's own row).

### 3.5.2 As built (SQLOP-6): after the promotion, from real SQL Server

Corrected from the real SQL Server findings (`docs/design/14-real-sql-findings.md`, SQLOP-8, PR #17;
runs 44219312407, 44223843697, 44225792820, 44231864816, 44233465469, 44235077160, 44238752070):

- **Every other replica is suspended after FORCE_FAILOVER**, as Microsoft's "Essential tasks after a
  forced failover" says. The new primary shows each one `SUSPEND_FROM_PARTNER` while the replica's own
  row says `is_suspended = 0` (its error log: "The database has already joined the availability
  group": it stays attached to the old epoch). A RESUME guarded on the local flag never reached it
  (T01). `ResumeSQL` is unguarded, and every decision about suspension or synchronization is taken
  from the **primary's** rows (health, Protected, the coordinator's restart answers, the LSN
  candidates, status `synchronizationState` = SUSPENDED).
- **What resumes a replica (measured, a floor).** Run 44244193150 (30 fresh three-replica groups,
  REQUIRED 1, the operator's own statement order; n = 5 per wait, 5 MB databases, one runner type):
  the old order (SET ROLE on the old primary, guarded RESUME back to back) left the old primary
  unsynchronized in 29 of 30 moves and the third replica in 30 of 30. `SET (ROLE = SECONDARY)`, a
  wait W, then an unguarded RESUME, verified from the new primary's rows: W = 0: 0 of 5; W = 1, 2, 3,
  5, 10 s: 5 of 5 each, SYNCHRONIZED at W + ~0.5 s, on idle 5 MB databases. Run 44246701128 (T01,
  150 MB under write load at controller speed, the old primary's own error log) shows why: SET ROLE at
  :16.97, "Starting up database" at :17.25 (the RESUME then was a no-op), "Cannot join database ...
  already joined" at :18.00, data movement SUSPENDED ("failover from partner") at :21.50, "Recovery
  completed in 5 second(s)" at :21.51: the replica is suspended at the END of its database recovery
  after SET ROLE, and a RESUME before that moment is lost; the time grows with the recovery work. So
  no fixed wait is used (this replaces "first attempt 2 s"): after SET ROLE, RESUME is sent only when
  the member's own database is no longer RECOVERING (its own row is trusted for that one fact) AND the
  new primary's row shows it suspended, or NOT SYNCHRONIZING while connected; if the primary shows it
  SYNCHRONIZED, nothing is sent. A RESUME is never "done": the primary's row is checked 2, 5, 15, 30 s
  after it (`DefaultResumeWaits`, `Reconciler.ResumeWaits`), and if it is not SYNCHRONIZED the gate is
  awaited again (a suspension can arrive after a RESUME that came too early). Each RESUME is recorded
  in `status.resync[].history` with the member's state and the primary's row at that moment; after the
  bounded attempts, the next rung. Success is judged ONLY from the primary's rows
  (synchronization state, is_suspended, suspend_reason as the PRIMARY reports them); the replica's own
  row is not evidence (the stuck replica reports is_suspended = 0 while the primary shows
  SUSPEND_FROM_PARTNER). SET (ROLE = SECONDARY) on a secondary whose primary is alive is accepted and
  changes nothing (run 44243390929): it is not a fence, and no step counts it as having stopped
  anything.
- **The old primary is a secondary like any other** (run 44239666531). After FORCE its SET ROLE
  returned in 1 ms; it was then SECONDARY with its database RECOVERING and NOT suspended on either
  view, so a RESUME then was a no-op; about 22 s later, with no statement from anyone, it finished
  recovery and the new primary SUSPENDED it (SUSPEND_FROM_PARTNER on both rows), and the third
  replica's RESUME had been a no-op too (guarded on its own row): both secondaries suspended, the new
  primary refusing every commit (msg 988), the address published, and the old controller reported
  Done 0.8 s after its statements. Now the old primary goes through exactly the same attempts as any
  other replica (no immediate RESUME: replaced, run 44244193150); a replica whose copy is RECOVERING (its own row's
  database_state, or its database) is neither done nor resumable: the ladder waits for it to settle,
  the wait after SET ROLE counts from when it is out of recovery, and the rung (SET ROLE, wait,
  RESUME) runs only once the primary shows it suspended; "not suspended
  on the primary" is never success, only CONNECTED + SYNCHRONIZED + not suspended is.
- **The ladder** (`internal/group/ladder.go`, state in `status.resync`), per replica, judged from the
  primary's rows:
  1. attempts: SET ROLE once; await the end of the member's recovery and the primary's suspension
     (a saved rung with its own start time and a requeue, never a sleep; bound 2 min); unguarded
     RESUME; check the primary's row after 2, 5, 15, 30 s; back to the gate if not SYNCHRONIZED;
  2. **rejoin keeping the copy**, preferred for every database size (run 44235077160: SYNCHRONIZED in
     20 s, no re-seed): REMOVE REPLICA on the primary; `DROP AVAILABILITY GROUP` on the replica (its
     database stays RESTORING); the restore set (below); `RESTORE LOG ... WITH NORECOVERY` of each
     file on the replica; `ADD REPLICA ... SEEDING_MODE = MANUAL`; JOIN; `ALTER DATABASE ... SET HADR
     AVAILABILITY GROUP`; once SYNCHRONIZED the replica's seeding mode is set back to AUTOMATIC. It
     needs a backup location on the instance set: `spec.backupCredential` (URL, production, the
     credential every member already holds) or `spec.rejoinBackupDisk` (a DISK directory every
     member can read; CI). Dropping the copy and seeding it again is only the explicit opt-in
     `spec.resync.reseedWithoutBackup` (default off) for a set without a backup location, under the
     same guards and up to `spec.resync.reseedMaxSize` (default 10Gi). `spec.resync.automaticRejoin:
     false` leaves the rejoin to a person. When a rejoin is not allowed, condition
     `ResyncNeedsRejoin` names the statements a person runs.
- **The restore set** (run 44238752070). A COPY_ONLY log backup alone was refused on the replica with
  msg 4305 when a regular log backup had run after the replica's position: every log backup, copy-only
  or not, starts where the last REGULAR log backup ended. The operator reads the replica's own
  `last_hardened_lsn` before REMOVE REPLICA (its own row is the source for its position), takes a
  uniquely named COPY_ONLY log backup on the primary (`sqlop-rejoin-<ns>-<group>-<member>-g<gen>-<unix>.trn`
  under the backup location), reads `msdb.dbo.backupset` + `backupmediafamily` on every member that
  answers (a backup taken on another member before a move is in that member's msdb) and merges them,
  and restores every regular log backup from the one that contains the position (first_lsn <=
  position < last_lsn) onward, each starting where the previous one ended, then the tail. A chain
  that is not gapless is never restored and never skipped: the group goes Blocked
  (`RestoreChainGap`) naming the gap. Each RESTORE (and the tail BACKUP) runs under its own bound, a
  minute plus the backup size at 20 MB/s (5 min for the tail), with a per-read cap above it, not
  Exec's 60 s.
- **The tenant's backup chain.** The operator's log backup is `COPY_ONLY`: per Microsoft
  ("Copy-Only Backups") a copy-only log backup "preserves the existing log archive point and,
  therefore, doesn't affect the sequencing of regular log backups", and "the transaction log is never
  truncated after a copy-only backup". It is recorded with `is_copy_only = 1` in `msdb.dbo.backupset`
  (harness: flagged copy-only, the regular chain unbroken). So the 15-minute log backup job's chain is
  unchanged (its next backup starts where its previous one ended), and restore-verify, when it builds
  its sequence from msdb, must skip `is_copy_only = 1` rows (they are not needed for a point-in-time
  restore of the regular chain). The operator does not delete its tail file; it is small and
  uniquely named (a retention rule for `sqlop-rejoin-*` belongs to the backup store's lifecycle).
- **The seed Lease (review item 2).** It is held only while an operation that cannot coexist with a
  log backup is in flight: automatic seeding, and a rejoin from its tail backup to its attach (a log
  backup in between makes the restore set longer). That hold is bounded (`maxLeaseHold`, 30 min);
  after it the Lease is released and `SeedLeaseReleased` says so. A remedy waiting for a person
  (`ResyncNeedsRejoin`, `ResyncRejoinStalled`, `RestoreChainGap`) holds nothing: a tenant's log
  backups never pause because of it. It is no longer held for the whole of a move: there was no
  measured reason for it. **The log backup job of the new tier MUST honour this Lease** (SQLOP-9); a
  job that does not makes the set longer, never wrong (the chain is assembled from msdb), and a
  backup missing from every msdb blocks the rejoin.
- **Guards** (review F3, F4): every statement that detaches, drops or restores on a replica carries
  its own guard in the same batch (THROW when the local replica of the group is PRIMARY or the
  database is ONLINE and READ_WRITE; RESTORE also requires RESTORING), and before it the controller
  re-reads the members: the replica must report SECONDARY or RESOLVING for the group or have no
  replica row at all (removed), never merely "not PRIMARY", and the primary must accept writes. One
  replica is rejoined at a time; never one the primary shows SYNCHRONIZED (so never the last
  synchronized secondary); the opt-in re-seed also takes a seeding slot of the member.
- **Which statements take a new generation.** The locked generation write (`status.generation` + 1
  with the optimistic lock, before the statement) is for statements that change who is primary or
  the group's membership: CREATE AVAILABILITY GROUP, JOIN (join path and rejoin), REQUIRED changes,
  OFFLINE, FORCE_FAILOVER (move and returned-primary recovery), REMOVE REPLICA, `DROP AVAILABILITY
  GROUP` on a replica, ADD REPLICA, `SET HADR AVAILABILITY GROUP` (attach). SET ROLE and RESUME on a
  secondary, BACKUP LOG (COPY_ONLY tail), RESTORE LOG and MODIFY REPLICA (seeding mode) do not change
  either: they are preceded only by their rung saved with the optimistic lock (`status.resync`); a
  conflict sends nothing.
- **In normal operation (review F1, D1)** the ladder acts only with `--allow-automatic-resync`, only
  on a replica the single recorded primary shows CONNECTED and SUSPEND_FROM_PARTNER (D2), never on one
  that is disconnected (endpoint, network or instance down) or seeding: such a replica is
  **reported** (condition `ReplicaDisconnected` with since when) and nothing is sent to it, no
  generation, no transition. "Being seeded" is decided by what the replica is, not by the seeding row
  alone (one definition for the seeding slots, the seed Lease, joins and the ladder): an open row of
  the primary's `sys.dm_hadr_automatic_seeding` toward the member in any non-terminal state (unknown
  states count) that started after the member's last JOIN (`status.memberJoins`, the member's own
  `SYSUTCDATETIME()` read in the pass that sent the JOIN; no entry = no time filter), AND the
  member's database is not joined on both views (its own: no local database-replica row and the
  database absent, or RESTORING and not in the group; the primary's: no row, or NOT SYNCHRONIZING,
  not suspended, no hardened LSN). A member whose database is joined is not being seeded whatever
  rows are open: observed in run 44308245665 (n = 1 run, 3 moves), at every FORCE SQL Server opens
  NEW rows toward the other replicas, in CHECK_IF_SEEDING_NEEDED or CATCHUP, and one stayed open past
  Done; in run 44284994153 such rows kept a and c "seeding" and nothing was sent for two minutes.
  When the views disagree or one cannot be read ("unclear"), the slot it already holds and the seed
  Lease hold (no new slot is created for it) and the ladder sends nothing to it in that pass, for at
  most 30 minutes per stretch (wall clock from its first unclear reading, `status.seedingUnclear`; a
  clear reading ends the stretch; the same bound as a rejoin's hold): condition `SeedingUnclear`
  (Holding, with the row, both views and until when), then the slot and the Lease are released
  (HoldReleased and a warning event naming what to check: the row's state and transferred bytes)
  and not taken again in that stretch. The trade-off: holding the Lease protects a seed that may be
  running from a log backup; releasing it protects the tenant's recovery point; 30 minutes is at
  most two skipped 15-minute log backups; after the operator's own promotion a 10-second backstop (recorded)
  lets such a member, shown CONNECTED and SUSPEND_FROM_PARTNER, take the gated path. A joined member
  shown CONNECTED and SUSPEND_FROM_PARTNER takes it at once. `status.replicas[].seeding` says which
  of the three it is, with the row and both views. **Established on real SQL Server** (runs 44316883608,
  44318389365, 44319913831, 44321328538: n = 4 runs, about 150 MB; the SQL error log traces every
  state change): a genuine seed goes PENDING, CHECK_IF_SEEDING_NEEDED, SENDING_FILE_LIST,
  LIMIT_CONCURRENT_BACKUPS (about 50 ms in all), SEEDING (1.4-2.6 s), JOIN (about 30 ms), CATCHUP
  (0.1-0.2 s), COMPLETED; meanwhile the primary shows the target NOT SYNCHRONIZING and not suspended,
  and the target has no local database-replica row (once a row INITIALIZING, which counts as not
  joined) with its database RESTORING. At a FORCE the new primary opens a CHECK_IF_SEEDING_NEEDED row
  toward each other replica: the one toward the replica that resumes ends CATCHUP -> COMPLETED in
  3-5 s; the one toward the old primary stays CHECK_IF_SEEDING_NEEDED until the next FORCE (or the
  group's drop, about 40 s later in T01) and ends FAILED, never COMPLETED. The instances' clocks were
  within 26-51 ms of the runner. **Still thin:** no sample of a seed target with a suspend reason
  (the T01 sampler took two samples per target: the JOIN statement blocked it; it now runs on its
  own one-second ticker); CATCHUP was too short to sample; seeds of large databases are not
  measured. The attempts are bounded, then the rejoin if allowed, otherwise
  `ResyncNeedsRejoin`. Time during which a member cannot be read does not count against its attempts
  (item 4). More than `FlapLimit` remedy cycles of one replica within `FlapWindow` (default 3 in an
  hour; the cycles are kept after a remedy is cleared) stop automatic action for it: `ResyncFlapping`
  and an event (item 5). The resynchronization of a move (planned or automatic failover) is not counted
  and not limited by it: the primary moved, the replica did not fail (SQLOP-6, real-SQL run 47420360340,
  where the fourth failover within the hour left the new primary without a SYNCHRONIZED secondary).
- **Suspend reasons (D2).** Only SUSPEND_FROM_PARTNER is resumed automatically. SUSPEND_FROM_USER and
  SUSPEND_FROM_RESTART are never resumed: a suspension on a secondary is the durable fence part 2 will
  use, and after a restart it reads SUSPEND_FROM_RESTART; resuming it would undo a fence or a person's
  deliberate act. Every other reason (redo, apply, capture, undo, revalidation, XTP, ...) is reported
  only (`ReplicaSuspendedNotResumed`) and never leads to an automatic rejoin: a redo failure is a disk
  or corruption problem for a person.
- **Flags (D1).** Two operator flags, both default off: `--allow-automatic-resync` (SET ROLE / RESUME
  outside a move the operator made, and the demotion of a stale primary) and
  `--allow-automatic-rejoin` (REMOVE REPLICA, DROP AVAILABILITY GROUP on a member, the log restore,
  ADD REPLICA, JOIN, attach), which additionally needs the group's `spec.resync.automaticRejoin`
  (default false). With a flag off the operator sends nothing for that class and reports what it would
  send (`AutomaticRemedyOff` with the replica, the primary's row, the suspend reason and the
  statement, plus an event; for a stale primary, `TwoPrimaries` with the same). The resync of a move
  the operator itself made (`--allow-planned-moves` on) is part of that move.
  **Open (review of PR #38), to fix before `--allow-automatic-resync` is ever switched on:** the
  two-primaries detection and the stale-primary rule (which member the recorded generation proves
  legitimate, and the demotion of the other) still match the members' groups by NAME, not by
  `group_id`. A member holding another group of the same name (an earlier CREATE) that reports
  PRIMARY would be counted as a second primary of this group and could be taken for its stale primary.
  The join path compares `group_id` since SQLOP-5 (`ForeignGroupSameName`); these two do not yet.
- **What the operator does to a group by itself with all three flags off**
  (`--allow-planned-moves`, `--allow-automatic-resync`, `--allow-automatic-rejoin`): observe every
  member; publish (or withdraw) the client address; bootstrap the group around an adopted database
  (CREATE, once, on the preferred primary); join missing members (JOIN, automatic seeding, under the
  seeding slots, the backup Lease and the stale-copy rule; a JOIN that returns an error is not fatal
  by itself: the member is read again at once and before every retry, a member that reports the
  group's replica locally is joined and never gets a second JOIN, otherwise retried 5 s, 15 s, 45 s
  apart and then at a doubling interval capped at 10 minutes (`status.joinAttempts`; one generation
  per JOIN actually sent), Blocked JoinFailed from the 4th failure on with the count, the last error,
  the next attempt and both views; no seeding slot and no seed Lease while a failed JOIN waits; a
  member that created this group's replica but stays RESOLVING is "joined but not connected"; a
  member holding another group of the same name (another `group_id` than the primary's) is Blocked
  ForeignGroupSameName with both ids and never dropped by the operator; run 44322899497: 41180
  returned by a JOIN that took effect); adjust REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT
  to the spec once enough secondaries are SYNCHRONIZED (never lowering it on a loss); keep the tenant
  login and its database user, and the Resource Governor configuration, as their own sections say
  (06, 15); and report (status, conditions, events). It sends no SET ROLE, RESUME, OFFLINE,
  FORCE_FAILOVER, REMOVE / ADD REPLICA, DROP, BACKUP or RESTORE.
- **Long statements out of the reconcile (item 1).** The rejoin's COPY_ONLY tail BACKUP LOG and each
  RESTORE LOG run in a tracked background job per group (`internal/group/jobs.go`; the same pattern as
  internal/move in PR #25, to be unified later): the job's ID, kind and start are saved in
  `status.resync` before it starts; later reconciles re-attach by ID; after an operator restart the ID
  is unknown, the job is declared lost and its effect is read back from msdb (the primary's backup
  history, the member's restore history) before anything is sent again. Its connection bounds connect
  and login by `LoginCap` (15 s) on the connection itself; the statement's long bound (a minute plus
  the size at 20 MB/s) applies only once the login is proven.
- **msg 4326 and 4305 (item 6).** 4326 ("too early to apply") is accepted as "already applied" only
  when the member's own restore history shows that file restored; otherwise the copy may be ahead of
  or diverged from the primary's chain and the rejoin stops Blocked (`CopyAheadOrDiverged`) with the
  positions. 4305 ("too recent") is a gap: Blocked (`RestoreChainGap`) naming the file's LSN range and
  the copy's position.
- **Resends (item 7).** Every resend of REMOVE REPLICA, DROP, ADD, JOIN or attach is preceded by a
  locked status write (attempt counter and a new generation), exactly like the first send.
- **Order after FORCE.** Every remaining replica gets its SET ROLE in the same reconcile as the
  promotion, the old primary first, the same way (no immediate RESUME), so their waits run in
  parallel. This is resynchronization only. SET ROLE on a secondary whose primary is alive is
  accepted and changes nothing (run 44243390929): it does not detach the third replica from an old
  primary and does not stop an old primary from acknowledging anything. In a planned move the old
  primary is OFFLINE (that is what stops its acknowledgements). Run 44238752070 showed an isolated old
  primary acknowledging a write 7-8 s after a promotion when the third replica could reconnect to it;
  what closes that is part 2's question (suspending data movement on the other secondaries before
  promotion is being measured), not SET ROLE.
- **Exit condition, settle, and Done-degraded (review F2).** The move is Done when the new primary has
  shown every other replica CONNECTED, SYNCHRONIZED and not suspended for an unbroken settle interval
  and every member's own database has been out of RECOVERING, for an unbroken settle interval
  (`DefaultResyncSettle` 30 s, a setting, `Reconciler.ResyncSettle`; saved as
  `status.transition.settledSince`; the interval starts only when both hold and restarts when either
  breaks): the suspension can appear tens of seconds after the statements (22 s in run 44239666531;
  the 30 s rests on that one run). If the exit
  condition does not hold after 2 min and the new primary accepts writes, the move ends
  **Done-degraded**: the transition is closed, the new primary is recorded (the coordinator
  counts the group's primary as known), `Protected=False/ResyncIncomplete` names the replica, and
  condition `ResyncIncomplete` says what remains; the ladder continues in normal operation.
  Done-degraded refuses planned moves of that group (and so the restart of the member holding its
  primary) until every replica is SYNCHRONIZED again; restarts of members that hold no primary of it
  stay allowed.
- **Primary up, writes refused is never Done.** If after 2 min no secondary is SYNCHRONIZED, the new
  primary refuses every commit (msg 988): the move ends with `PlannedMove=WritesRefused` (not Done,
  not Done-degraded), the group is Blocked (`WritesRefused`), `ResyncIncomplete` and `WritesBlocked`
  are True, and the ladder keeps working. Documented choice: the address stays published, so reads
  work and the application sees msg 988 rather than a connection failure. The condition names the
  manual options: bring one secondary back (the rejoin), or, as an explicit human decision to accept
  writes without a synchronized standby, `SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 0)`. The
  operator never lowers REQUIRED by itself. The same Blocked state is raised in normal operation when
  the primary refuses writes and the ladder has nothing left to try.
- **After Done the controller keeps observing.** `WritesBlocked` is raised the moment the primary's
  rows show fewer than REQUIRED synchronized secondaries, and a replica suspended later is handled by
  the bounded ladder of normal operation. Every pass records both views of every replica (its own row
  and the primary's row: role, connected, synchronization state, suspended and reason, database
  state) and every member's sequence number in `status.replicas`, and each move step adds a line to
  `status.transition.observations`; an epoch change on the primary that no operator step made raises
  `EpochChanged` (in run 44239666531 the sequence number moved twice after Done).
- **The client address** is published for the new primary in the same reconcile in which its rows
  show enough synchronized secondaries for REQUIRED (`acceptsWrites`) and exactly one member reports
  PRIMARY. Known limit: this is judged from the primary's DMV view, not a write probe, so a short msg
  988 window after publishing is possible; to be measured in the dev cluster tests.
- **One reconcile for the cheap steps.** Consecutive steps (withdraw, check, OFFLINE, LSN check, FORCE,
  the replicas' SET ROLE) run in one reconcile while each verification passes on a fresh read; every
  step is saved first. The 6.3 s outage measured in T01 was entirely "no address published" across 6
  reconciles; the statements took 20-50 ms.

The restore set's size is not assumed (one 5 MB run is no evidence for a 67 GB database): it is
built from msdb every time, and each RESTORE is bounded by its own size.

**Expected write outage of a planned move**: about 2-7 s on the databases measured (it grows with the
old primary's recovery work, which the operator cannot shorten) from the address withdrawal to the first
write through the published address: the statements (about 0.1 s), plus the time until the old primary
is SYNCHRONIZED again: SET ROLE, the replica's recovery (about 0.5 s on an idle 5 MB database, 4.5 s
on 150 MB under load in run 44246701128; it grows with the recovery work), the gated RESUME,
SYNCHRONIZED about 0.5 s later, plus a requeue of about 1 s to observe it and publish, plus EndpointSlice
propagation and the clients' reconnect (not measured; a cluster test). It is bounded by how fast ONE
secondary resynchronizes (both run in parallel, so the first of the two); if neither does, the longer
waits follow (5, 15, 30 s) and, after 2 min, WritesRefused. [unverified on real SQL
Server for the operator's controller with this change; T01 in the harness measures it.]

### 3.5.3 SQL Server behaviours the code relies on, and their evidence

| Behaviour | Where the code relies on it | Evidence |
|---|---|---|
| After FORCE_FAILOVER the other replicas are SUSPEND_FROM_PARTNER on the new primary; their own row says not suspended | resync from the primary's rows only | runs 44225792820, 44231864816, 44244193150 (30 of 30): several runs, 5-150 MB |
| A replica is suspended at the END of its database recovery after SET ROLE; a RESUME before that is lost | the RESUME gate (own RECOVERING ended + primary shows SUSPEND_FROM_PARTNER) | run 44246701128, one T01 run, 150 MB under load; run 44244193150, n = 5 per wait, idle 5 MB |
| RECOVERING (own row database_state / sys.databases) ends at the end of that recovery | gate, exit condition | one error-log timeline (44246701128); not measured as a DMV signal on its own |
| The settle interval of 30 s covers late suspensions | Done | one run (22 s in 44239666531) |
| SET ROLE on a secondary whose primary is alive changes nothing | never counted as a fence | run 44243390929 |
| msg 4326 / 4305 mean "too early" / "too recent" for the copy's position | 4326 confirmed from restore history; 4305 = gap | documented message texts; 4305 seen in run 44238752070; 4326 not seen |
| DROP AVAILABILITY GROUP on a removed secondary leaves its database RESTORING | copy-preserving rejoin | one run (44235077160, 5 MB) |
| A copy rolled forward with RESTORE LOG joins with ADD REPLICA (SEEDING_MODE = MANUAL), JOIN and SET HADR AVAILABILITY GROUP | copy-preserving rejoin | one run (44235077160) |
| A copy-only log backup starts where the last regular log backup ended and does not move it | restore set from msdb | run 44238752070; Microsoft "Copy-Only Backups" |
| The tenant's log backup job honours the seed Lease | fewer files in the restore set | not true yet: SQLOP-9 must build it so; the set is assembled from msdb either way |
| 20 MB/s restore throughput | each RESTORE's bound | an assumption, not measured |
| 41104 for some seconds after OFFLINE, SET ROLE accepted within 60 s | stale-primary recovery | one run (refused at 2 s, accepted at 16 s) |
| A non-forced FAILOVER may leave two PRIMARY replicas | never used; detection kept | 16-case matrix, five cases with two primaries |

### 3.5.4 Before switching a flag on

PR #27 landed (main bf0f346) and PR #31 (main 1a41d33), each on the verdict "safe to land with all
automatic flags off". All three flags (`--allow-planned-moves`, `--allow-automatic-resync`,
`--allow-automatic-rejoin`) are off by default and set by no manifest. Findings and where they stand:

| Finding | Now | Tests |
|---|---|---|
| `discard-stale-writes` matched on the member name (set in advance, or left over, it would discard a later stale primary's writes) | only the decision id published with the evidence is honoured (a hash of the member, the DemoteStale generation, the fork LSN, the stale primary's last_hardened_lsn and when it was read); any other value, or one set while no decision is pending, is refused (`StaleDecisionRefused`), removed and never honoured later | `TestStaleDecisionIDIsBoundToTheEvidence`, `TestDiscardAnnotationSetInAdvanceIsRefused`, `TestStalePrimaryBeyondTheForkWaitsForAPerson` |
| the honoured decision was recorded after the SET ROLE (a crash in between left no record, and the next pass called the annotation "refused") | `status.staleDecisionID` / `status.staleDecision` (id, value, time, positions) are written with the locked status write, with the step, BEFORE the SET ROLE; after a crash the next pass finds the recorded decision and sends the SET ROLE; an annotation quoting an honoured decision is removed as used, never as refused | `TestStaleDecisionSurvivesACrash` (before the write, after the write with the annotation lost, after the statement) |
| msg 4326 accepted by position on a copy that may have forked; one group-wide fork LSN | a primary history per member (`status.primaryHistory`: member, epoch, the position at which it stopped being primary) filled at bootstrap / adoption, at a planned move's promotion, at a stale-primary demotion, and from observation (a primary change the operator did not make: the previous primary with fork unknown); groups created before this version (`primaryHistoryKnown` false): every member may have been primary, fork unknown. Acceptance by position only for a member whose history is known and that never was primary or is at or below its OWN fork; otherwise only the member's restore history, else Blocked `CopyAheadOrDiverged` | `TestAccept4326ByPosition`, `TestPrimaryHistoryPerMember`, `TestCopyAheadOfTheChainBlocksTheRejoin` |
| a primary change could be missed while the history still counted as complete (a manual failover A -> B and back while the operator was down, or Blocked on PrimaryClaimedElsewhere, left B "never primary") | any epoch change (EpochChanged) other than the operator's own promotion sets `primaryHistoryKnown` to false for good, with why and when in `status.primaryHistoryLost`; it is set true only for a group this version creates. Only a planned move's FORCE, persisted and sent without an error (`transition.promoteSentEpoch`), explains a change, and only of exactly one epoch, observed on the member it promoted; an open transition of any other kind or step (a move Blocked for hours, a Join, a RequiredChange, a FORCE whose statement failed) explains nothing. The epoch is checked before drive and again in summarize, so the first pass after a restart already drives (rejoin, msg 4326 by position) with the history lost | `TestUnexplainedEpochChangeLosesTheHistory`, `TestOnlyTheSentPromotionExplainsOneEpoch`, `TestFailoverAndBackWhileOperatorDown`, `TestFailoverAndBackWhileBlocked`, `TestFailoverAndBackDuringBlockedMove`, `TestFirstPassAfterRestartSeesTheLostHistory` |
| the seed Lease's 30 min maximum was moved by the attempt-clock pause | wall-clock from when the Lease was taken; on expiry the Lease is released and the rejoin stops (`SeedLeaseExpired`) | `TestPauseClockDoesNotMoveTheLease`, `TestSeedLeaseExpiryStopsTheRejoin` |
| `resume-rejoin=<member>` resumed any stop, matched on the member name, and a leftover value resumed the next stop | each stop publishes its own id (a hash of the member, the reason, the rung, the positions shown and the time); only `resume-rejoin=<that id>` is honoured; anything else, or anything set while nothing is stopped, is refused (`ResumeRefused`), removed and never honoured later. It is not a universal key: SeedLeaseExpired resumes by taking a new tail and rebuilding the restore set from msdb (expected before: msdb checked for log backups after the old tail, the copy still RESTORING); CopyAheadOrDiverged and RestoreChainGap re-run the RESTORE of the same file with the same check and proceed only if the cause is gone (expected before: the copy compared with the chain and the file restored by hand or the copy replaced; the missing log backups restored WITH NORECOVERY). Resuming never skips a check | `TestSeedLeaseExpiryStopsTheRejoin`, `TestResumeAnnotationWithNothingStoppedIsRefused`, `TestResumeAfterCopyAheadReRunsTheCheck` |
| a rejoin in flight when its flag is switched off was reported only as "would continue" | its real state: rung, REMOVE REPLICA done (one synchronous copy fewer; with REQUIRED 1 commits are refused if the other secondary fails), a stopped reason as a condition; nothing is sent | `TestRejoinWhileOffReportsItsRealState`, `TestRejoinFlagOffMidRejoin` |
| the login cap was per read | one deadline for the whole connect-and-login phase (15 s) | `TestLoginIsOneDeadline`, `TestLongStatementLoginIsBounded` |

`--allow-planned-moves` stays off until the harness's move-under-load test (T01, three replicas,
writes during the move, at controller speed) is green on main; it was red on main before PR #27
(the write outage after a reported Done of run 44239666531). `--allow-automatic-resync` and
`--allow-automatic-rejoin` are switched on only after the same harness exercises their paths on
real SQL Server (the gated RESUME, the copy-preserving rejoin, the 4326 and restore-history paths,
the stale-primary fork check); 3.5.3 lists what still rests on one run.

## 3.6 Unplanned failover sequence (primary member dead or unreachable)

Detection, per member, by the operator's instance poller (one TDS connection per member, every 2 s):
1. 3 consecutive failed probes (connect + one batch, 3 s timeout) => member **Suspect** (6-9 s).
2. Cross-check through the peers: for each group whose primary is on the suspect member, every secondary's
   `sys.dm_hadr_availability_replica_states.connected_state_desc` for the suspect member. If any secondary
   still sees it CONNECTED, the primary can still commit and the problem is a path, not the instance: no
   failover, condition `OperatorReachability=False` or `PeerLinks=False`, alert. If all reachable
   secondaries see DISCONNECTED (after the 10 s session timeout), continue. If the operator reaches no
   member at all, it does nothing (it is the isolated one).
3. For each affected group, in parallel up to `maxParallelRoleChanges` per target member:
   1. Status write gen g+1, `transition{kind: Unplanned, from, to}`, old primary `promotable: false`; on
      conflict skip the group.
   2. EndpointSlice emptied.
   3. Check P3 and P4. Default (3 replicas): wait for P4a/P4b (fence lease expired, ~20 s after the last
      renewal; usually overlapping detection) and read `last_hardened_lsn` on both secondaries; the target is
      the higher one. Standard mode (2 replicas): P4c holds.
   4. On target: `FORCE_FAILOVER_ALLOW_DATA_LOSS`.
   5. Default (3 replicas): on the other secondary `ALTER DATABASE [db] SET HADR RESUME` (data movement is
      suspended after a forced failover) and, if it shows RESOLVING, `SET (ROLE = SECONDARY)`; REQUIRED stays 1
      and is satisfied by it. Standard mode: on the new primary
      `SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 0)`; phase Exposed.
   6. Wait ONLINE + READ_WRITE (timeout 120 s). EndpointSlice -> target. Status primary, transition null.
4. Groups whose **secondary** was on the dead member: default (3 replicas): status write `promotable: false`
   and `connected: false` for that replica; no SQL change, writes continue with the other secondary.
   Standard mode: the same status write, then REQUIRED 0 on the primary (Exposed).

[unverified] Whether a target promoted with FORCE_FAILOVER accepts writes right away or waits for the old
primary to return. On 2026-11-10 a non-forced FAILOVER on the two-replica OMS_AG with REQUIRED 1 left the new
primary unusable until the old one reconnected (~123 s), and lowering REQUIRED to 0 during the wait did not
end it (`project_oms_ag_fts_and_failover_lessons_oct2026.md`). For three synchronous replicas with REQUIRED 1
Microsoft states "automatic failover, new primary is R/W" (one secondary remains), while for two replicas it
says the new primary "rejects all connections until former primary recovers" [verified: HA doc]. So the
three-replica default is expected to be writable at once once the remaining secondary is resumed
[estimate]. Test T03 measures it in both modes; for two-replica groups it compares:
- U1: FORCE_FAILOVER, then REQUIRED 0 on the new primary.
- U2: FORCE_FAILOVER, then `REMOVE REPLICA ON N'<old>'`, then REQUIRED 0 (Microsoft's documented
  forced-failover follow-up for groups without a cluster manager [verified]). The old replica then needs a
  re-add and catch-up or re-seed when it returns (section 4.4).
- U3 (fallback if both leave the database unavailable): U2 followed by an immediate re-add of a replica on
  the third member with automatic seeding.
If the three-replica case also waits for the old primary, U2 applies there too (remove the dead replica, keep
REQUIRED 1 with the remaining secondary).

### 3.6a As built (SQLOP-6): automatic failover, the minimum that is safe for the pilot

Scope: Enterprise, three replicas, REQUIRED 1, `CLUSTER_TYPE = EXTERNAL`. Code: `internal/group/failover.go`;
tests: `failover_env_test.go`, `failover_review_env_test.go` (fake cluster + envtest),
`sqlserver_failover_auto_test.go` (real SQL, workflow part `automatic-failover`). The design note is on issue
#20; the review of PR #72 (findings B1-B3, M1-M6) is folded in below.

**Switches.** Acts only with the operator flag `--allow-automatic-failover` (default off; no manifest sets it)
AND the explicit per-set opt-in `SQLInstanceSet.spec.failover.automaticOptIn: true` (default false; review
M6: `spec.failover.automatic` defaulted to true and is stored true on every existing set, so the flag alone
would have armed every set). `automatic: false` still switches it off (`DisabledBySpec`). The set and every
group in question show condition `AutomaticFailover`: `NotOptedIn` (informational), `RefusedWithoutFlag`
(opted in, flag missing: "NOT active"), `NotSupported` (Standard, C13; two replicas, C12), or `Active`.
`spec.failover.automaticGroups`, when not empty, narrows the opt-in to the listed groups; the others show
`NotInAutomaticGroups` and a lost primary waits for a person (staged rollout; failure tests on a set that also holds
other groups, as on dev). Monitors must not alert on `AutomaticFailover=False`; they alert on `Blocked` (below).
While a copy change is open (a replica outside the recorded three, which the trigger does not read, may
still be a synchronous partner of the primary) the gate refuses: `CopyChangeInProgress`. A FORCE that did not
take effect is sent again only after the same fresh evidence as the first one (nobody PRIMARY, both other
members read and disconnected); otherwise nothing is sent and the step's timeout blocks the group (review of
a895bdf, findings 1 and 2).

**Triggers** (no open transition, no member reports PRIMARY), review B3: BOTH other members must be read and
each must report, in its own row, role RESOLVING or connected state DISCONNECTED. A member that cannot be
read, reports CONNECTED, or reports no connected state is no evidence: nothing triggers (the primary may still
commit with it).
1. `PrimaryLost`: the recorded primary does not answer the operator (no snapshot, no pod IP, or its node is not
   Ready). This evidence also lifts the member-check hold (SQLOP-21) for the recorded primary.
2. `RestartedInPlace`: the recorded primary answers with role RESOLVING or SECONDARY.

**Detection** does not depend on how often a group is reconciled (a Healthy group: every 30 s since SQLOP-33). The
failover watch (`internal/group/failoverwatch.go`, on the leader, only with `--allow-automatic-failover`) asks every
member that holds an armed group, every 2 s on a separate connection, for its own role and connected state. When the
recorded primary does not answer (or answers RESOLVING/SECONDARY) and every other member answered and reports itself
RESOLVING or DISCONNECTED, it drops the members' cached snapshots, queues the group ahead of routine passes
(priority 100) and releases a pass that is waiting for the primary's read. It decides nothing: the pass reads the
members itself and applies the trigger, the confirmation, the target rule and both fresh reads as below. It reads
nothing from the API server: each pass tells it the group's members and recorded primary. A read a pass stopped
waiting for is not a failed check: the pass holds (as for a first failed check) and the check is recorded when it ends.
Measured before it (run 50148123513): the peers reported DISCONNECTED 10 s after the failure, the operator looked at
the group at +29 s (case C) and +40 s (case F).

**Confirmation** (review B2). A trigger must hold for `FailoverConfirm` (5 s) on consecutive passes. The run is
kept in the operator's memory and restarts on any pass that sees a primary or a transition, on a new trigger,
after a gap of 30 s between passes that see it, and on an operator restart (all of which only lengthen the
wait). Condition `FailoverSuspect` mirrors it and is set False on every pass with a primary.

**Target (review B1).** Every member other than the recorded primary must answer with its own
`last_hardened_lsn` (else `Waiting`) on an epoch not above the recorded `status.sequenceNumber` (else
`NeedsPerson`). The candidates are the copies the old primary itself last showed CONNECTED, SYNCHRONIZED, not
suspended, with REQUIRED >= 1 as the primary's own snapshot reports it (`status.replicas[].promotable`). That
confirmation must be at most 2 min old (`status.promotableObservedAt`, written on every pass that reads the
primary as PRIMARY), so flags carried while the primary may still commit unseen expire. A copy that reads
itself CONNECTED but not SYNCHRONIZED (or suspended) loses its flag at once. CONNECTED alone does not clear
the flags: peers report CONNECTED for some seconds after their primary died (session timeout; real-SQL run
47411694703 cleared them that way and blocked a valid failover). The target is the promotable copy with the
highest own LSN (tie: the preferred primary, then the name; among equal copies the first that is Placeable and
has its Resource Governor configuration). If a copy that was NOT confirmed is ahead of it, the flags are stale:
`NeedsPerson`, nothing is promoted. **An asynchronous copy is never the target** (design 19 3.3, N2): a primary does not wait for it. `promotable` needs
SYNCHRONOUS_COMMIT, and since a person can switch a copy after the last pass, the mode is read again at the decision's
fresh reads and before every FORCE_FAILOVER: the copy itself must report SYNCHRONOUS_COMMIT
(`sys.availability_replicas`) and no other member that answered may show it asynchronous. An asynchronous copy that is
ahead of the synchronous one is a copy "not confirmed and ahead": `NeedsPerson`. Nor is anything promoted unless
another member that answers has a synchronous copy besides the target (checked at the same reads; see "Not built").
The restarted member of `RestartedInPlace` is not re-promoted (its own LSN
as a RESOLVING replica is undocumented, 3.5.1); it rejoins the promoted copy.

**Sequence** (transition kind `Failover`):
1. Review M1: the snapshot cache is bypassed; the trigger and the target are evaluated again on a fresh read
   of every member. Any change: nothing is recorded, the next pass decides.
2. Review M2: a slot of the target member's failover budget (`--failover-budget-per-member`, default 4
   failovers between decision and target PRIMARY at once); none free: `Waiting`.
3. Generation + 1 with the optimistic lock and the transition `{Failover, from, to, step FailoverDecided,
   candidates = every other member}`; the fork LSN (the target's own position) is recorded in the same write.
   A conflict sends nothing.
4. Review M1: a second fresh read; if any member reports PRIMARY, or any member other than the recorded
   primary reports itself CONNECTED, the transition ends (`FailoverAborted`) and nothing is sent. A pass that
   finds step `FailoverDecided` (the previous one ended before FORCE) ends it the same way and re-plans.
5. The address is withdrawn; step Promote is recorded; `FORCE_FAILOVER_ALLOW_DATA_LOSS` on the target (the
   others' LSNs checked again first). In the same pass, once the target reads PRIMARY, it is recorded and
   every other member that answers and has not joined it gets `SET (ROLE = SECONDARY)`, except (review B1) a
   member whose own `last_hardened_lsn` is beyond the fork LSN or unreadable: SET ROLE would discard that log,
   so condition `AutomaticFailover=MemberBeyondFork` names it and the statement for a person. The ladder's
   SET ROLE (3.5.2) follows the same rule during a failover. A member once read SECONDARY and CONNECTED on
   the new primary in this failover is recorded (`transition.joined`) and exempt from then on: its log beyond
   the fork is the new primary's, and holding it back would leave the new primary refusing every commit
   (review of 54340ff, finding 1).
   If, after FORCE, another member (the old primary, only paused) is the single PRIMARY while the target
   cannot be read or does not read PRIMARY, the failover is NOT ended with that member (a planned move is):
   the open transition is what proves the target legitimate to the stale-primary recovery once the target
   reads PRIMARY again. At Promote the step waits (no resend while the evidence does not hold) and blocks
   after its timeout; later steps wait the same 60 s and block (review of 54340ff, finding 2). Cost: a
   FORCE that really did not take effect, followed by the old primary returning, ends Blocked for a person
   instead of back on the old primary.
6. The move's resynchronization ladder; the address is published once one secondary is SYNCHRONIZED. Bound
   5 min, then Done-degraded. Step timeouts of a failover count only after 10 passes of the group on the step
   (review M2: a starved work queue is not the group's failure).

**Throughput (review M2).** Several groups are reconciled at once with SQLOP-33's `--group-concurrency`
(PR #78, default 4; this PR rebases onto it). The failover state is per group and guarded, and the
per-member budget (`--failover-budget-per-member`) is taken atomically, so groups on one lost member decide
their failovers concurrently without exceeding it. With automatic failover active a member whose node is not
Ready is not dialled (a dead node's pod IP costs a dial timeout per check). The two fresh reads of the
decision read every member at once, each bounded by 4 s (a member that does not answer counts as not read), and
a held recorded primary is re-checked every 2 s instead of 10 s: in real-SQL run 47415174159 sequential 10 s
reads of a paused primary and the 10 s re-check used up the promotable bound (case F) and pushed a kill with
the pod IP kept past the 60 s outage target (case C). For the same reason the member in question (the
recorded primary whose last check failed, while automatic failover is active, and the old primary of a
failover in progress) is read with the 4 s bound in every pass and step, not 10 s (run 47425454499). A
move's resynchronization is not counted by the flap limit (Resynchronization above). Measured with 3 groups at once on real SQL; 30 groups is
dev test T1.

**Escalation (review M5).** A group without a primary that automatic failover cannot fix is Blocked
(`FailoverWaitExpired`, with every readable copy and its LSN) after 3 min; a target choice that needs a person
(no promotable copy, a higher epoch, stale flags) is Blocked (`FailoverNeedsPerson`) at once.

**Split brain.** The operator is the only arbiter (leader election + the generation write, 3.1); EXTERNAL
never promotes itself. Both peers reporting themselves disconnected plus REQUIRED 1 means the old primary has
no synchronized partner and cannot acknowledge a commit. An old primary that returns still PRIMARY is the
stale-primary recovery of 3.7: with automatic failover active for the group (its gate, the member count
included) it runs without `--allow-automatic-resync`: OFFLINE first, then SET ROLE only when it holds nothing
beyond the fork LSN, else `StaleHoldsBeyondFork` for a person; the two-primaries proof requires the same
`group_id`.

**Not built (residual risk, stated plainly).**
- **With one copy asynchronous, a lost primary is not failed over while it stays away.** Promoting the synchronous copy
  would not bring writes back: its database does not open until another synchronous copy connects (14 C25), and the
  statement that makes the remaining copy synchronous hung for 90 s there. The group is Blocked
  (`FailoverNeedsPerson`) at once and says so. When the old primary answers again (restarted in place or a new pod,
  within the 2 min of the confirmation) it counts as the second synchronous copy and the failover runs. Ending the
  outage without it needs re-protection (design 19 section 5: `REMOVE REPLICA` of the lost copy, which accepts
  writes on one copy), not built. The manual sequence that ends such an outage without losing an acknowledged write
  is recorded in 14 C26: the lost replica out of the synchronous set first, then REQUIRED = 0. While a member's copies are asynchronous, its groups have no automatic failover for
  a server that is lost for good.
- A primary cut off from its peers but still reachable by the operator is read as PRIMARY: nothing triggers,
  its commits fail (REQUIRED 1) and the outage lasts until the network heals (real-SQL case E records it). A
  follow-up can fence it (OFFLINE, which the operator can reach) and promote.
- The fence agent (3.4): a cut-off old primary can serve stale reads on connections it already has.
- SQL role statements are not re-checked against the leader lease before each statement (pre-existing, shared
  with planned moves; a late FORCE after a lease loss ends in `TwoPrimaries`, no loss).
- After a failover ends Done-degraded, the steady-state ladder (with `--allow-automatic-resync`) is not
  fork-gated for a member beyond the fork.
- Two-replica and Standard automatic failover; gray failures; T45; LSN rows not filtered by database (one
  database per group is assumed); failover while a 4th copy seeds or during a planned move (ends Blocked).

**Timing target.** Session timeout (10 s) + confirmation 5 s + fresh reads + FORCE and target recovery
(2-3 s) + one secondary resynchronized: first acknowledged write under 60 s per group. The real-SQL part fails
above 60 s for any group.

**Operator down.** Nothing fails over while it is down. The new leader resumes an open `Failover` transition
from its recorded step (a `FailoverDecided` one is ended and re-planned).

**What a person still does.** Every Blocked state (`FailoverNeedsPerson`, `FailoverWaitExpired`,
`StaleHoldsBeyondFork`, `PlannedMoveStalled`, `TwoPrimaries` without proof), `MemberBeyondFork`, node
replacement.

**Return to balance after recovery: the immediate follow-up, not in this change.** Design (issue #20):
`spec.failover.returnAfterFailover: Immediately | InWindow | Never` (default `InWindow`); a group whose primary
is not its preferred primary after an automatic failover is moved back with the planned move, one group at a
time per set, only when every member is Ready with passing checks for 10 min and every replica of the group is
SYNCHRONIZED for 10 min, no transition or Blocked condition; needs `--allow-planned-moves` (T01).

## 3.7 The epoch trap and the non-demoting FAILOVER, avoided by construction

- The trap needs two replicas that both believe they are PRIMARY, with the promoted one ahead in
  `sequence_number`; the higher one then refuses `SET (ROLE = SECONDARY)` with a misleading 41104
  (incident 2026-10-01). It arose from `FAILOVER` on the target while the old primary stayed PRIMARY.
- This design never promotes while the old primary is PRIMARY and reachable: planned moves take it OFFLINE
  first (3.5); unplanned moves promote only when it is unreachable from operator and peers.
- When an old primary comes back still PRIMARY, the operator (as built, SQLOP-6, `internal/group/stale.go`)
  acts only when the recorded generation proves which one is legitimate: exactly two members report
  PRIMARY, one of them is the recorded primary (or, while a planned move is past its saved Promote
  step, the move's target), and the other's epoch (high 32 bits of `sequence_number`) is lower. Then,
  and only with `--allow-automatic-resync` (D1; otherwise `TwoPrimaries` with what it would send),
  with the sequence that worked in every case of the harness (run 44235077160): generation + 1 and the
  address withdrawn; before OFFLINE, the stale primary's own last_hardened_lsn and end_of_log_lsn are
  recorded against `status.forkLSN` (the promoted copy's last_hardened_lsn read immediately before the
  operator's FORCE_FAILOVER) (review item 8); `OFFLINE` on the returned one (it stops acknowledgements
  and destroys nothing; resent until it leaves PRIMARY, 60 s bound); SET ROLE, which discards what it
  hardened beyond the fork, is sent automatically only when it provably holds nothing beyond it;
  otherwise (or when a position cannot be read) the group is Blocked (`StaleHoldsBeyondFork`, with the
  positions) and proceeds only when a person records the decision (annotation
  `sqlop.digitaldisruptors.tech/discard-stale-writes=<member>`); then
  `SET (ROLE = SECONDARY)` retried with backoff (2, 4, 8 s) for up to 60 s, gated on the legitimate
  primary showing the stale member CONNECTED (at most 20 s): 41104 is expected meanwhile (refused 2 s
  after OFFLINE, accepted 16 s after in the harness: an observation window, not a measured minimum);
  RESUME; verify from the legitimate primary over the settle interval, after which the bounded ladder
  of 3.5.2 takes over if it is not SYNCHRONIZED. Otherwise (epoch
  higher or equal, unreadable, more than two PRIMARY rows, or a FAILOVER a person ran by hand) the group
  stays Blocked (`TwoPrimaries`) with the address withdrawn, nothing sent, both epochs in the message,
  and the manual text says what works (OFFLINE, about 16-20 s, SET ROLE, about 5 s, RESUME).
- With U2, the returning replica is no longer a member; the operator runs `DROP AVAILABILITY GROUP [ag]` on it
  and handles the left-behind database copy (section 4.4, stale copy rule).
- The HADR endpoint is never restarted on a member that holds a primary. v0.46 restarts endpoints on both
  sides when it sees 41104 (`sqlserveravailabilitygroup_controller.go:1877-1950`, `internal/sqlutil/agscripts.go:185-197`).
  The endpoint is shared by every group on the instance [verified: prerequisites doc], so on a shared
  instance that stops replication for all ~57-85 groups for 3 s and, with REQUIRED 1, stalls their writes.
  Our escalation for a stuck group is per group: OFFLINE + SET ROLE, then REMOVE/re-add the replica. An
  endpoint restart is allowed only on a member with zero primaries (drain first), once per 10 minutes.

## 3.8 Network splits

| Split | What SQL does | What the operator does | Outcome |
|---|---|---|---|
| Member a cut off from b and c, still reaches API and operator | a's primaries: commits fail after 10 s (REQUIRED 1). b, c see a DISCONNECTED. | Probes to a succeed, peers report a DISCONNECTED. Fails over a's primaries (peers' view decides; a is reachable, so P4a: OFFLINE on a first). Groups with a secondary on a keep writing with their other secondary (Standard mode: Exposed). | Writes back on b/c in ~30-60 s [estimate]. a's fence agent reaches the API, so no self-kill. |
| Member a cut off from b only (a-c and b-c fine) | a's primaries keep committing with c. b's copies of those groups stop receiving log. | Peers disagree (c sees a CONNECTED): no failover. b's replicas of a-primary groups marked not promotable; a's replicas of b-primary groups likewise. Condition `PeerLinks=False`. | No customer impact; each affected group runs with one synchronous secondary until the link returns. |
| Member a cut off from the API server only | Replication fine. | a's Lease stops renewing. a's agent asks peers; they can renew; a self-fences (SIGKILL sqlservr). Operator then sees a dead and fails over. | A false failover of a's primaries, but no split brain. Accepted cost; alternative (no self-fence) would allow a stale-reads window in 3-replica mode. |
| Operator cut off from a only | Replication fine. | Probes fail; peers report CONNECTED -> no failover, `OperatorReachability=False`, alert. | No customer impact. |
| a fully isolated (no API, no peers, no operator) | a's commits fail after 10 s. | Peers report DISCONNECTED -> failover. a's agent cannot renew, cannot reach peers -> self-fence. | Same as node death. |
| Asymmetric (a -> b works, b -> a dropped) | Mirroring sessions break; treated as disconnected. | As the first row. | T15 checks. |
| API server down for everyone | Replication fine; nothing changes roles. | Leader Lease lost; operator stops acting (P1, P2 fail). Agents see peers also failing -> no self-fence. | Customers unaffected unless a member also dies; then no automatic failover until the API returns. Accepted. |
| Operator down (crash, rollout, node) | SQL keeps running; REQUIRED 1 keeps data safe. | Nothing acts. On restart the new leader reads every `transition` left non-null and resumes or rolls back each from its recorded step (all steps idempotent). | No automatic failover while the operator is down. Run the operator with 2 replicas (one leader) on non-SQL nodes to keep that window to the leader lease (~15 s). |

## 3.9 Residual risks (honest list)

1. **Stale reads.** Sessions already connected to a cut-off old primary may read data that is seconds old
   until the fence acts or the instance dies (~20 s). Writes are safe.
2. **Exposed periods.** While REQUIRED is 0 the group has one copy; losing it loses everything since the last
   log backup (at most 15 min). In the default three-replica mode this happens only when two members are out
   at once, or while a new group seeds its first secondary. Standard mode has such periods after every
   single member loss, drain or upgrade (section 7).
3. **[unverified] SQL behaviour this design depends on**: OFFLINE + FORCE_FAILOVER + SET ROLE on EXTERNAL
   groups (T01), write availability after a forced failover with REQUIRED 1 (T03), 57-85 groups on one
   instance (T27), basic groups on EXTERNAL with Standard edition on Linux (T28). If any fails, the design
   changes before production.
4. **Operator bugs.** The rule is only as good as the code. Mitigation: the state machine is small and
   table-driven (section 9), every transition step is a crash point in T08, and the generation write makes
   a second actor harmless.
5. **API server as a dependency for failover.** No automatic failover while it is down. Customers keep
   running on whatever primaries exist.
6. **Clock and timing.** The fence relies on the agent killing SQL within 10 s of losing the lease and the
   operator waiting 20 s. A paused node (VM freeze) that resumes after 25 s could serve stale reads for a
   moment before its agent notices. Writes are still fenced by REQUIRED (2 replicas) or by the peers having
   moved on (3 replicas: the other secondary was told SET ROLE = SECONDARY to the new primary).
