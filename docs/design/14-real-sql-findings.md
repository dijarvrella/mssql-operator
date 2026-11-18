# 14. Real SQL Server findings (SQLOP-8)

Status: 2026-11-18. CONFIRMED below means seen in the named runs; IN PROGRESS means the harness
case exists and its result is not complete yet.
Item SQLOP-8, issue #15.

Environment: workflow `.github/workflows/sql-integration.yml` on GitHub-hosted `ubuntu-24.04`
runners (2 CPUs, 7.9 GB; three SQL Server instances fit at 0.4-0.8 GB each with `max server memory`
640 MB), SQL Server 2025 RTM-CU11 17.0.5065.9
(`mcr.microsoft.com/mssql/server@sha256:05644dad1266ca3d445d1e8f6d2ebb9a6a03df9a39376e0f7b48917356dca9d9`),
Enterprise Developer (three instances per job) and Standard Developer (two). Each job's summary
holds the DMV table of every step; its artifact holds `evidence.jsonl`, the SQL error logs and the
test logs. Run N below means the workflow run in this table.

| Run | Commit | Link |
|---|---|---|
| 2 | 1f0a6fc | https://github.com/dijarvrella/mssql-operator/actions/runs/44219312407 |
| 4 | a7010c2 | https://github.com/dijarvrella/mssql-operator/actions/runs/44223843697 (Standard job) |
| 5 | 5022edd | https://github.com/dijarvrella/mssql-operator/actions/runs/44225792820 |
| 6 | a3979b8 | https://github.com/dijarvrella/mssql-operator/actions/runs/44229857085 |
| 7 | f5101a4 | https://github.com/dijarvrella/mssql-operator/actions/runs/44231864816 |
| 8 | e45234f | https://github.com/dijarvrella/mssql-operator/actions/runs/44233465469 |
| 9 | c8252a3 | https://github.com/dijarvrella/mssql-operator/actions/runs/44235077160 |

## 14.1 Plain summary

**What works (confirmed).**
- Instance-set SQL between real instances: master key, endpoint certificate, endpoint, peer
  certificates exchanged as `CERTENCODED` binaries (byte-equal everywhere), peer logins with
  CONNECT; a third pass changes nothing; drift is repaired. Replacing a member's certificate while
  peers hold live endpoint sessions works: `DROP LOGIN` of the peer login does not fail with a
  session open, and the member reconnects 0.1 s after switching its endpoint (IS1-IS3, runs 2-8).
- The operator's controller (real Reconciler against envtest) bootstraps an EXTERNAL group around
  a 150 MB database and joins two replicas by automatic seeding in 29 s; the seeding result set of
  its snapshot query reports both targets while they seed (T01, runs 5 and 7).
- **The planned move as coded promotes correctly and loses nothing**: OFFLINE 15-22 ms,
  FORCE_FAILOVER 15-23 ms, move complete in 5.4-6.4 s, 0 of 305 acknowledged writes lost (T01).
- OFFLINE takes effect at once (old primary RESOLVING / OFFLINE / DISCONNECTED within 0.1 s), and
  right after it all three replicas report the **same** `last_hardened_lsn` (58000000578400001 on
  a, b and c in run 7): the secondary-to-secondary comparison of 3.5.1 is meaningful.
- A killed and restarted primary comes back RESOLVING and never PRIMARY (T03b, runs 5-8).
- An isolated old primary (cut from both peers, REQUIRED 1, three replicas) acknowledges no write
  after the target is promoted: its commits hang until the client times out (T03c, runs 5-8).
- `sequence_number` carries the epoch in its high 32 bits (4294967306 = 1:10 -> 8589934594 = 2:2
  after FORCE_FAILOVER).
- Host names longer than 15 characters are kept whole in `@@SERVERNAME` (L1, run 4).

**What the evidence contradicts.** Each item: what happened, error numbers, runs.
1. **Operator TDS clients cut every statement at 5 s** (`connection timeout=5` is applied by
   go-mssqldb to every read). JOIN takes 8-13 s, so the controller blocked the group `JoinFailed`
   (run 2). Fixed on main by PR #26 (eb3f8eb): the per-read cap stays, because the context alone
   does not end go-mssqldb's login phase (a frozen instance would hang a call forever), but it is
   now each call's own bound plus 5 s.
2. **After FORCE_FAILOVER the replica that took no part in the move stays suspended, and the
   operator neither fixes nor notices it.** The new primary shows it `SUSPEND_FROM_PARTNER`,
   NOT SYNCHRONIZING, while the replica's own row says `is_suspended = 0`; `ResumeSQL` is guarded on
   that own row, so it does nothing. The controller reports the move Done, and the next move is
   refused ("member c is not a connected, SYNCHRONIZED, not suspended secondary") (T01, runs 5 and
   7). The group silently runs on two copies. Remedies measured in 14.4.
3. **With REQUIRED 1 the new primary refuses commits (msg 988, "lacks a quorum of nodes for high
   availability") until a secondary is resumed and SYNCHRONIZED**; right after FORCE_FAILOVER its
   database is not even accessible for 10 s+ without a follow-up (msg 983) (T03, runs 5-8). "Writable
   at once" (3.6) holds only once the follow-up works.
4. **Two replicas, old primary lost: the promoted database stays inaccessible (msg 983, "not in the
   PRIMARY or SECONDARY role") until the lost replica is removed.** `REQUIRED = 0` does not help: on
   Enterprise the statement itself blocked (90 s in run 2, 20 s bound later); `REMOVE REPLICA` then
   takes 33-60 s and the next write succeeds at once (variant U2) (T03-2b/c, runs 2-8).
5. **Standard edition refuses `REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT` with msg 41199** ("not
   supported by this edition") on every statement (Standard Developer 17.0.5065.9). The operator's
   Standard mode blocks every group at `SetRequiredFailed` (T01 Standard, runs 4-6). The commit-rule
   fence (P4c) does not exist on Standard; nothing in SQL Server stops a cut-off old primary from
   committing alone once its partner is marked disconnected. What still protects against a split
   brain on Standard: only the instance fence (fence agent, P4b) and the operator's refusal to
   promote while the old primary may be alive. CREATE ... BASIC on EXTERNAL, JOIN, OFFLINE,
   FORCE_FAILOVER and SET ROLE work (T28, runs 4-5).
6. **3.7 recovery of a returned isolated old primary is timing-dependent.** It comes back still
   PRIMARY; `SET (ROLE = SECONDARY)` -> 41104; OFFLINE -> RESOLVING; SET ROLE 2 s after OFFLINE ->
   41104 (run 5), but 16 s after OFFLINE -> ok, then RESUME -> SYNCHRONIZED without a re-seed (runs 6
   and 7, three replicas). On two replicas after U2 (the replica removed) it stays RESOLVING and
   SET ROLE gives 41104: it must be re-added. A restart of the instance also brought a killed
   primary back as SECONDARY by itself (T03b). Data on a returned old primary is made consistent by
   SQL Server's own catch-up ("rolls back any log records that were never committed on the new
   primary", Microsoft, quoted in 14.5); it was SYNCHRONIZED again in every three-replica case.
7. **`end_of_log_lsn` of the old primary after OFFLINE is LOWER than its own `last_hardened_lsn`**
   (58000000577600003 < 58000000578400001, run 7; the same in run 5), so it must not be read as the
   old primary's log end. The as-built rule (3.5.1: evidence only) is right.
8. **A plain, non-forced FAILOVER on a SYNCHRONIZED target can leave two primaries** (the 2026-10-01
   state) even on a healthy three-replica group: in run 8 (RS-F1) the old primary stayed PRIMARY at
   epoch 8 while the target became PRIMARY at epoch 9, and no write reached the target in 30 s. On a
   fresh group the same statement demoted the old primary cleanly (TR4, run 7). The boundary matrix
   (14.6, run 9) found two primaries in five situations, one with a write accepted by the old
   primary after the promotion, and no DMV-checkable precondition: the non-forced path is rejected.
9. On Enterprise both `REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT` and OFFLINE were accepted
   WITHOUT the `external_cluster` session context (TR2, run 7). `SET (ROLE = SECONDARY)` on a
   healthy primary, and on a RESOLVING replica while nobody is PRIMARY, is refused with 41104 (TR1,
   TR3). FORCE_FAILOVER on the replica that went OFFLINE brings it back (TR3).

**What it means.** The statement core of the planned move is sound and fast (SQL work well under a
second; the 5.4-6.4 s client outage of T01 was entirely the operator's address withdrawal across six
reconciles, all 26-29 failed writes were "no address published"). What is missing is the follow-up
after every forced promotion: each other replica must be brought back and verified from the new
primary's view, otherwise the group runs on fewer copies than the operator believes, and with
REQUIRED 1 the next failure stops writes. Unplanned failover with two replicas needs REMOVE
REPLICA. Standard mode cannot work as designed.

## 14.2 Recommended changes, most important first

1. **Every promotion (planned and unplanned) ends with a verified re-synchronization step**
   (move.go `demoteOld` / `StepResume`; design 3.5 and 3.6 step 5). Evidence: items 2 and 3.
   Sequence in 14.3. The move is Done only when the exit condition there holds.
2. **Do not use the non-forced FAILOVER**; keep OFFLINE + FORCE_FAILOVER, and detect two primaries
   (recover: OFFLINE on the stale one, wait, SET ROLE, RESUME). Evidence: item 8, 14.6.
3. **Two-replica unplanned failover = U2 (REMOVE REPLICA)**, with 30-60 s for the statement in the
   budget; drop U1. Evidence: item 4.
4. **Standard mode**: drop it, or redesign its write fence without REQUIRED. Evidence: item 5.
5. **3.7 returned old primary**: OFFLINE, wait until the new primary shows it CONNECTED (16 s
   sufficed), then SET ROLE, then the resync step; escalate to an instance restart, then to rejoin.
   Evidence: item 6.
6. Treat the old primary's `end_of_log_lsn` as evidence only (keep 3.5.1). Evidence: item 7.
7. Do not rely on the `external_cluster` context being enforced; keep sending it (harmless).

## 14.3 Recommended sequences (for SQLOP-6)

Exit condition used everywhere (the replica's own row lied in item 2): on the **new primary**,
`sys.dm_hadr_availability_replica_states.connected_state_desc = CONNECTED` and, in
`sys.dm_hadr_database_replica_states` for that replica, `is_suspended = 0` and
`synchronization_state_desc = SYNCHRONIZED`.

**Planned move, three replicas, Enterprise (old a -> target b, third c).**

| Step | Statement | Verify before the next step | Status |
|---|---|---|---|
| 0 | none | on a: b and c CONNECTED, SYNCHRONIZED, not suspended; REQUIRED >= 1; same `sequence_number` on a, b, c | proven (T01, runs 5, 7) |
| 1 | on a: `OFFLINE` | a reports RESOLVING (took < 0.2 s) | proven (runs 5-8) |
| 2 | none | b's own `last_hardened_lsn` >= c's (equal in every run) | proven (runs 5, 7) |
| 3 | on b: `FORCE_FAILOVER_ALLOW_DATA_LOSS` | b reports PRIMARY | proven (runs 5-8) |
| 4 | on a: `SET (ROLE = SECONDARY)`, then unguarded `ALTER DATABASE [db] SET HADR RESUME` | b sees a CONNECTED / SYNCHRONIZED / not suspended; b accepts writes (1.3-5.5 s from step 1) | proven (RS, run 8) |
| 5 | on c: `SET (ROLE = SECONDARY)`; wait 5 s; `ALTER DATABASE [db] SET HADR RESUME`; repeat up to 3 times with longer waits | b sees c CONNECTED / SYNCHRONIZED / not suspended (5.6 s and 5.4 s, first round) | proven (RS6, runs 8 and 9) |
| 6 | if step 5 fails: rejoin c keeping its copy (14.4), else with a fresh seed | as step 5 | proven (RS7/RS8, run 9) |
| 7 | publish b's address | — | operator, not SQL |

**Unplanned failover, three replicas, Enterprise (primary a lost, b and c remain).**

| Step | Statement | Verify | Status |
|---|---|---|---|
| 1 | none | a fenced or demoted (design P4); b and c show the lost primary DISCONNECTED after the 10 s session timeout | CONFIRMED: DMVs at +1 s (still CONNECTED/SYNCHRONIZED) and +12 s (DISCONNECTED / NOT SYNCHRONIZING) for kill and network cut (T03b/c, runs 5-9) |
| 2 | none | promote the secondary with the higher own `last_hardened_lsn`; when the primary is simply gone (killed or cut) the two secondaries reported **equal** values in every run (e.g. 48000003128800001 on both, run 9), so the comparison is meaningful | CONFIRMED (T03b/c, runs 5-9) |
| 3 | on the target: `FORCE_FAILOVER_ALLOW_DATA_LOSS` | target PRIMARY (74-150 ms); its database is inaccessible (msg 983) for ~2-3 s while it recovers ("Recovery completed ... in 3 second(s)" in its error log, run 9) | CONFIRMED |
| 4 | on the remaining secondary: `SET (ROLE = SECONDARY)`, wait 5 s, `SET HADR RESUME`; verify from the new primary; repeat with longer waits | new primary sees it SYNCHRONIZED, not suspended; then commits succeed (msg 988 "lacks a quorum" until then, REQUIRED 1) | CONFIRMED in T03 (all variants, runs 6-9) and RS6 (runs 8-9) |
| 5a | returned old primary that was **restarted**: it comes back RESOLVING and with three replicas became SECONDARY of the new primary by itself; then step-4 statements on it | new primary sees it SYNCHRONIZED | CONFIRMED (T03b, runs 5-9; RESOLVING -> SECONDARY within 30 s) |
| 5b | returned old primary that was only **isolated**: it is still PRIMARY (its own row even says SYNCHRONIZED/HEALTHY) and refuses `SET (ROLE = SECONDARY)` with 41104; send `OFFLINE`, wait until the new primary shows it CONNECTED (16 s was enough), `SET (ROLE = SECONDARY)`, then step-4 statements | new primary sees it SYNCHRONIZED; no re-seed was needed | CONFIRMED (runs 6, 7, 9); SET ROLE 2 s after OFFLINE gave 41104 (run 5) |
| 6 | if 4 or 5 fail: rejoin keeping the copy (14.4), else fresh seed | as step 4 | CONFIRMED (RS7/RS8, run 9) |

Measured time from the loss of the primary to the first acknowledged write on the new primary.
The harness spends fixed time in probes (it waits 12 s for the session timeout, probes 10 s with
no follow-up and 8 s after the operator's own follow-up before the corrected step), so the
components are given separately (three replicas, runs 7-9, all three triggers alike):

| Component | Killed (SIGKILL) | Network cut | Old primary reachable, demoted with OFFLINE |
|---|---|---|---|
| detection: secondaries see the primary DISCONNECTED | 10 s session timeout (seen at +12 s) | 10 s (seen at +12 s) | not needed (OFFLINE 0.1 s) |
| FORCE_FAILOVER statement | 0.07-0.15 s | 0.07-0.15 s | 0.1 s |
| promoted database recovering (983) | ~2-3 s | ~2-3 s | ~2-3 s |
| ladder on the remaining secondary until the first write | 5-11 s | 5-11 s | 1-5 s (the old primary resyncs first) |
| **total achievable, SQL only** | **~18-26 s** | **~18-26 s** | **~1-6 s** (RS, OFFLINE to first write 0.9-5.5 s) |

The operator's own detection (3 failed probes), the fence wait (P4b, ~20 s) and its reconcile
cadence come on top for the unplanned cases; a frozen primary (docker pause) is in the boundary
matrix (14.6).

**Two replicas.** Planned: steps 1, 3, 4 (no third replica). Unplanned: FORCE_FAILOVER, then
`REMOVE REPLICA ON a` (30-60 s), writes resume at once; a is re-added and re-seeded later (proven,
T03-2b/c runs 2-8).

## 14.4 The third replica: remedies measured (RS, runs 7-9)

After a planned move in move.go's order the third replica is left `SUSPEND_FROM_PARTNER` on the
new primary. One move per remedy, writer running, 5 MB database:

| Remedy on the third replica | Result | Writer failures |
|---|---|---|
| wait 20 s, nothing | still suspended after 65 s | 0 |
| `SET HADR RESUME` on the new primary | still suspended after 45 s | 0 |
| unguarded `SET HADR RESUME` on the replica | still suspended after 45 s | 0 |
| `SET (ROLE = SECONDARY)` then `SET HADR RESUME` at once | still suspended after 46 s (runs 7, 8) | 0 |
| endpoint STOPPED / STARTED on the replica | not suspended, but NOT SYNCHRONIZING after 51 s | 0 |
| `SET (ROLE = SECONDARY)`, wait 5 s, `SET HADR RESUME` | **SYNCHRONIZED after 5.6 s** (run 8) | 0 |
| rejoin: REMOVE REPLICA, DROP AG + DROP DATABASE on the replica, ADD REPLICA, JOIN, automatic seeding | SYNCHRONIZED after 15.8-16.1 s | 0 |

| rejoin keeping the copy: REMOVE REPLICA; DROP AVAILABILITY GROUP on the replica (its database stays RESTORING); BACKUP LOG on the primary to a shared path; RESTORE LOG ... WITH NORECOVERY on the replica; ADD REPLICA ... SEEDING_MODE = MANUAL; JOIN; `ALTER DATABASE [db] SET HADR AVAILABILITY GROUP = [ag]` | **SYNCHRONIZED after 20 s**, the RESTORE LOG onto the left-behind copy succeeded (run 9) | 0 |

So for large databases (up to 67 GB) a stuck replica does not need a full re-seed: one log backup
since its last hardened point restored WITH NORECOVERY reattaches its copy (proven on 5 MB; the
time scales with the log, not the database). Rejoin sequence with its checks: (1) the primary
sees the replica suspended or not synchronizing after the SET ROLE/wait/RESUME ladder; (2) REMOVE
REPLICA on the primary, check the replica's row is gone; (3) DROP AVAILABILITY GROUP on the replica,
check its database is RESTORING (if it is ONLINE the copy is not reusable: drop it and seed); (4)
BACKUP LOG on the primary; (5) RESTORE LOG WITH NORECOVERY on the replica (failure means the chain
does not fit: drop the copy and use automatic seeding); (6) ADD REPLICA with manual seeding, JOIN,
SET HADR AVAILABILITY GROUP on the replica; (7) exit condition from the primary's view.

**Why the replica gets stuck** (error logs, run 9). On the new primary b, right after promotion:
"changing roles from RESOLVING to PRIMARY", then b connects to c and starts an operation for the
database on c. On c, at the same moment: "Cannot join database 'OMS_ItestRS' to availability
group 'AG_OMS_ItestRS'. The database has already joined the availability group." c's database
stays attached to the previous epoch (its own row keeps the old `sequence_number` right after the
promotion, run 7) and the new primary marks it SUSPEND_FROM_PARTNER. No recovery-fork or 35xxx error
was logged in this window. A SET (ROLE = SECONDARY) followed, after a few seconds, by RESUME lets
the replica re-handshake with the new primary; issued back to back it does not. This is a
consequence of FORCE_FAILOVER_ALLOW_DATA_LOSS itself (Microsoft: all secondary databases are
suspended after a forced failover); the non-forced FAILOVER is not an alternative (item 8, 14.6),
and in run 9 a clean non-forced FAILOVER left the third replica NOT SYNCHRONIZING as well (RS-F1),
after which the next FAILOVER was refused with msg 41142.

## 14.5 Microsoft on forced failover

"Perform a forced manual failover of an availability group", section "Essential tasks after a
forced failover": "After a forced failover, all secondary databases are suspended." "You must
manually resume each suspended database individually on each secondary replica." "The secondary
database rolls back any log records that were never committed on the new primary database."
(https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/perform-a-forced-manual-failover-of-an-availability-group-sql-server).
The Linux article's force-failover steps refer to that section and add nothing for EXTERNAL
groups (https://learn.microsoft.com/en-us/sql/linux/sql-server-linux-availability-group-failover-ha).
Neither mentions that a RESUME may need a preceding `SET (ROLE = SECONDARY)` and a wait, which is
what the evidence shows on EXTERNAL groups.

## 14.6 Plain FAILOVER boundary (run 9, CONFIRMED)

`ALTER AVAILABILITY GROUP [ag] FAILOVER` (non-forced, with the `external_cluster` context) on a
SYNCHRONIZED target, writer on the old primary, one fresh group per case (`TestSQLServerFailoverBoundary`).
"Third" = the replica that took no part.

| Case | Result | Old primary after | Writes | Recovery that worked |
|---|---|---|---|---|
| FBa 3 replicas, REQUIRED 1, healthy | demoted, one epoch | SECONDARY | target 0.11 s; old refused (976) | third NOT SYNCHRONIZING: SET ROLE / wait / RESUME |
| FBb 2 replicas, REQUIRED 1, healthy | demoted, all SYNCHRONIZED | SECONDARY | target 0.18 s | none needed |
| **FBc 2 replicas, REQUIRED 0, healthy** | **two PRIMARY**: old epoch 1, target epoch 2 | PRIMARY (writes time out) | target refused (983) | SET ROLE on old -> 41104; OFFLINE, 16 s, SET ROLE ok, RESUME |
| FBd 3 replicas, REQUIRED 0, healthy | demoted | SECONDARY | target 0.09 s | third stuck, ladder |
| FBe1 third replica suspended | demoted | SECONDARY | target 0.10 s | ladder |
| FBe2 third replica cut off | demoted | SECONDARY | target 0.24 s | ladder |
| **FBf old primary paused (docker pause) at FAILOVER** | **two PRIMARY** (old epoch 1, target epoch 2) | PRIMARY | target refused (988) | 41104, then OFFLINE / 16 s / SET ROLE ok |
| **FBg1 old primary's endpoint stopped** | **two PRIMARY** | PRIMARY and **accepted a write 0.47 s after the FAILOVER** | target refused (988) | 41104, then OFFLINE / 16 s / SET ROLE ok |
| FBg2 old primary cut from its peers | demoted | SECONDARY | target 0.19 s | ladder |
| FBh 2 replicas, REQUIRED 0, old primary restarted concurrently (the incident's timing) | demoted, all SYNCHRONIZED | SECONDARY | target 0.19 s | none needed |
| FBh3 same with 3 replicas, REQUIRED 1 | demoted | SECONDARY | target 0.12 s | ladder |
| **FBi 2 replicas, REQUIRED 0, ten databases** | **two PRIMARY** | PRIMARY | target refused (983) | 41104, then OFFLINE / 16 s / SET ROLE ok |
| FBi-h ten databases, old primary restarted concurrently | FAILOVER refused, msg 41142 | RESOLVING, nobody PRIMARY | none | ladder |
| FBj without the `external_cluster` context | refused, msg 47104 ("EXTERNAL cluster type") | PRIMARY, unchanged | old 0.10 s | none needed |
| FBk after two forced promotions | demoted | SECONDARY | target 0.11 s | ladder |
| FBl after the third replica was re-added | demoted | SECONDARY | target 0.15 s | ladder |
| RS-F1, run 8: 3 replicas, REQUIRED 1, healthy, long history | **two PRIMARY** | PRIMARY | none on the target in 30 s | (not recovered in that run) |

What it means: the non-forced FAILOVER left two primaries in five situations, including a
completely healthy two-replica group with REQUIRED 0 (FBc) and a healthy three-replica group with a
long history (RS-F1), and once the old primary even acknowledged a write after the target was
promoted (FBg1). The before-state DMVs of FBc and RS-F1 were indistinguishable from the cases that
demoted, so **no precondition checkable from the DMVs was found**; the non-forced path is rejected
(coordinator decision 2026-11-18). Where it demoted, the third replica was left NOT SYNCHRONIZING
exactly as after FORCE_FAILOVER, so it saves no recovery step either. The two-primary state is the
2026-10-01 incident; it is recovered by OFFLINE on the stale primary, a wait until the new primary
sees it CONNECTED (16 s here), SET (ROLE = SECONDARY), RESUME. In every case no acknowledged write
from before the FAILOVER was missing on the target. Without the session context FAILOVER is refused
(47104), unlike REQUIRED and OFFLINE (item 9).

## 14.7 Can `--allow-planned-moves` be enabled?

**No, not yet.** The statements promote correctly and lose nothing, but move.go leaves the third
replica suspended while reporting Done, so a second move is refused and the group has one fewer
copy than recorded. Before the flag: 14.2 item 1 implemented, and T01 green in this workflow (it
fails today, by design of the test, on exactly this). Still missing outside SQL: the client address
switch on a real cluster (EndpointSlice to the new pod IP, the clients' reconnect), pod networking
and NetworkPolicies between members, and T03 on a cluster with the fence agent.

## 14.8 Cases and results

See the "case / result / key numbers" table in each job summary; the cases are:

| Case | Kind | Run 8 result |
|---|---|---|
| IS1 ConfigureMember on one instance | PASS/FAIL | PASS (7 s statement ok after the fix) |
| IS2 certificate exchange between instances | PASS/FAIL | PASS |
| IS3 certificate replacement under live sessions | OBSERVATION | DROP LOGIN ok, reconnect 0.1 s |
| G1 single-replica group, snapshot, idempotence, shared backup volume | PASS/FAIL | PASS |
| T01 operator bootstrap, joins, planned moves | PASS/FAIL | FAIL: third replica left suspended, second move refused (item 2) |
| TenantLogin (from SQLOP-7) | PASS/FAIL | PASS |
| Resource Governor tests (from SQLOP-14) | PASS/FAIL | FAIL: "connection failed" from LoginProbe, not interference (cause open, owner) |
| T03 three replicas a/b/c | OBSERVATION | first write ~11 s after the corrected step (harness waits); 0 lost |
| T03-2 two replicas a/b/c | OBSERVATION | 983 until REMOVE REPLICA (33-60 s); 0 lost |
| T28 Standard basic group | OBSERVATION | REQUIRED refused 41199; rest works |
| TR1-TR5 traps | OBSERVATION | see items 8, 9 |
| RS1-RS7, RS-F | OBSERVATION | 14.4; item 8 |

## 14.9 The harness

`internal/sqltest` (no build tag): Docker control of each instance (kill, stop, start, pause,
disconnect from and reconnect to the peer network while the tests still reach it over the control
network), DMV recording per step (role, operational, connected and synchronization state,
`last_hardened_lsn`, `end_of_log_lsn`, `last_commit_lsn`, sequence number, REQUIRED, and the
primary's view of each replica), seeding DMVs, error-log reading, a ledger writer and write probes,
and the evidence report (log lines, JSON lines, markdown). Tests behind the build tag `sqlserver`
in `internal/instanceset` and `internal/group`. Workflow variables for other tests:
`SQLOP_TEST_SQL_PORT=14333` and `SQLOP_TEST_SQL_PASSWORD_FILE` (member a on 127.0.0.1),
`SQLOP_ITEST_SHARED_PATH=/var/opt/mssql/shared` (a volume mounted in every SQL container), and with
the `old_tier` workflow input a fourth instance `sqlop-old-0` on 127.0.0.1:14334
(`SQLOP_ITEST_OLD_TIER_CONTAINER`, `SQLOP_TEST_SQL_PORT_OLD`).
