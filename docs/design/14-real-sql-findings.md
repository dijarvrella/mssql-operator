# 14. Real SQL Server findings (SQLOP-8)

Status: 2026-11-18, revised after the review of PR #17. Item SQLOP-8, issue #15.

## 14.0 How to read this document

**Environment.** Workflow `.github/workflows/sql-integration.yml` on GitHub-hosted `ubuntu-24.04`
runners (2 CPUs, 7.9 GB, ~13 GB free disk; three SQL Server instances per runner at 0.4-0.8 GB
resident each with `max server memory` 640 MB), SQL Server 2025 RTM-CU11 17.0.5065.9
(`mcr.microsoft.com/mssql/server@sha256:05644dad1266ca3d445d1e8f6d2ebb9a6a03df9a39376e0f7b48917356dca9d9`),
Enterprise Developer (three instances) and Standard Developer (two). Databases are small: 5 MB in
most cases, 150 MB in T01, 1 GB in LR. Single-host containers on one Docker bridge: no cluster, no
pod networking, no storage latency of a real tier.

**Evidence levels** (column "Level" below):
- **ASSERTED**: a test checks it and fails the job when it does not hold (test named).
- **RECORDED**: seen in the DMV tables / results of the named run, not checked by a test.
- **EXTRAPOLATED**: reasoned from recorded results beyond what was run (stated why).

**Runs cited.** Both are runs of commits in the landing history of PR #17; artifacts are kept 90
days from N on, and the key tables are copied into this document.

| Id | Run | Commit | Jobs |
|---|---|---|---|
| H | https://github.com/dijarvrella/mssql-operator/actions/runs/44239666531 | eb7ac9b | core, t03-three, t03-two, resync, failover-boundary, Standard (all green at the time; the core job's T01 XFAIL hid a write outage, 14.2 item 2) |
| N | https://github.com/dijarvrella/mssql-operator/actions/runs/44244193150 | eeb0dc1 | the matrix after the review: remedy-rate, stale-primary added (its core job FAILED on a harness bug in T01, fixed in 52bee47; its 1 GB LR case filled the disk, see C18) |
| N2 | RUN_N2_PLACEHOLDER | RUN_N2_COMMIT | the landing run of this PR |

Earlier exploratory runs (44219312407 ... 44235077160) were made from commits that were rebased
away; they are not cited. Results only those runs had were re-run in H or N. The fencing,
partial-partition and COPY_ONLY rejoin cases are in the follow-up PR #28 and its own runs.

## 14.1 Claims and their evidence

| # | Claim | Level | Test / evidence | Sample |
|---|---|---|---|---|
| C1 | Instance-set SQL works between real instances: master key, endpoint certificate, endpoint, peer certificates exchanged as CERTENCODED binaries (byte-equal on every member), peer logins with CONNECT; a third pass changes nothing; drift is repaired | ASSERTED | `TestSQLServerConfigureMember` (IS1), `TestSQLServerPeersBetweenInstances` (IS2) | H, N; E and S |
| C2 | Replacing a member's certificate while its peers hold live endpoint sessions: `DROP LOGIN` of the peer login does not fail, the member reconnects 0.1 s after switching its endpoint | RECORDED | IS3 | H, N (1 each) |
| C3 | The operator's TDS clients failed every statement silent for more than 5 s (`connection timeout=5` caps every read); JOIN takes 8-13 s | ASSERTED (a 7 s statement) | G1, IS1; unit tests of PR #26 | fixed on main (eb3f8eb) |
| C4 | The controller bootstraps around a 150 MB database and joins two replicas by automatic seeding; its snapshot query reports the seeding targets | ASSERTED | `TestSQLServerOperatorBootstrapJoinMove` (T01) | H, N |
| C5 | The planned move as coded promotes and loses no acknowledged write | ASSERTED (ledger check) | T01 | H: 0 of 494 lost |
| C6 | **The planned move as coded can stop all writes after Done**: in H the old primary AND the third replica were left suspended, the new primary refused every commit (msg 988), client outage 27.1 s | RECORDED (H); a FAIL of T01 from N on | T01 (outage limit 15 s) | H: 1 of 1 moves |
| C7 | The planned move as coded leaves the replica that took no part SUSPEND_FROM_PARTNER on the new primary while its own row says `is_suspended = 0`, and the next move to it is refused | ASSERTED from N on (exact signature, XFAIL SQLOP-6 #20) | T01 | N |
| C8 | After FORCE_FAILOVER with REQUIRED 1 and three replicas the new primary refuses commits with msg 988 until a secondary is resumed and SYNCHRONIZED; before that its database is inaccessible ~2-3 s (msg 983) | ASSERTED (988) from N on; RECORDED (983) | T03 three replicas | H, N: 3 variants each |
| C9 | When the primary is gone (killed, cut), both remaining secondaries report a readable own `last_hardened_lsn`, and the higher one holds every acknowledged write | ASSERTED from N on | T03 three replicas | H: values equal in 3 of 3; N |
| C10 | A killed and restarted primary comes back RESOLVING and never PRIMARY; with three replicas it became SECONDARY of the new primary by itself | RECORDED | T03b | H, N |
| C11 | An isolated old primary (REQUIRED 1, three replicas, network cut) acknowledges no write after the promotion | RECORDED (T03c); 9 cases in PR #28 (FN) | T03c, FN | H, N; PR #28 |
| C12 | Two replicas, old primary lost: the promoted database is inaccessible (msg 983) until `REMOVE REPLICA` (39.6-39.8 s in H); `REQUIRED = 0` did not help (bounded at 20 s, timed out) | RECORDED | T03-2b/c | H, N |
| C13 | Standard (Standard Developer) refuses `REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT` with msg 41199; the operator's Standard mode blocks at `SetRequiredFailed` | ASSERTED (XFAIL, exact 41199) | T01 Standard, T28 | H, N |
| C14 | After OFFLINE the old primary's `end_of_log_lsn` is lower than its own `last_hardened_lsn` (58000000591200003 < 58000000592000001 in H) | RECORDED | T01 events and tables | H (1 move) |
| C15 | A plain, non-forced FAILOVER on a SYNCHRONIZED target can leave two primaries, the target one epoch ahead (the 2026-10-01 state) | RECORDED | TR4, FB matrix | H: two primaries in TR4 and in 6 of 14 FB cases, including a fresh healthy three-replica group (FBa) |
| C16 | No DMV-checkable precondition separates the FAILOVER cases that demote from those that do not | RECORDED, weak | FB before-state tables | one run per case; the same case gave different results in an earlier run |
| C17 | The post-promotion step "SET (ROLE = SECONDARY), wait W, RESUME" resynchronizes a suspended replica; back to back (W = 0) it does not | RECORDED, rate measured | `TestSQLServerRemedyRate` (5 fresh groups per W) | N: W = 0 s: 0 of 5; W = 1, 2, 3, 5, 10 s: 5 of 5 each (30 fresh groups, 5 MB) |
| C18 | Rejoin keeping the left-behind copy (REMOVE REPLICA, RESTORE LOG WITH NORECOVERY, ADD REPLICA with manual seeding, JOIN, SET HADR AVAILABILITY GROUP) resynchronizes without a re-seed | RECORDED | RS7 (5 MB), LR (1 GB) | H: 16.0 s on 5 MB; 1 GB filled the runner disk in N; 500 MB: LR_PLACEHOLDER |
| C19 | Its time follows the log since the replica's position, not the database size, so a 67 GB database needs no full re-seed | EXTRAPOLATED from 5 MB and 1 GB | RS7, LR | nothing above 1 GB was run (runner disk) |
| C20 | A returned isolated old primary (still PRIMARY) refuses SET ROLE (41104); after OFFLINE it accepts SET ROLE once enough time has passed | RECORDED, threshold measured | `TestSQLServerStalePrimaryWait` | N: SET ROLE after OFFLINE + 2 s and + 4 s: 41104 (new primary still showed it DISCONNECTED); + 8, 12, 16 s: accepted; waiting until the new primary showed it CONNECTED: 4.2 s, accepted, SYNCHRONIZED. One sample per wait |
| C21 | On Enterprise, REQUIRED and OFFLINE are accepted without the `external_cluster` context; FAILOVER is not (msg 47104) | RECORDED | TR2, FBj | H |
| C22 | `SET (ROLE = SECONDARY)` on a healthy primary, and on a RESOLVING replica while nobody is PRIMARY, is refused (41104); FORCE_FAILOVER on the replica that went OFFLINE brings it back | RECORDED | TR1, TR3 | H |
| C23 | Host names longer than 15 characters are kept whole in `@@SERVERNAME` | RECORDED | L1 (Standard job) | H, N |

## 14.2 What the evidence contradicts in the design

1. **Operator TDS clients cut statements at 5 s** (C3). Fixed on main by PR #26.
2. **The planned move does not end with the replicas synchronized, and can stop all writes** (C6,
   C7). Root cause of the outage in H, from its DMV tables: right after the operator's `SET (ROLE =
   SECONDARY)` on the old primary a (04:51:54.5) a was SECONDARY with its database RECOVERING, and
   b's row for it NOT SYNCHRONIZING but not suspended; the operator's `ResumeSQL` on a (04:51:54.9)
   is guarded on a's own `is_suspended = 1`, which a did not show yet, so it did nothing; the move
   was Done at 04:51:55.7; when a's database finished recovery and re-handshaked with b (by
   04:52:17, with no statement from anyone, `sequence_number` 8589934596 -> 8589934598), b marked
   it SUSPEND_FROM_PARTNER. With the third replica also suspended, b had no synchronized secondary
   and refused every commit (988). In the earlier moves the old primary's recovery finished before
   the guarded RESUME, so the guard let it through: the operator's back-to-back SET ROLE + guarded
   RESUME races the old primary's database recovery. RR (C17) counts how often the operator's own
   statements left each replica behind.
3. **With REQUIRED 1 the new primary refuses commits until a secondary is resynchronized** (C8); the
   design's "writable at once" (3.6) holds only after that step works.
4. **Two replicas need REMOVE REPLICA after losing the primary** (C12); U1 (REQUIRED 0) does not help.
5. **Standard edition refuses REQUIRED** (C13): the commit-rule fence (P4c) does not exist there;
   only the instance fence (P4b) and the operator's refusal to promote while the old primary may be
   alive protect against a split brain on Standard.
6. **3.7 recovery of a returned isolated old primary needs a wait** (C20): SET ROLE straight after
   OFFLINE was refused (41104) in H's TR4 and T03-2c; in N it was refused after 2 and 4 s while the
   new primary still showed the old one DISCONNECTED, and accepted once it showed it CONNECTED.
7. **The old primary's `end_of_log_lsn` is not its log end** (C14); keep it evidence only (3.5.1).
8. **The non-forced FAILOVER is unsafe** (C15, C16): rejected (coordinator decision 2026-11-18).

## 14.3 Recommended sequences (for SQLOP-6)

Exit condition everywhere (the replica's own row lied, C7): on the **new primary**, for every other
replica, `connected_state_desc = CONNECTED`, `is_suspended = 0` and `synchronization_state_desc =
SYNCHRONIZED`. "Proven" means the step did what is stated in the named run, not that it does so in
every state.

**Planned move, three replicas, Enterprise (old a -> target b, third c).**

| Step | Statement | Verify before the next step | Status |
|---|---|---|---|
| 0 | none | on a: b and c CONNECTED, SYNCHRONIZED, not suspended; REQUIRED >= 1; same `sequence_number` | proven, T01 (H) |
| 1 | on a: `OFFLINE` | a RESOLVING (27 ms in H) | proven, H |
| 2 | none | b's own `last_hardened_lsn` >= c's (equal in H) | proven, H; C9 asserted from N |
| 3 | on b: `FORCE_FAILOVER_ALLOW_DATA_LOSS` | b PRIMARY (106 ms in H) | proven, H |
| 4 | on a and on c: `SET (ROLE = SECONDARY)`; wait W (>= 1 s); `ALTER DATABASE [db] SET HADR RESUME` without a local guard | exit condition from b's rows; repeat with longer W | C17: W = 0 failed 5 of 5, W >= 1 s succeeded 25 of 25 (N) |
| 5 | if step 4 keeps failing: rejoin keeping the copy (14.4) | exit condition | proven on 5 MB (H) and 1 GB (N) |
| 6 | publish b's address | — | operator |

**Unplanned failover, three replicas, Enterprise (primary a lost).**

| Step | Statement | Verify | Status |
|---|---|---|---|
| 1 | none | a fenced or demoted (design P4); b and c see a DISCONNECTED after the 10 s session timeout | recorded at +1 s and +12 s, T03b/c (H) |
| 2 | none | promote the secondary with the higher own `last_hardened_lsn` (both readable) | C9, asserted from N |
| 3 | on the target: `FORCE_FAILOVER_ALLOW_DATA_LOSS` | target PRIMARY; its database inaccessible ~2-3 s (983) | recorded, H |
| 4 | on the remaining secondary, at once: step 4 of the planned move | exit condition; commits refused (988) until then | C8, C17; PR #28: this step also keeps an isolated old primary from re-acquiring a partner |
| 5a | returned old primary that was restarted: it came back RESOLVING and became SECONDARY by itself; then step 4 | exit condition | recorded, T03b (H) |
| 5b | returned old primary that was only isolated (still PRIMARY): `OFFLINE`; wait until the new primary shows it CONNECTED (4.2 s in N); `SET (ROLE = SECONDARY)`; step 4 | exit condition | C20 (N: fixed waits of 2 and 4 s gave 41104, 8 s and more worked, one sample each) |
| 6 | if 4 or 5 fail: instance restart, then rejoin | exit condition | rejoin recorded (C18) |

Measured components of the time from losing the primary to the first acknowledged write (H, three
replicas): detection 10 s (session timeout); FORCE_FAILOVER 0.07-0.15 s; database recovery on the
target ~2-3 s; the corrected step until the first write 10.8-10.9 s in the T03 harness, which first
spends 10 s probing with no follow-up and 8 s after the operator's own follow-up, so its totals of
29.5-29.9 s from FORCE are upper bounds. The SQL-only total is not measured directly: EXTRAPOLATED
~18-26 s from the components. The operator's detection, the fence wait (P4b) and its reconcile
cadence come on top.

**Two replicas.** Planned: steps 1, 3, 4. Unplanned: FORCE_FAILOVER, then `REMOVE REPLICA ON a`
(39.6-39.8 s in H), writes at once; re-add a later (C12).

## 14.4 The suspended replica: remedies

One planned move per remedy, writer running, 5 MB database, all on one group in sequence (H):

| Remedy on the third replica | Result in H |
|---|---|
| wait 20 s, nothing | still suspended after 65 s |
| `SET HADR RESUME` on the new primary | still suspended after 45 s |
| unguarded `SET HADR RESUME` on the replica | still suspended after 46 s |
| `SET (ROLE = SECONDARY)` then `SET HADR RESUME` back to back | still suspended after 47 s |
| endpoint STOPPED / STARTED on the replica | not suspended, NOT SYNCHRONIZING after 51 s |
| `SET (ROLE = SECONDARY)`, wait 5 s, `SET HADR RESUME` | SYNCHRONIZED after 5.6 s |
| rejoin keeping the copy (RESTORE LOG WITH NORECOVERY) | SYNCHRONIZED after 16.0 s |
| rejoin with automatic seeding | SYNCHRONIZED after 19.3 s |

These are one sample each, and every remedy after a failed one ran on a group repaired by rejoin.
The repetition test RR (a fresh group per repetition, 5 per wait, after a move with the operator's
own statements) gives the rate in N:

| Wait W between SET ROLE and RESUME | Remedy succeeded (exit condition within 20 s) | Time from SET ROLE to SYNCHRONIZED |
|---|---|---|
| 0 s (back to back) | 0 of 5 | — |
| 1 s | 5 of 5 | 1.4-1.5 s |
| 2 s | 5 of 5 | 2.4 s |
| 3 s | 5 of 5 | 3.5-3.6 s |
| 5 s | 5 of 5 | 5.5-5.6 s |
| 10 s | 5 of 5 | 10.5 s |

In the same 30 moves the operator's own statements (OFFLINE, FORCE_FAILOVER, SET ROLE on the old
primary, guarded RESUME on the old primary and the third replica, sent back to back at harness
speed) left the old primary unsynchronized in 29 of 30 moves and the third replica in 30 of 30. The
remedy was applied to every replica the new primary showed not synchronized (both, in almost every
move). Level: RECORDED, n = 5 per W, 5 MB databases, one runner type; whether W depends on how much
the old primary has to recover (larger databases, work in flight at OFFLINE) is open (PR #28).

**Why the replica gets stuck** (error log of the third replica right after the promotion, recorded
in an exploratory run): when the new primary contacts it, the replica logs "Cannot join database
'...' to availability group '...'. The database has already joined the availability group." and
stays attached to the previous epoch; no recovery-fork or 35xxx message appeared in that window.
Microsoft documents only that after a forced failover "all secondary databases are suspended" and
"you must manually resume each suspended database individually on each secondary replica"
("Perform a forced manual failover of an availability group", section "Essential tasks after a
forced failover",
https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/perform-a-forced-manual-failover-of-an-availability-group-sql-server);
the Linux article's force-failover steps refer to that section
(https://learn.microsoft.com/en-us/sql/linux/sql-server-linux-availability-group-failover-ha).
Neither mentions the SET ROLE and the wait that the evidence needs on EXTERNAL groups.

**Large databases** (C18, C19): LR_TABLE_PLACEHOLDER

## 14.5 Plain FAILOVER (H, one run per case: RECORDED)

| Case | Result in H |
|---|---|
| TR4 / FBa three replicas, REQUIRED 1, healthy | **two PRIMARY** (a epoch 1, b epoch 2); target refused writes (988) |
| FBb two replicas, REQUIRED 1 | demoted; target wrote after 80 ms |
| FBc two replicas, REQUIRED 0 | **two PRIMARY** |
| FBd three replicas, REQUIRED 0 | demoted |
| FBe1 third replica suspended | **two PRIMARY** |
| FBe2 third replica cut | demoted |
| FBf old primary paused at FAILOVER | **two PRIMARY** |
| FBg1 old primary's endpoint stopped | **two PRIMARY**; the old primary acknowledged a write 0.81 s into the probe after FAILOVER |
| FBg2 old primary cut from its peers | **two PRIMARY** |
| FBh two replicas, REQUIRED 0, old primary restarted concurrently | demoted |
| FBh3 three replicas, REQUIRED 1, old primary restarted concurrently | demoted |
| FBi two replicas, REQUIRED 0, ten databases | refused, msg 41142; the old primary kept writing |
| FBi-h ten databases, old primary restarted concurrently | refused, msg 41142; nobody PRIMARY |
| FBj without `external_cluster` | refused, msg 47104 |
| FBk after two forced promotions | demoted |
| FBl after the third replica was re-added | demoted |

No acknowledged pre-FAILOVER write was missing on the target in any case. Recovery of the
two-primary state that worked in every FB case of H: SET ROLE on the stale primary (41104), OFFLINE,
wait 16 s, SET ROLE, RESUME. In an earlier exploratory run FBa, FBe1 and FBg2 demoted and FBi gave
two primaries instead of 41142: the outcome is not stable for the same before-state, which is why
C16 is weak and why the path is rejected rather than guarded.

## 14.6 Can `--allow-planned-moves` be enabled?

**No.** In H the move as coded ended in a 27 s total write outage (C6), and otherwise it leaves a
replica suspended while reporting Done (C7). Before the flag: the post-promotion step of 14.3 with
its exit condition implemented (SQLOP-6, PR #27), and T01 green here (it FAILS on a write outage and
is XFAIL only on the exact #20 signature, so it turns red when either changes). Outside SQL: the
client address switch on a real cluster, pod networking and NetworkPolicies, and T03 with the
fence agent.

## 14.7 The harness

`internal/sqltest` (pure parts unit-tested): Docker control of each instance (kill, stop, start,
pause, disconnect from and reconnect to the peer network while the tests still read it over the
control network), DMV recording per step (role, operational, connected and synchronization state,
`last_hardened_lsn`, `end_of_log_lsn`, `last_commit_lsn`, sequence number, REQUIRED, the primary's
view of each replica), seeding DMVs, error-log reading, a ledger writer and write probes, and the
evidence report. When it runs: full matrix on `workflow_dispatch`, on pull requests labelled
`sql-integration`, and nightly when main changed; a one-instance smoke job on pull requests that
touch the SQL code paths. Variables for other tests: `SQLOP_TEST_SQL_PORT=14333`,
`SQLOP_TEST_SQL_PASSWORD_FILE` (member a on 127.0.0.1), `SQLOP_ITEST_SHARED_PATH=/var/opt/mssql/shared`
(a volume in every SQL container), and with the `old_tier` input a fourth instance `sqlop-old-0` on
127.0.0.1:14334 (`SQLOP_ITEST_OLD_TIER_CONTAINER`, `SQLOP_TEST_SQL_PORT_OLD`).

## 14.8 Follow-up results (PR #28): fencing, partial partition, COPY_ONLY rejoin

Runs of the follow-up branch before it was re-based onto this document's landing commit; re-run on
the new base before #28 lands.

**Isolated old primary, REQUIRED 1, three replicas (FN1-FN9, run 44238752070: one run, 9 cases).**
Writer committing one row per transaction on the old primary; the old primary cut off by an
endpoint stop, a network disconnect or a pause; FORCE_FAILOVER on a secondary 0, 2 or 15 s after
the cut; `session_timeout` 10 s; the remaining secondary pointed at the new primary at once.
RECORDED: after the cut took effect the old primary acknowledged no write in any of the 9 cases;
the only acknowledgement after the start of a cut was a commit in flight during the ~2 s `ALTER
ENDPOINT ... STOPPED`, present on the new primary; promotion at 0, 2 or 15 s made no difference.

**Partial partition (a <-> b cut, a <-> c up; PP, run 44243390929: one run per case, cut verified
in effect).** Writer on a, three replicas, REQUIRED 1.

| Case | What was measured |
|---|---|
| PP1/PP3: promote b while c still serves a (no fence) | a acknowledged 29 writes in the 12 s after the cut and **227 after b was promoted**; lost count on b **not measured** (the lookup was refused with 988; fixed, rerun pending) |
| PP2: SUSPEND on c, then promote the more advanced copy | a's last acknowledgement 0.08 s after the SUSPEND (one in flight), none after; c was more advanced and promoted; lost count not measured (same lookup problem) |
| PP4a: SET (ROLE = SECONDARY) on c | accepted, no effect: a acknowledged 348 more writes |
| PP4b: OFFLINE on the secondary c, then promote the more advanced copy | a's last acknowledgement 0.11 s after the OFFLINE; c promoted; 0 acknowledged writes missing on c |

Repetitions (PR1-PR10: SUSPEND and OFFLINE on c, five each, delays 0.5-20 s), fence durability
across a restart of c (FD1/FD2) and the remedy rate on a 1 GB database with writes in flight (RL)
are in progress.

**COPY_ONLY rejoin (RS, run 44241585296: one run per variant).** A log backup, copy-only or
regular, starts where the last REGULAR log backup ended. With no regular log backup since before
the move, the copy-only tail alone restored and the replica was SYNCHRONIZED after 16 s; with a
regular backup after the replica's position the copy-only one alone was refused (4305) and the
regular backup(s) containing the replica's LSN, then the copy-only tail, restored (16 s and 23 s).
msdb shows the copy-only backups flagged and the regular chain unbroken.
