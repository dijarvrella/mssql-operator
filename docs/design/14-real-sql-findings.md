# 14. Real SQL Server findings (SQLOP-8)

Status: 2026-11-18, revised after the review of PR #17. Item SQLOP-8, issue #15.

## 14.0 How to read this document

**Environment.** Workflow `.github/workflows/sql-integration.yml` on GitHub-hosted `ubuntu-24.04`
runners (2 CPUs, 7.9 GB, ~13 GB free disk; three SQL Server instances per runner at 0.4-0.8 GB
resident each with `max server memory` 640 MB), SQL Server 2025 RTM-CU11 17.0.5065.9
(`mcr.microsoft.com/mssql/server@sha256:05644dad1266ca3d445d1e8f6d2ebb9a6a03df9a39376e0f7b48917356dca9d9`),
Enterprise Developer (three instances) and Standard Developer (two). Databases are small: 5 MB in
most cases, 150 MB in T01, 520 MB in LR (a 1 GB attempt filled the runner disk and produced no result). Single-host containers on one Docker bridge: no cluster, no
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
| R2 | https://github.com/dijarvrella/mssql-operator/actions/runs/44246701128 | 2734008 | T01 failed with a write outage; source of the old primary's error-log timeline (14.2) |
| N3 | https://github.com/dijarvrella/mssql-operator/actions/runs/44248535460 | 8904a16 | the matrix with T01 in its own part (T01 XFAIL on the exact #20 signature in this run; resync job not started, runner refusal; remedy-rate-1 INCOMPLETE on a JOIN race, msg 41180) |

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
| C6 | **The planned move as coded can stop all writes after Done**: the old primary AND the third replica left suspended, the new primary refuses every commit (msg 988); client outage measured once at 27.1 s (H) | RECORDED; a FAIL of T01 from N on | T01 (outage limit 15 s) | write outage in 2 of the last 3 runs at controller speed (R2 and #28's run 44246857446; not in N3); 27.1 s is one measurement (H) |
| C7 | The planned move as coded leaves the replica that took no part SUSPEND_FROM_PARTNER on the new primary while its own row says `is_suspended = 0`, and the next move to it is refused | ASSERTED (exact signature; the test FAILS naming "KNOWN DEFECT #20") | T01 | N, N3 |
| C8 | After FORCE_FAILOVER with REQUIRED 1 and three replicas the new primary refuses commits with msg 988 until a secondary is resumed and SYNCHRONIZED; before that its database is inaccessible ~2-3 s (msg 983) | ASSERTED (988) from N on; RECORDED (983) | T03 three replicas | H, N: 3 variants each |
| C9 | When the primary is gone (killed, cut), both remaining secondaries report a readable own `last_hardened_lsn`, and the higher one holds every acknowledged write | ASSERTED from N on | T03 three replicas | H: values equal in 3 of 3; N |
| C10 | A killed and restarted primary comes back RESOLVING and never PRIMARY; with three replicas it became SECONDARY of the new primary by itself | RECORDED | T03b | H, N |
| C11 | An isolated old primary (REQUIRED 1, three replicas, network cut) acknowledges no write after the promotion | RECORDED (T03c); 9 cases in PR #28 (FN) | T03c, FN | H, N; PR #28 |
| C12 | Two replicas, old primary lost: the promoted database is inaccessible (msg 983) until `REMOVE REPLICA` (39.6-39.8 s in H); `REQUIRED = 0` did not help (bounded at 20 s, timed out) | RECORDED | T03-2b/c | H, N |
| C13 | Standard (Standard Developer) refuses `REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT` with msg 41199; the operator's Standard mode blocks at `SetRequiredFailed` | ASSERTED (XFAIL, exact 41199) | T01 Standard (part standard-pass), T28 | H, N, N3 |
| C14 | After OFFLINE the old primary's `end_of_log_lsn` is lower than its own `last_hardened_lsn` (58000000591200003 < 58000000592000001 in H) | RECORDED | T01 events and tables | H (1 move) |
| C15 | A plain, non-forced FAILOVER on a SYNCHRONIZED target can leave two primaries, the target one epoch ahead (the 2026-10-01 state) | RECORDED | TR4, FB matrix | H, counting every non-forced FAILOVER statement of TR4 and the 16 FB cases (17): two primaries 7 (TR4, FBa, FBc, FBe1, FBf, FBg1, FBg2), demoted 7 (FBb, FBd, FBe2, FBh, FBh3, FBk, FBl), refused 3 (FBi and FBi-h 41142, FBj 47104); one run |
| C16 | No DMV-checkable precondition separates the FAILOVER cases that demote from those that do not | RECORDED, weak | FB before-state tables | one run per case; the same case gave different results in an earlier run |
| C17 | The post-promotion step "SET (ROLE = SECONDARY), wait W, RESUME" resynchronizes a suspended replica that is already out of recovery; back to back (W = 0) it does not | RECORDED, rate measured | `TestSQLServerRemedyRate` (5 fresh groups per W) | N: W = 0 s: 0 of 5; W = 1, 2, 3, 5, 10 s: 5 of 5 each (30 fresh groups, 5 MB). The remedy started 10 s after the move, after the replicas' recovery had ended: it does NOT cover a RESUME that arrives during recovery (C24; dispatch-only case RC) |
| C18 | Rejoin keeping the left-behind copy (REMOVE REPLICA, RESTORE LOG WITH NORECOVERY, ADD REPLICA with manual seeding, JOIN, SET HADR AVAILABILITY GROUP) resynchronizes without a re-seed | RECORDED | RS7 (5 MB), LR (520 MB) | H: 16.0 s on 5 MB; N3: 34 s on 520 MB (copy-only tail); one sample each |
| C19 | Its time follows the log since the replica's position, not the database size, so a 67 GB database needs no full re-seed | EXTRAPOLATED from 5 MB and 520 MB | RS7, LR | nothing above 520 MB produced a result (a 1 GB run filled the runner disk) |
| C20 | A returned isolated old primary (still PRIMARY) refuses SET ROLE (41104); after OFFLINE it accepts SET ROLE once enough time has passed | RECORDED, threshold measured | `TestSQLServerStalePrimaryWait` | N: SET ROLE after OFFLINE + 2 s and + 4 s: 41104 (new primary still showed it DISCONNECTED); + 8, 12, 16 s: accepted; waiting until the new primary showed it CONNECTED: 4.2 s, accepted, SYNCHRONIZED. One sample per wait |
| C21 | On Enterprise, REQUIRED and OFFLINE are accepted without the `external_cluster` context; FAILOVER is not (msg 47104) | RECORDED | TR2, FBj | H |
| C22 | `SET (ROLE = SECONDARY)` on a healthy primary, and on a RESOLVING replica while nobody is PRIMARY, is refused (41104); FORCE_FAILOVER on the replica that went OFFLINE brings it back | RECORDED | TR1, TR3 | H |
| C23 | Host names longer than 15 characters are kept whole in `@@SERVERNAME` | RECORDED | L1 (part standard-observations) | H, N |
| C24 | After the operator's SET ROLE the old primary is suspended (SUSPEND_FROM_PARTNER) only at the END of its database recovery, here 4.5 s later; a RESUME sent before that is lost, so a fixed wait is not a sufficient rule (RESUME only when the member is out of recovery and the new primary shows it suspended, verify, repeat) | RECORDED, one run | T01 error logs (14.2 timeline) | R2: one move, 150 MB, writer running |
| C25 | Three replicas, REQUIRED 1, one copy asynchronous, primary lost: the promoted synchronous copy reads PRIMARY, but its database stays inaccessible (msg 983, then 988 "lacks a quorum of nodes") until the old primary, the only other synchronous copy, connects: "Recovery completed ... in 318 second(s)" 2 s after that connection. `MODIFY REPLICA ... SYNCHRONOUS_COMMIT` for the remaining copy hung (3 of 3 timed out at 90 s). As C12 | RECORDED; the operator refuses this failover (3.6a) | `TestSQLServerOperatorAutomaticFailover` case G as first written | run 50152671653, 3 groups |
| C26 | Same layout (REQUIRED 1, one copy asynchronous), a synchronous member lost for good, by hand on the survivor S. If S was a secondary: FORCE then REQUIRED = 0 does not open the database (2 of 2: REQUIRED = 0 hangs 60-100 s, msg 983/976 for 2+ min). If S was already primary: REQUIRED = 0 returns at once but every commit then waits HADR_SYNC_COMMIT for the lost replica, which is still synchronous (5 of 5, no write in 2 min). What works: the lost replica out of the synchronous set first (MODIFY REPLICA ... ASYNCHRONOUS_COMMIT, or REMOVE REPLICA), then REQUIRED = 0. After a FORCE that statement takes 60.7-60.9 s (6 of 7; 0.4 s once) and the database opens with it; REQUIRED = 0 then takes 0.1-0.2 s; the asynchronous copy needs SET ROLE and RESUME (synchronizing 1 s later). On a primary REQUIRED = 0 then takes 48-52 s. Outage from the loss 71-73 s (12 s once); 0 acknowledged writes lost in 10 of 10 | RECORDED | `TestSQLServerEmergencyCard` | runs 50168319435, 50175567468, 50175582516, 50175598251, 50175612071, 50178310532, 50178323046, 50178335583, 50180440504, 50180456495, 50183013408-50183080067 |
| C27 | C26's working sequences for 6 groups on one survivor at once and in 2 waves of 3. Per group the second metadata change after the loss (REQUIRED = 0 after the MODIFY on a primary; the MODIFY after a FORCE) waits until about 60 s after the group's first change, and groups do not wait for each other: 6 at once, every group wrote again 71.3-71.7 s after the loss (step 5, 12 groups) and within 66-69 s of the first statement (step 6, 12 groups; the MODIFY after FORCE was fast, 0.8-1.5 s, in 4 of 12); in waves of 3 each wave adds a minute (2 min 12 s and up to 2 min 21 s for wave 2). REQUIRED = 0 alone first leaves commits waiting HADR_SYNC_COMMIT; a later MODIFY to ASYNCHRONOUS_COMMIT releases them (writes 71.4-71.7 s after the loss, 2 of 2). 0 acknowledged writes lost in 53 of 53 groups; no statement failed | RECORDED | `TestSQLServerEmergencyCardParallel` | runs 50186839636, 50186850722, 50186860653, 50186870881, 50186880467, 50186890621, 50186900439, 50186910447, 50186920023 (job timeout after wave 1), 50186929855, 50193292456 |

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

**T01 against the planned-move code** (matrix part `planned-move-under-load-issue-20`; NOT a
required check). The planned-move code of eb3f8eb failed T01 in every run, as one of the two named
outcomes: "KNOWN DEFECT #20 (signature ...)" or "WRITE OUTAGE (signature ..., seconds refused)".
The corrected move of SQLOP-6 (PR #27, main bf0f346: gated RESUME, the move's own resync) was run
once (run 44284994153, cluster runner, RECORDED: one run): **FAIL, not one of the named outcomes**.
The move a -> b sent OFFLINE on a and FORCE on b (10:29:33.35 / .59) and then no statement for 2
minutes; at the resync bound the group went Blocked WritesRefused with a and c CONNECTED, NOT
SYNCHRONIZING, SUSPEND_FROM_PARTNER on b. b's error log shows automatic-seeding operations to a and
c that were open the whole time ("Seeding is cancelled ... User Cancellation" for both when the test
removed the group at 10:31:33.85); the operator's snapshot reads such an open operation as "seeding
to m" and the ladder sends nothing to a seeding replica, so it never reached SET ROLE / RESUME
(diagnosis from the error log and the code, not from the group's status, which the harness does not
record yet). Expected on bf0f346 was a clean pass; both named outcomes, and anything else, still
fail the job. The test runs the controller as the
operator runs with `--allow-planned-moves` only (off by default; no manifest sets it);
`--allow-automatic-resync` and `--allow-automatic-rejoin` stay off, since the resync after a move
the operator made is part of the move.

Timeline (C24, one run) of the failing move a -> b in run R2 44246701128 (150 MB database, writer running), from the
old primary a's error log:

| Time | Event |
|---|---|
| 05:52:14.30 | a PRIMARY_NORMAL -> RESOLVING_NORMAL (the operator's OFFLINE) |
| 05:52:16.97 | a RESOLVING_NORMAL -> SECONDARY_NORMAL (the operator's SET ROLE) |
| 05:52:17.25 | "Starting up database 'OMS_ItestT01'"; the operator's guarded RESUME runs about now and does nothing (a not suspended yet) |
| 05:52:18.00 | "Cannot join database 'OMS_ItestT01' to availability group ... The database has already joined the availability group." |
| 05:52:21.50 | "data movement for database 'OMS_ItestT01' has been suspended for the following reason: "failover from partner" (SUSPEND_FROM_PARTNER)" |
| 05:52:21.51 | "63 transactions rolled forward ... Recovery completed for database OMS_ItestT01 in 5 second(s)" |
| from 05:52:21 | new primary b: "Unable to access database ... because it lacks a quorum of nodes for high availability" (988) |

So the old primary is suspended at the end of its database recovery after SET ROLE (here 4.5 s
later); a RESUME sent before that is lost. A fixed wait is therefore not a sufficient rule (the
remedy-rate test's 1 s held on 5 MB idle databases whose recovery is instant): RESUME only when the
member is out of recovery and the new primary shows it suspended, verify from the primary, repeat.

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
| 4 | on a and on c: `SET (ROLE = SECONDARY)`; wait until the member's own database is no longer RECOVERING and b shows it SUSPEND_FROM_PARTNER (or SYNCHRONIZED); `ALTER DATABASE [db] SET HADR RESUME` without a local guard | exit condition from b's rows; repeat | C17 (fixed W: 0 s failed 5/5, >= 1 s 25/25 on 5 MB); 14.2 timeline (recovery took 5 s on 150 MB) |
| 5 | if step 4 keeps failing: rejoin keeping the copy (14.4) | exit condition | recorded on 5 MB (H) and 520 MB (N3), one sample each |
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
own statements) gives the rate in N. The remedy started 10 s after the move, when the replicas'
recovery had ended, so these rows do NOT cover a RESUME that arrives during recovery (C24); the
dispatch-only case RC (`TestSQLServerRemedyRace`) measures that race and has not run yet:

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

**Large databases** (C18, C19): in N3 the copy-preserving rejoin (COPY_ONLY tail, no regular log
backup since before the move) of a 520 MB database was SYNCHRONIZED 34 s after it started (16 s on
5 MB in H). A 1 GB database with three instances filled the runner's disk in N. Nothing larger was
run; the 67 GB case stays EXTRAPOLATED.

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
then SET ROLE once the new primary shows the stale one CONNECTED (the gated rule of 14.3 step 5b; the
FB recovery used a fixed 16 s, and the stale-primary timings of C20 are one sample per wait), then
RESUME with the gate of step 4. In an earlier exploratory run FBa, FBe1 and FBg2 demoted and FBi gave
two primaries instead of 41142: the outcome is not stable for the same before-state, which is why
C16 is weak and why the path is rejected rather than guarded.

## 14.6 Can `--allow-planned-moves` be enabled?

**No.** In H the move as coded ended in a 27 s total write outage (C6), and otherwise it leaves a
replica suspended while reporting Done (C7). Before the flag: the post-promotion step of 14.3 with
its exit condition implemented (SQLOP-6, PR #27), and T01 passing here (it fails on either outcome
and names it). Outside SQL: the
client address switch on a real cluster, pod networking and NetworkPolicies, and T03 with the
fence agent.

## 14.7 The harness

`internal/sqltest` (pure parts unit-tested): Docker control of each instance (kill, stop, start,
pause, disconnect from and reconnect to the peer network, pairwise cuts by host iptables, while the
tests still read every instance over the control network), DMV recording per step (role,
operational, connected and synchronization state, `last_hardened_lsn`, `end_of_log_lsn`,
`last_commit_lsn`, sequence number, REQUIRED, the primary's view of each replica), seeding DMVs,
error-log reading, a ledger writer and write probes, and the evidence report.

**Safety guard.** Every sqlserver-tagged test proves, in its first batch and before any other
statement, that the instance is a test container: `@@SERVERNAME` must start with `sqlop-itest-`
(the workflow names every container so). The env-driven tests (`SQLOP_TEST_SQL_PORT`: tenant logins,
Resource Governor) call the same check. The Docker-driven harness refuses container names without
that prefix and refuses a Docker endpoint other than the local engine (a unix socket) unless it runs
under GitHub Actions. A port-forward to a live instance is therefore refused, with the reason.

**When it runs** (the workflow header has the expected billed minutes): a smoke job (one instance)
on pull requests that touch the SQL packages; the pass/fail parts (core, planned-move-under-load-
issue-20, t03-three, t03-two, standard-pass) once when the label `sql-integration` is added (the
label is removed afterwards); every observation study only by workflow_dispatch with `parts` (one
question = one part); no nightly until the owner sets an Actions budget. The SQL Server image is
pinned by the digest of 14.0. Variables for other tests: `SQLOP_TEST_SQL_PORT=14333`,
`SQLOP_TEST_SQL_PASSWORD_FILE` (member a on 127.0.0.1), `SQLOP_ITEST_SHARED_PATH=/var/opt/mssql/shared`
(a volume in every SQL container), `SQLOP_ITEST_REPETITIONS`, and with the `old_tier` input a fourth
instance `sqlop-itest-old-0` on 127.0.0.1:14334 (`SQLOP_ITEST_OLD_TIER_CONTAINER`,
`SQLOP_TEST_SQL_PORT_OLD`).

**Where it runs.** In the fork squiderp/mssql-operator on Squiderp's own runners (squiderp-docker,
Docker-in-Docker; docs/ci-runners.md), with at most two SQL parts at once and every SQL Server
container capped at 2304 MB and one CPU. RECORDED, one labelled run (44284994153) plus one smoke run
(44283838484): every instance started at the first attempt, ready in 6 to 10 s (the 2-CPU GitHub
runner sometimes needed a retry); the peak of all containers of a part in one 5-second sample was
about 1.3 to 1.7 GB (one container about 0.4 GB in smoke); the node never had less than about 26 GB
available; two parts in parallel showed no visible effect on durations (core 8m41s, t03-three
5m42s, t03-two 11m36s, near the GitHub-hosted estimates); the image is pulled again by every job
(23 to 45 s).

**T01 capture.** The test that drives the controller (T01) records, before each move, right after
FORCE and every 5 s until it ends, the group's status as the operator wrote it (phase, primary,
transition with step and observations, status.resync, conditions), what the operator's snapshot
says each member is seeding to, the operator's statements since the previous capture (class,
member, time, result; never text), and on every instance `sys.dm_hadr_automatic_seeding`,
`sys.dm_hadr_physical_seeding_stats` and each replica's `seeding_mode_desc` (evidence kind
`capture`). Its outcomes: clean pass; "KNOWN DEFECT #20 (...)"; "WRITE OUTAGE (...)"; "WRITES
REFUSED AFTER MOVE (operator reported it; statements sent after FORCE: n; seconds since FORCE: s)";
"UNEXPECTED (...)"; every one but the clean pass fails. The writer's summary (acknowledged writes,
longest gap, seconds without acknowledged writes around the move) is in the result however the
case ends.

**Standard T01 writer failures: not examined.** In the standard-pass run on main (44306178226,
one run) T01 on Standard passed, and its writer recorded 42 acknowledged writes and **52 failed
attempts**. The failures were not examined. To explain them, the next run would need to capture:
- each failed attempt's time, error number and message (the writer keeps them;
  `w.Failures()` is not yet written to the evidence);
- the address the writer resolved for each attempt: none yet, or which member;
- when the operator first published an address in the EndpointSlice;
- the group's phase at the time of each failure.
The likely reading is attempts before the first address was published. That is not shown.
