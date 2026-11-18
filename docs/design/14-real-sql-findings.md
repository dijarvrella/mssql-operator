# 14. Real SQL Server findings (SQLOP-8)

Status: interim, 2026-11-18 (the harness is still being tuned; the facts below are from complete
runs and do not depend on the parts still being tuned). Item SQLOP-8, issue #15.

Environment: workflow `.github/workflows/sql-integration.yml` on GitHub-hosted `ubuntu-24.04`
runners (2 CPUs, 7.9 GB: three SQL Server instances fit at about 0.4-0.8 GB each with
`max server memory` 640 MB), SQL Server 2025 RTM-CU11 17.0.5065.9
(`mcr.microsoft.com/mssql/server@sha256:05644dad1266ca3d445d1e8f6d2ebb9a6a03df9a39376e0f7b48917356dca9d9`),
Enterprise Developer (three instances) and Standard Developer (two instances). Each run's job
summary holds the DMV tables of every step; its artifact holds `evidence.jsonl`, the SQL error logs
and the test logs.

| Run | Commit | What it settled |
|---|---|---|
| [44219312407](https://github.com/dijarvrella/mssql-operator/actions/runs/44219312407) | 1f0a6fc | operator TDS clients cut statements at 5 s; T03 with REQUIRED 1 (msg 988); Standard refuses REQUIRED (41199) |
| [44223843697](https://github.com/dijarvrella/mssql-operator/actions/runs/44223843697) | a7010c2 | Standard job complete (T03 two replicas, T28); the TDS timeout fix works |
| [44225792820](https://github.com/dijarvrella/mssql-operator/actions/runs/44225792820) | 5022edd | **first real planned move by the operator (T01)**; T03 three and two replicas; trap TR1 |

## 14.1 Plain summary

**Confirmed on real SQL Server.**
- The instance-set SQL works between real instances: master key, endpoint certificate, endpoint,
  peer certificates exchanged as `CERTENCODED` binaries (byte-equal on every member), peer logins
  with CONNECT; a third pass changes nothing; drift is repaired (IS1, IS2).
- Replacing a member's certificate while its peers hold live endpoint sessions works: `DROP LOGIN`
  of the peer login does **not** fail with a session open, the existing session survives, and the
  member reconnects 0.1 s after it switches its endpoint to the new certificate (IS3).
- Bootstrap of an EXTERNAL group around an existing database with 150 MB of data and automatic
  seeding of a second and third replica, driven by the operator's own controller: Healthy with
  REQUIRED 1 in 29 s; the seeding result set of the operator's snapshot query reports both
  targets while they seed; the snapshot batch works on primary and secondaries (T01 bootstrap).
- **The planned move as coded runs on real SQL Server** (T01, three replicas, the operator's
  controller against envtest): OFFLINE 22 ms, FORCE_FAILOVER 23 ms, SET ROLE and RESUME on the old
  primary, move complete in 6.4 s, client write outage through the published address 6.3 s, every
  one of 305 acknowledged writes present on the new primary.
- After OFFLINE the old primary is RESOLVING / OFFLINE / DISCONNECTED and reports its own
  `last_hardened_lsn`; that value is **equal** to the target's and the third replica's own
  `last_hardened_lsn` (58000000587200001 on all three), so secondary-to-secondary comparison right
  after OFFLINE is meaningful. Its `end_of_log_lsn` (58000000586400003) is *lower* than its
  `last_hardened_lsn`, so `end_of_log_lsn` must not be used as "how far the old primary got".
- An isolated old primary (cut from both peers, REQUIRED 1, three replicas) does not acknowledge
  any write after the promotion: its commits hang until the client times out (write fence holds).
- A primary killed and restarted comes back RESOLVING and never PRIMARY; with three replicas it
  became SECONDARY of the new primary by itself once connected (T03b).
- `sequence_number` carries the epoch in its high 32 bits: 4294967308 (1:12) before, 8589934593
  (2:1) after FORCE_FAILOVER on the target.
- Host names longer than 15 characters are kept whole in `@@SERVERNAME` (20 characters tested).

**Refuted or not as the design assumed.**
1. **The operator's TDS clients failed every statement longer than 5 s** (`connection timeout=5`
   is applied by go-mssqldb to every read). JOIN takes 8-13 s, so the controller blocked the group
   with `JoinFailed` on the first real run. Fixed in this branch (both clients; a 7 s statement now
   succeeds).
2. **After FORCE_FAILOVER the other secondaries stay suspended, and the operator's RESUME does not
   reach them.** The new primary shows every other replica `SUSPEND_FROM_PARTNER`, while the
   replica's own row says not suspended. `ResumeSQL` is guarded on the replica's own
   `is_suspended = 1`, so on the third replica it does nothing. In the operator's planned move the
   old primary (which had received SET ROLE) synchronized, but **the third replica stayed
   NOT SYNCHRONIZING and suspended**, and the next planned move was refused ("member c is not a
   connected, SYNCHRONIZED, not suspended secondary"). The controller reported the move Done
   without checking. An unguarded RESUME on that replica was accepted ten times and changed
   nothing (T03a); what the corrected sequence needs is being confirmed (14.2 item 1).
3. **With REQUIRED 1 the new primary refuses writes with msg 988** ("lacks a quorum of nodes for
   high availability") until at least one secondary is synchronized again. In T03 with the old
   primary demoted promptly the first write came only after the old primary was resumed (51 s in
   the run, dominated by the harness's waits); with the old primary dead and the third replica
   suspended, no write at all. "Writable at once" (design 3.6) holds only if the remaining secondary
   is actually resumed.
4. **Two replicas, old primary lost:** the promoted database is not accessible (msg 983, "not in
   the PRIMARY or SECONDARY role") until the lost replica is removed; `REQUIRED = 0` on the new
   primary did not help (Enterprise: the statement itself blocked for 90 s; Standard: refused, see
   5); `REMOVE REPLICA` then took 33-60 s and writes resumed immediately after (variant U2).
5. **Standard edition (Standard Developer) refuses `REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT`**
   with msg 41199 ("not supported by this edition"). The operator's Standard mode blocks at
   `SetRequiredFailed` on every group, and the design's two-replica write fence (P4c, 3.2/3.4)
   does not exist on Standard. CREATE ... BASIC on EXTERNAL, JOIN, OFFLINE, FORCE_FAILOVER and
   SET ROLE work (T28).
6. **The design 3.7 recovery of a returned old primary fails:** an old primary that was cut off and
   comes back still PRIMARY refuses `SET (ROLE = SECONDARY)` with msg 41104, and still refuses it
   after `OFFLINE` (RESOLVING); it did not become SECONDARY by itself within 16 s. Same on two
   replicas after a restart. `SET (ROLE = SECONDARY)` on a healthy primary is also 41104 (TR1).

**What it means.** The core of the planned move is sound: OFFLINE is fast and takes effect, the LSN
comparison after OFFLINE is meaningful, FORCE_FAILOVER promotes at once, nothing acknowledged was
lost. What is missing is the follow-up after promotion: every remaining secondary must be brought
back to synchronizing and **verified**, or the group runs on fewer copies than the operator
records, and with REQUIRED 1 the next failure stops writes. Unplanned failover with two replicas
needs REMOVE REPLICA (design U2), not REQUIRED 0. Standard mode cannot work as designed.

## 14.2 Recommended changes, most important first

1. **Planned move and every promotion: verify re-synchronization before Done** (move.go `demoteOld`
   / `StepResume`, design 3.5 and 3.6 step 5). After FORCE_FAILOVER: SET ROLE where RESOLVING,
   RESUME on every non-target replica without the local guard, then wait until the new primary
   sees each one SYNCHRONIZED (or record it not promotable). Evidence: T01 run 44225792820 (third
   replica suspended, next move refused); T03a (msg 988 until a secondary resumed). The exact
   statement that resumes a replica that stayed SECONDARY during the promotion is being confirmed
   in the harness (SET ROLE = SECONDARY on it, then RESUME).
2. **Two-replica unplanned failover: U2 (REMOVE REPLICA) is the path**, with its 33-60 s statement
   time in the budget; REQUIRED 0 does not unblock (and can block). Evidence: T03-2b/c, both
   editions.
3. **Standard mode: REQUIRED is unavailable**; either drop Standard mode or redesign its write
   fence (no P4c). Evidence: msg 41199 on every REQUIRED statement (T28, G1, T03-2 setup).
4. **Returned old primary: design 3.7 needs another path** (OFFLINE + SET ROLE gives 41104).
   Candidates to test: REMOVE REPLICA on the primary and re-add/re-seed, or DROP AVAILABILITY GROUP
   on the returned instance and re-join. Evidence: T03c and T03-2b/c.
5. **Never use `end_of_log_lsn` of the old primary as its log end** after OFFLINE (it is lower than
   its `last_hardened_lsn`); the as-built evidence-only treatment (3.5.1) is right.
6. Keep the TDS fix (no per-read connection timeout) and add a test for long statements to the
   unit level where possible.

## 14.3 Can `--allow-planned-moves` be enabled?

**Not yet.** The statement sequence itself works and lost nothing, but on a three-replica group a
move leaves the third replica suspended while the operator records the move Done, and a second move
is refused; with REQUIRED 1, a later loss of the remaining synchronized secondary would stop writes.
Before the flag: change 14.2 item 1 and see T01 green in this workflow (two consecutive moves and the
move back with every replica SYNCHRONIZED afterwards). Still missing outside SQL: the client address
switch on a real cluster (EndpointSlice to the new pod IP and the clients' reconnect), pod networking
and NetworkPolicies between members, and T03 on a cluster with the fence agent.

## 14.4 Evidence per case

Filled in with the final run; see the job summaries of the runs above until then.

## 14.5 The harness

`internal/sqltest` (no build tag): Docker control of each instance (kill, stop, start, pause,
network disconnect/connect from the peer network while the tests still reach it over the control
network), DMV recording per step (role, operational, connected and synchronization state,
`last_hardened_lsn`, `end_of_log_lsn`, `last_commit_lsn`, sequence number, REQUIRED, and the
primary's view of each replica), a ledger writer and write probes, and the evidence report.
Tests behind the build tag `sqlserver` in `internal/instanceset` and `internal/group`.
