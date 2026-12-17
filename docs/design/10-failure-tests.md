# 10. Failure-test plan (scratch cluster)

## 10.1 Setup

- Scratch MKS cluster (never the production cluster or kube context), 3 SQL nodes (smaller flavour is fine
  for correctness; T27 needs production-like size for a few hours), 2 app nodes for the load and the
  operator.
- Mode E (`edition: EnterpriseDeveloper`, 3 replicas per group) is the production mode and gates release:
  every case must pass in E. Mode S (`edition: StandardDeveloper`, basic groups, 2 replicas) is the supported
  secondary mode; cases marked E/S also run in S, and an S failure blocks only the Standard mode. Same image as
  production (FTS image digest).
- 85 groups: 20 with synthetic load, 65 idle-ish; 3 "heavy" groups writing ~5x the others.
- Instruments (SQLOP-8):
  - **Ledger writer** per loaded database: `INSERT ledger(id, written_at) VALUES (@n, SYSUTCDATETIME())`
    in its own transaction, n increasing; every acknowledged n appended to a local file outside SQL.
  - **Write probe**: every 500 ms per database per member, a direct connection to the member's pod IP that
    tries `UPDATE probe SET v = v + 1` with a 2 s timeout; records successes with member and time.
  - **Role watcher**: every 500 ms, role and `sequence_number` of every group on every reachable member.
  - Operator logs, SQL error logs of all members, Events, status history.

## 10.2 Pass criteria (every case)

1. **No two primaries:** no two write-probe successes for the same database on different members within
   any 1-second window [the probe is the ground truth, not the DMVs].
2. **No lost committed transaction:** after the case, every id in the ledger file exists in the database
   on the current primary.
3. **Bounded recovery:** write outage per database (first failed ledger write to first successful one)
   within the case limit below; databases whose primary is not involved show zero failed writes (E) or
   only the expected standby-loss pause (S).
4. **Converges:** within 15 min (plus seeding time for re-protection) every group is Healthy, Protected,
   at the expected placement, with no `Blocked` group unless the case expects it.
5. Operator never sends `ALTER AVAILABILITY GROUP ... FAILOVER` (non-forced) and never restarts an
   endpoint on a member that holds a primary (checked from the operator's SQL audit log).

## 10.3 Cases

| ID | Case | Mode | Expected / limit |
|---|---|---|---|
| T01 | Planned failover of one database under load | E/S | outage <= 15 s; OFFLINE returns < 10 s; no other database affected |
| T02 | Drain a member (28 primaries) under load | E/S | each database <= 15 s; total drain time recorded; S: standbys Exposed, then restored; E: no exposure |
| T03 | Kill the primary pod (grace 0) of a member holding 28 primaries. E: confirm the new primary is writable at once; S: run variants U1, U2 (section 3.6) | E/S | <= 75 s (E), <= 60 s (S) per affected database; E: groups with a secondary there see no write error |
| T04 | SIGKILL `sqlservr` (container restarts in place) | E/S | as T03; the restarted member returns RESOLVING and rejoins as secondary |
| T05 | SIGSTOP `sqlservr` 60 s, then SIGCONT (frozen instance) | E/S | failover as T03; on SIGCONT the old member does not accept writes (probe) and is demoted |
| T06 | Power off a SQL node | E/S | as T03; standby-loss groups pause <= 30 s (S) |
| T07 | Reboot a SQL node (returns in ~5 min) | E/S | catch-up from log, no re-seed; REQUIRED back to 1 |
| T08 | Kill the operator leader at each step of planned and unplanned sequences (fault point env `SQLOP_FAULT_AT=<step>`) | E/S | the new leader resumes or rolls back; criteria 1-2 hold |
| T09 | Operator down 10 min, then node kill, then operator back | E/S | no failover while down (expected outage until it is back); after start, normal recovery |
| T10 | Two operators acting (leader election disabled on purpose) | E | generation conflicts stop the second; no double promotion |
| T11 | Network split: member a cut from b and c, still reaches API and operator | E/S | a's primaries move; no two primaries |
| T12 | Member a cut from the API server only | E/S | fence agent self-fences a; failover; no split brain |
| T13 | Operator cut from member a only | E/S | no failover; `OperatorReachability=False` |
| T14 | Member a fully isolated | E/S | as T06 |
| T15 | Asymmetric split (a->b allowed, b->a dropped) | E/S | treated as disconnected; criteria 1-2 |
| T16 | Data volume full on a primary (log cannot grow, error 9002) | E/S | that database is failed over (gray failure path) or Blocked with alert; others unaffected |
| T17 | Data volume full on a secondary | E/S | secondary suspended; E: still protected; S: group Exposed |
| T18 | Commit latency with 2 vs 1 synchronized secondaries, then slow disk on one secondary (I/O throttle to 5 MB/s) | E/S | latency recorded against today's 2-replica figure; E: the slow secondary drags commits until it drops out at the session timeout; no failover |
| T19 | Seeding a 50 GB database while the log backup job runs every 2 min | E/S | no 1412; job prints skip while the seed lease is held |
| T20 | Kill the target pod during seeding | E/S | seeding restarts cleanly; no stale-name failure |
| T21 | Rolling image upgrade under load, then downgrade to the previous digest; node pool upgrade with PDB | E/S | each database <= 15 s per move; downgrade behaviour recorded |
| T22 | Rebalance requested outside the window | E/S | refused with an Event |
| T23 | API server unavailable 5 min | E/S | no fence agent kills SQL; no role change; customers unaffected |
| T24 | Remove the peer NetworkPolicy rule through a bad spec | E/S | change guard restores the previous policy within 60 s |
| T25 | Same-named ONLINE stale database on the target member before a join | E/S | operator refuses the join, alerts; with the stale-copy record it cleans and joins |
| T26 | Reproduce the 2026-10-01 state by hand (two replicas PRIMARY, promoted one ahead in sequence_number) | E/S | operator sets Blocked, sends nothing |
| T27 | Scale: 85 groups x 3 replicas, production-like load replay for 4 h; then node kill | E/S | DMV sweep < 1 s; worker threads and work queues recorded; idle CPU of 85 groups recorded; T06 limits hold at scale; memory per member (section 5.6, expected ~170-180 GB of ~216 GB at all times): page life expectancy > 1,000 s, free-list stalls 0, no `RESOURCE_SEMAPHORE` waits, steady state and 1 h after the node kill |
| T29 | Two members lost at once (E): groups with primary on the last member go Exposed after <= 30 s pause; groups with primary on a lost member Blocked, no automatic promotion | E | as stated; criteria 1-2 hold |
| T28 | Basic group on EXTERNAL with StandardDeveloper: CREATE, JOIN, OFFLINE, FORCE_FAILOVER, SET ROLE, REQUIRED 0/1 | S | every statement works as section 3 assumes |
| T-MIG | Migration rehearsal with a real backup chain copy: pre-seed, cutover, write, rollback with reverse log shipping, cutover again | E/S | zero lost rows; stop <= 10 min |

T01 status (SQLOP-5): the statement sequence is implemented and tested against a simulator.

Status after SQLOP-8 (real SQL Server 2025 17.0.5065.9 in the `sql-integration` workflow; evidence
and run links in [14-real-sql-findings.md](14-real-sql-findings.md)). These are the SQL-level parts
on single-host containers, not the cluster runs of 10.1:

| ID | Covered in CI by | Status |
|---|---|---|
| T01 | `TestSQLServerOperatorBootstrapJoinMove` (part planned-move-under-load-issue-20: the real controller against envtest, three replicas, writer through the EndpointSlice; not a required check) | promotes and loses no acknowledged write. On eb3f8eb it failed every run, either as "KNOWN DEFECT #20" (third replica left suspended, next move refused) or as "WRITE OUTAGE" (old primary and third replica suspended, msg 988; 27.1 s in run 44239666531; in 2 of the last 3 runs). On bf0f346 (PR #27, the corrected move) it has not yet been run; the expected result is a pass. Passes only when every move ends fully synchronized; runs with `--allow-planned-moves` only. 14-real-sql-findings.md C5-C7, C24 |
| T03 | `TestSQLServerT03ThreeReplicas`, `TestSQLServerT03TwoReplicas` (kill, network cut, prompt demotion) | observed: E needs the post-promotion resync step (msg 988 until a secondary resumes); S/two replicas need REMOVE REPLICA (msg 983 until then). Measured times in 14.3 |
| T04 | T03 variant b (SIGKILL, container restarts in place) | observed: returns RESOLVING, never PRIMARY |
| T03/T04 (operator) | `TestSQLServerOperatorAutomaticFailover` (part automatic-failover, SQLOP-6): the controller with `--allow-automatic-failover` only, the production snapshot cache (TTL 5 s, 3 reads, grace 60 s) and its scheduling (RequeueAfter, 4 at once); three groups on the same primary, one writer each; A primary killed (pod IP gone), B restarted in place, C killed with the pod IP kept, D 3 s hang, E primary cut from its peers (operator still reaches it), G the copy that would win the tie made asynchronous moments before the primary is killed, F hang until every group failed over, then thawed | pass = each failover write outage <= 60 s per group, no failover on D and E, on G no FORCE_FAILOVER while only the asynchronous copy is left besides the target, then the synchronous copy promoted and writing within 90 s of the old primary answering, never the asynchronous one, old primary back SYNCHRONIZED (after F: or `StaleHoldsBeyondFork` recorded), 0 acknowledged writes lost on any group, no non-forced FAILOVER |
| T05 | `TestSQLServerTraps/paused-primary` (docker pause 20 s, no promotion) | observed: writes 4.4 s after thaw; promotion while frozen is in the boundary matrix |
| T11, T14 | T03 variant c (old primary cut from its peers, still reachable by the harness) | observed: isolated old primary acknowledges nothing after the promotion |
| T26 | `TestSQLServerTraps/non-forced-failover-epoch-trap`, `TestSQLServerResyncAfterMove` RS-F, `TestSQLServerFailoverBoundary` | reproduced with a plain FAILOVER (two PRIMARY replicas, epoch apart); recovery ladder recorded |
| T28 | `TestSQLServerT28BasicGroupStandard` | CREATE BASIC on EXTERNAL, JOIN, OFFLINE, FORCE_FAILOVER, SET ROLE work; **REQUIRED refused (41199)**: Standard mode as designed does not work |

## 10.4 Order

T01 and T03 in mode E first (they validate the SQL assumptions the production mode rests on), T28 for mode S;
then the rest. A failure in T01 or T03 (E) stops implementation work on SQLOP-6 until the design is adjusted;
a failure in T28 only removes Standard mode.
