# 10. Failure-test plan (scratch cluster)

## 10.1 Setup

- Scratch MKS cluster (never the production cluster or kube context), 3 SQL nodes (smaller flavour is fine
  for correctness; T27 needs production-like size for a few hours), 2 app nodes for the load and the
  operator.
- Both modes for every case marked (S/E): `edition: StandardDeveloper` (basic groups, 2 replicas) and
  `edition: EnterpriseDeveloper` (3 replicas). Same image as production (FTS image digest).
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
   within the case limit below; databases not involved in the case show zero failed writes (Enterprise) or
   only the expected standby-loss pause (Standard).
4. **Converges:** within 15 min (plus seeding time for re-protection) every group is Healthy, Protected,
   at the expected placement, with no `Blocked` group unless the case expects it.
5. Operator never sends `ALTER AVAILABILITY GROUP ... FAILOVER` (non-forced) and never restarts an
   endpoint on a member that holds a primary (checked from the operator's SQL audit log).

## 10.3 Cases

| ID | Case | Mode | Expected / limit |
|---|---|---|---|
| T01 | Planned failover of one database under load | S/E | outage <= 15 s; OFFLINE returns < 10 s; no other database affected |
| T02 | Drain a member (28 primaries) under load | S/E | each database <= 15 s; total drain time recorded; Standard standbys Exposed, then restored |
| T03 | Kill the primary pod (grace 0) of a member holding 28 primaries. Run variants U1, U2 (section 3.6) | S/E | <= 60 s (S), <= 75 s (E) per affected database; picks the variant |
| T04 | SIGKILL `sqlservr` (container restarts in place) | S/E | as T03; the restarted member returns RESOLVING and rejoins as secondary |
| T05 | SIGSTOP `sqlservr` 60 s, then SIGCONT (frozen instance) | S/E | failover as T03; on SIGCONT the old member does not accept writes (probe) and is demoted |
| T06 | Power off a SQL node | S/E | as T03; standby-loss groups pause <= 30 s (S) |
| T07 | Reboot a SQL node (returns in ~5 min) | S/E | catch-up from log, no re-seed; REQUIRED back to 1 |
| T08 | Kill the operator leader at each step of planned and unplanned sequences (fault point env `SQLOP_FAULT_AT=<step>`) | S/E | the new leader resumes or rolls back; criteria 1-2 hold |
| T09 | Operator down 10 min, then node kill, then operator back | S/E | no failover while down (expected outage until it is back); after start, normal recovery |
| T10 | Two operators acting (leader election disabled on purpose) | S | generation conflicts stop the second; no double promotion |
| T11 | Network split: member a cut from b and c, still reaches API and operator | S/E | a's primaries move; no two primaries |
| T12 | Member a cut from the API server only | S/E | fence agent self-fences a; failover; no split brain |
| T13 | Operator cut from member a only | S/E | no failover; `OperatorReachability=False` |
| T14 | Member a fully isolated | S/E | as T06 |
| T15 | Asymmetric split (a->b allowed, b->a dropped) | S/E | treated as disconnected; criteria 1-2 |
| T16 | Data volume full on a primary (log cannot grow, error 9002) | S/E | that database is failed over (gray failure path) or Blocked with alert; others unaffected |
| T17 | Data volume full on a secondary | S/E | standby suspended; Standard: group Exposed; Enterprise: still protected |
| T18 | Slow disk on a secondary (I/O throttle to 5 MB/s) | S/E | commit latency rises on its partner primaries; recorded; no failover |
| T19 | Seeding a 50 GB database while the log backup job runs every 2 min | S/E | no 1412; job prints skip while the seed lease is held |
| T20 | Kill the target pod during seeding | S/E | seeding restarts cleanly; no stale-name failure |
| T21 | Rolling image upgrade under load, then downgrade to the previous digest; node pool upgrade with PDB | S/E | each database <= 15 s per move; downgrade behaviour recorded |
| T22 | Rebalance requested outside the window | S/E | refused with an Event |
| T23 | API server unavailable 5 min | S/E | no fence agent kills SQL; no role change; customers unaffected |
| T24 | Remove the peer NetworkPolicy rule through a bad spec | S/E | change guard restores the previous policy within 60 s |
| T25 | Same-named ONLINE stale database on the target member before a join | S/E | operator refuses the join, alerts; with the stale-copy record it cleans and joins |
| T26 | Reproduce the 2026-10-01 state by hand (two replicas PRIMARY, promoted one ahead in sequence_number) | S | operator sets Blocked, sends nothing |
| T27 | Scale: 85 groups, production-like load replay for 4 h; then node kill | S/E | DMV sweep < 1 s; worker threads and work queues recorded; idle CPU of 85 groups recorded; T06 limits hold at scale |
| T28 | Basic group on EXTERNAL with StandardDeveloper: CREATE, JOIN, OFFLINE, FORCE_FAILOVER, SET ROLE, REQUIRED 0/1 | S | every statement works as section 3 assumes |
| T-MIG | Migration rehearsal with a real backup chain copy: pre-seed, cutover, write, rollback with reverse log shipping, cutover again | S/E | zero lost rows; stop <= 10 min |

## 10.4 Order

T28 and T01 first (they validate the SQL assumptions the design rests on); then T03 (decides U1/U2); then
the rest. A failure in T01, T03 or T28 stops implementation work on SQLOP-6 until the design is adjusted.
