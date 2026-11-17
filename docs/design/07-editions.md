# 7. Standard vs Enterprise in this design

The operator supports both with one code path; `SQLInstanceSet.spec.edition` selects the mode. For tests
SQL Server 2025 offers free `StandardDeveloper` and `EnterpriseDeveloper` values of `MSSQL_PID` with the
respective feature sets [verified: environment variables doc]. Today's cluster runs `Developer`, which is not
licensed for production (`k8s/docs/pricing-and-licensing.md` section 2).

| Topic | Standard (basic groups) | Enterprise (advanced groups) |
|---|---|---|
| CREATE statement | `WITH (CLUSTER_TYPE = EXTERNAL, BASIC, ...)` | `WITH (CLUSTER_TYPE = EXTERNAL, ...)` |
| Databases per group | 1 (product limit) [verified: basic AG doc] | 1 (our choice) |
| Data replicas per group | exactly 2 (product limit; a configuration-only replica is allowed on Linux but not used, see below) | 2 or 3; design default 3 |
| Readable standby | no (product limit) | possible, off by default (nothing reads the standby today) |
| Backups / DBCC on the standby | not allowed [verified] | allowed, not used (primary-only, same jobs for both) |
| REQUIRED steady state | 1 | 1 |
| Placement | 6 ordered (primary, standby) pairs balanced; each member primary for ~1/3 | every member has every database; each member primary for ~1/3 |
| Copies of the data | 2 (~1.6 TB) | 3 (~2.4 TB) |
| **Member loss: databases with primary there (~28)** | forced failover to the standby, then Exposed (single copy); writes back in ~25-60 s [estimate] | forced failover to the better of two secondaries after the fence wait; still 2 copies; ~40-75 s [estimate] |
| **Member loss: databases with standby there (~28 / ~57)** | writes pause ~15-30 s until REQUIRED goes to 0; then Exposed | no effect |
| Member loss: other databases | ~29 untouched | none exist (all have a replica there); ~57 only lose a secondary |
| Back to 2 copies after a member loss | wait `reprotectAfter` (30 min), then re-seed ~410 GB onto the third member, ~20-45 min [estimate] | not needed; the third copy is rebuilt when the member returns |
| Exposure to data loss during that time | ~57 groups with one copy for 30 min + seeding time; a second failure loses up to 15 min (last log backup) for those | none (2 copies remain) |
| Planned move / drain of a member | standbys on that member: REQUIRED 0 while it is away (Exposed) | no exposure |
| Rolling image upgrade | each member's standbys Exposed while it restarts (~5-10 min per member [estimate]) | no exposure |
| Fencing requirement | SQL write fence suffices (P4c); instance fence bounds stale reads | instance fence required before promotion |
| Groups per instance | ~57 | 85 (more per-group overhead, T27) |
| Online index rebuild, parallel DBCC | no | yes (pricing doc section 5.3 notes index maintenance is a known weak point) |
| Licence | per core, lower price; Standard limited to 32 cores / 256 GB buffer pool per instance on 2025 (pricing doc 5.1); the Azure Arc meter may cap at 24 cores (open, pricing doc 5.6) | per core, ~3.75x Standard PAYG price (pricing doc 5.7) |
| Switching later | basic groups cannot be upgraded to advanced; each group must be dropped and re-created [verified: basic AG doc]. Per group: drop group on both replicas (primary stays ONLINE, standby goes RESTORING), restart instances with the new edition, re-create the group with `SEEDING_MODE = MANUAL`, join the RESTORING copy if its log chain is intact, otherwise re-seed. Seconds of write outage per database if the join works [estimate, untested]. | Going down to Standard: same, plus reduce to 2 replicas first. |

**Configuration-only replica (Standard, not used).** Linux allows a third, data-less configuration-only
replica in a basic group [verified: basic AG doc, HA doc]. Under Pacemaker it provides the third
sequence-number vote. Here the operator's recorded generation and sequence number (P2, P3) do that job, and a
configuration-only replica on the third member would occupy the one place a replacement data replica must go
after a member loss (a node may host only one replica of a group [verified: prerequisites doc]). It also does
not remove the write block of REQUIRED 1 on standby loss [verified: HA doc table]. So it is left out.

**Contained availability groups (not used).** They replicate logins with the group but create two extra
system databases per group (~170 for 85 groups), need a listener in SQL Server to be useful, and are not a
security boundary [verified: contained AG doc]. Support with basic groups is not stated [unverified]. The
operator's login reconciliation (section 6) is simpler and edition-neutral.

**Recommendation for the owner (Q1).** Both are safe under this design. Enterprise buys: no write pause on
standby loss, no exposed window after a member loss or during upgrades, no urgent re-seeding, online index
maintenance. Standard buys the licence saving. If Standard is chosen, the exposed windows are the cost to
accept and are bounded by the 15-minute log backups.
