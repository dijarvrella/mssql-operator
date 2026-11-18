# 7. Standard vs Enterprise in this design

**Owner decision 2026-11-17: production runs Enterprise edition**, three replicas per group, readable standby
off. Standard (basic groups) remains a supported secondary mode of the operator. Both use one code path;
`SQLInstanceSet.spec.edition` selects the mode. For tests
SQL Server 2025 offers free `StandardDeveloper` and `EnterpriseDeveloper` values of `MSSQL_PID` with the
respective feature sets [verified: environment variables doc]. Today's cluster runs `Developer`, which is not
licensed for production (`k8s/docs/pricing-and-licensing.md` section 2).

| Topic | **Enterprise, advanced groups (default, production)** | Standard, basic groups (supported secondary mode) |
|---|---|---|
| CREATE statement | `WITH (CLUSTER_TYPE = EXTERNAL, ...)` | `WITH (CLUSTER_TYPE = EXTERNAL, BASIC, ...)` |
| Databases per group | 1 (our choice) | 1 (product limit) [verified: basic AG doc] |
| Data replicas per group | 2 or 3; design default 3 | exactly 2 (product limit; a configuration-only replica is allowed on Linux but not used, see below) |
| Readable standby | possible, off by default (nothing reads the standby today) | no (product limit) |
| Backups / DBCC on the standby | allowed, not used (primary-only, same jobs for both) | not allowed [verified] |
| REQUIRED steady state | 1 | 1 |
| Placement | every member has every database; each member primary for ~1/3 | 6 ordered (primary, standby) pairs balanced; each member primary for ~1/3 |
| Copies of the data | 3 (~2.4 TB) | 2 (~1.6 TB) |
| **Member loss: databases with primary there (~28)** | forced failover to the better of two secondaries after the fence wait; still 2 copies; ~40-75 s [estimate] | forced failover to the standby, then Exposed (single copy); writes back in ~25-60 s [estimate] |
| **Member loss: databases with standby there (~28 / ~57)** | no effect | writes pause ~15-30 s until REQUIRED goes to 0; then Exposed |
| Member loss: other databases | none exist (all have a replica there); ~57 only lose a secondary | ~29 untouched |
| Back to 2 copies after a member loss | not needed; the third copy is rebuilt when the member returns | wait `reprotectAfter` (30 min), then re-seed ~410 GB onto the third member, ~20-45 min [estimate] |
| Exposure to data loss during that time | none (2 copies remain) | ~57 groups with one copy for 30 min + seeding time; a second failure loses up to 15 min (last log backup) for those |
| Planned move / drain of a member | no exposure | standbys on that member: REQUIRED 0 while it is away (Exposed) |
| Rolling image upgrade | no exposure | each member's standbys Exposed while it restarts (~5-10 min per member [estimate]) |
| Fencing requirement | instance fence required before promotion | SQL write fence suffices (P4c); instance fence bounds stale reads |
| Groups per instance | 85 (more per-group overhead, T27) | ~57 |
| Online index rebuild, parallel DBCC | yes (pricing doc section 5.3 notes index maintenance is a known weak point) | no |
| Licence | per core, ~3.75x Standard PAYG price (pricing doc 5.7) | per core, lower price; Standard limited to 32 cores / 256 GB buffer pool per instance on 2025 (pricing doc 5.1); the Azure Arc meter may cap at 24 cores (open, pricing doc 5.6) |
| Switching later | Going down to Standard: same, plus reduce to 2 replicas first. | basic groups cannot be upgraded to advanced; each group must be dropped and re-created [verified: basic AG doc]. Per group: drop group on both replicas (primary stays ONLINE, standby goes RESTORING), restart instances with the new edition, re-create the group with `SEEDING_MODE = MANUAL`, join the RESTORING copy if its log chain is intact, otherwise re-seed. Seconds of write outage per database if the join works [estimate, untested]. |

**Standard mode does not have the no-data-loss guarantee (SQLOP-8 finding, SQLOP-6 as built).** On
Standard (Standard Developer, SQL Server 2025 RTM-CU11) every
`REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT` statement is refused with msg 41199 ("not supported by
this edition"; runs 44219312407, 44223843697, `docs/design/14-real-sql-findings.md` 14.1 item 5). The
commit rule that the design's write fence (P4c) and the "planned move loses nothing" argument (3.5)
rest on therefore does not exist on Standard: a planned move or a failover there can lose
acknowledged writes. The operator does not claim the protection and does not pretend: on Standard it
sends no REQUIRED statement (a group is Healthy when its replicas are SYNCHRONIZED), condition
`Protected` is always False with reason `EditionStandard` and the plain message, planned moves are
refused (the group's `PlannedMove` condition and the member-restart coordinator say why), whatever
`spec.failover.plannedMoves` and `--allow-planned-moves` say. No Standard-specific fence is built. The
table above (REQUIRED steady state 1, P4c) describes the design as it was assumed; it does not hold
on Standard.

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

**Why Enterprise with three replicas is the default.** No write pause when a secondary's member is lost, no
exposed window after a member loss or during drains and upgrades, no urgent re-seeding, the option of a readable
standby later, and online index maintenance. The price is the licence, a third copy of the data (~2.4 TB) and
~85 groups per instance (section 5), and the fence wait in unplanned failovers (section 5.5). Standard mode is
kept so the choice can be revisited; switching an existing tier needs every group dropped and re-created.
