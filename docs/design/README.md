# SQL tier design: instance set and per-database availability groups

Status: draft for owner review (SQLOP-2, issue #2). Date: 2026-11-17.

## Summary for the owner (one page, plain words)

**What changes.** Today every customer database lives in one big replication group (OMS_AG) on two SQL
Server machines. When that group moves from one machine to the other, every customer is down at the same
time, about 2 to 2.5 minutes. We will build a new SQL tier of three machines running SQL Server
Enterprise edition (owner decision 2026-11-17). Each customer database gets its own small replication
group with a copy on each of the three machines: one live copy and two standby copies. Each machine holds
the live copy for about a third of the customers. A problem with one database or one machine then affects
only the customers whose live copy was there, and every database still has a standby copy after a machine
is lost.

**Who runs it.** Our own operator (this repository), a program inside the cluster that creates the SQL
machines, the groups, the logins and the network rules, and moves a customer's live copy when a machine
fails. The existing operator and OMS_AG stay untouched and remain the way back until they are empty.

**What a customer notices.**
- During the move to the new tier: one short planned stop per customer, expected 5 to 10 minutes
  (estimate), announced in advance, a few customers at a time, heavy customers alone.
- After the move: if a machine dies, only the customers whose live copy was on it (about a third) lose
  service, for an expected 40 to 75 seconds (estimate, to be measured), instead of every customer for over
  2 minutes. The other customers notice nothing. Every database keeps a standby copy throughout.
- Each customer connects with its own SQL login instead of the shared administrator login.
- The SQL machines answer only to the programs that are allowed to reach them, and reach out only to
  what SQL needs (backups to S3, name lookups, each other).

**What can go wrong, and how the design guards against it.**
- Two live copies of one database at once (split brain). We hit this on 2026-10-01. The design rules it
  out for committed writes: a live copy can only commit when a standby has the data, a failed live copy is
  fenced (stopped or proven cut off) before another copy is promoted, and the operator only ever promotes
  a copy that provably has everything. Details in [03-correctness.md](03-correctness.md).
- Lost data after a failover. Same rule: nothing a customer was told is saved can be lost by an
  automatic failover. Losing data needs an explicit human decision.
- Writes stop for a database only if two of its three machines are out at the same time; the operator
  then lets the last copy continue alone and says so.
- Running ~85 groups with 3 copies each (255 copies, 85 groups per SQL Server) is more groups than
  Microsoft has tested (10 groups, 100 databases per machine). It is not a hard limit. We test it at full
  scale before any customer moves.
- A wrong network rule can stop replication and therefore stop writes. The operator checks after
  every rule change and puts the old rule back if replication breaks.
- Bugs in our own operator. Mitigated by a failure-test suite on a scratch cluster that must pass before
  production, and by moving customers in waves with a way back for each.

**What is still open (owner decisions).** Machine size, the weekly maintenance window, how much each
customer login may do, and a few smaller points. All are listed with a recommendation in
[11-open-questions.md](11-open-questions.md). Edition is decided: Enterprise. Standard remains a supported
secondary mode of the operator ([07-editions.md](07-editions.md)).

## Owner decisions this design implements

- Own operator (this fork), own API group, namespace and names; never the same objects as v0.46.
- One availability group per tenant database on a new three-node tier; one SQL Server pod per node
  (shared instances); each node primary for about a third of the databases.
- Side-by-side migration in waves; OMS_AG, its two nodes and the v0.46 operator untouched until empty.
- Per-tenant SQL logins replace `sa`.
- **Enterprise edition (2026-11-17):** three replicas per group, one on each node; readable standby
  available but off by default. Standard (basic groups, two replicas) stays a supported secondary mode.
- Network isolation built into the instance set (2026-11-17).

**Why one group per tenant on Enterprise.** Enterprise would allow many databases per group, so per-tenant
groups are a choice, not a licence limit. They buy isolation of movement and failure: one tenant's database
fails over, is moved, drained, upgraded, restored or rolled back alone, a stuck database blocks only its own
group (today one unhealthy database blocked every tenant's refresh, incident 2026-10-12), and primaries can
be spread across the three nodes database by database. They cost scale: about 85 groups x 3 replicas, so 85
availability groups on every instance instead of a handful, ~170 secondary databases redoing log across the
tier, per-group seeding and bookkeeping, more HADR threads and DMV rows, and about 85 Services,
EndpointSlices and custom resources. Section 5 sizes this; test T27 must pass at full count before any
tenant moves.

## Decisions taken in this document (engineering)

1. API group `sqlop.digitaldisruptors.tech`, version `v1alpha1`, kinds `SQLInstanceSet`, `SQLDatabaseGroup`,
   `SQLDatabaseMove` (migration). Namespaces `sqlop-system` (operator) and `sqlop` (SQL tier).
2. One StatefulSet of one pod per member (a, b, c), each pinned to its own node. No owner references
   from custom resources to StatefulSets, PVCs or client Services.
3. `CLUSTER_TYPE = EXTERNAL` for every group. A restarted replica comes back RESOLVING and never
   makes itself primary. This is the property we rely on for fencing.
4. Default group: 3 synchronous replicas (a, b, c), `REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1`,
   readable standby off. REQUIRED is lowered to 0 only on a primary left without any promotable
   secondary, after the lost copies have been recorded as not promotable.
5. Promotion is always `FORCE_FAILOVER_ALLOW_DATA_LOSS` on a target that the operator has proven
   complete (highest hardened LSN among all promotable secondaries, all of which must answer), after the
   old primary is demoted or fenced. The non-forced `FAILOVER` is never used (it does not demote on
   EXTERNAL groups). Planned moves take the old primary's group `OFFLINE` first.
6. One selector-less Service per database plus an operator-managed EndpointSlice that points only at
   that database's primary.
7. The operator talks to SQL Server over TDS directly to pod IPs, not through `kubectl exec`.
8. Every role change is preceded by a generation bump written to the group's status with optimistic
   concurrency. No SQL role change happens without a successful write.
9. A fence-agent sidecar in each SQL pod holds a per-instance Lease and self-fences only when it is
   isolated and the API server is reachable from its peers. Required before any unplanned promotion.
10. The HADR endpoint is never restarted while the instance holds a primary. (v0.46 does this; on a
    shared instance it stalls every group on it.)
11. The instance set owns default-deny NetworkPolicies with generated allows.

## Documents

| File | Answers |
|---|---|
| [01-resources.md](01-resources.md) | 1. Resources, example YAML, status fields |
| [02-addressing.md](02-addressing.md) | 2. Client addressing, failover as seen by clients |
| [03-correctness.md](03-correctness.md) | 3. One writable primary, REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT, fencing, splits |
| [04-operations.md](04-operations.md) | 4. Failover, drain, re-protection, add/remove, rebalance, upgrade |
| [05-scale.md](05-scale.md) | 5. Threads, seeding, backups, recovery time |
| [06-logins.md](06-logins.md) | 6. Per-tenant logins |
| [07-editions.md](07-editions.md) | 7. Standard vs Enterprise |
| [08-migration.md](08-migration.md) | 8. Moving tenants off OMS_AG, retiring the old operator |
| [09-code-plan.md](09-code-plan.md) | 9. Code plan per backlog item (SQLOP-3..9) |
| [10-failure-tests.md](10-failure-tests.md) | 10. Failure-test plan and pass criteria |
| [11-open-questions.md](11-open-questions.md) | 11. Open questions with recommendations |
| [12-network-isolation.md](12-network-isolation.md) | Network isolation (owner addition 2026-11-17) |
| [13-deployment-notes.md](13-deployment-notes.md) | Before the first apply, never prune, storage reclaim (SQLOP-5) |
| [15-resource-governor.md](15-resource-governor.md) | Resource Governor in the operator; the GOV-130 hotfix on the old tier (SQLOP-14) |
| [16-dev-cluster-findings.md](16-dev-cluster-findings.md) | Findings from the first runs on Kubernetes (SQLOP-15) |
| [17-dev-rehearsal.md](17-dev-rehearsal.md) | Rehearsing the production migration on the dev cluster, new tier beside the old pair (SQLOP-18) |
| [18-scale-out.md](18-scale-out.md) | Scale-out: 2..16 members, pool placement, copy moves and the even-layout planner, drain and removal (SQLOP-19, design for review) |
| [19-slow-member.md](19-slow-member.md) | Slow member: detection against peers, asynchronous commit path, primary evacuation, re-protection (SQLOP-48, draft) |

## Conventions

- **[verified]** means checked in a cited source: this repository at commit `699097d` (path:line), the
  live measurements of 2026-11-17 in `_work/gov-127/sql-live/` (outside this repo, cited by file name),
  the incident notes, or Microsoft documentation (URL).
- **[estimate]** means reasoned from those facts, not measured. Every estimate has a test in
  [10-failure-tests.md](10-failure-tests.md) that measures it.
- **[unverified]** means a SQL Server or platform behaviour this design depends on and that nobody here
  has observed yet. Each one is a named test case.
- "Group" means one availability group holding one tenant database. "Member" means one SQL Server pod
  of the instance set (a, b or c). "Generation" is the operator's per-group epoch counter.

## Facts this design starts from (from the owner brief, verified 2026-11-17)

- Today: 2 nodes x 32 vCPU / 256 GB, one pod each (cpu 31 / 238Gi), SQL Server 2025 17.0.5005.3
  Developer edition, image `ghcr.io/squiderp/mssql-server-fts` (pull secret needed), CLUSTER_TYPE
  EXTERNAL, 83 databases in OMS_AG all synchronized, 616 GB data + 171 GB log (`sizes.txt`), 80 tenants
  plus 2 ECP databases plus `OMS_Environment`, 3 standalone test databases.
- Primary business-hours CPU p50 11 / p95 15 / max 22.6 cores (about 38 h of history). Buffer pool
  ~179 GB of pages against a 226 GB target, no memory pressure (`q11.out`: Database pages 23,502,853 x
  8 KB; Target pages 29,687,808).
- No tenant above 7 % of CPU. ZubiiKids, Shell-Headquarters, SkoolKraft make ~48 % of write volume
  (`combined.txt`: write 17.0 + 16.2 + 15.0 %).
- ~1,350 pooled connections, every tenant connects as `sa` to `oms-ag-listener` (`tenant-mssql-hosts.txt`:
  83 of 83). No cross-tenant references. Some tenant databases reference absent `qb*` databases
  (`crossdb-all.txt`); unchanged by this design.
- Only data compression is in use; no in-memory OLTP, columnstore, TDE, CDC (`feat.raw`, `q11.out`).
  Nothing reads the standby. Full-text catalogs in every database.
- Backups: full weekly, differential nightly, log every 15 min through the listener to S3
  (`k8s/platform/sql-ag/maintenance-cronjobs.yaml`); the log job skips databases being seeded since
  2026-10-13 (lines 281-289).
- Incident lessons: non-demoting FAILOVER on EXTERNAL, sequence_number epoch trap and misleading 41104,
  restart demotes, whole-group planned failover ~2-2.5 min with recovery completing ~123 s, logins and
  non-group databases are per instance, same-named stale copies are silent traps, seeding ~220 MB/s,
  log backup during seeding breaks it with 1412.

## Main Microsoft sources

- Basic availability groups: https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/basic-availability-groups-always-on-availability-groups
- HA and data protection for EXTERNAL groups (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT tables, sequence_number): https://learn.microsoft.com/en-us/sql/linux/sql-server-linux-availability-group-ha
- Failover on Linux and forced failover: https://learn.microsoft.com/en-us/sql/linux/sql-server-linux-availability-group-failover-ha
- Planned manual failover, including the cluster-type NONE procedure (OFFLINE, FORCE_FAILOVER, SET ROLE, RESUME): https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/perform-a-planned-manual-failover-of-an-availability-group-sql-server
- ALTER AVAILABILITY GROUP: https://learn.microsoft.com/en-us/sql/t-sql/statements/alter-availability-group-transact-sql
- Prerequisites, thread usage, tested limits: https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/prereqs-restrictions-recommendations-always-on-availability
- Automatic seeding: https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/automatic-seeding-secondary-replicas
- max worker threads: https://learn.microsoft.com/en-us/sql/database-engine/configure-windows/configure-the-max-worker-threads-server-configuration-option
- Environment variables (MSSQL_PID values incl. StandardDeveloper, EnterpriseDeveloper): https://learn.microsoft.com/en-us/sql/linux/sql-server-linux-configure-environment-variables
- Contained availability groups: https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/contained-availability-groups-overview
