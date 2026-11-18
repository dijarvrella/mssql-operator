# 15. Resource Governor (SQLOP-14)

Per-tenant CPU limits on the new tier, owned by the operator so that every member has the same
configuration by construction and new tenants are covered without a script.

## 15.1 The hotfix on the old tier (GOV-130, 2026-11-17/18)

Before this item, Resource Governor was put on the current production SQL servers by hand from the
scripts in the k8s repository (`platform/sql-ag/resource-governor/`: README with design, risks and
CI results; `generate.py`; `tenants.txt`; `settings.ini`; staged SQL; `ci/run-tests.sh`). It follows
the owner's "SQL Resource Split" plan:

- tiers: large tenants in their own pools, medium / small / test in shared pools, a maintenance pool
  (ECP, refresh and pre-sync jobs); one workload group per tenant database;
- a schema-bound classifier with no table access that labels a connection by the database it names,
  with a host-name guard, because every tenant logs in as `sa` there; a never-capped platform group
  for our own tooling;
- stages: labels only, CPU caps (loose, then target), per-query limits, requests at once, each with
  its own undo; three rollback levels; recovery from a lock-out through the dedicated admin
  connection from inside the pod (`kubectl exec ... -S admin:localhost`), remote DAC not enabled.

**Production finding used here:** labelling took hold within seconds, not hours. A pooled connection
that is reused is reset (`sp_reset_connection`), and the reset runs classification again, so busy
tenants were labelled at their next request. Sessions that never reset (the workers' leader-election
connections, about one per worker) stay in `default` until the pod restarts. The new tier behaves the
same: after a classifier or group change, expect the bulk of a tenant's sessions in its group within
seconds and a handful of long-lived ones in `default` until the next rollout.

## 15.2 What the operator does on the new tier

**Spec.** `SQLInstanceSet.spec.resourceGovernor` (unset: the operator never touches Resource
Governor):

| Field | Meaning |
|---|---|
| `enabled` | `true` installs and keeps the configuration; `false` runs `ALTER RESOURCE GOVERNOR DISABLE` on every member (objects kept, instant off switch) |
| `enforceEnabled` | re-enable a member a person disabled by hand (default off: reported only) |
| `stages.capCPU`, `stages.perQueryLimits`, `stages.requestsAtOnce` | each limit stage independently on or off; all off = labels only |
| `pools[]` | shared pools `rgp_<name>`: min / max / cap CPU percent, min / max memory percent |
| `classes[]` | tiers: `pool` (shared) or `ownPool` (a pool `rgp_<login>` per tenant with these limits); per-group `maxDOP`, `requestMaxMemoryGrantPercent`, `groupMaxRequests` |
| `defaultClass` | the class of a group that names none |
| `allowRaiseAboveServerMaxDOP` | a class `maxDOP` above the server's `max degree of parallelism` is refused without it (a group MAX_DOP overrides the server setting) |
| `maxLoginMillis` | after a change on a member, a login slower than this (default 2000) rolls the member back |
| `remoteDAC` | also allow the rollback through the dedicated admin connection (see 15.4) |

`SQLDatabaseGroup.spec.resourceClass` names the class (empty = default). One workload group per
database group, named exactly like the tenant login (SQLOP-7, `status.login.name`), in the class's
pool. A group without a tenant login has no workload group (its connections are `sa` and land in
`default`, as before).

**Classifier: a pure rule, no per-tenant branch.**

```sql
DECLARE @login sysname = ISNULL(SUSER_SNAME(), N'');
DECLARE @db sysname = ISNULL(ORIGINAL_DB_NAME(), N'');
IF @login NOT LIKE N'oms[_]%' OR @db IN (N'', N'master', N'tempdb', N'model', N'msdb')
    RETURN N'default';
IF RIGHT(@login, 3) = N'__b' RETURN LEFT(@login, LEN(@login) - 3);
RETURN @login;
```

- The key is the tenant login, both slots (`__b` stripped: the SQLOP-7 naming guarantees a base name
  never ends in `__b`). A login's workload group has the login's name, so a tenant added later needs
  only its group, never a classifier change; a name without a group lands in `default` (documented
  SQL Server rule), so a tenant whose group is not created yet is unlimited, not broken.
- The database is the consistency check: a tenant connection that names no database or a system
  database stays in `default`. A full "login matches database" comparison is not needed and would
  need a per-tenant table or branch: the tenant login has a user only in its own database (SQLOP-7),
  so it cannot work in another tenant's database at all.
- Everything else lands in `default`, which the operator never limits: `sa` (the operator itself,
  backups, refresh jobs), monitoring, people, ECP logins. There is no platform group: nothing of ours
  needs a label to stay uncapped.
- Versioned by the first 12 hex characters of SHA-256 of its body (`version:` line); schema-bound;
  built-in functions only. Its version changes only when the operator's code changes it.

**Per member: compare before altering.** The controller reads each member's configuration in one
batch (`sys.resource_governor_configuration`, pools, groups, `is_reconfiguration_pending`, the
function's definition, the server's MAXDOP) and computes a normalized fingerprint (pools, groups,
enabled, classifier version), shown per member in `status.resourceGovernor.members`. The plan for a
member contains only what differs; nothing differs = no statement and no `RECONFIGURE`. It never drops
a pool or a group, never moves a group to another pool (a group with sessions cannot move; it reports
the refusal and a person drops the group when it has no sessions), never replaces a classifier it did
not create, and a cap or limit change never touches the classifier. Members must all report the
same fingerprint: condition `ResourceGovernorConsistent`.

**Manual DISABLE is respected.** `ALTER RESOURCE GOVERNOR RECONFIGURE` enables Resource Governor, so
"most scripts re-enable implicitly" (hotfix review). Here a member whose operator classifier is
configured but Resource Governor is disabled is `DisabledByHand`: reported
(`ResourceGovernorDrift`), and no statement at all runs on it (not even a cap change, whose
`RECONFIGURE` would re-enable it) unless `enforceEnabled`. A member the operator itself rolled back is
not "by hand" and gets the next configuration.

## 15.3 Rollout and verification

- Nothing is changed while a member rollout (`status.rollout`) or any group transition is in
  progress, while any member cannot be read, or while the spec is invalid (`ResourceGovernorHeld`,
  `ResourceGovernorValid`).
- At most one member per reconcile, the member holding the fewest primaries (by the groups' recorded
  state) first, so a secondary always gets a new configuration first.
- On that member: a session is opened BEFORE the change and held; the median of 5 fresh logins is
  measured (baseline); the statements run on the held session; logins are measured again (median of
  5, re-probed up to 3 times 2 s apart before a slow or failed result counts, so normal jitter under
  load does not trigger a rollback).
- **Tenant-path proof on every member.** A secondary cannot open a tenant database, so a real
  tenant login cannot be classified there. Instead the operator keeps a tiny local database
  `sqlop_rgprobe` on each member and two probe logins `oms_sqlop_rgprobe` and `oms_sqlop_rgprobe__b`
  (a user in that database; a fresh random password set for each probe; enabled only during the probe)
  whose workload group `oms_sqlop_rgprobe` is in the `default` pool (never limited). After the change,
  both probe logins log in naming `sqlop_rgprobe`, and the held sa session reads each probe session's
  workload group: it must be `oms_sqlop_rgprobe`. This exercises exactly the classifier's tenant branch
  (login prefix, slot B suffix, a user database) on every member regardless of role. If a group's
  primary is the member, a real tenant login of that group must also land in its own group. No member
  is marked Applied without the probe result; a probe that cannot run counts as a failure.
- Failure: a plan that did not touch the classifier (caps, limits, new groups) is **reverted value by
  value** on that member (logins cannot have been made slow by it; Resource Governor stays enabled);
  otherwise, or if the revert fails, `ALTER RESOURCE GOVERNOR DISABLE` on that member through the held
  session (not re-classified as long as it is not returned to a pool), or through the DAC (15.4).
- **Back to a consistent tier.** The last configuration that was applied on ALL members is recorded in
  `status.resourceGovernor.lastGood` (rendered pools and groups, fingerprint). After a failure the
  target of every member becomes that configuration: members already changed are returned to it one at
  a time with the same verification, the failed member too (`ResourceGovernorRolledBack`, reason
  `ReturningToLastGood`). If there is none (the very first configuration failed) or returning fails as
  well, the target is Resource Governor off on every member (reason `DisabledEverywhere`); the
  condition always lists each member's state and enabled flag, so "disabled on one, enabled on others"
  is never silent. The new configuration is tried again when the spec changes.
- **A restore never touches the classifier.** The operator can only create its current classifier
  text, so a restore brings back pools, groups, limits and the enabled flag and keeps the classifier a
  member already has (installed and proven there). If the failed change was the classifier itself
  (installing or replacing it failed its proof), the restore target is off on every member, with the
  condition saying so. Independent loop guard: the operator replaces an existing classifier on a member
  at most once per spec fingerprint and operator classifier version (`classifierChanges` per member);
  a plan that wants to replace it again is refused (`Refused`, "loop guard") until either changes. A
  member rebuilt from an empty volume (no classifier function) is installed regardless.
- **Holds are narrow.** During a group's role or membership change only additions go through (a new
  workload group or pool, nothing existing touched, classifier unchanged, and no reconfiguration
  pending on the member, since the closing RECONFIGURE would activate it): a new tenant is never
  blocked by another tenant's transition. A member with a pending reconfiguration waits, and the hold
  condition names it. A refused object (a group that would have to move pools) is
  left out of the plan and named in the conditions; the rest of the plan is applied.
- `enabled: false` disables every readable member at once (it is the off switch; no verification).
  It disables ANY Resource Governor configuration on the member, also one made by hand.
- **Pools.** Pools are never dropped by default. The 64-pool limit is counted over what will exist on
  the member (pools wanted plus pools still there); a change that would exceed it is refused with the
  list of leftovers. Leftover pools (`rgp_*`, not wanted, no workload group, hence no session) are listed
  per member in status; `spec.resourceGovernor.dropLeftoverPools` (default off) drops exactly those.
- **New and rebuilt members.** The group controller reads each member's Resource Governor state in
  its own snapshot. A member is joined to a group (and a group is created) only when that member is
  observed with Resource Governor enabled, the operator's current classifier configured, and this
  group's workload group (named like its tenant login) in the class's pool, or when the spec has no
  Resource Governor or `enabled: false`. Other members' states and other groups' refusals do not
  matter. Otherwise the group shows `JoinWaiting` (reason `ResourceGovernorPending`) naming what is
  missing. The check reads the state in effect (`sys.dm_resource_governor_configuration`: the
  classifier in effect, no reconfiguration pending; the workload groups in effect), not the catalog,
  so a classifier attached but not yet activated does not count. A member disabled by hand blocks joins
  onto it until enforced or the spec turns it off.
- **Tier off by the operator's own decision.** When the operator switched every member off after a
  failure (`DisabledEverywhere`: no last good configuration, a failed restore, or a failed classifier)
  and every member reports Resource Governor disabled, `status.resourceGovernor.offByOperator` is true
  and joins and bootstraps proceed: every member is equally unlimited, so a join changes nothing about
  limits. Trade-off, stated plainly: while the tier is off, every tenant runs without any limit, and the
  `ResourceGovernorRolledBack` condition says so until the spec changes. Members that differ (one on,
  one off) still block joins. SQLOP-6 must apply the same precondition before it promotes onto a member.

## 15.4 The dedicated admin connection

go-mssqldb supports the DAC with the `admin` protocol (`admin:<host>`, TCP 1434 for a default
instance; `msdsn` "tcpParser{Prefix: admin}"). SQL Server accepts a DAC connection from another host
only with `sp_configure 'remote admin connections', 1`; the operator runs in another pod, so it can use
the DAC only if that setting is on and port 1434 is open to it. Chosen:

- **Default: no remote DAC.** The rescue is the session the operator opened before the change. It is
  the same idea as the DAC (an already-established session is not subject to a new classifier) without
  widening the admin surface. If that session is lost as well, the condition names the manual step: the
  DAC from inside the pod (`sqlcmd -S admin:localhost ... ALTER RESOURCE GOVERNOR DISABLE`), which needs
  no setting (hotfix README: CI-tested with the setting at 0).
- **`remoteDAC: true`** (opt-in): the instance set sets `remote admin connections = 1` on every member
  and the ingress NetworkPolicy allows TCP 1434 from the operator pods only; the rollback then tries the
  DAC when the held session fails. Only on this tier, only when the owner asks.
- Not built: an exec-free in-pod sidecar with its own `admin:localhost` path (would avoid both the
  setting and `kubectl exec`; a follow-up if remote DAC is not wanted and the held session ever proves
  insufficient).

## 15.5 Metrics and status

Status carries only the per-member state, fingerprint, enabled flag, classifier version, the login
time measured at the last change and a message. Counters go to Prometheus from the operator's metrics
endpoint, read with the configuration (once a minute):

| Metric | Labels | From |
|---|---|---|
| `sqlop_rg_pool_cpu_usage_ms_total` | set, member, pool | `sys.dm_resource_governor_resource_pools.total_cpu_usage_ms` |
| `sqlop_rg_pool_cpu_violation_delay_ms_total` | set, member, pool | `total_cpu_violation_delay_ms` (the cap held the pool back) |
| `sqlop_rg_group_cpu_usage_ms_total` | set, member, group, pool | `sys.dm_resource_governor_workload_groups.total_cpu_usage_ms` |
| `sqlop_rg_group_requests_total`, `sqlop_rg_group_queued_requests_total` | ... | `total_request_count`, `total_queued_request_count` |
| `sqlop_rg_group_queued_requests`, `sqlop_rg_group_active_requests` | ... | `queued_request_count`, `active_request_count` (now) |
| `sqlop_rg_group_cpu_limit_violations_total`, `sqlop_rg_group_reduced_memgrants_total` | ... | `total_cpu_limit_violation_count`, `total_reduced_memgrant_count` |

The owner's review of the tiers every few days: `rate(sqlop_rg_group_cpu_usage_ms_total[1h])` per
group against its pool's cap, and `rate(sqlop_rg_pool_cpu_violation_delay_ms_total[5m]) > 0` for a cap
that bites. About 85 groups x 3 members x 7 series; counters restart with the instance (`rate()`
handles that).

## 15.6 How a tenant's class carries over at migration

The old tier's `tenants.txt` gives each database a tier (`large`, `medium`, `small`, `test`, `maint`).
At migration (section 8) the tenant's SQLDatabaseGroup gets `resourceClass` = that tier, and the set's
classes reproduce `settings.ini` per stage (large: `ownPool` with the stage's cap; medium, small, test:
shared pools). The stage switches on the new tier start where the old tier is at that time (labels
only first, then caps). Differences: the workload group is named like the login (`oms_<slug>`), not
like the database; ECP (`ecp_*` logins) and the maintenance jobs (`sa`) are not classified on the new
tier and stay in `default` (the maintenance pool has no equivalent yet); there is no host-name guard
(no shared `sa` for tenants on the new tier).

## 15.7 Divergences from the brief, stubs, unverified

- Workload group = login name, not database name; no `maint` class (ECP and jobs uncapped).
- Automatic rollback is a value revert (classifier untouched) or DISABLE on the member (level 1), then
  the whole tier returns to the last good configuration; levels 2 and 3 (classifier removal, drop all)
  stay manual. Groups no longer wanted are never dropped; leftover pools only with the switch.
- The tenant path is proven on every member with the operator's probe logins and a local probe
  database (objects the brief did not name); a real tenant login is checked in addition where the
  member is primary.
- Remote DAC is opt-in; the default rescue is the held session.
- No status for per-pool usage (metrics only).
- Unverified until the sqlserver-tagged tests run (SQLOP-8 CI harness; variables `SQLOP_TEST_SQL_PORT`
  and `SQLOP_TEST_SQL_PASSWORD_FILE`): the observe batch's columns on SQL Server 2025
  (`request_max_memory_grant_percent_numeric`, `total_cpu_violation_delay_ms`), classification by login
  for both slots, the login-time cost of the classifier, the cap under a CPU burn, the held-session
  rescue from a slow classifier, and the DAC through go-mssqldb's `admin` protocol.
