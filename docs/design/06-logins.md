# 6. Per-tenant logins

Today every tenant connects as `sa` (`q11.out`: database owner `sa` on 94 of 94 databases; brief: ~1,350
pooled connections as `sa`). The live instance already has app-specific logins for ECP
(`ecp_production_app`, `ecp_production_migrator`, ...) and personal read-only logins (`instance.txt`).

## 6.1 Shape

| Login | Kind | Rights | Used by |
|---|---|---|---|
| `oms_<slug>` (e.g. `oms_skoolkraft`) slot A and `oms_<slug>_b` slot B | SQL login, `CHECK_POLICY = OFF`, `DEFAULT_DATABASE = [OMS_<Name>]` | User in the tenant database, member of `db_owner`. No server roles, no server permissions. | OMS api, web, worker, globalapi, android, quickbooks, migrate job, refresh job |
| `sqlop_backup` | server login | `VIEW SERVER STATE`; `db_backupoperator` in every group database | backup CronJobs |
| `prometheus`, `fleetops`, personal `*_ro` logins | server logins from `SQLInstanceSet.spec.serverLogins` | as today, reviewed (Q8) | exporter, ops tools, people |
| `sa` | built-in | sysadmin | operator only; password in `sqlop-tier1-sa`, never handed to tenants |

`db_owner` per tenant is the first step (Q4): the migrate job runs schema changes and the refresh scripts
rebuild full-text catalogs, which need it. A later split into an app login (`db_datareader`,
`db_datawriter`, `EXECUTE`) and a migrator login is possible without changing the design. Whether OMS
touches anything outside its own database at run time (`master` shows high CPU in `load.txt`, which may be
monitoring or the app) is [unverified]; the migration verification step (8.5) runs the app under the
tenant login on the new tier before traffic is switched, which surfaces any missing right.

`DENY VIEW ANY DATABASE TO [oms_<slug>]` hides other tenants' database names from `sys.databases`
(by default every login can see the list). Recommended; it does not affect access to its own database
[unverified for OMS; checked in 8.5].

## 6.2 Same SID on every replica

A SQL login lives in `master` of each instance; the database user lives in the tenant database and is
replicated by the group. The user maps to the login by SID, so the login must have the same SID on all
members, or the user is orphaned after a failover [verified: incident 2026-10-12 recreated test logins with
the SID read from the other instance].

The operator:
1. On first reconcile generates `sid = 0x` + 16 random bytes and `password` = 32 random characters
   (letters, digits, symbols allowed by SQL Server), stores both in Secret `sqlop-login-<group>-<slot>` in
   `sqlop` (operator-only, `0600`-equivalent RBAC), and never logs them.
2. On every member (also members that hold no replica of the group, so any future placement works):
   ```sql
   IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = N'oms_skoolkraft')
     CREATE LOGIN [oms_skoolkraft] WITH PASSWORD = N'<pw>', SID = 0x<16 bytes>,
       DEFAULT_DATABASE = [OMS_SkoolKraft], CHECK_POLICY = OFF, CHECK_EXPIRATION = OFF;
   ELSE IF (SELECT sid FROM sys.server_principals WHERE name = N'oms_skoolkraft') <> 0x<16 bytes>
     THROW 50001, 'login exists with a different SID', 1;   -- group goes Blocked, human resolves
   ```
   Passwords are sent as parameters over the operator's encrypted TDS connection, never in log text.
3. In the database, on the primary only (replicates to the secondary):
   ```sql
   USE [OMS_SkoolKraft];
   IF USER_ID(N'oms_skoolkraft') IS NULL CREATE USER [oms_skoolkraft] FOR LOGIN [oms_skoolkraft];
   ALTER ROLE db_owner ADD MEMBER [oms_skoolkraft];
   ```
4. Drift check every 5 min: login exists, SID matches, not disabled, password verifies
   (`PWDCOMPARE(N'<pw>', password_hash)` on `sys.sql_logins`, passed as a parameter).
5. A member that is rebuilt from an empty volume gets all logins again before any group joins it.

## 6.3 Secret handed to the tenant

The operator writes Secret `oms-sql-login` (name from `spec.logins[].secret`) in the tenant namespace:

| Key | Value |
|---|---|
| `MSSQL_HOST` | `sql-oms-skoolkraft.sqlop.svc.cluster.local` |
| `MSSQL_PORT` | `1433` |
| `MSSQL_DATABASE` | `OMS_SkoolKraft` |
| `MSSQL_USER` | `oms_skoolkraft` or `oms_skoolkraft_b` (active slot) |
| `MSSQL_PASSWORD` | active slot password |

It is a new Secret next to the existing tenant secret, not an edit of it. The tenant chart chooses which one
the pods read (`sql.secretName` value), so the cutover and the rollback are both one values change
(section 8). RBAC: the operator gets `create/update/get` on Secrets with the name pattern used here in
namespaces labelled `sqlop.squiderp.net/tenant=true`, nothing else. Values are never printed; the
operator's Events mention only the Secret name and the slot.

## 6.4 Rotation

SQL Server has one password per login, so rotation alternates two logins (slots A and B), both mapped to
users in `db_owner`:
1. `kubectl annotate sqldg oms-skoolkraft sqlop.squiderp.net/rotate-login=<time>`.
2. Operator generates a new password for the inactive slot, `ALTER LOGIN [..._b] WITH PASSWORD = N'..'` (or
   CREATE with its own fixed SID) on every member, enables it.
3. Operator switches the tenant Secret to slot B and records `rotation.slot: B`.
4. The tenant workloads pick it up on their next rollout (the operator adds annotation
   `sqlop.squiderp.net/login-rotated` on the Secret; a chart checksum annotation or a manual
   `rollout restart` triggers it). Existing pooled connections stay valid; authentication happens only at
   connect.
5. After `rotation.graceMinutes` (default 60) and when `sys.dm_exec_sessions` shows no session for slot A
   on any member, `ALTER LOGIN [oms_skoolkraft] DISABLE`.

## 6.5 As built (SQLOP-7)

**API.** `SQLDatabaseGroup.spec.login` (optional; without it nothing changes and the tenant keeps
connecting as before): `name` (default below, immutable once set), `secret.namespace` and
`secret.name` (default `oms-sql-login`), `hideOtherDatabases` (default true), `graceMinutes` (default
60). Rotation: annotation `sqlop.squiderp.net/rotate-login=<any new value>`. Status `status.login`
(name, active slot and login, Secret, switch time, per-member readiness, user check) and condition
`LoginsReady`.

**Naming (the SQLOP-14 classification key).** Slot A = `oms_` + the database name in lower case
without a leading `oms_`, every character outside `[a-z0-9]` mapped to `_`, runs collapsed
(`OMS_SkoolKraft` -> `oms_skoolkraft`, `OMS_Shell-Headquarters` -> `oms_shell_headquarters`). Slot B =
slot A + `__b`. The slug never contains `__`, so a Resource Governor classifier maps both slots of a
tenant to one key by removing a trailing `__b` (`ORIGINAL_LOGIN()`), and nothing else needs a lookup
table. The name is recorded in `status.login.name` and never changes; `spec.login.name` (if set)
must match `^[a-z][a-z0-9]*(_[a-z0-9]+)*$` and is immutable.

**Same SID and the same password hash on every member.** The operator generates a 32-character
password (letters, digits, `-_.!@#%^*+`: nothing that breaks the connection string or the JSON file
the OMS entrypoint writes), a random 16-byte SID, and computes the SQL Server password hash itself
(`0x0200` + 4-byte salt + SHA2-512 of the UTF-16LE password and the salt). Every member gets
`CREATE LOGIN ... WITH PASSWORD = <hash> HASHED, SID = <sid>`: the plain password never reaches SQL
Server in statement text, and the stored hash is byte-identical everywhere. The drift check compares
SID, hash, enabled state and the `DENY VIEW ANY DATABASE` permission from the shared member snapshot
(`sys.sql_logins`, `sys.server_permissions`; no per-group query) and runs `ALTER LOGIN` only for what
differs. A login of the same name with another SID is never altered or dropped: the member is reported
not ready and a person resolves it. Logins go on every member of the set (also members that hold no
replica of the group), and a member is JOINed only after the last pass found its login in place, so a
member rebuilt from an empty volume gets the login first. Before the tenant Secret is written or
changed, SQL Server itself confirms the password against the computed hash (`PWDCOMPARE`, password
sent as a parameter); a mismatch keeps the Secret unwritten.

**Credentials store.** One operator-only Secret per group, `sqlop-login-<group>` in the group's
namespace: SID, hash and password of slots A and B, the active slot, the last rotation token.
Inconsistent content (hash not matching the password) is refused, never "repaired".

**The database user.** On the primary only (when it reports the database ONLINE and READ_WRITE; the
user replicates), re-checked after a role change (sequence number), after a credential change and every
5 minutes: a user with the login's SID is used as is (also under another name); an orphaned user of the
login's name (its SID maps to no login, as after a RESTORE from the old tier) is re-mapped with `ALTER
USER ... WITH LOGIN`, never dropped; a user of that name mapped to another existing login is a conflict
for a person; otherwise `CREATE USER ... FOR LOGIN`. Membership: `db_owner` of this database only. No
server role, no server permission besides the `DENY`.

**DENY VIEW ANY DATABASE.** SQL Server documents that the database a caller is connected to is
always visible in `sys.databases` [documented; the opt-in real test that checks it was written but not
yet run, see the PR], so the app's own connection (the OMS connection string names its
database) is unaffected; `master` and `tempdb` stay visible; other tenants' names disappear. What it
does hide: the login's own database is not listed when the login is connected to another database
(it has no access to any other anyway). The login does not own its database: ownership stays with sa,
so a RESTOREd database keeps its owner, ownership chaining and dbo mapping as today. The opt-in real
SQL test records `sys.databases` and `DB_ID()` as the tenant; `hideOtherDatabases: false` is the per
tenant escape hatch if the migration verification (8.5) finds a dependency.

**Tenant Secret: the keys the OMS pods read.** The OMS container entrypoint (`docker/entrypoint.sh`)
uses `DB_CONNECTION` when it is set, and only otherwise builds a connection string as `sa` from
`MSSQL_HOST`, `MSSQL_PORT`, `OMS_DB_NAME`, `MSSQL_SA_PASSWORD`. The chart gives the app pods the tenant
env Secret through `envFrom`. The operator's Secret (default `oms-sql-login`) carries `DB_CONNECTION`
(`Server=sql-<group>.<sql namespace>.svc.cluster.local,1433;Database=<db>;User Id=<login>;Password=<pw>;
TrustServerCertificate=True;Encrypt=False;`, the shape the entrypoint builds today), `MSSQL_HOST`,
`MSSQL_PORT`, `OMS_DB_NAME`, `MSSQL_USER`, `MSSQL_PASSWORD`; never an sa key. Switching a tenant over
is one values change: add `- secretRef: {name: oms-sql-login}` after the tenant env Secret in the
component's `envFrom` (a later source wins for the same key); switching back is removing it. The hook
jobs (migrate, refresh, backup) read `MSSQL_SA_PASSWORD` from the tenant env Secret by key and are
unchanged. Annotations on the Secret carry the slot and the rotation time, never values.

**Rotation A/B.** On a new `rotate-login` value: the inactive slot gets a new password (same SID) in the
credential Secret first; its login is created or altered and enabled on every member and its user
mapped on the primary; only when every member is ready does the credential Secret's active slot move
and the tenant Secret follow (one update). The old slot stays enabled for `graceMinutes` and as long
as `sys.dm_exec_sessions` shows any session of it on any member (or a member cannot be read); then it
is disabled on every member. The tenant pods pick up the new Secret on their next rollout; pooled
connections stay valid (authentication happens at connect).

**RBAC.** Writing a Secret in a tenant namespace cannot be limited to one name for `create` (RBAC
`resourceNames` do not apply to create). Chosen: the operator's ClusterRole keeps only `get` and
`create` on Secrets (as before SQLOP-7); per tenant namespace, at onboarding, a Role and RoleBinding
(`config/tenant-rbac`) grant `create` and `get/update/patch` limited by `resourceNames` to the login
Secret's name; no list, watch or delete. The credential Secrets in the SQL namespace are updated
through a Role confined to that namespace (`config/sql-namespace-rbac`, update/patch only). Without
the tenant RoleBinding the first creation still works (ClusterRole) but a rotation's update is
Forbidden and `LoginsReady` names the Role to apply. A cluster-wide `secrets update` was rejected: it
would let the operator rewrite every Secret in the cluster. Narrowing the existing cluster-wide
`get`/`create` to namespaced Roles is the RBAC follow-up already recorded in 09.

### Divergences from the design (sections 6.1 to 6.4)

- `DEFAULT_DATABASE = [master]` instead of the tenant database: the database does not exist yet on a
  member being rebuilt and is not ONLINE on secondaries; the connection string names the database.
- The password is checked with the stored hash (computed by the operator) instead of a periodic
  `PWDCOMPARE` drift query; `PWDCOMPARE` runs once before each tenant Secret write.
- One credential Secret per group with both slots instead of one per slot.
- Login name pattern `oms_<slug>` / `oms_<slug>__b` (design: `oms_<slug>_b`): the double underscore
  keeps the slot suffix unambiguous for SQLOP-14.
- `spec.login` is a single object (design: a list `logins[]` with `databaseRoles`); roles are fixed to
  `db_owner` (Q4). `serverLogins` (prometheus, sqlop_backup, personal logins) are not in this item.
- Tenant Secret keys: `DB_CONNECTION` + `MSSQL_*` + `OMS_DB_NAME` (what the entrypoint reads), not
  `MSSQL_DATABASE`; the chart change is adding a second `envFrom` source, not a `sql.secretName` value.
- The hook jobs (migrate, refresh, backup) keep using sa; moving the migrate job to the tenant login
  is a chart change after the app runs on it.

