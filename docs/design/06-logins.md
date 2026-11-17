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
