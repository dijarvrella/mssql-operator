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
namespaces labelled `sqlop.digitaldisruptors.tech/tenant=true`, nothing else. Values are never printed; the
operator's Events mention only the Secret name and the slot.

## 6.4 Rotation

SQL Server has one password per login, so rotation alternates two logins (slots A and B), both mapped to
users in `db_owner`:
1. `kubectl annotate sqldg oms-skoolkraft sqlop.digitaldisruptors.tech/rotate-login=<time>`.
2. Operator generates a new password for the inactive slot, `ALTER LOGIN [..._b] WITH PASSWORD = N'..'` (or
   CREATE with its own fixed SID) on every member, enables it.
3. Operator switches the tenant Secret to slot B and records `rotation.slot: B`.
4. The tenant workloads pick it up on their next rollout (the operator adds annotation
   `sqlop.digitaldisruptors.tech/login-rotated` on the Secret; a chart checksum annotation or a manual
   `rollout restart` triggers it). Existing pooled connections stay valid; authentication happens only at
   connect.
5. After `rotation.graceMinutes` (default 60) and when `sys.dm_exec_sessions` shows no session for slot A
   on any member, `ALTER LOGIN [oms_skoolkraft] DISABLE`.

## 6.5 As built (SQLOP-7)

**API.** `SQLDatabaseGroup.spec.login` (optional; without it nothing changes and the tenant keeps
connecting as before): `name` (default below, immutable once set), `secret.namespace` and
`secret.name` (default `oms-sql-login`), `hideOtherDatabases` (default **false**, see below).
Annotations: `sqlop.digitaldisruptors.tech/rotate-login=<new value>` starts a rotation;
`sqlop.digitaldisruptors.tech/disable-previous-login=<token from the PreviousLoginEnabled condition>` confirms the old slot may be disabled; `confirmAfterMinutes` (default 15) is the minimum time after the switch before that is accepted. Status
`status.login` (name, active slot and login, Secret, switch time, per-member readiness, user check);
conditions `LoginsReady` and `PreviousLoginEnabled`.

**Naming (the SQLOP-14 classification key).** Folding: the database name in lower case, a leading
`oms_` removed, every character outside `[a-z0-9]` mapped to `_`, runs collapsed and trimmed, `oms_` in
front. If that equals the lower-cased database name (the database is `OMS_` + letters, digits and
single underscores), it is the name. Otherwise the folding lost information, and `__h` + the first 8
hex characters of SHA-256 of the exact database name are appended. Slot B is the slot A name + `__b`.

| Database | Slot A | Slot B |
|---|---|---|
| `OMS_SkoolKraft` (plain) | `oms_skoolkraft` | `oms_skoolkraft__b` |
| `OMS_Shell-Headquarters` (hyphen) | `oms_shell_headquarters__h<8 hex>` | `..__h<8 hex>__b` |
| `OMS_Shell_Headquarters` (the colliding pair's other half) | `oms_shell_headquarters` | `oms_shell_headquarters__b` |

A plain name never contains `__`, so it can never equal a hashed one; two hashed names are equal only
on a 32-bit hash collision; names differing only by case are one database on a case-insensitive
server (and two groups for them are refused). As a backstop, a group whose login name (both slots
derive from it) is already used by another group of the set gets no login, no user and no Secret
(`LoginsReady=False`, reason `LoginConflict`); the bootstrapped, then older group wins. An explicit
`spec.login.name` must match `^[a-z][a-z0-9]*(_[a-z0-9]+)*$` (no `__`). A classifier maps both slots
of a tenant to one key by removing a trailing `__b` from `ORIGINAL_LOGIN()`. The name is recorded in
`status.login.name` and never changes.

**Same SID and the same password hash on every member.** The operator generates a 32-character
password (letters, digits, `-_.!@#%^*+`: nothing that breaks the connection string or the JSON file
the OMS entrypoint writes), a random 16-byte SID, and computes the SQL Server password hash itself
(`0x0200` + 4-byte salt + SHA2-512 of the UTF-16LE password and the salt). Every member gets
`CREATE LOGIN ... WITH PASSWORD = <hash> HASHED, SID = <sid>, DEFAULT_DATABASE = [master]`: the plain
password never reaches SQL Server in statement text, and the stored hash is byte-identical everywhere.
The drift check compares SID, hash, enabled state and the `DENY VIEW ANY DATABASE` permission from the
shared member snapshot (`sys.sql_logins`, `sys.server_permissions`; no per-group query) and runs
`ALTER LOGIN` only for what differs. A login of the same name with another SID is never altered or
dropped: the member is reported not ready. Logins go on every member of the set (also members that
hold no replica of the group), and a member is JOINed only after the last pass found its login in
place, so a member rebuilt from an empty volume gets the login first. Before the tenant Secret is
written or changed, the hash a member reports for the login is checked against the password in the
operator (`logins.VerifyStored`: `0x0200` SHA2-512, `0x0300` PBKDF2-SHA512 of SQL Server 2025); a
mismatch keeps the Secret unwritten. No plain tenant password is ever sent to SQL Server (#60):
parameter values can be kept in cached plans and Extended Events. That the server accepts the
operator's hash for the password is proven by the real-SQL tests (a login after CREATE LOGIN ... HASHED).

**Credentials store.** One operator-only Secret per group, `sqlop-login-<group>` in the group's
namespace: SID, hash and password of slots A and B, the active slot, the last rotation token.
Inconsistent content (hash not matching the password) is refused, never "repaired". If the Secret is
missing while a login of either slot's name exists on any member (or a member cannot be read), no new
SID is generated: `LoginsReady=False`, reason `CredentialsMissing`, with the runbook in 13.6.

**The database user.** On the primary only, and only when in THIS reconcile the primary reports each
slot's login with OUR SID and was found ready, the database is ONLINE and READ_WRITE there, and the
database has neither `TRUSTWORTHY` nor cross-database ownership chaining (`DB_CHAINING`) on. Then: a
user with the login's SID is used as is (also under another name); an orphaned user of the login's
name (its SID maps to no login, as after a RESTORE from the old tier) is re-mapped with `ALTER USER ...
WITH LOGIN`, never dropped; a user of that name mapped to another existing login is a conflict for a
person; otherwise `CREATE USER ... FOR LOGIN`. The users are then read back, and `db_owner` is granted
only to the user whose SID is ours (by that user's own name). Re-checked after a role change (sequence
number), after a credential change and every 5 minutes.

**TRUSTWORTHY and ownership chaining.** Every database is owned by `sa`. With `TRUSTWORTHY ON`, a
`db_owner` can impersonate the database owner at server level and become sysadmin; with cross-database
ownership chaining on, objects owned by `dbo` can reach other databases owned by the same owner. The
snapshot reads `is_trustworthy_on`, `is_db_chaining_on` and the owner of every database; while either
is on, the operator creates and grants nothing and `LoginsReady` names the setting. It never changes
the setting itself. **Stronger option for the owner to decide later:** make each tenant database owned
by its own disabled, password-less SQL login (`ALTER AUTHORIZATION ON DATABASE::[db] TO [owner_x]`,
`ALTER LOGIN [owner_x] DISABLE`), so even a mistaken `TRUSTWORTHY ON` cannot lead to sa; the owner
SID lives in the database and in `master` of each instance, so it needs the same same-SID treatment as
the tenant logins, and the RESTORE path must re-apply it.

**DENY VIEW ANY DATABASE.** Default **off** (`hideOtherDatabases: false`) until the real-SQL test has
shown what the tenant login sees of its own database (`sys.databases`, `DB_ID`) and the OMS migrate and
refresh paths have been checked under it. SQL Server documents that the database a caller is connected
to is always visible in `sys.databases`; the opt-in real test records it. With it on, other tenants'
names disappear for the login; the login does not own its database (sa does), so a RESTOREd database
keeps owner, ownership chaining and dbo mapping as today.

**Tenant Secret: the keys the OMS pods read.** The OMS container entrypoint (`docker/entrypoint.sh`)
uses `DB_CONNECTION` when it is set, and only otherwise builds a connection string as `sa` from
`MSSQL_HOST`, `MSSQL_PORT`, `OMS_DB_NAME`, `MSSQL_SA_PASSWORD`. The chart gives the app pods the tenant
env Secret through `envFrom`. The operator's Secret carries `DB_CONNECTION`
(`Server=sql-<group>.<sql namespace>.svc.cluster.local,1433;Database=<db>;User Id=<login>;Password=<pw>;
TrustServerCertificate=True;Encrypt=False;`, the shape the entrypoint builds today), `MSSQL_HOST`,
`MSSQL_PORT`, `OMS_DB_NAME`, `MSSQL_USER`, `MSSQL_PASSWORD`; never an sa key. Switching a tenant over
is one values change: add `- secretRef: {name: oms-sql-login}` after the tenant env Secret in the
component's `envFrom` (a later source wins for the same key); switching back is removing it. The hook
jobs (migrate, refresh, backup) read `MSSQL_SA_PASSWORD` from the tenant env Secret by key and are
unchanged. Annotations on the Secret carry the slot and the rotation time, never values.

**Pairing with the tenant namespace.** `spec.login.secret.namespace` is free text, so a copy-paste
mistake could send tenant A's password to tenant B. Two checks, neither needing a new cluster-wide
right: (1) at most one group of a set writes into a given tenant namespace (the newer group gets
`LoginConflict`); (2) before every write, the operator reads the tenant Role `mssql-operator-tenant-login`
in that namespace (the Role grants `get` on itself by name): its annotation
`sqlop.digitaldisruptors.tech/login-for` must name `<group namespace>/<group>`, and it must grant `update` on the
Secret name the group uses (a custom `secret.name` therefore needs the Role generated with that
name). A person makes the pairing at onboarding in the tenant namespace; a wrong namespace in the
group then finds no matching Role and nothing is written.

**Rotation A/B.** On a new `rotate-login` value: the inactive slot gets a new password (same SID) in the
credential Secret first; its login is created or altered and enabled on every member and its user
mapped on the primary; only when every member is ready does the credential Secret's active slot move
and the tenant Secret follow (one update). The old slot then stays **enabled until a person confirms**
that every pod reading the tenant Secret has restarted. At the switch the operator generates a random
confirmation token, records it with the switch time in `status.login`, and shows it only in the
`PreviousLoginEnabled` condition together with the exact annotation to set
(`disable-previous-login=<token>`); a value set before the switch (for example together with the
rotation request) can never match. A second guard: the confirmation is ignored until
`spec.login.confirmAfterMinutes` (default 15: time for the tenant's pods to be restarted) have passed
since the switch. Then the old slot is disabled on every member as soon as every member can be read
and none shows a session of it. No timer alone: the operator cannot see which pods use the Secret (it
gets no right to list pods in tenant namespaces), and a workload that has not restarted would lose its
next connection.

**Users are never dropped.** If a database user named after the login turns out to be bound to another
login (right after `CREATE USER` the mapping is read back and checked), or such a user already exists,
nothing is granted and `LoginsReady` names the user and the login it belongs to, and stays so. A person
finds out whom the user belongs to and either drops it (`DROP USER`) if nobody needs it, or gives the
group another `spec.login.name`.

**RBAC.** Writing a Secret in a tenant namespace cannot be limited to one name for `create` (RBAC
`resourceNames` do not apply to create). Chosen: the operator's ClusterRole keeps only `get` and
`create` on Secrets (as before SQLOP-7); per tenant namespace, at onboarding, a Role and RoleBinding
(`config/tenant-rbac`) grant `create`, `get/update/patch` limited by `resourceNames` to the login
Secret's name, and `get` on the Role itself; no list, watch or delete. The credential Secrets in the
SQL namespace are updated through a Role confined to that namespace and limited by `resourceNames` to
`sqlop-login-<group>` (`config/sql-namespace-rbac`, one entry per group at onboarding). A cluster-wide
`secrets update` was rejected: it would let the operator rewrite every Secret in the cluster. Narrowing
the existing cluster-wide `get`/`create` to namespaced Roles is the RBAC follow-up recorded in 09.

**A contended logins read holds the logins pass of the whole group, bounded by the grace (SQLOP-21,
#49, review of #57).** The logins are read in a second batch after the member check (`LoginsSQL`,
`DEADLOCK_PRIORITY LOW`, `LOCK_TIMEOUT 2000`, `XACT_ABORT ON`). When that read loses a lock (deadlock
victim 1205, lock timeout 1222) on any member, the member's logins are unknown for that pass and,
while that has lasted less than the member-check grace (`--member-check-grace`, default 60 s), the
logins pass of the group decides nothing at all: no CREATE or ALTER LOGIN on any member, no rotation
prepared or switched, no tenant Secret written, no user created, and `LoginsReady` keeps its status
(one log line per pass, `sqlop_member_check_contended_total{phase="logins"}`). Once the member's
logins reads have been contended for the grace or longer, the member counts as not readable for
logins: the other members are reconciled, nothing is sent to that member, no rotation switches and the
previous slot is not disabled, and `LoginsReady=False` with reason `LoginsReadContended` names it,
until its logins are read again. A grace of 0 skips the wait. The member check itself (the first
batch) contended holds the group's pass under the same grace and, past it, reports the member as not
observed with `MemberCheckContended=True`.

### Divergences from the design (sections 6.1 to 6.4)

- `DEFAULT_DATABASE = [master]` instead of the tenant database: the database does not exist yet on a
  member being rebuilt and is not ONLINE on secondaries; the connection string names the database.
- `hideOtherDatabases` defaults to false (design: true) until the real-SQL test and the OMS migrate
  and refresh paths have been checked.
- The old slot is disabled only after a person confirms with an operator-generated token, at least
  `confirmAfterMinutes` after the switch, and with no session left (design: after `graceMinutes` and no
  session).
- The password is checked with the stored hash (computed by the operator) instead of a periodic
  `PWDCOMPARE` drift query; no `PWDCOMPARE` runs at all (#60): the stored hash is verified in the
  operator, also before each tenant Secret write.
- One credential Secret per group with both slots instead of one per slot.
- Login names `oms_<slug>[__h<8 hex>]` / `...__b` (design: `oms_<slug>_b`): collision-free by
  construction and unambiguous for SQLOP-14.
- `spec.login` is a single object (design: a list `logins[]` with `databaseRoles`); roles are fixed to
  `db_owner` (Q4). `serverLogins` (prometheus, sqlop_backup, personal logins) are not in this item.
- Tenant Secret keys: `DB_CONNECTION` + `MSSQL_*` + `OMS_DB_NAME` (what the entrypoint reads), not
  `MSSQL_DATABASE`; the chart change is adding a second `envFrom` source, not a `sql.secretName` value.
- The tenant namespace is paired through the tenant Role's annotation (design: a namespace label the
  operator would need a cluster-wide right to read).
- The hook jobs (migrate, refresh, backup) keep using sa; moving the migrate job to the tenant login
  is a chart change after the app runs on it.
