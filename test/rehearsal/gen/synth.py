#!/usr/bin/env python3
"""Generator for the SQLOP-18 dev rehearsal's synthetic databases (generate only; nothing is applied).

Writes, per database, the T-SQL to create, fill and load it, and the Kubernetes manifest of its write
load, into --out (default test/rehearsal/out/gen/synth). Generated rows only, no customer data.

Why these sizes and write shapes (6 GiB members: container 6Gi, memoryLimitMB 4608, max server
memory 3584 MB, so roughly 2.5-3 GB of buffer pool, and every member holds a copy of every database):

  database           data   shape          what it exercises
  OMS_DevSynthA      5 GB   steady-high    larger than the buffer pool: a move or a new primary reads from
                                           disk; constant log send (about 0.5 MB/s) to two secondaries
  OMS_DevSynthB      4 GB   bursty-high    a 60-80 MB log burst every 30 s on top of steady inserts: send
                                           and redo queues spike, so a cut during a burst shows the catch-up
  ECPuller_K8s_Dev   2 GB   queue          ECP-shaped: insert, take and delete a message queue plus a
                                           history table; high log churn, small hot table
  OMS_DevSmall1      1 GB   light + FTS    the pilot move; six full-text catalogs (one index each), so a
                                           move proves the CONTAINS probe per catalog before the tenant
  OMS_DevSmall2      1 GB   light          a second small group, so the 2/2/2 spread has six groups
  OMS_DevStandalone  1 GB   light          in no availability group (like production's test and *_next
                                           databases); its own full and log chain; the no-group move

With the tenant database (about 28 GB data + 4 GB log on dev), each member holds about 46 GB. The two
heavy writers and the ECP-shaped database are meant to sit on three different members (plan Phase 2,
step 4); with SynthA and SynthB together on one 3.5 GB instance their working sets do not both fit,
which is what makes the spread measurable.

Files per database (run in order with sqlcmd; variables are sqlcmd scripting variables, read from the
environment or -v, never written into the files):
  01-create.sql   CREATE DATABASE (FULL recovery) and the probe table      on the old primary
  02-schema.sql   tables of the write shape
  03-fill.sql     set-based fill to the target size, in batches            (before the first full
                  backup the log is reused, so the fill does not grow it)
  04-fts.sql      six full-text catalogs and indexes (FTS database only)
  05-backup.sql   the first full backup to $(BACKUP_URL) (dev bucket prefix), then for a group database
                  ALTER AVAILABILITY GROUP [$(AG_NAME)] ADD DATABASE; for the standalone database a log
                  backup that starts its own chain
  06-login.sql    the probe/load login with a fixed SID (same on every replica), password $(LOAD_PASSWORD)
  tick.sql        one unit of the write shape; the load Deployment runs it every --tick-ms
  load.yaml       ConfigMap (tick.sql) + Deployment that runs the tick loop with sqlcmd
"""

import argparse
import hashlib
import os
import sys
import textwrap

ROW_BYTES = 1000  # padded row size used to size the fill

DATABASES = [
    # name, data GB, shape, in AG, full-text catalogs, tick ms
    ("OMS_DevSynthA", 5, "steady-high", True, 0, 200),
    ("OMS_DevSynthB", 4, "bursty-high", True, 0, 1000),
    ("ECPuller_K8s_Dev", 2, "queue", True, 0, 500),
    ("OMS_DevSmall1", 1, "light", True, 6, 1000),
    ("OMS_DevSmall2", 1, "light", True, 0, 1000),
    ("OMS_DevStandalone", 1, "light", False, 0, 1000),
]


def slug(name):
    return name.lower().replace("_", "-")


def sid_for(login):
    """Fixed 16-byte SID from the login name, so every replica creates the same SID."""
    return "0x" + hashlib.sha256(("sqlop-18 " + login).encode()).hexdigest()[:32].upper()


PROBE_TABLE = """IF OBJECT_ID(N'dbo.sqlop_probe', N'U') IS NULL
CREATE TABLE dbo.sqlop_probe (
  run_id    varchar(64)  NOT NULL,
  seq       bigint       NOT NULL,
  client_ms bigint       NOT NULL,
  server_ts datetime2(3) NOT NULL CONSTRAINT DF_sqlop_probe_ts DEFAULT SYSUTCDATETIME(),
  served_by sysname      NOT NULL CONSTRAINT DF_sqlop_probe_srv DEFAULT CONVERT(sysname, @@SERVERNAME),
  CONSTRAINT PK_sqlop_probe PRIMARY KEY CLUSTERED (run_id, seq)
);"""


def create_sql(name, gb):
    data_mb = int(gb * 1024 * 1.15)
    log_mb = 2048 if gb >= 4 else 1024
    return f"""-- {name}: dev-only synthetic database (SQLOP-18). Run on the old tier's primary instance.
:on error exit
SET NOCOUNT ON;
IF DB_ID(N'{name}') IS NOT NULL THROW 50000, '{name} exists already', 1;
CREATE DATABASE [{name}]
  ON PRIMARY (NAME = N'{name}', FILENAME = N'/var/opt/mssql/data/{name}.mdf', SIZE = {data_mb}MB, FILEGROWTH = 256MB)
  LOG ON (NAME = N'{name}_log', FILENAME = N'/var/opt/mssql/data/{name}_log.ldf', SIZE = {log_mb}MB, FILEGROWTH = 256MB);
ALTER DATABASE [{name}] SET RECOVERY FULL;
ALTER DATABASE [{name}] SET PAGE_VERIFY CHECKSUM;
ALTER DATABASE [{name}] SET AUTO_CLOSE OFF;
GO
USE [{name}];
{PROBE_TABLE}
GO
"""


def schema_sql(name, shape, fts):
    t = [f"-- {name}: tables for the '{shape}' write shape\n:on error exit\nUSE [{name}];\nSET NOCOUNT ON;\n"]
    t.append("""CREATE TABLE dbo.synth_rows (
  id        bigint IDENTITY(1, 1) NOT NULL CONSTRAINT PK_synth_rows PRIMARY KEY CLUSTERED,
  grp       int           NOT NULL,
  amount    decimal(12,2) NOT NULL,
  status    tinyint       NOT NULL,
  updated   datetime2(3)  NOT NULL CONSTRAINT DF_synth_rows_upd DEFAULT SYSUTCDATETIME(),
  note      nvarchar(200) NOT NULL,
  pad       char(800)     NOT NULL CONSTRAINT DF_synth_rows_pad DEFAULT ('x')
);
CREATE INDEX IX_synth_rows_grp ON dbo.synth_rows (grp, status) INCLUDE (amount);
CREATE TABLE dbo.synth_tick (k tinyint NOT NULL PRIMARY KEY, n bigint NOT NULL);
INSERT dbo.synth_tick (k, n) VALUES (1, 0);
""")
    if shape == "queue":
        t.append("""CREATE TABLE dbo.ecp_queue (
  id        bigint IDENTITY(1, 1) NOT NULL CONSTRAINT PK_ecp_queue PRIMARY KEY CLUSTERED,
  channel   int            NOT NULL,
  payload   nvarchar(2000) NOT NULL,
  created   datetime2(3)   NOT NULL CONSTRAINT DF_ecp_queue_created DEFAULT SYSUTCDATETIME(),
  taken     bit            NOT NULL CONSTRAINT DF_ecp_queue_taken DEFAULT (0)
);
CREATE INDEX IX_ecp_queue_taken ON dbo.ecp_queue (taken, id);
CREATE TABLE dbo.ecp_history (
  id        bigint         NOT NULL CONSTRAINT PK_ecp_history PRIMARY KEY CLUSTERED,
  channel   int            NOT NULL,
  payload   nvarchar(2000) NOT NULL,
  created   datetime2(3)   NOT NULL,
  done      datetime2(3)   NOT NULL CONSTRAINT DF_ecp_history_done DEFAULT SYSUTCDATETIME()
);
""")
    if fts:
        for i in range(1, fts + 1):
            t.append(f"""CREATE TABLE dbo.fts_doc{i} (
  id   int IDENTITY(1, 1) NOT NULL CONSTRAINT PK_fts_doc{i} PRIMARY KEY CLUSTERED,
  body nvarchar(1000) NOT NULL
);
""")
    t.append("GO\n")
    return "".join(t)


def fill_sql(name, gb, shape, fts):
    rows = int(gb * 1024 ** 3 / ROW_BYTES)
    hist = rows // 2 if shape == "queue" else 0
    main = rows - hist
    s = [f"""-- {name}: fill to about {gb} GB ({main:,} rows of ~{ROW_BYTES} bytes{f' + {hist:,} history rows' if hist else ''}).
-- Batches of 50,000 rows, each its own transaction; run before the first full backup (the log is
-- reused until then). Expect a few minutes per GB on a dev r3-16 node.
:on error exit
USE [{name}];
SET NOCOUNT ON;
DECLARE @target bigint = {main}, @have bigint = (SELECT COUNT_BIG(*) FROM dbo.synth_rows), @batch int = 50000;
WHILE @have < @target
BEGIN
  INSERT dbo.synth_rows (grp, amount, status, note)
  SELECT TOP (CASE WHEN @target - @have < @batch THEN @target - @have ELSE @batch END)
         ABS(CHECKSUM(NEWID())) % 1000, ABS(CHECKSUM(NEWID())) % 100000 / 100.0, ABS(CHECKSUM(NEWID())) % 5,
         CONCAT(N'synthetic row ', @have + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)))
  FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b;
  SET @have += @@ROWCOUNT;
  CHECKPOINT;
END
GO
"""]
    if hist:
        s.append(f"""USE [{name}];
SET NOCOUNT ON;
DECLARE @target bigint = {hist}, @have bigint = (SELECT COUNT_BIG(*) FROM dbo.ecp_history), @batch int = 50000;
WHILE @have < @target
BEGIN
  INSERT dbo.ecp_history (id, channel, payload, created)
  SELECT TOP (CASE WHEN @target - @have < @batch THEN @target - @have ELSE @batch END)
         @have + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), ABS(CHECKSUM(NEWID())) % 40,
         REPLICATE(N'p', 400), DATEADD(SECOND, -ABS(CHECKSUM(NEWID())) % 2592000, SYSUTCDATETIME())
  FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b;
  SET @have += @@ROWCOUNT;
  CHECKPOINT;
END
GO
""")
    if fts:
        words = "alpha bravo charlie delta echo foxtrot golf hotel india juliet kilo lima mike november oscar papa"
        for i in range(1, fts + 1):
            s.append(f"""USE [{name}];
SET NOCOUNT ON;
INSERT dbo.fts_doc{i} (body)
SELECT TOP (20000) CONCAT(N'catalog{i} ', w.value, N' ', ABS(CHECKSUM(NEWID())) % 100000)
FROM sys.all_objects AS a CROSS JOIN STRING_SPLIT(N'{words}', N' ') AS w;
GO
""")
    return "".join(s)


def fts_sql(name, fts):
    s = [f"-- {name}: {fts} full-text catalogs, one index each (the CONTAINS probe after a move uses 'catalogN')\n"
         f":on error exit\nUSE [{name}];\nSET NOCOUNT ON;\n"]
    for i in range(1, fts + 1):
        s.append(f"CREATE FULLTEXT CATALOG [synth_cat{i}];\n"
                 f"CREATE FULLTEXT INDEX ON dbo.fts_doc{i} (body) KEY INDEX PK_fts_doc{i} ON [synth_cat{i}] "
                 f"WITH CHANGE_TRACKING AUTO;\n")
    s.append("GO\n-- probe after a move, per catalog (expects a count > 0):\n")
    for i in range(1, fts + 1):
        s.append(f"-- SELECT COUNT(*) FROM dbo.fts_doc{i} WHERE CONTAINS(body, N'catalog{i}');\n")
    return "".join(s)


def backup_sql(name, in_ag):
    s = [f"""-- {name}: first full backup to the dev bucket (sqlcmd variable BACKUP_URL, e.g. the dev prefix; the
-- instance needs its S3 credential), then {'the group join' if in_ag else 'a log backup that starts its own chain'}.
:on error exit
SET NOCOUNT ON;
BACKUP DATABASE [{name}] TO URL = N'$(BACKUP_URL)/{name}/full_$(BACKUP_TS).bak' WITH COMPRESSION, CHECKSUM, STATS = 25;
"""]
    if in_ag:
        s.append(f"""-- Old tier (OMS_AG, automatic seeding): run on the primary; the secondaries seed themselves.
ALTER AVAILABILITY GROUP [$(AG_NAME)] ADD DATABASE [{name}];
""")
    else:
        s.append(f"""BACKUP LOG [{name}] TO URL = N'$(BACKUP_URL)/{name}/log_$(BACKUP_TS).trn' WITH COMPRESSION, CHECKSUM;
""")
    return "".join(s)


def login_sql(name):
    login = f"sqlop_load_{name.lower()}"
    return f"""-- {name}: load/probe login with a fixed SID. Run on EVERY instance that can hold the database
-- (both old replicas; later the new members), so the database user maps after a failover or a move.
-- The password comes from the sqlcmd variable LOAD_PASSWORD (set it in the environment); it is not stored here.
:on error exit
SET NOCOUNT ON;
IF SUSER_ID(N'{login}') IS NULL
  CREATE LOGIN [{login}] WITH PASSWORD = N'$(LOAD_PASSWORD)', SID = {sid_for(login)}, CHECK_POLICY = OFF,
    DEFAULT_DATABASE = [{name}];
GO
-- On the primary of {name} only (the user is replicated with the database):
-- USE [{name}];
-- IF USER_ID(N'{login}') IS NULL CREATE USER [{login}] FOR LOGIN [{login}];
-- ALTER ROLE db_datareader ADD MEMBER [{login}];
-- ALTER ROLE db_datawriter ADD MEMBER [{login}];
"""


def tick_sql(name, shape):
    head = "SET NOCOUNT ON; SET XACT_ABORT ON;\n"
    if shape == "steady-high":
        body = """BEGIN TRAN;
INSERT dbo.synth_rows (grp, amount, status, note)
SELECT TOP (40) ABS(CHECKSUM(NEWID())) % 1000, ABS(CHECKSUM(NEWID())) % 100000 / 100.0, 0, N'tick insert'
FROM sys.all_objects;
DECLARE @max bigint = IDENT_CURRENT('dbo.synth_rows'), @lo bigint;
SET @lo = 1 + ABS(CHECKSUM(NEWID())) % (@max - 100);
UPDATE dbo.synth_rows SET status = (status + 1) % 5, amount = amount + 1, updated = SYSUTCDATETIME()
WHERE id BETWEEN @lo AND @lo + 39;
COMMIT;
"""
    elif shape == "bursty-high":
        body = """BEGIN TRAN;
INSERT dbo.synth_rows (grp, amount, status, note)
SELECT TOP (20) ABS(CHECKSUM(NEWID())) % 1000, ABS(CHECKSUM(NEWID())) % 100000 / 100.0, 0, N'tick insert'
FROM sys.all_objects;
UPDATE dbo.synth_tick SET n = n + 1 WHERE k = 1;
COMMIT;
-- every 30th tick (30 s at 1 s ticks): one 80,000-row update, about 60-80 MB of log in one transaction
IF (SELECT n FROM dbo.synth_tick WHERE k = 1) % 30 = 0
BEGIN
  DECLARE @max bigint = IDENT_CURRENT('dbo.synth_rows'), @lo bigint;
  SET @lo = 1 + ABS(CHECKSUM(NEWID())) % (@max - 80000);
  UPDATE dbo.synth_rows SET status = (status + 1) % 5, note = CONCAT(N'burst ', SYSUTCDATETIME()), updated = SYSUTCDATETIME()
  WHERE id BETWEEN @lo AND @lo + 79999;
END
"""
    elif shape == "queue":
        body = """BEGIN TRAN;
INSERT dbo.ecp_queue (channel, payload)
SELECT TOP (50) ABS(CHECKSUM(NEWID())) % 40, REPLICATE(N'm', 400) FROM sys.all_objects;
COMMIT;
BEGIN TRAN;
DECLARE @taken TABLE (id bigint PRIMARY KEY, channel int, payload nvarchar(2000), created datetime2(3));
DELETE TOP (50) q OUTPUT deleted.id, deleted.channel, deleted.payload, deleted.created INTO @taken
FROM dbo.ecp_queue AS q WITH (READPAST, ROWLOCK) WHERE q.taken = 0;
INSERT dbo.ecp_history (id, channel, payload, created)
SELECT id + 1000000000, channel, payload, created FROM @taken;
COMMIT;
"""
    else:  # light
        body = """BEGIN TRAN;
INSERT dbo.synth_rows (grp, amount, status, note) VALUES (ABS(CHECKSUM(NEWID())) % 1000, 1, 0, N'tick insert');
UPDATE dbo.synth_rows SET status = (status + 1) % 5, updated = SYSUTCDATETIME()
WHERE id = 1 + ABS(CHECKSUM(NEWID())) % IDENT_CURRENT('dbo.synth_rows');
COMMIT;
"""
    return f"-- {name}: one '{shape}' tick\n" + head + body


def load_yaml(name, shape, tick_ms, a):
    ns = f"sqlop-probe-{slug(name)}"
    tick = textwrap.indent(tick_sql(name, shape), "    ")
    return f"""# {name}: write load ('{shape}', one tick every {tick_ms} ms). Generated by gen/synth.py; dev only.
# Applying it is a dev write (owner decision D2). Namespace {ns} is the database's probe namespace
# (allowed to reach the SQL host on 1433). Secret {a.secret} holds the load login's password under
# key {a.secret_key}; create it in-cluster, never from a file in Git.
apiVersion: v1
kind: ConfigMap
metadata:
  name: synth-load-{slug(name)}
  namespace: {ns}
  labels:
    app.kubernetes.io/part-of: sqlop-18-rehearsal
data:
  tick.sql: |
{tick}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: synth-load-{slug(name)}
  namespace: {ns}
  labels:
    app.kubernetes.io/part-of: sqlop-18-rehearsal
spec:
  replicas: 1
  selector:
    matchLabels:
      app: synth-load-{slug(name)}
  template:
    metadata:
      labels:
        app: synth-load-{slug(name)}
        app.kubernetes.io/part-of: sqlop-18-rehearsal
    spec:
      imagePullSecrets:
        - name: {a.pull_secret}
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
      containers:
        - name: load
          image: {a.image}
          command: ["/bin/bash", "-c"]
          args:
            - |
              S=/opt/mssql-tools18/bin/sqlcmd
              while :; do
                t0=$(date +%s%3N)
                "$S" -S "$SQL_HOST" -d "{name}" -U "{f'sqlop_load_{name.lower()}'}" -C -No -l 5 -t 60 -b -i /work/tick.sql >/dev/null 2>/tmp/err \\
                  || echo "$(date -u +%FT%TZ) tick failed: $(tr '\\n' ' ' </tmp/err | cut -c1-200)"
                d=$(( {tick_ms} - ($(date +%s%3N) - t0) ))
                [ "$d" -le 0 ] || sleep "$((d / 1000)).$(printf %03d $((d % 1000)))"
              done
          env:
            - name: SQL_HOST
              value: "{a.host}"
            - name: SQLCMDPASSWORD
              valueFrom:
                secretKeyRef:
                  name: {a.secret}
                  key: {a.secret_key}
          resources:
            requests: {{cpu: 10m, memory: 32Mi}}
            limits: {{cpu: 200m, memory: 128Mi}}
          securityContext:
            allowPrivilegeEscalation: false
            capabilities: {{drop: ["ALL"]}}
          volumeMounts:
            - name: tick
              mountPath: /work
      volumes:
        - name: tick
          configMap:
            name: synth-load-{slug(name)}
"""


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    here = os.path.dirname(os.path.abspath(__file__))
    p.add_argument("--out", default=os.path.join(here, "..", "out", "gen", "synth"))
    p.add_argument("--image", default="ghcr.io/squiderp/mssql-server-fts@sha256:" + "0" * 64,
                   help="image with bash and sqlcmd (the FTS SQL image by digest); the default is a placeholder")
    p.add_argument("--host", default="oms-ag-listener.sql-ag.svc.cluster.local",
                   help="SQL host the load writes through (after a move: sql-<group>.sqlop.svc.cluster.local)")
    p.add_argument("--secret", default="synth-load-login")
    p.add_argument("--secret-key", default="password")
    p.add_argument("--pull-secret", default="ghcr-pull-secret")
    p.add_argument("--fts-db", default="OMS_DevSmall1", help="the database that gets the six full-text catalogs")
    a = p.parse_args()
    out = os.path.abspath(a.out)
    total = 0
    lines = ["database            data_gb  shape        group  fts  tick_ms  rows"]
    for name, gb, shape, in_ag, fts, tick_ms in DATABASES:
        fts = 6 if name == a.fts_db else 0
        d = os.path.join(out, name)
        os.makedirs(d, exist_ok=True)
        files = {
            "01-create.sql": create_sql(name, gb),
            "02-schema.sql": schema_sql(name, shape, fts),
            "03-fill.sql": fill_sql(name, gb, shape, fts),
            "05-backup.sql": backup_sql(name, in_ag),
            "06-login.sql": login_sql(name),
            "tick.sql": tick_sql(name, shape),
            "load.yaml": load_yaml(name, shape, tick_ms, a),
        }
        if fts:
            files["04-fts.sql"] = fts_sql(name, fts)
        for fn, body in files.items():
            with open(os.path.join(d, fn), "w") as fh:
                fh.write(body)
        total += gb
        lines.append(f"{name:19} {gb:7}  {shape:12} {'yes' if in_ag else 'no':5}  {fts:3}  {tick_ms:7}  "
                     f"{int(gb * 1024 ** 3 / ROW_BYTES):,}")
    lines.append(f"total synthetic data {total} GB (+ the tenant database, about 32 GB) on every member")
    summary = "\n".join(lines) + "\n"
    with open(os.path.join(out, "SUMMARY.txt"), "w") as fh:
        fh.write(summary)
    sys.stdout.write(summary)
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
