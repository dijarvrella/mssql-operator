# SQLOP-18 rehearsal measurement tools

The tools the dev rehearsal (SQLOP-18, plan section "Measurements used in every phase") uses in every
phase: proving no acknowledged write is lost, timing the stop a customer sees, counting primaries per
node, checking the backup chain by a point-in-time restore, sampling HADR state every 500 ms, watching
the old OMS_AG operator, finding stray sessions, and generating the synthetic databases and the ~85-group
scale test. Bash, `sqlcmd` run inside pods through `kubectl exec`, and the Python standard library.
Nothing here is applied by CI or by the operator; a person runs these by hand during a phase.

| Tool | What it measures | Writes to dev SQL? |
|---|---|---|
| `probe-writer.sh` | a row every 200 ms per database through a host; writes lost (must be 0), write stall, commit latency p50/p99, errors, which server answered | `setup`, `run`: yes. `stop`, `verify`, `fetch`: no |
| `stop-probe.sh` | a DB-reading request every second (SQL from a runner pod, or the app over HTTP); each outage from the first failed read to the first good read | no |
| `primaries.sh` | the primary of every group and the a/b/c count of primaries per node, both tiers; databases in no group | no |
| `hadr-sampler.sh` | every 500 ms on each member: connected_state, role, health, per database sync state, send/redo queue, suspension, lag; CSV per pod | no |
| `oldop-watch.sh` | the old operator's restarts, memory, logged actions (re-seat, endpoint restart, failover, RESOLVING/OFFLINE), the oms-ag resource's primary and Failover condition, with timestamps | no |
| `stray-sessions.sh` | who still holds a session in a database (old tier by default): login, host, address, program; prints the KILL statements, never runs them | no |
| `pitr-check.sh` | `plan`: the restore chain (full, diff, logs, across both tiers) to a point in time, gaps reported. `run`: the restore into a scratch database, probe row counts against the live database, then drop | `plan`: no. `run`: yes |
| `gen/synth.py` | generates the five synthetic group databases plus one standalone: SQL and load manifests | generates files only |
| `gen/scale.py` | generates the ~80 tiny groups of the scale test: SQL and SQLDatabaseGroup manifests | generates files only |
| `lib/analyze.py` | the offline analysis every tool ends with (also usable on saved files) | no |

## Guards

Production uses the same in-cluster SQL names as dev (`oms-ag-listener.sql-ag...` exists in both), so a
host name proves nothing. Every tool that touches a cluster first runs `rh_guard` (`lib/common.sh`) and
refuses (exit 90) unless all of these hold:

- the context is `kubernetes-admin@oms-dev-us-east-va` (`REHEARSAL_CONTEXT` can only name that one);
- the kubeconfig (`REHEARSAL_KUBECONFIG`, default `~/.kube/oms-dev-us-east-va.yaml`) holds exactly one
  cluster and no context or cluster with a production name;
- its API server is not on `../devcluster/deny-servers.sha256` (the kit's production deny list);
- the live **kube-system namespace UID** is not on that deny list **and** is on
  `lib/allow-clusters.sha256` (SHA-256 of the dev cluster's UID, read 2026-11-23).

kubectl is then only called with that kubeconfig and context; the current context is never used or
changed. SQL hosts must also be cluster-internal names (`service[.namespace[.svc[.cluster.local]]]`,
`pod.service.namespace.svc...`, a 10.x address or localhost) and not on `lib/deny-hosts.txt`. Database
names, run ids and logins are checked against a strict character set before they go into SQL text. The
read-only tools check their own statements for write keywords before sending them.

`stop-probe.sh http` is the one tool that sends requests from this machine (curl), so the cluster guard
cannot vouch for where a name resolves; it accepts only `<tenant>.test.<company domain>` hosts and
refuses cluster-internal names and addresses.

Writes: `probe-writer.sh setup|run` and `pitr-check.sh run` refuse unless `REHEARSAL_ALLOW_WRITES=yes-dev`,
which is set only after the owner's go for that phase (plan decision D2, OQ-07).

## Credentials

Passwords never appear in argv, on screen or in a file the tools write. The SQL user is
`REHEARSAL_SQL_USER` (default `sa`); the password comes from `REHEARSAL_SQL_AUTH`:

| `REHEARSAL_SQL_AUTH` | Password source |
|---|---|
| `pod-env` (default) | an environment variable inside the pod the query runs in, `REHEARSAL_SQL_PASSWORD_ENV` (default `MSSQL_SA_PASSWORD`, set in both tiers' SQL containers) |
| `secret` | `REHEARSAL_SQL_PASSWORD_SECRET=namespace/secret/key`, read from the dev cluster |
| `file` | `REHEARSAL_SQL_PASSWORD_FILE`, first line, mode 0600 |
| `env` | `REHEARSAL_SQL_PASSWORD` |

The password is sent as the first stdin line of `kubectl exec -i`; a small bootstrap in the pod puts it
in `SQLCMDPASSWORD` (which sqlcmd reads) and runs the script. sqlcmd runs as
`/opt/mssql-tools18/bin/sqlcmd -C -No`.

## Where the SQL runs

- `primaries.sh`, `hadr-sampler.sh`, `stray-sessions.sh` and `pitr-check.sh plan` run on each SQL pod
  against its own instance (`localhost`): `--tier old` (namespace `sql-ag`, `app=oms-ag`), `--tier new`
  (namespace `sqlop`, `sqlop.digitaldisruptors.tech/role=sql`), `--tier all`, or `--pod ns/pod[:container]`.
  Container `mssql`. Override with `REHEARSAL_OLD_NS`, `REHEARSAL_OLD_SELECTOR`, `REHEARSAL_NEW_NS`,
  `REHEARSAL_NEW_SELECTOR`, `REHEARSAL_SQL_CONTAINER`.
- `probe-writer.sh run` and `stop-probe.sh sql` run in a **runner pod** (`--runner ns/pod[:container]`): a
  pod with bash and sqlcmd in the database's probe namespace (`sqlop-probe-<db>`), which the new tier's
  `network.clients` lets reach 1433. Never a SQL member that the test cuts or kills. A runner is the FTS
  SQL image doing nothing:

  ```yaml
  apiVersion: v1
  kind: Pod
  metadata: {name: runner-0, namespace: sqlop-probe-oms-devsmall1}
  spec:
    imagePullSecrets: [{name: ghcr-pull-secret}]
    securityContext: {runAsNonRoot: true, runAsUser: 10001}
    containers:
      - name: runner
        image: ghcr.io/squiderp/mssql-server-fts@sha256:<digest>
        command: ["sleep", "infinity"]
        resources: {requests: {cpu: 10m, memory: 32Mi}, limits: {cpu: 300m, memory: 128Mi}}
  ```
  Creating it is a dev write (Phase 2). Old-tier probes need a runner in a namespace labelled
  `oms-tenant=true` (that label opens 1433 on `sql-ag`).

Outputs go to `test/rehearsal/out/` (git-ignored; `REHEARSAL_OUT` moves it). Attach the files and the
summaries to SQLOP-18's phase notes (`_work/sqlop-18/measurements/<phase>.md`).

## The tools

### probe-writer.sh

```
probe-writer.sh setup  --host H --db D                                        # dbo.sqlop_probe (dev write)
probe-writer.sh run    --host H --db D --runner ns/pod --run-id ID [--duration S] [--interval-ms 200] [--per-write-login]
probe-writer.sh stop   --runner ns/pod --run-id ID --db D
probe-writer.sh fetch  --runner ns/pod --run-id ID --db D
probe-writer.sh verify --host H --db D --run-id ID [--log FILE] [--runner ns/pod]
```

Each attempt is `BEGIN TRAN; INSERT (run_id, seq, client_ms); COMMIT;` followed by the ACK (commit
microseconds and `@@SERVERNAME`). An attempt is acknowledged only when the ACK came back.

**Connection (default: persistent).** One sqlcmd session per run, like an application pool: every attempt
is a batch on the same connection and its ACK is a `RAISERROR ... WITH NOWAIT` line (sqlcmd `-r1` writes it
unbuffered). After an error or no answer in time the session is closed and the next attempt logs in again,
so a login is paid only after a failure. `--per-write-login` keeps the older mode (a new sqlcmd and login
per attempt). Why: a new encrypted login costs about 0.12 CPU-s on a 1-CPU SQL Server on Linux; on dev
(2026-11-24) two writers plus two loads at that rate held a member at its CPU limit and made the operator's
member checks time out. The log format is the same in both modes; the header line says which, and the
persistent loop ends its log with `# sessions opened: N`. A write blocked by a stall waits until it commits or times out (`REHEARSAL_PROBE_QUERY_TIMEOUT`,
default 30 s; login `REHEARSAL_PROBE_LOGIN_TIMEOUT`, 5 s), so the longest gap between acknowledgements is
the write stall.

The loop runs **detached** in the runner (setsid/nohup, no stdin/stdout tie to the kubectl session) and
writes only to its file there (`$REHEARSAL_RUNNER_TMP`, default `/tmp`, `sqlop-probe-<run>-<db>.log`), so
a stalled or broken kubectl stream can neither stall the inserts nor end the measurement. It always has a
deadline: `--duration` (default 3600 s, at most 21600 s). It stops early when `probe-writer.sh stop` creates
its stop file, or when `run` gets Ctrl-C/TERM (which runs the same stop). `run` follows the file for display
(reconnecting if the stream breaks; the streamed copy is `<log>.stream`) and at the end fetches the runner's
file as the local log; `fetch` does the same by hand. `verify` reads the ids present and reports:

- **WRITES LOST**: acknowledged ids missing from the table. Must be 0; exit 1 otherwise.
- unacked but stored: an error was reported but the row committed (ambiguous commit; not a loss).
- sequence numbers without a line in the log (the proof covers only ids in the log).
- longest ack gap and every stall over 1 s, client latency (includes the login), commit latency p50/p99
  (server side, includes the synchronous-commit wait), errors by kind, and each change of the server that
  answered (a primary change).

The synthetic databases get `dbo.sqlop_probe` from their create script; `setup` is for other databases.

### stop-probe.sh

```
stop-probe.sh sql  --host H --db D --runner ns/pod [--run-id ID] [--query "SELECT ..."] [--duration S]
stop-probe.sh stop --runner ns/pod --run-id ID
stop-probe.sh http --url https://<tenant>.test.<company domain>/<read API> [--expect-status 200]
                   [--expect-text TEXT] [--header-file FILE] [--duration S]
stop-probe.sh summary --log FILE
```

One read per second. The customer-stop number of a cutover is the outage window of the HTTP probe against
a request that reads the database (a login or a read API, not the site root), from the Git commit that
stops the tenant to the first good read after the start. HTTP hosts must be under the dev tenants' test
subdomain (see Guards). `--header-file` (0600) carries a session cookie or token; its content is never
printed. The SQL mode's default query reads the database's own catalog (`sys.tables`), so it fails while
the database is not online and readable; `--query` must be read-only. The SQL loop runs detached in the
runner like the probe writer's (deadline, stop file, fetched at the end). `--duration` defaults to 3600 s
(at most 21600 s); Ctrl-C ends either mode early and still prints the summary.

### primaries.sh

```
primaries.sh [--tier old|new|all] [--pod ns/pod]... [--out FILE]
```

Reads `sys.dm_hadr_availability_replica_states` where `is_local = 1` on every member, so each member
reports its own role, plus the databases in no group. Prints the primary of each group, the counts per
node (`primaries per node: 2/2/2`, nodes in name order) and flags a group with no primary or two
(exit 1).

### hadr-sampler.sh

```
hadr-sampler.sh --duration S [--interval-ms 500] [--tier old|new|all] [--pod ns/pod]... [--out DIR]
```

A loop in each SQL pod samples its own instance every 500 ms over ONE sqlcmd session (2 s login and 3 s
query timeouts; a sample with no answer in 5 s is an ERROR row and the session is reopened, so a hung
instance shows as failed samples, not as a stopped sampler). A sample with no rows (an instance in no
group) writes a heartbeat, so an idle instance is not taken for a hung stream. A pod-level network cut
does not stop it. A node-level cut usually leaves the kubectl stream hanging (not closed): when nothing
has arrived for `REHEARSAL_HADR_STALE_MS` (default 10 x interval, at least 15 s) the stream is killed, a
`GAP` row is written, the in-pod loop of that stream is killed by its pid (the loop reports it first), and
the tool reconnects. The in-pod loop also ends at its first failed write to the stream. (Before
2026-11-24 the loop logged in twice a second and replaced streams left their loops running in the pod:
on dev, 89 loops of one run were still running 12 h after its end.) Every stream is killed at the end time plus
`REHEARSAL_HADR_GRACE_MS` (10 s), so the tool ends on time, and Ctrl-C stops all streams and still prints
the summary (exit 130). One CSV per pod (`sample_ms,pod,ag,replica,is_local,role,connected_state,replica_health,
database,db_sync_state,db_sync_health,log_send_queue_kb,log_send_rate_kbs,redo_queue_kb,redo_rate_kbs,
is_suspended,suspend_reason,last_commit_time,secondary_lag_s`); the summary gives per replica and database
the longest DISCONNECTED and not-SYNCHRONIZED stretch, peak queues and lag, and the longest sampling gap.
`python3 lib/analyze.py hadr <csv>...` re-runs the summary.

### oldop-watch.sh

```
oldop-watch.sh --duration S [--interval 5] [--out DIR]
```

Run it during every move and failure event. `state.csv` (restarts, last termination reason, memory and
CPU from metrics), `ag.csv` (oms-ag's `primaryReplica` and Failover condition, one row per change),
`log.txt` (operator log without the `Reconciling` lines; a line that mentions a password is withheld; only timestamped log lines: kubectl's own messages go to `stream.stderr`) and
`actions.csv`. Categories: `reseat`, `endpoint_restart`, `endpoint_restart_deferred`, `failover`,
`primary_notready`, `offline_resolving`, `join_or_role`, `repair`, `error`, `other`; `_failed` when logged
at error level. When the log stream reconnects to the same pod it goes on with `--since-time` from the last
captured line and drops lines already captured, so a broken stream does not double the counts. They
follow the old operator's own messages ("Detected NOT SYNCHRONIZING secondary;
re-seating ...", "Restarting HADR endpoint on primary ...", "Msg 41104; pod in RESOLVING ...",
"Primary NotReady threshold exceeded; selecting failover target", ...).

### stray-sessions.sh

```
stray-sessions.sh --db NAME [--tier old|new|all] [--pod ns/pod]... [--ignore-login LOGIN]...
```

User sessions whose current database is NAME or that hold a DATABASE lock in it, on each chosen pod, with
the database's state there. Exit 0 none, 1 found, 2 error. Use it after a cutover (old tier) and before
one (the move refuses while the source has a session in the database).

### pitr-check.sh

```
pitr-check.sh plan --db D --stopat 2026-11-24T10:40:00 [--tier all] [--scratch sqlop_pitr_x] [--allow-copy-only]
pitr-check.sh run  --db D --stopat T --on ns/pod --sql FILE --source-host H [--keep] [--tolerance 1]
```

`plan` merges msdb history (last 35 days) from every chosen member by backup set (a moved database's
chain starts on the old tier and goes on on the new one), keeps the newest family, and picks the newest
non-copy-only full before the stop time, the newest differential on it, and the unbroken log chain to the
first log that starts after the stop time. A gap or a missing piece is reported (exit 1). The script
restores into `sqlop_pitr_*` with MOVE clauses from `msdb.dbo.backupfile` and `STOPAT` on every log.
A differential belongs to the full whose `backup_set_uuid` is its `differential_base_guid` (the LSN match
is only a fallback); copy-only log backups are left out of the log chain. `run` accepts only what `plan`
writes (comments, `SET NOCOUNT ON;`, the exact existence check, and one RESTORE into the scratch database
per line with no other statement or write keyword); anything else is refused. `run` (dev write) executes it on one member, which needs the S3 credential for the dev bucket URLs; then
compares per probe run the rows in the copy with the live rows whose `server_ts` is at or before the stop
time (within `--tolerance`, default 1, since a row's timestamp is set just before its commit); then drops
the copy. Times are UTC; `run` refuses an instance that is not on UTC.

### gen/synth.py and gen/scale.py

`python3 gen/synth.py [--out DIR] [--image ...] [--host ...]` writes per database the create, schema,
fill, full-text, backup/join and login SQL, one `tick.sql` of its write shape and a `load.yaml`
(ConfigMap + Deployment that runs the tick in the database's probe namespace over ONE sqlcmd session per
pod, reopened only after an error; the login is `SQL_USER` and the host `SQL_HOST` in the pod's env, so a
moved database's load is repointed by setting both, e.g. from the group's `oms-sql-login` Secret). Sizes and shapes, for
6 GiB members (container 6Gi, memoryLimitMB 4608, max server memory 3584 MB) that each hold a copy of
every database:

| Database | Data | Write shape | Why |
|---|---|---|---|
| OMS_DevSynthA | 5 GB | steady high: every 200 ms 40 inserts, 40 deletes of the oldest rows, 40 updates | bigger than the buffer pool: a new primary reads from disk; constant log send to two secondaries |
| OMS_DevSynthB | 4 GB | bursty high: 20 inserts + 20 deletes per second and an 80,000-row update every 60 s | send/redo queue spikes; a cut during a burst shows the catch-up |
| ECPuller_K8s_Dev | 2 GB | queue: insert, take, delete; history gains and loses the same number of rows | ECP-shaped log churn on a small hot table |
| OMS_DevSmall1 | 1 GB | light (one insert, one delete, one single-row update per second); six full-text catalogs | the pilot move proves the per-catalog CONTAINS probe before the tenant |
| OMS_DevSmall2 | 1 GB | light | the sixth group of the 2/2/2 spread |
| OMS_DevStandalone | 1 GB | light, in no group, own full + log chain | the no-group move, like production's test and `*_next` databases |

Every shape is steady-state in size (each tick deletes as many rows as it inserts), so the data files stay
at their presized size however long the load runs. Footprint per member, from the first minute: about
21.8 GB of synthetic files (16.1 GB data presized at 1.15x the fill, 5.75 GB log) plus the tenant database
(about 28 GB data + 4 GB log), about **54 GB of the old tier's 80 GiB (86 GB) volumes**; `SUMMARY.txt`
shows the numbers per database. What grows is the log: the load writes an estimated 7 GB/h of log in
all (SynthA about 1.6, SynthB 2-4, ECPuller about 1.4 GB/h; measure it in the first phase). Run
`07-logbackup.sql` for every database **every 15 minutes** while the load runs (the largest interval is
then about 1 GB, inside the presized 2 GB logs), or scale the load Deployments to 0 between phases.
SynthA and SynthB together do not fit one 3.5 GB instance's buffer pool, which is what makes the spread
measurable; the two heavy writers and the ECP-shaped database go on three different members. sqlcmd variables
(`BACKUP_URL`, `BACKUP_TS`, `AG_NAME`, `LOAD_PASSWORD`) come from the environment at run time and are
never written into the files.

`python3 gen/scale.py [--count 80] [--size-mb 8] [--instance-set NAME]` writes `create-on-<member>.sql`
(tiny databases, round robin over a, b, c as preferred primary, FULL recovery and a first full backup),
`groups.yaml` (one SQLDatabaseGroup each: Adopt, automatic seeding, no login), `kustomization.yaml`,
`drop-on-every-member.sql` (drops only the tiny databases that are in no group any more) and a summary.

## Checks

`make rehearsal-check` (run by CI): shellcheck, no current-context use, kubectl only through the guarded
helpers, the Python files parse, and `hack/test-offline.sh`, which runs a copy of the tools against a stub
kubectl and a stub sqlcmd: every guard refusal (other context, two clusters, production-named context,
deny-listed API host, production UID, unknown UID), the host deny list, the write gate, every tool end to
end (including a probe run with one lost write that `verify` must catch and one ambiguous commit), `stop`
and Ctrl-C/TERM of the detached probe loop, HTTP mode (accepted and refused hosts), the sampler with a hung
stream (stale kill, GAP row, reconnect; ending on time; TERM), the watcher with a stream that breaks and
repeats lines, `pitr-check.sh run` with a stub restore and tampered scripts, the PITR differential-guid and
copy-only-log cases, the analysis on `testdata/`, the generators (steady-state ticks), and that the
password reaches neither argv nor an output file. The generated SQL and manifests are not run against SQL
Server or validated against the CRD schema in CI.

## Limits

- A node recreated by OVH gets a new name; tools address pods, not nodes, so they are unaffected, but
  per-node counts are by the node names of that moment.
- Each sample or probe attempt is a new sqlcmd process and connection: client latency includes the login,
  and commit latency is measured server side for that reason.
- `pitr-check.sh plan` sees only the history in msdb of the members it reads; a member that was replaced
  takes its history with it (add `--pod` for any other instance that took backups).
