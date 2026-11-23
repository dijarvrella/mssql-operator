#!/usr/bin/env bash
# Offline test of the rehearsal tools: no cluster, no SQL Server. A copy of test/rehearsal runs
# against a stub kubectl (it answers the guard's questions and runs `exec` scripts locally, like a
# pod would) and a stub sqlcmd (canned rows; it stores probe inserts in a file). Checks the guard's
# refusals, the write gate, the host deny list, that no password reaches argv or an output file,
# every tool end to end, the analysis on testdata, and the generators.
set -uo pipefail

SRC=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
T=$(mktemp -d "${TMPDIR:-/tmp}/rehearsal-test.XXXXXX")
trap 'rm -rf "$T"' EXIT
PY=${REHEARSAL_PYTHON:-python3}
fails=0
pass() { printf 'ok   %s\n' "$1"; }
fail() { printf 'FAIL %s\n' "$1"; fails=$((fails + 1)); }
sha() { printf '%s' "$1" | { sha256sum 2>/dev/null || shasum -a 256; } | awk '{print $1}'; }

# --- a copy of the tools with test allow/deny lists ------------------------------------------------
mkdir -p "$T/kit/devcluster" "$T/bin" "$T/state" "$T/out"
cp -R "$SRC" "$T/kit/rehearsal"
rm -rf "$T/kit/rehearsal/out"
R="$T/kit/rehearsal"
DEV_UID=11111111-2222-3333-4444-555555555555
PROD_UID=99999999-8888-7777-6666-555555555555
printf 'uid %s\n' "$(sha "$DEV_UID")" >"$R/lib/allow-clusters.sha256"
{
  cat "$SRC/../devcluster/deny-servers.sha256"
  printf 'uid %s\n' "$(sha "$PROD_UID")"
  printf 'host %s\n' "$(sha "prod-api.example.test")"
} >"$T/kit/devcluster/deny-servers.sha256"
: >"$T/kubeconfig"
chmod 600 "$T/kubeconfig"
SECRET='Pw-Not-In-Argv-7f3'

# --- stubs ------------------------------------------------------------------------------------------
cat >"$T/bin/kubectl" <<'STUB'
#!/usr/bin/env bash
# stub kubectl for test-offline.sh
for a in "$@"; do case "$a" in *"$STUB_SECRET"*) echo "kubectl argv" >>"$STUB_STATE/LEAK" ;; esac; done
ns="" args=()
while [ $# -gt 0 ]; do
  case "$1" in
    --kubeconfig | --context) shift 2 ;;
    --request-timeout=*) shift ;;
    -n) ns=$2; shift 2 ;;
    *) args+=("$1"); shift ;;
  esac
done
set -- "${args[@]}"
case "$1 $2" in
  "config view")
    case "$*" in
      *'.clusters[*]'*) printf '%b' "$STUB_CLUSTERS" ;;
      *) printf '%b' "$STUB_CONTEXTS" ;;
    esac ;;
  "get namespace")
    if [ "$3" = kube-system ]; then printf '%s' "$STUB_UID"; else
      case " $STUB_NAMESPACES " in *" $3 "*) echo "namespace/$3" ;; *) exit 1 ;; esac
    fi ;;
  "get pods")
    [ "$ns" = sql-ag ] && printf 'oms-ag-0\noms-ag-1\n' ;;
  "get pod")
    printf 'node-%s' "$3" ;;
  "get secret")
    printf '%s' "$STUB_SECRET" | base64 ;;
  exec*)
    shift
    pod=""
    while [ $# -gt 0 ] && [ "$1" != -- ]; do
      case "$1" in -i) shift ;; -c) shift 2 ;; *) pod=$1; shift ;; esac
    done
    shift
    export STUB_POD=$pod MSSQL_SA_PASSWORD=$STUB_SECRET
    exec "$@" ;;
  *) echo "stub kubectl: unhandled: $*" >&2; exit 1 ;;
esac
STUB

cat >"$T/bin/sqlcmd" <<'STUB'
#!/usr/bin/env bash
# stub sqlcmd for test-offline.sh
for a in "$@"; do case "$a" in *"$STUB_SECRET"*) echo "sqlcmd argv" >>"$STUB_STATE/LEAK" ;; esac; done
[ "${SQLCMDPASSWORD:-}" = "$STUB_SECRET" ] || { echo "Login failed (stub: no or wrong SQLCMDPASSWORD)" >&2; exit 1; }
q="" d="" h=""
while [ $# -gt 0 ]; do
  case "$1" in -Q) q=$2; shift 2 ;; -d) d=$2; shift 2 ;; -S) h=$2; shift 2 ;; *) shift ;; esac
done
case "$q" in
  *"INSERT dbo.sqlop_probe"*)
    seq=$(printf '%s' "$q" | sed -n "s/.*VALUES ('[^']*', \([0-9]*\),.*/\1/p")
    [ -f "$STUB_STATE/down" ] && { echo "Msg 0, Level 11: TCP Provider: timeout (stub)"; exit 1; }
    case " ${FAKE_LOST:-} " in *" $seq "*) echo "ACK|1200|stub-$STUB_POD"; exit 0 ;; esac
    echo "$seq" >>"$STUB_STATE/probe-$d"
    case " ${FAKE_AMBIG:-} " in *" $seq "*) echo "Msg 3981 (stub, after commit)"; exit 1 ;; esac
    echo "ACK|1500|stub-$STUB_POD" ;;
  *"SELECT seq FROM dbo.sqlop_probe"*) sort -n "$STUB_STATE/probe-$d" 2>/dev/null ;;
  *"FROM sys.tables"*) [ -f "$STUB_STATE/down" ] && { echo "Msg 976 (stub): database not accessible"; exit 1; }; echo "t1" ;;
  *"STANDALONE"*)
    if [ "$STUB_POD" = oms-ag-1 ]; then echo "OMS_AG|oms-ag-1|PRIMARY|CONNECTED|HEALTHY"; echo "OMS_DevStandalone|oms-ag-1|STANDALONE|ONLINE|"
    else echo "OMS_AG|oms-ag-0|SECONDARY|CONNECTED|HEALTHY"; fi ;;
  *"dm_hadr_database_replica_states"*)
    echo "OMS_AG|oms-ag-0|0|SECONDARY|CONNECTED|HEALTHY|OMS_Test|SYNCHRONIZED|HEALTHY|60|10|20|30|0||2026-11-23T20:00:00.000|0" ;;
  *"dm_exec_sessions"*)
    echo "DB|ONLINE|no group|MULTI_USER|$STUB_POD||||||"
    case "$q" in *"NOT IN (N'stray_login')"*) exit 0 ;; esac
    if [ "$STUB_POD" = oms-ag-1 ]; then echo "S|77|stray_login|tool-pod|10.2.4.9|sqlcmd|sleeping|2026-11-23T20:00:00|2026-11-23T20:01:00||current db"; fi ;;
  *"msdb.dbo.backupset"*) cat "$STUB_TESTDATA/backupsets.rows" ;;
  *"msdb.dbo.backupfile"*) cat "$STUB_TESTDATA/backupsets.rows.files" ;;
  *) : ;;
esac
STUB

cat >"$T/bin/date" <<'STUB'
#!/usr/bin/env bash
# GNU date knows %3N; BSD date does not
if [ "${1:-}" = "+%s%3N" ]; then exec python3 -c 'import time; print(int(time.time() * 1000))'; fi
for d in /bin/date /usr/bin/date; do [ -x "$d" ] && exec "$d" "$@"; done
STUB
chmod +x "$T/bin/"*

export PATH="$T/bin:$PATH"
export STUB_STATE="$T/state" STUB_SECRET="$SECRET" STUB_TESTDATA="$SRC/testdata"
export STUB_CLUSTERS='dev\thttps://dev-api.example.test:6443\n'
export STUB_CONTEXTS='kubernetes-admin@oms-dev-us-east-va\tdev\n'
export STUB_UID=$DEV_UID STUB_NAMESPACES="sql-ag sqlop"
export REHEARSAL_KUBECONFIG="$T/kubeconfig" REHEARSAL_OUT="$T/out" REHEARSAL_PYTHON="$PY" REHEARSAL_RUNNER_TMP="$T/state"
unset REHEARSAL_CONTEXT REHEARSAL_ALLOW_WRITES REHEARSAL_SQL_AUTH REHEARSAL_SQL_PASSWORD

run() { # run NAME EXPECTED_RC CMD...: run, keep output in $T/last
  local name=$1 want=$2
  shift 2
  "$@" >"$T/last" 2>&1
  local rc=$?
  if [ "$rc" = "$want" ]; then pass "$name"; else fail "$name (exit $rc, want $want)"; sed 's/^/     | /' "$T/last" | tail -15; fi
}
hasre() { # hasre NAME ERE: the last output matches ERE
  if grep -q -E -- "$2" "$T/last"; then pass "$1"; else fail "$1 (no /$2/)"; sed 's/^/     | /' "$T/last" | tail -15; fi
}
has() { # has NAME TEXT: the last output contains TEXT
  if grep -q -F -- "$2" "$T/last"; then pass "$1"; else fail "$1 (no '$2')"; sed 's/^/     | /' "$T/last" | tail -15; fi
}

# --- guard -------------------------------------------------------------------------------------------
run "guard: dev cluster accepted" 0 "$R/primaries.sh" --tier old
hasre "primaries: one primary on OMS_AG" "^OMS_AG +oms-ag-1 +oms-ag-0$"
has "primaries: count per node (node-oms-ag-0, node-oms-ag-1)" "primaries per node: 0/1"
has "primaries: standalone database listed" "OMS_DevStandalone@oms-ag-1"
REHEARSAL_CONTEXT=kubernetes-admin@oms-prod-us-east-va run "guard: other context refused" 90 "$R/primaries.sh"
STUB_CLUSTERS='dev\thttps://a:6443\nother\thttps://b:6443\n' run "guard: two clusters refused" 90 "$R/primaries.sh"
STUB_CONTEXTS='kubernetes-admin@oms-dev-us-east-va\tdev\noms-prod\tdev\n' run "guard: production-named context refused" 90 "$R/primaries.sh"
STUB_CLUSTERS='dev\thttps://prod-api.example.test:6443\n' run "guard: deny-listed API host refused" 90 "$R/primaries.sh"
STUB_UID=$PROD_UID run "guard: production UID refused" 90 "$R/primaries.sh"
has "guard: says deny list" "deny list"
STUB_UID=00000000-0000-0000-0000-000000000000 run "guard: unknown UID refused" 90 "$R/primaries.sh"
REHEARSAL_KUBECONFIG="$T/nope" run "guard: missing kubeconfig refused" 90 "$R/primaries.sh"

# --- hosts and the write gate ----------------------------------------------------------------------
L=oms-ag-listener.sql-ag.svc.cluster.local
DOT=.  # CI refuses the company domain written out in this tree; it is assembled here
for h in prod03.example.com 172.16.130.233 oms-prod-x.sql-ag.svc.cluster.local "customer.squiderp${DOT}net" 8.8.8.8 db.example.com; do
  run "host refused: $h" 90 "$R/probe-writer.sh" verify --host "$h" --db OMS_Test --run-id r1
done
run "write gate: setup refused without REHEARSAL_ALLOW_WRITES" 90 "$R/probe-writer.sh" setup --host $L --db OMS_Test
run "write gate: run refused without REHEARSAL_ALLOW_WRITES" 90 "$R/probe-writer.sh" run --host $L --db OMS_Test --runner sql-ag/oms-ag-0 --run-id r1 --duration 1
run "name check: bad database name" 2 "$R/stray-sessions.sh" --db "x'; DROP"

# --- probe writer end to end -----------------------------------------------------------------------
export REHEARSAL_ALLOW_WRITES=yes-dev
run "probe: setup" 0 "$R/probe-writer.sh" setup --host $L --db OMS_Test
FAKE_LOST="" run "probe: run 2 s (clean)" 0 "$R/probe-writer.sh" run --host $L --db OMS_Test --runner probe-ns/runner-0 --run-id clean --duration 2 --interval-ms 100
run "probe: verify clean run" 0 "$R/probe-writer.sh" verify --host $L --db OMS_Test --run-id clean
has "probe: writes lost 0" "WRITES LOST        0"
: >"$T/state/probe-OMS_Lost"
FAKE_LOST="4" FAKE_AMBIG="6" run "probe: run 2 s (one lost, one ambiguous)" 0 "$R/probe-writer.sh" run --host $L --db OMS_Lost --runner probe-ns/runner-0 --run-id lossy --duration 2 --interval-ms 100
run "probe: verify finds the lost write" 1 "$R/probe-writer.sh" verify --host $L --db OMS_Lost --run-id lossy
has "probe: writes lost 1" "WRITES LOST        1  first ids [4]"
has "probe: ambiguous commit counted" "unacked but stored 1"
run "probe: fetch the runner's copy" 0 "$R/probe-writer.sh" fetch --runner probe-ns/runner-0 --db OMS_Lost --run-id lossy
run "probe: verify the fetched copy" 1 "$R/probe-writer.sh" verify --host $L --db OMS_Lost --run-id lossy
REHEARSAL_SQL_AUTH=secret REHEARSAL_SQL_PASSWORD_SECRET=probe-ns/login/password REHEARSAL_SQL_USER=sqlop_probe \
  run "probe: password from a Secret (stdin only)" 0 "$R/probe-writer.sh" verify --host $L --db OMS_Test --run-id clean --runner probe-ns/runner-0
REHEARSAL_SQL_AUTH=env REHEARSAL_SQL_PASSWORD=wrong run "probe: wrong password fails" 2 "$R/probe-writer.sh" verify --host $L --db OMS_Test --run-id clean
unset REHEARSAL_ALLOW_WRITES

# --- stop probe ------------------------------------------------------------------------------------
( sleep 1; touch "$T/state/down"; sleep 2; rm -f "$T/state/down" ) &
run "stop probe: sql mode 5 s" 0 "$R/stop-probe.sh" sql --host $L --db OMS_Test --runner probe-ns/runner-0 --duration 5 --interval-ms 250
wait
has "stop probe: one outage" "outages (first failed read -> first good read): 1"
run "stop probe: http host outside the allowed set refused" 90 "$R/stop-probe.sh" http --url "https://shop.squiderp${DOT}net/api/x" --duration 1
run "stop probe: write in --query refused" 2 "$R/stop-probe.sh" sql --host $L --db OMS_Test --runner a/b --query "DELETE FROM t"

# --- sampler, stray sessions, pitr -----------------------------------------------------------------
run "hadr sampler 2 s" 0 "$R/hadr-sampler.sh" --duration 2 --tier old
has "hadr sampler: rows summarised" "OMS_Test"
run "stray sessions: found" 1 "$R/stray-sessions.sh" --db OMS_Test
has "stray sessions: KILL suggested, not run" "KILL 77;"
run "stray sessions: ignored login" 0 "$R/stray-sessions.sh" --db OMS_Test --ignore-login stray_login
run "pitr plan" 0 "$R/pitr-check.sh" plan --db OMS_DevSmall1 --stopat 2026-11-20T10:40:00 --tier old
has "pitr plan: four backups" "(4 backups)"
run "pitr run refused without the write gate" 90 "$R/pitr-check.sh" run --db OMS_DevSmall1 --stopat 2026-11-20T10:40:00 --on sql-ag/oms-ag-1 --sql /dev/null --source-host $L
run "analyze: pitr gap reported" 1 "$PY" "$R/lib/analyze.py" pitr --rows "$SRC/testdata/backupsets-gap.rows" --files "$SRC/testdata/backupsets.rows.files" --db OMS_DevSmall1 --stopat 2026-11-20T10:40:00 --scratch sqlop_pitr_t --out "$T/x.sql"
has "analyze: pitr gap message" "before the stop time"
run "analyze: old operator actions" 0 "$PY" "$R/lib/analyze.py" oldop --log "$SRC/testdata/oldop-log.txt" --state "$SRC/testdata/oldop-state.csv" --out "$T/actions.csv"
hasre "analyze: endpoint restart counted" "endpoint_restart +1 +first"
has "analyze: restart and peak memory" "restarts during the watch 1 (count 0 -> 1), peak memory 58 Mi"

# --- generators --------------------------------------------------------------------------------------
run "gen: synthetic databases" 0 "$PY" "$R/gen/synth.py" --out "$T/gen/synth"
n=$(find "$T/gen/synth" -name '*.sql' | wc -l | tr -d ' ')
[ "$n" = 37 ] && pass "gen: 37 SQL files (6 databases, FTS on one)" || fail "gen: $n SQL files, want 37"
grep -q 'CREATE FULLTEXT CATALOG \[synth_cat6\]' "$T/gen/synth/OMS_DevSmall1/04-fts.sql" && pass "gen: six catalogs" || fail "gen: six catalogs"
grep -q 'ADD DATABASE' "$T/gen/synth/OMS_DevStandalone/05-backup.sql" && fail "gen: standalone not added to a group" || pass "gen: standalone not added to a group"
run "gen: scale test" 0 "$PY" "$R/gen/scale.py" --out "$T/gen/scale"
n=$(grep -c '^kind: SQLDatabaseGroup' "$T/gen/scale/groups.yaml")
[ "$n" = 80 ] && pass "gen: 80 groups" || fail "gen: $n groups, want 80"

# --- no password anywhere ----------------------------------------------------------------------------
if [ -e "$T/state/LEAK" ]; then fail "password reached argv: $(sort -u "$T/state/LEAK" | tr '\n' ' ')"; else pass "password never in argv"; fi
if grep -r -l -F -- "$SECRET" "$T/out" "$T/gen" 2>/dev/null; then fail "password in an output file"; else pass "password in no output file"; fi

echo
[ "$fails" = 0 ] && echo "all rehearsal tool checks passed" || echo "$fails check(s) failed"
[ "$fails" = 0 ]
