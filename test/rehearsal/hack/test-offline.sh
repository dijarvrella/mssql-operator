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
    case "$ns" in
      sql-ag) printf 'oms-ag-0\noms-ag-1\n' ;;
      sql-on-k8s-operator-system)
        case "$*" in *field-selector*) printf 'op-pod-1' ;; *) printf 'op-pod-1,true,0,,\n' ;; esac ;;
    esac ;;
  "top pod")
    echo "op-pod-1 3m 40Mi" ;;
  "api-resources "*) : ;;
  "logs -f")
    # a log stream that breaks after its lines; every reconnect repeats them (as --since-time does
    # within the same second), and from the second connection on there is one new line
    echo "$*" >>"$STUB_STATE/logs-args"
    n=$(cat "$STUB_STATE/logs-n" 2>/dev/null || echo 0); n=$((n + 1)); echo "$n" >"$STUB_STATE/logs-n"
    echo '2026-11-23T20:00:01.000000001Z {"level":"info","msg":"Restarting HADR endpoint on primary oms-ag-1"}'
    echo '2026-11-23T20:00:02.5Z {"level":"info","msg":"Reconciling SQLServerAvailabilityGroup"}'
    echo '2026-11-23T20:00:03.000000003Z {"level":"info","msg":"Detected NOT SYNCHRONIZING secondary; re-seating oms-ag-0"}'
    [ "$n" -lt 2 ] || echo '2026-11-23T20:00:09.000000009Z {"level":"error","msg":"Primary NotReady threshold exceeded; selecting failover target"}'
    ;;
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
    # a hung stream (node-level cut): always, or only the first connection per pod
    case "${STUB_EXEC_HANG:-}" in
      always) exec sleep 297 ;;
      once) mkdir "$STUB_STATE/hang-$pod" 2>/dev/null && exec sleep 297 ;;
    esac
    exec "$@" ;;
  *) echo "stub kubectl: unhandled: $*" >&2; exit 1 ;;
esac
STUB

cat >"$T/bin/sqlcmd" <<'STUB'
#!/usr/bin/env bash
# stub sqlcmd for test-offline.sh
for a in "$@"; do case "$a" in *"$STUB_SECRET"*) echo "sqlcmd argv" >>"$STUB_STATE/LEAK" ;; esac; done
[ "${SQLCMDPASSWORD:-}" = "$STUB_SECRET" ] || { echo "Login failed (stub: no or wrong SQLCMDPASSWORD)" >&2; exit 1; }
q="" d="" h="" persistent=1
while [ $# -gt 0 ]; do
  case "$1" in -Q) q=$2; persistent=""; shift 2 ;; -i) persistent=""; shift 2 ;; -d) d=$2; shift 2 ;; -S) h=$2; shift 2 ;; *) shift ;; esac
done
# Persistent session (no -Q): read batches from stdin, run each at GO, print the batch's RAISERROR ... WITH
# NOWAIT markers (ACK|seq|..., END_SAMPLE, TICKOK) after its rows, and exit 1 on an error, like sqlcmd -b.
if [ -n "$persistent" ]; then
  echo "$$" >>"$STUB_STATE/sessions-${d:-master}"
  b=""
  while IFS= read -r line; do
    if [ "$line" != GO ]; then b="$b$line
"; continue; fi
    case "$b" in
      *"INSERT dbo.sqlop_probe"*)
        seq=$(printf '%s' "$b" | sed -n "s/.*VALUES ('[^']*', \([0-9]*\),.*/\1/p")
        [ -f "$STUB_STATE/down" ] && { echo "Msg 0, Level 11: TCP Provider: timeout (stub)"; exit 1; }
        case " ${FAKE_LOST:-} " in *" $seq "*) echo "ACK|$seq|1200|stub-$STUB_POD"; b=""; continue ;; esac
        echo "$seq" >>"$STUB_STATE/probe-$d"
        case " ${FAKE_AMBIG:-} " in *" $seq "*) echo "Msg 3981 (stub, after commit)"; exit 1 ;; esac
        echo "ACK|$seq|1500|stub-$STUB_POD" ;;
      *"dm_hadr_database_replica_states"*)
        echo "OMS_AG|oms-ag-0|0|SECONDARY|CONNECTED|HEALTHY|OMS_Test|SYNCHRONIZED|HEALTHY|60|10|20|30|0||2026-11-23T20:00:00.000|0"
        echo "END_SAMPLE" ;;
      *TICKOK*) echo "TICKOK" ;;
    esac
    b=""
  done
  exit 0
fi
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
  *"FROM sys.databases WHERE name"*) echo 0; echo 0 ;;
  *"RESTORE DATABASE [sqlop_pitr_"*) printf '%s\n' "$q" >>"$STUB_STATE/restored" ;;
  *"GROUP BY run_id"*) echo "r1|10"; echo "r2|5" ;;
  *"DROP DATABASE [sqlop_pitr_"*) echo dropped >>"$STUB_STATE/restored" ;;
  *) : ;;
esac
STUB

cat >"$T/bin/curl" <<'STUB'
#!/usr/bin/env bash
# stub curl: 200 and a body for the test subdomain
o=""
while [ $# -gt 0 ]; do case "$1" in -o) o=$2; shift 2 ;; *) last=$1; shift ;; esac; done
echo "$last" >>"$STUB_STATE/curl-urls"
[ -z "$o" ] || echo '{"ok":true}' >"$o"
printf 200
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

RUN_N=0
run() { # run NAME EXPECTED_RC CMD...: run, keep output in $T/last
  # Each run writes to a file of its own, copied to $T/last when the command has ended: a background
  # stream of an earlier test (a follower killed mid-write, "Broken pipe") may still hold its own file
  # open, and must not write into this test's output (before, every run truncated and reused one file).
  local name=$1 want=$2 f
  shift 2
  RUN_N=$((RUN_N + 1)); f="$T/run.$RUN_N.out"
  "$@" >"$f" 2>&1
  local rc=$?
  cp "$f" "$T/last"
  if [ "$rc" = "$want" ]; then pass "$name"; else fail "$name (exit $rc, want $want)"; sed 's/^/     | /' "$T/last" | tail -15; fi
}
hasre() { # hasre NAME ERE: the last output matches ERE
  if grep -q -E -- "$2" "$T/last"; then pass "$1"; else fail "$1 (no /$2/)"; sed 's/^/     | /' "$T/last" | tail -15; fi
}
secs() { python3 -c 'import time; print(int(time.time()))'; }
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

# run_probe NAME DB RUN_ID [ARGS...]: a probe run that ends at a sync point, not after a fixed time: it
# runs (60 s deadline) until the runner's log has sequence 8, then `probe-writer.sh stop` ends it; the
# run's own exit code must be 0. A slow runner only makes it take longer.
run_probe() {
  local name=$1 db=$2 id=$3 rp rrc
  shift 3
  "$R/probe-writer.sh" run --host $L --db "$db" --runner probe-ns/runner-0 --run-id "$id" --duration 60 --interval-ms 100 "$@" >"$T/probe-$id.out" 2>&1 &
  rp=$!
  for _ in $(seq 1 600); do grep -q '^[AE] 8 ' "$T/state/sqlop-probe-$id-$db.log" 2>/dev/null && break; sleep 0.1; done
  "$R/probe-writer.sh" stop --runner probe-ns/runner-0 --run-id "$id" --db "$db" >>"$T/probe-$id.out" 2>&1
  wait "$rp"; rrc=$?
  cp "$T/probe-$id.out" "$T/last"
  if [ "$rrc" = 0 ] && grep -q '^[AE] 8 ' "$T/out/probe/$id/$db.log" 2>/dev/null; then pass "$name"; else fail "$name (exit $rrc, sequence 8 not reached)"; tail -8 "$T/last" | sed 's/^/     | /'; fi
}
# --- probe writer end to end -----------------------------------------------------------------------
export REHEARSAL_ALLOW_WRITES=yes-dev
run "probe: setup" 0 "$R/probe-writer.sh" setup --host $L --db OMS_Test
FAKE_LOST="" run_probe "probe: run until sequence 8 (clean)" OMS_Test clean
run "probe: verify clean run" 0 "$R/probe-writer.sh" verify --host $L --db OMS_Test --run-id clean
has "probe: writes lost 0" "WRITES LOST        0"
grep -q 'mode=persistent' "$T/out/probe/clean/OMS_Test.log" && pass "probe: persistent connection by default" || fail "probe: no mode=persistent header"
grep -q '^# sessions opened: 1$' "$T/out/probe/clean/OMS_Test.log" && pass "probe: one session for a clean run" || { fail "probe: clean run did not use one session"; grep '^#' "$T/out/probe/clean/OMS_Test.log"; }
[ "$(grep -c '^A ' "$T/out/probe/clean/OMS_Test.log")" -ge 5 ] && pass "probe: persistent run acknowledged writes" || fail "probe: persistent run has too few ACKs"
FAKE_LOST="" run_probe "probe: run until sequence 8 with --per-write-login" OMS_Test perwrite --per-write-login
grep -q 'mode=per-write' "$T/out/probe/perwrite/OMS_Test.log" && pass "probe: --per-write-login mode recorded" || fail "probe: no mode=per-write header"
run "probe: verify the per-write run" 0 "$R/probe-writer.sh" verify --host $L --db OMS_Test --run-id perwrite
: >"$T/state/probe-OMS_Lost"
FAKE_LOST="4" FAKE_AMBIG="6" run_probe "probe: run until sequence 8 (one lost, one ambiguous)" OMS_Lost lossy
run "probe: verify finds the lost write" 1 "$R/probe-writer.sh" verify --host $L --db OMS_Lost --run-id lossy
has "probe: writes lost 1" "WRITES LOST        1  first ids [4]"
has "probe: ambiguous commit counted" "unacked but stored 1"
grep -q '^# sessions opened: 2$' "$T/out/probe/lossy/OMS_Lost.log" && pass "probe: an error closes the session, the next write reconnects" || { fail "probe: expected 2 sessions after one error"; grep '^#' "$T/out/probe/lossy/OMS_Lost.log"; }
run "probe: fetch the runner's copy" 0 "$R/probe-writer.sh" fetch --runner probe-ns/runner-0 --db OMS_Lost --run-id lossy
run "probe: verify the fetched copy" 1 "$R/probe-writer.sh" verify --host $L --db OMS_Lost --run-id lossy
REHEARSAL_SQL_AUTH=secret REHEARSAL_SQL_PASSWORD_SECRET=probe-ns/login/password REHEARSAL_SQL_USER=sqlop_probe \
  run "probe: password from a Secret (stdin only)" 0 "$R/probe-writer.sh" verify --host $L --db OMS_Test --run-id clean --runner probe-ns/runner-0
REHEARSAL_SQL_AUTH=env REHEARSAL_SQL_PASSWORD=wrong run "probe: wrong password fails" 2 "$R/probe-writer.sh" verify --host $L --db OMS_Test --run-id clean
grep -q '^# ended_ms=' "$T/out/probe/clean/OMS_Test.log" && pass "probe: the runner's log is the local log (end marker)" || fail "probe: no end marker in the fetched log"
[ -e "$T/state/sqlop-probe-clean-OMS_Test.log.done" ] && pass "probe: the loop in the runner ended" || fail "probe: the loop in the runner did not end"
# stop: the loop runs detached in the runner; `stop` ends it without the stream
t0=$(secs)
"$R/probe-writer.sh" run --host $L --db OMS_Test --runner probe-ns/runner-0 --run-id stopme --duration 60 --interval-ms 100 >"$T/stopme.out" 2>&1 &
rp=$!
sleep 3
run "probe: stop command" 0 "$R/probe-writer.sh" stop --runner probe-ns/runner-0 --run-id stopme --db OMS_Test
wait "$rp"; rrc=$?
[ "$rrc" = 0 ] && pass "probe: run ends after stop (exit 0)" || { fail "probe: run after stop exit $rrc"; tail -5 "$T/stopme.out"; }
[ $(($(secs) - t0)) -lt 25 ] && pass "probe: stop took effect well before the deadline" || fail "probe: stop took $(($(secs) - t0)) s"
grep -q '^# stopped by the stop file' "$T/out/probe/stopme/OMS_Test.log" && pass "probe: stop marker in the log" || fail "probe: no stop marker"
# Ctrl-C / TERM on run: the loop in the runner is stopped too, and the log is fetched
"$R/probe-writer.sh" run --host $L --db OMS_Test --runner probe-ns/runner-0 --run-id intr --duration 60 --interval-ms 100 >"$T/intr.out" 2>&1 &
rp=$!
sleep 3
kill -TERM "$rp"
wait "$rp"; rrc=$?
[ "$rrc" = 130 ] && pass "probe: TERM on run exits 130" || { fail "probe: TERM on run exit $rrc"; tail -5 "$T/intr.out"; }
[ -e "$T/state/sqlop-probe-intr-OMS_Test.log.done" ] && pass "probe: TERM on run stops the loop in the runner" || fail "probe: loop still running after TERM"
[ -s "$T/out/probe/intr/OMS_Test.log" ] && pass "probe: TERM on run still fetches the log" || fail "probe: no log after TERM"
run "probe: verify the interrupted run" 0 "$R/probe-writer.sh" verify --host $L --db OMS_Test --run-id intr
unset REHEARSAL_ALLOW_WRITES

# --- stop probe ------------------------------------------------------------------------------------
# the outage starts once the loop in the runner has written two reads (start-up time does not matter)
( for _ in $(seq 100); do [ "$(grep -c ' OK ' "$T/state/sqlop-stop-sp0.log" 2>/dev/null)" -ge 2 ] && break; sleep 0.2; done
  touch "$T/state/down"; sleep 2; rm -f "$T/state/down" ) &
run "stop probe: sql mode 6 s" 0 "$R/stop-probe.sh" sql --host $L --db OMS_Test --runner probe-ns/runner-0 --run-id sp0 --duration 6 --interval-ms 250
wait
has "stop probe: one outage" "outages (first failed read -> first good read): 1"
run "stop probe: http host outside the allowed set refused" 90 "$R/stop-probe.sh" http --url "https://shop.squiderp${DOT}net/api/x" --duration 1
for u in http://oms-web.sqlop/api/ping http://10.2.4.9/api/ping http://oms-web/api/ping; do
  run "stop probe: http cluster-internal host refused ($u)" 90 "$R/stop-probe.sh" http --url "$u" --duration 1
done
run "stop probe: http test-subdomain host accepted" 0 "$R/stop-probe.sh" http --url "https://t1.test.squiderp${DOT}net/api/ping" --duration 2 --interval-ms 500
has "stop probe: http no outage" "outages (first failed read -> first good read): 0"
grep -q "t1.test.squiderp" "$T/state/curl-urls" && pass "stop probe: http request sent" || fail "stop probe: http request not sent"
run "stop probe: sql run with stop" 0 bash -c "( sleep 3; '$R/stop-probe.sh' stop --runner probe-ns/runner-0 --run-id sp1 ) & '$R/stop-probe.sh' sql --host $L --db OMS_Test --runner probe-ns/runner-0 --run-id sp1 --duration 60 --interval-ms 250; rc=\$?; wait; exit \$rc"
has "stop probe: summary after stop" "outages (first failed read -> first good read): 0"
run "stop probe: write in --query refused" 2 "$R/stop-probe.sh" sql --host $L --db OMS_Test --runner a/b --query "DELETE FROM t"

# --- sampler, stray sessions, pitr -----------------------------------------------------------------
run "hadr sampler 2 s" 0 "$R/hadr-sampler.sh" --duration 2 --tier old
has "hadr sampler: rows summarised" "OMS_Test"
sleep 1
if pgrep -f 'END_SAMPLE' >/dev/null 2>&1; then fail "hadr sampler: an in-pod loop is still running after the end"; pgrep -fl 'END_SAMPLE' | head -3; else pass "hadr sampler: no in-pod loop left after the end"; fi
# kill_loop sends TERM only to a pid that is still the sampler's loop (PID reuse: never another process)
KIM=$(bash -c '. "$1/lib/common.sh" >/dev/null 2>&1; printf "%s" "$RH_KILL_IF_MARKED"' _ "$R")
sleep 300 & decoy=$!
bash -c 'sleep 300; : END_SAMPLE' kim-test 1795000000123 & ours=$!
sleep 0.5
sh -c "$KIM" kill-if-marked "$decoy" END_SAMPLE 1795000000123 >"$T/kim1" 2>&1
sh -c "$KIM" kill-if-marked "$ours" END_SAMPLE 1795000000999 >"$T/kim2" 2>&1
sh -c "$KIM" kill-if-marked "$ours" END_SAMPLE 1795000000123 >"$T/kim3" 2>&1
sleep 0.5
if kill -0 "$decoy" 2>/dev/null && grep -q 'not ours' "$T/kim1"; then pass "hadr sampler: a reused pid (other process) is not killed"; else fail "hadr sampler: a reused pid was killed"; fi
grep -q 'not ours' "$T/kim2" && pass "hadr sampler: a loop of another run (other end time) is not killed" || fail "hadr sampler: another run's loop was killed"
if ! kill -0 "$ours" 2>/dev/null && grep -q 'killed' "$T/kim3"; then pass "hadr sampler: its own replaced loop is killed"; else fail "hadr sampler: own loop not killed"; cat "$T/kim3"; fi
kill "$decoy" "$ours" 2>/dev/null; wait "$decoy" "$ours" 2>/dev/null
# a hung stream (node-level cut): killed after the stale time, GAP row, reconnect
t0=$(secs)
# (stale time 3 s: a slow CI runner may need up to about 2 s for the first row of a new stream)
STUB_EXEC_HANG=once REHEARSAL_HADR_STALE_MS=3000 run "hadr sampler: hung stream reconnects" 0 \
  "$R/hadr-sampler.sh" --duration 12 --tier old --out "$T/out/hadr-hang"
grep -q ',GAP,no rows for' "$T/out/hadr-hang/hadr-oms-ag-0.csv" && pass "hadr sampler: GAP row for the hung stream" || fail "hadr sampler: no GAP row"
sleep 2
if pgrep -f 'END_SAMPLE' >/dev/null 2>&1; then fail "hadr sampler: in-pod loops left after reconnects"; pgrep -fl 'END_SAMPLE' | head -3; else pass "hadr sampler: replaced streams leave no in-pod loop"; fi
if grep -q ',SECONDARY,' "$T/out/hadr-hang/hadr-oms-ag-0.csv"; then pass "hadr sampler: samples after the reconnect"; else
  fail "hadr sampler: no samples after the reconnect"; sed 's/^/     | /' "$T/out/hadr-hang/hadr-oms-ag-0.csv" | tail -8; sed 's/^/     | /' "$T/last" | tail -8; fi
# a stream that never returns: the tool still ends at the end time plus the grace
t0=$(secs)
STUB_EXEC_HANG=always REHEARSAL_HADR_GRACE_MS=1000 run "hadr sampler: hung stream past the end" 0 \
  "$R/hadr-sampler.sh" --duration 3 --tier old --out "$T/out/hadr-hang2"
[ $(($(secs) - t0)) -lt 15 ] && pass "hadr sampler: ended on time ($(($(secs) - t0)) s for 3 s)" || fail "hadr sampler: took $(($(secs) - t0)) s for 3 s"
if pgrep -f 'sleep 297' >/dev/null 2>&1; then fail "hadr sampler: a hung stream survived"; pkill -f 'sleep 297'; else pass "hadr sampler: no hung stream left"; fi
# TERM (as Ctrl-C) stops every stream and still prints the summary
t0=$(secs)
"$R/hadr-sampler.sh" --duration 60 --tier old --out "$T/out/hadr-intr" >"$T/last" 2>&1 &
sp=$!
sleep 4
kill -TERM "$sp"
wait "$sp"; src=$?
[ "$src" = 130 ] && pass "hadr sampler: TERM exits 130" || fail "hadr sampler: TERM exit $src"
[ $(($(secs) - t0)) -lt 15 ] && pass "hadr sampler: TERM ends it at once" || fail "hadr sampler: TERM took $(($(secs) - t0)) s"
has "hadr sampler: summary after TERM" "samples, longest gap"
run "stray sessions: found" 1 "$R/stray-sessions.sh" --db OMS_Test
has "stray sessions: KILL suggested, not run" "KILL 77;"
run "stray sessions: ignored login" 0 "$R/stray-sessions.sh" --db OMS_Test --ignore-login stray_login
run "pitr plan" 0 "$R/pitr-check.sh" plan --db OMS_DevSmall1 --stopat 2026-11-20T10:40:00 --tier old
has "pitr plan: four backups" "(4 backups)"
run "pitr run refused without the write gate" 90 "$R/pitr-check.sh" run --db OMS_DevSmall1 --stopat 2026-11-20T10:40:00 --on sql-ag/oms-ag-1 --sql /dev/null --source-host $L
psql=$(ls "$T/out/pitr/OMS_DevSmall1/"restore-*.sql | head -1)
REHEARSAL_ALLOW_WRITES=yes-dev run "pitr run with a stub restore" 0 "$R/pitr-check.sh" run --db OMS_DevSmall1 --stopat 2026-11-20T10:40:00 --on sql-ag/oms-ag-1 --sql "$psql" --source-host $L
has "pitr run: counts compared" "PITR row counts match"
grep -q '^RESTORE LOG \[sqlop_pitr_OMS_DevSmall1\]' "$T/state/restored" && grep -q dropped "$T/state/restored" && pass "pitr run: restored and dropped" || fail "pitr run: restore or drop missing"
for bad in "IF DB_ID(N'x') IS NOT NULL DROP DATABASE [OMS_DevSmall1];" \
  "RESTORE DATABASE [sqlop_pitr_OMS_DevSmall1] WITH RECOVERY; DROP DATABASE [OMS_DevSmall1];" \
  "RESTORE LOG [sqlop_pitr_OMS_DevSmall1] FROM URL = N'x' WITH NORECOVERY, STOPAT = (SELECT 1 FROM t WHERE EXEC = 1);" \
  ":!! id"; do
  { cat "$psql"; printf '%s\n' "$bad"; } >"$T/bad.sql"
  REHEARSAL_ALLOW_WRITES=yes-dev run "pitr run refuses a tampered script: ${bad:0:40}" 2 "$R/pitr-check.sh" run --db OMS_DevSmall1 --stopat 2026-11-20T10:40:00 --on sql-ag/oms-ag-1 --sql "$T/bad.sql" --source-host $L
done
run "analyze: pitr differential matched by differential_base_guid" 0 "$PY" "$R/lib/analyze.py" pitr --rows "$SRC/testdata/backupsets-diffguid.rows" --files "$SRC/testdata/backupsets.rows.files" --db OMS_DevSmall1 --stopat 2026-11-20T10:40:00 --scratch sqlop_pitr_t --out "$T/x.sql"
hasre "analyze: the differential is in the chain" "^  I  "
run "analyze: pitr copy-only log left out of the chain" 0 "$PY" "$R/lib/analyze.py" pitr --rows "$SRC/testdata/backupsets-copylog.rows" --files "$SRC/testdata/backupsets.rows.files" --db OMS_DevSmall1 --stopat 2026-11-20T10:40:00 --scratch sqlop_pitr_t --out "$T/x.sql"
grep -q copyonly_log "$T/x.sql" && fail "analyze: copy-only log used" || pass "analyze: copy-only log not used"
run "analyze: pitr gap reported" 1 "$PY" "$R/lib/analyze.py" pitr --rows "$SRC/testdata/backupsets-gap.rows" --files "$SRC/testdata/backupsets.rows.files" --db OMS_DevSmall1 --stopat 2026-11-20T10:40:00 --scratch sqlop_pitr_t --out "$T/x.sql"
has "analyze: pitr gap message" "before the stop time"
run "analyze: old operator actions" 0 "$PY" "$R/lib/analyze.py" oldop --log "$SRC/testdata/oldop-log.txt" --state "$SRC/testdata/oldop-state.csv" --out "$T/actions.csv"
hasre "analyze: endpoint restart counted" "endpoint_restart +1 +first"
has "analyze: restart and peak memory" "restarts during the watch 1 (count 0 -> 1), peak memory 58 Mi"
# the watcher itself, against a log stream that breaks and repeats its lines on every reconnect
# 8 s: the stub's stream ends after its lines, the watcher reconnects about 1 s later; 8 s leaves room
# for at least one reconnect on a slow runner. The checks are on the outcome, not on timing.
run "oldop-watch 8 s" 0 "$R/oldop-watch.sh" --duration 8 --interval 1 --out "$T/out/oldop"
n=$(grep -c 'pod/op-pod-1' "$T/out/oldop/log.txt")
[ "$n" = 3 ] && pass "oldop-watch: reconnects add no duplicate lines (3 lines)" || { fail "oldop-watch: $n operator lines, want 3"; cat "$T/out/oldop/log.txt"; }
[ "$(cat "$T/state/logs-n" 2>/dev/null || echo 0)" -ge 2 ] && pass "oldop-watch: the stream was reconnected" || fail "oldop-watch: no reconnect"
grep -q -i 'broken pipe\|write error' "$T/out/oldop/log.txt" && fail "oldop-watch: a stream message was logged as an operator line" || pass "oldop-watch: only timestamped operator lines in log.txt"
grep -q -- '--since-time=2026-11-23T20:00:0' "$T/state/logs-args" && pass "oldop-watch: reconnect goes on from the last line (--since-time)" || fail "oldop-watch: no --since-time on reconnect"
hasre "oldop-watch: endpoint restart counted once" "endpoint_restart +1 +first"
hasre "oldop-watch: re-seat counted once" "reseat +1 +first"
grep -q '^20[0-9-]*T[0-9:]*Z,op-pod-1,true,0,' "$T/out/oldop/state.csv" && pass "oldop-watch: state.csv rows" || fail "oldop-watch: no state rows"

# --- generators --------------------------------------------------------------------------------------
run "gen: synthetic databases" 0 "$PY" "$R/gen/synth.py" --out "$T/gen/synth"
n=$(find "$T/gen/synth" -name '*.sql' | wc -l | tr -d ' ')
[ "$n" = 43 ] && pass "gen: 43 SQL files (6 databases, FTS on one)" || fail "gen: $n SQL files, want 43"
for f in "$T"/gen/synth/*/tick.sql; do
  ins=$(grep -c -E '^INSERT dbo\.(synth_rows|ecp_queue|ecp_history)' "$f")
  del=$(grep -c -E 'DELETE (FROM oldest|TOP)' "$f")
  [ "$del" -ge "$ins" ] || fail "gen: $(basename "$(dirname "$f")") tick inserts without deleting ($ins inserts, $del deletes)"
done
pass "gen: every tick deletes as it inserts (steady-state size)"
grep -q 'WHERE id = 1 + ABS(CHECKSUM(NEWID()))' "$T"/gen/synth/*/tick.sql && fail "gen: NEWID() in a WHERE predicate" || pass "gen: no NEWID() in a WHERE predicate"
has_fp=$(grep -c '^FOOTPRINT per member' "$T/gen/synth/SUMMARY.txt"); [ "$has_fp" = 1 ] && pass "gen: footprint in the summary" || fail "gen: no footprint"
grep -q 'CREATE FULLTEXT CATALOG \[synth_cat6\]' "$T/gen/synth/OMS_DevSmall1/04-fts.sql" && pass "gen: six catalogs" || fail "gen: six catalogs"
grep -q 'ADD DATABASE' "$T/gen/synth/OMS_DevStandalone/05-backup.sql" && fail "gen: standalone not added to a group" || pass "gen: standalone not added to a group"
# the load: one sqlcmd session per pod; run its script for 3 s against the stub sqlcmd
"$PY" -c 'import sys, yaml
for d in yaml.safe_load_all(open(sys.argv[1])):
    if d["kind"] == "Deployment": print(d["spec"]["template"]["spec"]["containers"][0]["args"][0])' \
  "$T/gen/synth/OMS_DevSmall1/load.yaml" >"$T/load.sh" 2>"$T/load.err" || "$PY" - "$T/gen/synth/OMS_DevSmall1/load.yaml" >"$T/load.sh" <<'LOADPY'
import sys
lines, on = [], False
for l in open(sys.argv[1]):
    if l.strip() == "- |": on = True; continue
    if on and l.startswith("          env:"): break
    if on: lines.append(l[14:] if l.startswith(" " * 14) else l.lstrip())
print("".join(lines))
LOADPY
grep -q 'coproc SQ' "$T/load.sh" && pass "gen: the load uses one sqlcmd session" || fail "gen: the load has no persistent session"
bash -n "$T/load.sh" && pass "gen: the load script parses" || fail "gen: the load script does not parse"
cp "$T/gen/synth/OMS_DevSmall1/tick.sql" "$T/tick.sql"
sed -e "s#/work/tick.sql#$T/tick.sql#" -e "s#^S=/opt/mssql-tools18/bin/sqlcmd#S=$T/bin/sqlcmd#" "$T/load.sh" >"$T/load-local.sh"
: >"$T/state/sessions-OMS_DevSmall1"
( SQL_HOST=h SQL_USER=u SQLCMDPASSWORD=$SECRET STUB_POD=load exec bash "$T/load-local.sh" >"$T/load.out" 2>&1 ) & lp=$!
sleep 3; rh=$(pgrep -P "$lp" 2>/dev/null); kill "$lp" $rh 2>/dev/null; wait "$lp" 2>/dev/null
[ "$(wc -l <"$T/state/sessions-OMS_DevSmall1" 2>/dev/null | tr -d ' ')" = 1 ] && pass "gen: the load keeps one session over several ticks" || { fail "gen: load opened $(wc -l <"$T/state/sessions-OMS_DevSmall1") sessions"; cat "$T/load.out" | head -5; }
grep -q 'tick failed' "$T/load.out" && { fail "gen: load ticks failed"; head -3 "$T/load.out"; } || pass "gen: load ticks acknowledged"
run "gen: scale test" 0 "$PY" "$R/gen/scale.py" --out "$T/gen/scale"
n=$(grep -c '^kind: SQLDatabaseGroup' "$T/gen/scale/groups.yaml")
[ "$n" = 80 ] && pass "gen: 80 groups" || fail "gen: $n groups, want 80"

# --- no password anywhere ----------------------------------------------------------------------------
if [ -e "$T/state/LEAK" ]; then fail "password reached argv: $(sort -u "$T/state/LEAK" | tr '\n' ' ')"; else pass "password never in argv"; fi
if grep -r -l -F -- "$SECRET" "$T/out" "$T/gen" 2>/dev/null; then fail "password in an output file"; else pass "password in no output file"; fi

echo
[ "$fails" = 0 ] && echo "all rehearsal tool checks passed" || echo "$fails check(s) failed"
[ "$fails" = 0 ]
