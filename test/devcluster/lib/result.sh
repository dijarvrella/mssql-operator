#!/usr/bin/env bash
# shellcheck shell=bash
# Test result, evidence and the design's pass criteria (docs/design/10-failure-tests.md 10.2).
#
# Each test writes $RESULTS_ROOT/$RUN_ID/<TID>/result.json:
#   {id, title, verdict, startedAt, endedAt, criteria: [{name, result, detail}], notes}
# criterion result: PASS | FAIL | SKIP | FAILING-KNOWN (a FAIL listed in known-failures.tsv)
# verdict: FAIL if any FAIL; else FAILING-KNOWN if any; else SKIPPED if all SKIP;
#          PASS-PARTIAL if PASS and SKIP; PASS if all PASS. ERROR when the script itself broke.

RUN_ID="${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}"
TID=""; TTITLE=""; RES_DIR=""; T_START=""; SAMPLER_PIDS=()

result_begin() {
  TID="$1"; TTITLE="$2"
  RES_DIR="$RESULTS_ROOT/$RUN_ID/$TID"
  mkdir -p "$RES_DIR"
  : > "$RES_DIR/criteria.jsonl"
  : > "$RES_DIR/notes.txt"
  T_START=$(now)
  log "=== $TID $TTITLE (results in $RES_DIR)"
  trap 'result_error $LINENO' ERR
  start_samplers
}

note() { log "$TID: $*"; printf '%s\n' "$*" >> "$RES_DIR/notes.txt"; }

# crit NAME RESULT DETAIL [VALUE] [SIGNATURE]: VALUE (a number, e.g. the largest outage in seconds) and
# SIGNATURE (a short fixed word describing the failure's shape) are what known-failures.tsv bounds.
crit() {
  jq -nc --arg n "$1" --arg r "$2" --arg d "${3:-}" --arg v "${4:-}" --arg sig "${5:-}" \
    '{name: $n, result: $r, detail: $d} + (if $v != "" then {value: ($v | tonumber)} else {} end)
      + (if $sig != "" then {signature: $sig} else {} end)' >> "$RES_DIR/criteria.jsonl"
  log "$TID: [$2] $1 ${3:-}"
}

start_samplers() {
  ( while :; do
      printf '{"at":"%s","groups":%s}\n' "$(now)" "$(groups_json 2>/dev/null || echo null)" >> "$RES_DIR/groups.jsonl"
      sleep 2
    done ) &
  SAMPLER_PIDS+=($!)
  ( while :; do
      k -n "$NS_SQL" get sqlinstanceset "$SET" -o json 2>/dev/null |
        jq -c --arg at "$(now)" '{at: $at, phase: .status.phase, rollout: .status.rollout,
          conditions: [(.status.conditions // [])[] | {type, status, reason}],
          members: [(.status.members // [])[] | {name, node, podIP, ready, reachable, primaries, upToDate, image}]}' \
          >> "$RES_DIR/set.jsonl" 2>/dev/null || true
      sleep 5
    done ) &
  SAMPLER_PIDS+=($!)
}

stop_samplers() {
  local p
  for p in "${SAMPLER_PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  SAMPLER_PIDS=()
  return 0
}

collect_evidence() {
  set +e
  k -n "$NS_OP" logs -l control-plane=controller-manager --all-containers --prefix --since-time="$T_START" --tail=-1 \
    > "$RES_DIR/operator.log" 2>&1
  k -n "$NS_SQL" get events -o json 2>/dev/null | jq --arg s "$T_START" \
    '[.items[] | select((.lastTimestamp // .eventTime // .metadata.creationTimestamp) >= $s) |
      {at: (.lastTimestamp // .eventTime // .metadata.creationTimestamp), type, reason, object: .involvedObject.name, message: (.message // .note)}]' \
    > "$RES_DIR/events.json" 2>/dev/null
  k -n "$NS_SQL" get sqldatabasegroups -o yaml > "$RES_DIR/groups-final.yaml" 2>&1
  k -n "$NS_SQL" get sqlinstanceset "$SET" -o yaml > "$RES_DIR/set-final.yaml" 2>&1
  k -n "$NS_SQL" get pods,pvc,svc,endpointslices,networkpolicies -o wide > "$RES_DIR/objects.txt" 2>&1
  set -e
}

result_write() { # result_write VERDICT_OVERRIDE(optional)
  local known="$KIT_DIR/known-failures.tsv" crits
  crits=$(jq -s '.' "$RES_DIR/criteria.jsonl")
  # A FAIL becomes FAILING-KNOWN only when known-failures.tsv lists exactly this test and criterion
  # (no wildcards) AND the failure is within the entry's bound: value <= max (when a max is given) and
  # signature equal (when one is given). A failure outside its bound stays FAIL.
  if [ -r "$known" ]; then
    crits=$(jq --arg tid "$TID" --rawfile kf "$known" '
      ($kf | split("\n") | map(select(length > 0 and (startswith("#") | not)) | split("\t"))) as $rows |
      map(. as $c |
        ($rows | map(select(.[0] == $tid and .[1] == $c.name)) | .[0]) as $hit |
        if $c.result != "FAIL" or ($hit == null) then $c
        else
          ($hit[3] // "-") as $max | ($hit[4] // "-") as $sig |
          (($max == "-" or (($c.value != null) and ($c.value <= ($max | tonumber))))
            and ($sig == "-" or ($c.signature == $sig))) as $within |
          if $within then $c + {result: "FAILING-KNOWN", known: ($hit[2] + " (" + (if $max != "-" then "value " + ($c.value | tostring) + " <= " + $max else "" end)
                + (if $sig != "-" then " signature " + $sig else "" end) + "): " + ($hit[5] // ""))}
          else $c + {known_outside_bound: ($hit[2] + ": value " + (($c.value // "none") | tostring) + ", signature " + ($c.signature // "none")
                + " outside max " + $max + " / signature " + $sig)} end
        end)' <<<"$crits")
  fi
  local verdict="${1:-}"
  if [ -z "$verdict" ]; then
    verdict=$(jq -r 'map(.result) as $r |
      if ($r | index("FAIL")) then "FAIL"
      elif ($r | index("FAILING-KNOWN")) then "FAILING-KNOWN"
      elif ($r | length) == 0 then "ERROR"
      elif ($r | all(. == "SKIP")) then "SKIPPED"
      elif ($r | index("SKIP")) then "PASS-PARTIAL"
      else "PASS" end' <<<"$crits")
  fi
  jq -n --arg id "$TID" --arg title "$TTITLE" --arg v "$verdict" --arg s "$T_START" --arg e "$(now)" \
    --argjson c "$crits" --rawfile notes "$RES_DIR/notes.txt" \
    '{id: $id, title: $title, verdict: $v, startedAt: $s, endedAt: $e, criteria: $c, notes: ($notes | split("\n") | map(select(length > 0)))}' \
    > "$RES_DIR/result.json"
  log "=== $TID verdict $verdict"
}

result_end() {
  trap - ERR
  stop_samplers
  collect_evidence
  result_write ""
}

# result_skip REASON: the whole test cannot run here; records SKIPPED and exits 0.
result_skip() {
  crit "runnable" SKIP "$1"
  trap - ERR
  stop_samplers
  result_write SKIPPED
  exit 0
}

result_error() {
  trap - ERR
  crit "script" FAIL "the test script failed at line $1 (see the log); the cluster may need: test/devcluster/tests/restore.sh"
  stop_samplers
  collect_evidence
  result_write ERROR
  exit 1
}

# ---- criteria from 10.2 ---------------------------------------------------------------------------

# loader_targets NS POD: the --target flags the load generator runs with (kept in an annotation).
loader_targets() {
  k -n "$1" get pod "$2" -o jsonpath='{.metadata.annotations.sqlop-devkit/targets}' | tr ';' '\n' | sed '/^$/d; s/^/--target=/'
}

# crit_no_lost_writes FROM TO: every acknowledged write is on the current primary exactly once
# (criterion 2), checked by each load generator through the client address. Writes check.json.
crit_no_lost_writes() {
  local from="$1" to="$2" all="[]" ns pod out targets
  for np in "$NS_LOAD/kit-load" "$NS_TA/kit-load" "$NS_TB/kit-load"; do
    ns=${np%/*}; pod=${np#*/}
    mapfile -t targets < <(loader_targets "$ns" "$pod" 2>/dev/null || true)
    if [ "${#targets[@]}" -eq 0 ]; then
      all=$(jq --arg p "$np" '. + [{name: $p, verdict: "UNKNOWN", reason: "load generator pod not found"}]' <<<"$all")
      continue
    fi
    out=$(k -n "$ns" exec "$pod" -- /sqlkit check --ledger-dir /ledger --from "$from" --to "$to" --wait 3m "${targets[@]}" 2>>"$RES_DIR/check.stderr" || true)
    if jq -e '.results' >/dev/null 2>&1 <<<"$out"; then
      all=$(jq --argjson r "$(jq '.results' <<<"$out")" '. + $r' <<<"$all")
    else
      all=$(jq --arg p "$np" '. + [{name: $p, verdict: "UNKNOWN", reason: "check did not return a result"}]' <<<"$all")
    fi
  done
  printf '%s\n' "$all" > "$RES_DIR/check.json"
  local bad unknown
  bad=$(jq -r '[.[] | select(.verdict == "FAIL") | "\(.name): \(.reason)"] | join("; ")' <<<"$all")
  unknown=$(jq -r '[.[] | select(.verdict == "UNKNOWN") | "\(.name): \(.reason)"] | join("; ")' <<<"$all")
  if [ -n "$bad" ]; then crit "no lost acknowledged write" FAIL "$bad"
  elif [ -n "$unknown" ]; then crit "no lost acknowledged write" FAIL "could not prove: $unknown"
  else crit "no lost acknowledged write" PASS "$(jq -r '[.[] | "\(.name) \(.acknowledged) acks"] | join(", ")' <<<"$all")"; fi
}

# crit_no_two_primaries FROM TO [EXPECT_BLIND]: no two members accepted a probe write for the same
# database within one second, and no two members reported PRIMARY for one availability group in the
# same sample round (criterion 1). A member without successful samples for more than 20 % of the
# window makes the verdict UNKNOWN, which FAILS, unless the test made that member unreachable on
# purpose and says so in EXPECT_BLIND (comma-separated). Writes analyze.json.
crit_no_two_primaries() {
  local out expect="${3:-}" v
  out=$(k -n "$NS_SQL" exec kit-watch -- /sqlkit analyze --in /watch/watch.jsonl --from "$1" --to "$2" \
    --expect-blind "$expect" 2>>"$RES_DIR/analyze.stderr" || true)
  printf '%s\n' "$out" > "$RES_DIR/analyze.json"
  v=$(jq -r '.verdict // "UNKNOWN"' <<<"$out" 2>/dev/null || echo UNKNOWN)
  case "$v" in
    PASS) crit "no two primaries" PASS "$(jq -r '"samples per member: \(.samplesPerMember | tostring)\(if (.blindExpected | length) > 0 then "; unreachable on purpose: " + (.blindExpected | join(",")) else "" end)"' <<<"$out")" ;;
    FAIL) crit "no two primaries" FAIL "$(jq -r '"\(.reason): probe \(.twoPrimariesByProbe[:3] | tostring) role \(.twoPrimariesByRole[:3] | tostring)"' <<<"$out")" ;;
    *) crit "no two primaries" FAIL "could not prove: $(jq -r '.reason // "no verdict (is kit-watch running?)"' <<<"$out" 2>/dev/null || echo 'no verdict')" ;;
  esac
}

# crit_outage AFFECTED_GROUPS(space separated) LIMIT_SECONDS: affected databases' client-seen outage
# within the limit; every other database saw no failed write (criterion 3, mode E). Uses check.json.
crit_outage() {
  local affected="$1" limit="$2"
  local over others measured overmax othermax overopen otheropen
  over=$(jq -r --arg a " $affected " --argjson l "$limit" '[.[] | select((.name as $n | $a | contains(" " + $n + " ")) and ((.maxOutageSeconds // 0) > $l or ([.outages[]? | select(.open)] | length) > 0)) |
    "\(.name) \(.maxOutageSeconds)s\(if ([.outages[]? | select(.open)] | length) > 0 then " (still down)" else "" end)"] | join(", ")' "$RES_DIR/check.json")
  overmax=$(jq -r --arg a " $affected " '[.[] | select(.name as $n | $a | contains(" " + $n + " ")) | .maxOutageSeconds // 0] | max // 0' "$RES_DIR/check.json")
  overopen=$(jq -r --arg a " $affected " '[.[] | select(.name as $n | $a | contains(" " + $n + " ")) | .outages[]? | select(.open)] | length' "$RES_DIR/check.json")
  others=$(jq -r --arg a " $affected " '[.[] | select((.name as $n | $a | contains(" " + $n + " ")) | not) | select((.outages // []) | length > 0) |
    "\(.name) \(.maxOutageSeconds)s"] | join(", ")' "$RES_DIR/check.json")
  othermax=$(jq -r --arg a " $affected " '[.[] | select((.name as $n | $a | contains(" " + $n + " ")) | not) | .maxOutageSeconds // 0] | max // 0' "$RES_DIR/check.json")
  otheropen=$(jq -r --arg a " $affected " '[.[] | select((.name as $n | $a | contains(" " + $n + " ")) | not) | .outages[]? | select(.open)] | length' "$RES_DIR/check.json")
  measured=$(jq -r --arg a " $affected " '[.[] | select(.name as $n | $a | contains(" " + $n + " ")) | "\(.name)=\(.maxOutageSeconds)s"] | join(", ")' "$RES_DIR/check.json")
  local sig1=closed sig2=closed
  [ "$overopen" = 0 ] || sig1=still-down
  [ "$otheropen" = 0 ] || sig2=still-down
  if [ -n "$over" ]; then crit "outage within ${limit}s for affected databases" FAIL "$over" "$overmax" "$sig1"
  else crit "outage within ${limit}s for affected databases" PASS "${measured:-no affected database}" "$overmax" "$sig1"; fi
  if [ -n "$others" ]; then crit "other databases not interrupted" FAIL "$others" "$othermax" "$sig2"
  else crit "other databases not interrupted" PASS "" "$othermax" "$sig2"; fi
}

# crit_converges TIMEOUT: criterion 4. With --allow-automatic-resync OFF (base variant) the operator
# does not repair a replica by itself; it REPORTS what it would do. A group that has not converged is
# accepted as "reported" only when the report explains THIS group's state: no Blocked condition is
# True on it (any Blocked reason, JoinFailed, CreateFailed, TwoPrimaries ... is a FAIL), and every
# member that is not joined-and-synchronized is named ("<member>: ...") in its AutomaticRemedyOff or
# ReplicaSuspendedNotResumed message. TwoPrimaries is never an acceptable report here (no kit test
# has it as its declared subject). Anything else unhealthy is a FAIL; "converges" is then SKIP only
# when every unhealthy group is explained.
crit_converges() {
  local secs bad verdicts unexplained
  if secs=$(wait_converged "$1"); then crit "converges (all groups Healthy, set Ready)" PASS "${secs}s"; return 0; fi
  bad=$(groups_json | jq -c '[.[] | select((.phase == "Healthy" or (.blocked == null and (.endpoint // "") != "" and .synced)) | not) | .name]')
  if feature_automatic_resync; then
    crit "converges (all groups Healthy, set Ready)" FAIL "not converged after ${secs}s: $(groups_json | jq -c --argjson b "$bad" '[.[] | select(.name as $n | $b | index($n)) | {name, phase, blocked}]')"
    return 0
  fi
  verdicts=$(k -n "$NS_SQL" get sqldatabasegroups -o json | jq -c --argjson bad "$bad" '
    [.items[] | select(.metadata.name as $n | $bad | index($n)) |
      ((.status.conditions // []) | map(select(.status == "True"))) as $true |
      ([$true[] | select(.type == "Blocked") | .reason] | first) as $blocked |
      ([$true[] | select(.type == "AutomaticRemedyOff" or .type == "ReplicaSuspendedNotResumed") | .message] | join("; ")) as $report |
      [(.status.replicas // [])[] | select((.joined == true and (.role == "PRIMARY" or .synchronizationState == "SYNCHRONIZED")) | not) | .member] as $unhealthy |
      [$unhealthy[] | select(. as $m | $report | test("(^|; |nothing is sent; )" + $m + ": ") | not)] as $unnamed |
      {name: .metadata.name, blocked: $blocked, unhealthy: $unhealthy, unnamed: $unnamed,
       explained: ($blocked == null and ($unhealthy | length) > 0 and ($unnamed | length) == 0),
       report: ($report | .[0:400])}]')
  printf '%s\n' "$verdicts" > "$RES_DIR/remedy-reports.json"
  unexplained=$(jq -r '[.[] | select(.explained | not) | "\(.name): blocked=\(.blocked // "none") unhealthy=\(.unhealthy | join(",")) not named in a report=\(.unnamed | join(","))"] | join("; ")' <<<"$verdicts")
  if [ -z "$unexplained" ]; then
    crit "remedy reported while automatic resync is off" PASS "$(jq -c '[.[] | {name, unhealthy}]' <<<"$verdicts")"
    crit "converges (all groups Healthy, set Ready)" SKIP "the operator's automatic resync is off (base variant): it reported exactly the replicas it would repair; run in planned-moves-resync to check the repair"
  else
    crit "converges (all groups Healthy, set Ready)" FAIL "not converged after ${secs}s and not explained by the operator's report: $unexplained"
  fi
}

# crit_all_synchronized GROUP: every replica SYNCHRONIZED and connected from the primary's view
# (after a move the third replica must not be left NOT SYNCHRONIZING; first real-SQL runs saw that).
crit_all_synchronized() {
  local g="$1" st bad
  for _ in $(seq 1 24); do
    st=$(k -n "$NS_SQL" get sqldatabasegroup "$g" -o json | jq -c '[.status.replicas[]? | {member, role, connected, synchronizationState}]')
    bad=$(jq -r '[.[] | select(.synchronizationState != "SYNCHRONIZED" or .connected != true) | "\(.member) \(.role) \(.synchronizationState) connected=\(.connected)"] | join("; ")' <<<"$st")
    [ -z "$bad" ] && [ "$(jq length <<<"$st")" -ge 3 ] && break
    sleep 5
  done
  if [ -z "$bad" ] && [ "$(jq length <<<"$st")" -ge 3 ]; then crit "$g: every replica SYNCHRONIZED after the move" PASS "$st"
  else crit "$g: every replica SYNCHRONIZED after the move" FAIL "${bad:-fewer than 3 replicas: $st}"; fi
}
