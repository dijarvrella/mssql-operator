#!/usr/bin/env bash
# T16/T17 (design 10.3): the data volume of member a fills up (a file written through exec into the
# SQL container), under load, for 120 s; then the file is removed.
#  T16 part: a's primaries cannot grow their log (9002): failed over by the gray-failure path
#     (SQLOP-6) or Blocked with an alert; today: their writes may fail while the disk is full.
#  T17 part: the other databases' secondary on a is suspended; mode E: they keep the third member,
#     so they must not be interrupted.
# Opt-in: --allow-exec-fill (writes into a SQL pod's volume).
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T16 "data volume full on member a (T16 primary side, T17 secondary side)" "$@"
[ "$ALLOW_EXEC_FILL" = 1 ] || result_skip "fills a SQL data volume through exec; re-run with --allow-exec-fill"
require_load; require_converged; steady
pa=$(member_pod a); affected=$(groups_with_primary_on a | tr '\n' ' ')
fill() { k -n "$NS_SQL" exec "$pa" -c mssql -- bash -c "$1"; }
# Only a dedicated volume may be filled: with a local-path class (kind) /var/opt/mssql is the node's
# own disk, and filling it fills the node (on the first kind run it filled the runner).
req_gb=$(k -n "$NS_SQL" get pvc "data-$pa" -o jsonpath='{.status.capacity.storage}' | sed -E 's/Gi$//; s/G$//')
fs_gb=$(fill 'df -BG --output=size /var/opt/mssql | tail -1 | tr -dc 0-9')
note "PVC capacity ${req_gb}Gi, filesystem ${fs_gb}G"
if ! [[ "$req_gb" =~ ^[0-9]+$ ]] || [ "${fs_gb:-0}" -gt $(( req_gb * 2 + 2 )) ]; then
  result_skip "the data volume is not a dedicated filesystem (PVC ${req_gb}, filesystem ${fs_gb}G): filling it would fill the node"
fi
t0=$(now)
on_exit "fill 'rm -f /var/opt/mssql/kit-fill' >/dev/null 2>&1 && state_del fill.$pa"
state_put "fill.$pa" "$(k -n "$NS_SQL" get pod "$pa" -o jsonpath='{.metadata.uid}')"
fill 'avail=$(df -k --output=avail /var/opt/mssql | tail -1); keep=8192; n=$(( (avail - keep) / 1024 ));
  [ "$n" -gt 0 ] && fallocate -l ${n}M /var/opt/mssql/kit-fill || dd if=/dev/zero of=/var/opt/mssql/kit-fill bs=1M count=$n status=none; df -h /var/opt/mssql' > "$RES_DIR/fill.txt" 2>&1 || true
note "filled: $(tail -1 "$RES_DIR/fill.txt")"
sleep "${FULL_SECONDS:-120}"
fill 'rm -f /var/opt/mssql/kit-fill'
state_del "fill.$pa"
note "file removed"
crit_converges "$CONVERGE_SECONDS"
evaluate "$t0" "$(now)" "" ""
crit_outage "$affected" 100000
crit "a's primaries failed over or Blocked with an alert (gray failure)" SKIP "gray-failure handling is SQLOP-6"
result_end
