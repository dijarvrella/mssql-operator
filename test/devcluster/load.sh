#!/usr/bin/env bash
# Start, stop or show the watcher (kit-watch in sqlop-dev) and the three load generators
# (kit-load in sqlop-dev-load as sa for four databases, and in each fake tenant namespace with that
# tenant's login Secret). The pods run for the whole test session; every test evaluates its own
# time window. Stopping deletes the pods and with them the ledgers: run the final check first.
#
#   test/devcluster/load.sh --kubeconfig <file> --context <ctx> start|stop|status
set -euo pipefail
# shellcheck source=lib/common.sh
source "$(dirname "$0")/lib/common.sh"
# shellcheck source=lib/kitpods.sh
source "$KIT_DIR/lib/kitpods.sh"
kit_init "$@"
cmd="${KIT_ARGS[0]:-status}"

case "$cmd" in
  start)
    require_kit_image
    dbs=(); for g in "${KIT_GROUPS[@]}"; do dbs+=("${GROUP_DB[$g]}"); done
    watch_pod_yaml "${dbs[@]}" | k apply --server-side --field-manager=sqlop-devkit -f -
    mapfile -t sa_targets < <(load_targets_sa)
    load_pod_yaml "$NS_LOAD" "$SA_SECRET" "${sa_targets[@]}" | k apply --server-side --field-manager=sqlop-devkit -f -
    # Tenant loads read the Secret the operator wrote (spec.login): they start once it exists.
    load_pod_yaml "$NS_TA" oms-sql-login "name=kit-alpha,secretDir=/creds" | k apply --server-side --field-manager=sqlop-devkit -f -
    load_pod_yaml "$NS_TB" oms-sql-login "name=kit-charlie,secretDir=/creds" | k apply --server-side --field-manager=sqlop-devkit -f -
    for np in "$NS_SQL/kit-watch" "$NS_LOAD/kit-load" "$NS_TA/kit-load" "$NS_TB/kit-load"; do
      k -n "${np%/*}" wait --for=condition=Ready --timeout=300s pod/"${np#*/}" ||
        { k -n "${np%/*}" describe pod "${np#*/}" | tail -20 >&2; die "$np is not Ready"; }
    done
    log "load and watcher running; give them ~30 s of steady state before the first test"
    ;;
  stop)
    for np in "$NS_SQL/kit-watch" "$NS_LOAD/kit-load" "$NS_TA/kit-load" "$NS_TB/kit-load"; do
      k -n "${np%/*}" delete pod "${np#*/}" --ignore-not-found --wait=false
    done
    ;;
  status)
    for np in "$NS_SQL/kit-watch" "$NS_LOAD/kit-load" "$NS_TA/kit-load" "$NS_TB/kit-load"; do
      printf '%-28s %s\n' "$np" "$(k -n "${np%/*}" get pod "${np#*/}" -o jsonpath='{.status.phase} restarts={.status.containerStatuses[0].restartCount}' 2>/dev/null || echo missing)"
    done
    ;;
  *) die "usage: load.sh --kubeconfig <file> --context <ctx> start|stop|status" ;;
esac
