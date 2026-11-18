#!/usr/bin/env bash
# Bring the dev tier back to a testable state after a test that leaves groups without a primary
# (before SQLOP-6 nothing promotes automatically): the manual recovery of design 13.4, dev only.
# Dry run without --yes (prints the Blocked groups).
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
kit_init "$@"
RES_DIR="$RESULTS_ROOT/restore"; mkdir -p "$RES_DIR"; : > "$RES_DIR/notes.txt"; TID=RESTORE
note() { log "restore: $*"; printf '%s\n' "$*" >> "$RES_DIR/notes.txt"; }
groups_json | jq -r '.[] | select(.blocked != null or .phase != "Healthy") | "\(.name) \(.phase) \(.blocked // "")"'
[ "$ASSUME_YES" = 1 ] || { log "dry run: add --yes to promote NoPrimary groups"; exit 0; }
restore_no_primary
secs=$(wait_converged "${CONVERGE_SECONDS:-900}") && log "converged after ${secs}s" || { log "not converged after ${secs}s"; exit 1; }
