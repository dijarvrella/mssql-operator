#!/usr/bin/env bash
# T12 (design 10.3): member a cut from the API server only; the fence agent must self-fence a.
# The fence agent (SQLOP-6) does not exist, and the generated egress policy has no API-server allow
# yet, so the SQL pods cannot reach the API server today anyway: there is nothing to cut and no
# behaviour to observe. SKIPPED until the fence agent and its egress rule exist; then the cut is an
# iptables DROP to the API server endpoints in a's network namespace (same helper as T11).
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T12 "member cut from the API server (fence agent)" "$@"
feature_unplanned_failover || result_skip "fence agent (SQLOP-6) not built; SQL pods have no API-server egress to cut"
result_skip "fence agent present but this test body is not written yet (write it with SQLOP-6)"
