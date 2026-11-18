#!/usr/bin/env bash
# report.sh RESULTS_DIR: results.md (table + criteria) and results.json from every <TID>/result.json.
set -euo pipefail
dir="${1:?usage: report.sh RESULTS_DIR}"
jq -s 'sort_by(.startedAt)' "$dir"/*/result.json > "$dir/results.json"
{
  echo "| test | verdict | title | key detail |"
  echo "|---|---|---|---|"
  jq -r '.[] | "| \(.id) | \(.verdict) | \(.title) | \([.criteria[] | select(.result != "PASS") |
    (if .result == "FAILING-KNOWN" then "KNOWN" else .result end) + ": " + .name
    + (if .known then " [" + .known + "]" elif .known_outside_bound then " [OUTSIDE KNOWN BOUND: " + .known_outside_bound + "]" else "" end)]
    | .[:4] | join("; ") | gsub("\\|"; "/")) |"' "$dir/results.json"
  echo
  echo "Verdicts: PASS, PASS-PARTIAL (some criteria SKIP: feature not built or opt-in missing), SKIPPED, FAILING-KNOWN (every failure is a known defect within its bound in known-failures.tsv; per criterion shown as KNOWN; a failure outside its bound is FAIL), FAIL, ERROR."
  echo
  jq -r '.[] | "### \(.id) \(.title): \(.verdict)\n\n\(.criteria | map("- \(if .result == "FAILING-KNOWN" then "KNOWN" else .result end) \(.name)\(if (.detail // "") != "" then ": " + (.detail | .[0:400]) else "" end)\(if .known then " [" + .known + "]" elif .known_outside_bound then " [OUTSIDE KNOWN BOUND: " + .known_outside_bound + "]" else "" end)") | join("\n"))\n\(if (.notes | length) > 0 then "\nNotes:\n" + (.notes | map("- " + .) | join("\n")) else "" end)\n"' "$dir/results.json"
} > "$dir/results.md"
echo "report: $dir/results.md"
jq -r '.[] | "\(.id)\t\(.verdict)"' "$dir/results.json"
