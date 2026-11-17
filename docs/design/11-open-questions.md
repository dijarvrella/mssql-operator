# 11. Open questions for the owner

| # | Question | Recommendation | Cost of deciding later |
|---|---|---|---|
| Q1 | Standard or Enterprise? | Build and test both (same code). Choose before wave 1. Enterprise if the exposed windows of section 7 are not acceptable or online index maintenance matters; otherwise Standard for the licence saving. | Low until wave 1. After migration, switching means dropping and re-creating every group (basic groups cannot be upgraded in place): seconds per database if the manual join works, otherwise re-seeding; plus licensing work. |
| Q2 | Node flavour and count for the new tier | 3 x the current r3-256 flavour (32 vCPU / 256 GB), 3 TiB volume each. Memory after a member loss (~90 GB hot primary pages + redo) rules out 128 GB nodes. | Medium: resizing later is a staged rollout per member (section 1.2), no customer outage beyond planned moves. Licence cost scales with node vCPUs (pricing doc 5.5). |
| Q3 | Weekly maintenance window for rebalance and upgrades | Saturday 06:00-10:00 UTC (01:00-05:00 US Eastern). | Low: a spec field. |
| Q4 | What may a tenant login do? | `db_owner` in its own database only, nothing at server level, other database names hidden. Split app/migrator later if wanted. | Low: role membership change per group. |
| Q5 | The three GOV-19 test databases (standalone today) | Give each its own group on the new tier like any tenant (cheap, removes the standalone-copy trap). | Low; they block retirement of the old tier until moved or dropped. |
| Q6 | Standard only: how long to wait for a lost member before re-seeding its databases elsewhere | 30 minutes (`reprotectAfter`). | Low: a spec field. |
| Q7 | Automatic failover on from day one? | Yes for member/instance death after the failure suite passes; planned moves only by a person or inside the window. | Low: `failover.automatic`. |
| Q8 | Personal and tool logins on the new tier (`*_ro`, `remote-meir`, `malik_rw`, `fleetops`, `prometheus`) | Re-create only those still needed, through `serverLogins`, after a review; keep the documented db_owner exception explicit. | Low. |
| Q9 | Readable standby (Enterprise only) | Off. Nothing reads the standby today; reads on a standby also count against passive-replica licensing (pricing doc 5.4). | Low: per group flag. |
| Q10 | Backup egress rule for S3 | Operator-resolved address list (section 12.3 option b), static ranges as an extra if the provider publishes them. | Low. |
| Q11 | Where the operator image lives | `ghcr.io/dijarvrella/mssql-operator`, private, pulled with a pull secret, pinned by digest. | Low before production. |
| Q12 | Retire `oms-ag-readonly`? | Yes; nothing reads the standby. | None. |
| Q13 | Do OMS clients have retry on transient SQL errors and which connection-string options are set? | App team to confirm; add retry if missing (shortens the error tail after a failover). | Medium: without it each failover shows more customer errors. |
| Q14 | Backups: keep CronJobs (adapted) or have the operator run them? | Keep CronJobs, add the seed/backup Lease handshake (section 5.4). | Low. |
| Q15 | Licensing model: Azure Arc PAYG vs volume licence with SA | Owner's existing question (pricing doc 5.6). Note: with 3 nodes, PAYG bills all three instances (Linux has no passive detection, pricing doc 5.4). | High for cost, none for the design. |
