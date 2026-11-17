# 11. Open questions for the owner

| # | Question | Recommendation | Cost of deciding later |
|---|---|---|---|
| Q1 | Standard or Enterprise? | **Decided 2026-11-17: Enterprise**, 3 replicas per group, readable standby off. Standard stays a supported secondary mode, tested but not gating. | n/a |
| Q2 | Node flavour and count for the new tier | **Decided (owner, 2026-11-18): three r3-256 nodes (32 vCPU / 256 GB), Enterprise edition, three synchronous copies per database (one on each member), each member primary for about a third of the databases.** Volume size stays as recommended (3 TiB per member). | n/a |
| Q3 | Weekly maintenance window for rebalance and upgrades | Saturday 06:00-10:00 UTC (01:00-05:00 US Eastern). | Low: a spec field. |
| Q4 | What may a tenant login do? | `db_owner` in its own database only, nothing at server level, other database names hidden. Split app/migrator later if wanted. | Low: role membership change per group. |
| Q5 | The three GOV-19 test databases (standalone today) | Give each its own group on the new tier like any tenant (cheap, removes the standalone-copy trap). | Low; they block retirement of the old tier until moved or dropped. |
| Q6 | Standard mode only: how long to wait for a lost member before re-seeding its databases elsewhere | 30 minutes (`reprotectAfter`). | Low: a spec field. |
| Q7 | Automatic failover on from day one? | Yes for member/instance death after the failure suite passes; planned moves only by a person or inside the window. | Low: `failover.automatic`. |
| Q8 | Personal and tool logins on the new tier (`*_ro`, `remote-meir`, `malik_rw`, `fleetops`, `prometheus`) | Re-create only those still needed, through `serverLogins`, after a review; keep the documented db_owner exception explicit. | Low. |
| Q9 | Readable standby | Off by default (owner 2026-11-17). Nothing reads the standby today; reads on a standby also count against passive-replica licensing (pricing doc 5.4). | Low: per group flag. |
| Q10 | Backup egress rule for S3 | Operator-resolved address list (section 12.3 option b), static ranges as an extra if the provider publishes them. | Low. |
| Q11 | Where the operator image lives | `ghcr.io/dijarvrella/mssql-operator`, private, pulled with a pull secret, pinned by digest. | Low before production. |
| Q12 | Retire `oms-ag-readonly`? | Yes; nothing reads the standby. | None. |
| Q13 | Do OMS clients have retry on transient SQL errors and which connection-string options are set? | App team to confirm; add retry if missing (shortens the error tail after a failover). | Medium: without it each failover shows more customer errors. |
| Q14 | Backups: keep CronJobs (adapted) or have the operator run them? | Keep CronJobs, add the seed/backup Lease handshake (section 5.4). | Low. |
| Q15 | Enterprise licensing model: Azure Arc PAYG vs volume licence with SA | Owner's existing question (pricing doc 5.6). With 3 replicas every node runs an active-looking instance; under PAYG on Linux all three bill (no passive detection, pricing doc 5.4), and the meter counts the node's vCPUs (pricing doc 5.5). A licence quote for 3 x 32 vCores is needed. | High for cost, none for the design. |
| Q16 | Unplanned failover speed vs false fencing | Fence lease 15 s + 5 s margin (write outage ~40-75 s for the ~28 databases on a lost member). A 10 s lease saves ~5 s per event but makes self-fencing on short API-server hiccups more likely; decide after T12/T23. | Low: a spec field. |

Per-tenant resource limits with Resource Governor are backlog item SQLOP-14 (issue #10). The group design keeps one SQL login per tenant (section 6), which is what an instance-level Resource Governor classifier keyed on the login needs.
