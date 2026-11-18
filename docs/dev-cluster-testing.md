# Testing the operator on a dev cluster (SQLOP-15)

Status: kit ready; nothing installed on any real cluster. Date: 2026-11-18.

## In plain words

**What the kit does.** It installs this operator and a small SQL tier (three SQL Server pods, one per
node, six example databases, two fake tenants with their own logins) into a cluster the owner
chooses, keeps writing numbered rows into every database while it breaks things on purpose (kills
pods, cuts network links, fills a disk, rolls a new SQL Server image, moves a database), and then
proves for each test that no confirmed write was lost, that no database ever had two writable copies
at once, and how long each customer would have been unable to write. It writes a report with one
line per test.

**What it costs.** Three nodes for the SQL pods (see "Footprint": with the operator as it is on main,
each SQL pod must reserve 13 GiB of memory, so the 8 GB nodes of the candidate cluster are too small),
three 20 GiB volumes, and a few small helper pods on other nodes. Everything it creates carries the
label `app.kubernetes.io/part-of=sqlop-devkit` and is removed by `teardown.sh`, volumes included.

**What it proves.** That the operator's rules hold on real Kubernetes with real SQL Server: groups
are created and seeded, clients reach only their database's primary, tenant logins work, network
rules let in only the allowed clients, nothing is lost or duplicated when pods, nodes or the operator
die, the planned move keeps its promise (T01), the rollout refuses unsafe restarts.

**What it does not prove.** Automatic failover after a crash (not built: SQLOP-6; those tests run
their safety checks and mark the recovery check SKIP), anything at production size (T27), node pool
upgrades by the provider, backups to S3 (the dev tier has no backup store), Standard edition mode.

The same kit already runs on a throwaway kind cluster in GitHub Actions
(`.github/workflows/devcluster-kind.yml`), so most of it has run once before anyone gives it a
cluster. The kind run's findings are in "Defects found".

## Decisions for the owner

1. **Which cluster.** The candidate is `kubernetes-admin@ddlab-dev` (another platform's dev cluster,
   33 namespaces of other workloads). Facts below. Alternative: a separate small MKS cluster used only
   for this (no shared workloads, simplest teardown: delete the cluster).
2. **Dedicated node pool of three nodes, or existing nodes.**
   - With main as it is: every SQL pod is Guaranteed 2 CPU / 13 GiB (the smallest the operator
     accepts, see "Sizing"). No existing node has that free (each has 5.8 GiB allocatable). So: a
     dedicated pool of three nodes with at least ~14 GiB allocatable each. b3-16 (16 GB) is borderline
     and unverified (allocatable not known before the pool exists); b3-32 / b2-30 certainly fit.
     Tainted `sqlop.digitaldisruptors.tech/dev=true:NoSchedule` so nothing else lands there.
   - After the validation change proposed in "Hooks the operator needs" (small members of 2 CPU /
     3 GiB, overlay `deploy/dev/small-members`): a dedicated pool of three d2-8 nodes is enough.
     Existing nodes still do not work: only one core node has 3 GiB of requests free today.
3. **How the operator image pull secret is provided.** The operator and sqlkit images are private on
   GHCR. Options: (a) a fine-grained, read-only `read:packages` token of a bot account, passed to
   `install.sh --ghcr-user ... --ghcr-token-file ...` (stored only in the kit namespaces, removed by
   teardown); (b) make the two images public; (c) mirror them into a registry the cluster can already
   read. Recommendation: (a).
4. **Whether privileged fault injection is allowed.** The network-split tests need a short-lived
   privileged pod (hostPID) on the member's node to put iptables rules into the SQL pod's network
   namespace (a NetworkPolicy cannot do it: see T11). Namespace `sqlop-dev-chaos` gets PodSecurity
   `privileged`. Without it, T11, T11b and the second half of T13 are SKIPPED. Also: whether the
   disk-fill test may write a file into a SQL volume through exec (`--allow-exec-fill`, T16).
5. **The reclaim policy of the dev volumes.** The operator forces every member volume to `Retain`
   (the API accepts nothing else). The kit keeps the provider class (`Delete`) and `teardown.sh` sets
   the volumes back to `Delete` after stopping the operator. No StorageClass is created.

## Cluster findings: `kubernetes-admin@ddlab-dev` (read-only, 2026-11-18)

Every command ran with `kubectl --context kubernetes-admin@ddlab-dev --request-timeout=20s`
(abbreviated `k` below). Nothing was created or changed; no Secret was read.

| Fact | Finding | Command |
|---|---|---|
| Kubernetes | server v1.35.2 (OVH MKS 1.35.2-4) | `k version` |
| Nodes | 9 x d2-8: pools ddlab-dev-d2-8-core (5), -core2 (1), -data (2), -ci-small (1); region UK1 | `k get nodes -o wide --show-labels` |
| Allocatable per node | 3830m CPU, 5.77 GiB (capacity 7.57 GiB) | `k describe nodes` |
| Requested / free (CPU, memory) | core-3de4ac 1.89 / 1.94 CPU, 4.55 GiB / 1.2 GiB free; core-3e3b8f 3.64 / 0.19, 4.31 / 1.46; core-7f141a 2.11 / 1.72, 3.51 / 2.26; core-c6ae39 2.13 / 1.70, 3.27 / 2.50; core-e64a39 1.31 / 2.52, 2.13 / 3.64; core2-9f1348 2.99 / 0.84, 3.78 / 1.99; data (x2) 0.46 / 3.37, 3.25 / 2.52; ci-small 1.52 / 2.31, 1.36 / 4.41 | `k describe nodes` (Allocated resources) |
| Actual use | memory 48-65 % on core nodes, 95 % on both data nodes; CPU 2-26 % | `k top nodes` |
| Taints | data pool `dd.io/data=true:NoSchedule`; ci-small `dd.io/ci-tier=small:NoSchedule`; core pools none | `k describe nodes` |
| Labels | `nodepool=<pool>`, `dd.io/node-class=core|data`, `workload=ci-runners` on core and ci-small | `k get nodes --show-labels` |
| DaemonSets per node | canal 250m CPU, kube-proxy 100m / 200 Mi, ovhcloud-apiserver-proxy 2m / 10 Mi; traefik on 6 nodes | `k get pods -A --field-selector spec.nodeName=<node>` |
| CNI | canal (calico-node v3.31.4 + flannel); Calico CRDs only (`crd.projectcalico.org`), no Calico API server (`projectcalico.org/v3` absent), no GlobalNetworkPolicy, no AdminNetworkPolicy, tiers default only | `k -n kube-system get ds`, `k get globalnetworkpolicies,adminnetworkpolicies`, `k get --raw /apis/projectcalico.org` |
| NetworkPolicies | per namespace in the other platform's namespaces (2-20 each); none cluster-wide: a new namespace starts with no policy | `k get networkpolicy -A` |
| PodSecurity | other namespaces label enforce `baseline` or `restricted`; no admission default visible; no Kyverno or Gatekeeper (only cert-manager and CNPG webhooks) | `k get ns --show-labels`, `k get validatingwebhookconfigurations,mutatingwebhookconfigurations` |
| Quotas | ResourceQuotas in 9 other namespaces; none cluster-wide | `k get resourcequota,limitrange -A` |
| Storage classes | csi-cinder-high-speed-gen2 (default), -high-speed, -classic and three -luks: all `Delete`, `Immediate`, expansion allowed; `ddlab-retain`: `Retain`, `Immediate`, expansion allowed | `k get sc` |
| Volumes | 23 PVs `Delete` (high-speed-gen2), 19 `Retain` (ddlab-retain) | `k get pv` |
| API group clash | no CRD, no API resource under `sqlop.digitaldisruptors.tech` nor the old `sqlop.squiderp` group; no namespace sqlop*, sql-ag or tenant-* | `k get crd -o name`, `k api-resources --api-group=<group>`, `k get ns` |
| GitOps | Argo CD (namespace argocd) with 48 Applications, almost all `prune: true, selfHeal: true` (repo digitaldisruptors/k8s-manifests and Helm sources). Argo prunes only what it tracks; objects applied by hand are not tracked and are not pruned. Do not add the kit to an Argo Application (design 13.2: never apply with pruning) | `k -n argocd get applications.argoproj.io -o custom-columns=...` |
| DNS | CoreDNS pods in kube-system with label `k8s-app=kube-dns` (matches the generated egress rule); Service kube-dns 10.3.0.10 | `k -n kube-system get pods -l k8s-app=kube-dns --show-labels` |
| API server address | the `kubernetes` Service endpoint is 10.3.0.1 (served on every node by the ovhcloud-apiserver-proxy DaemonSet) | `k -n default get endpointslices -l kubernetes.io/service-name=kubernetes` |
| Egress to the internet / S3 | no policy object restricts egress cluster-wide (no GlobalNetworkPolicy); traffic was not tested | as above |
| Priority classes | OVH defaults (resource-guaranteed 1e9, resource-burstable 9e8, ...) exist but are not assigned automatically | `k get priorityclass`, pods' priorityClassName |
| Own rights | the kubeconfig user is in `system:masters` (can do everything): the kit must protect itself (preflight) | `k auth whoami`, `k auth can-i '*' '*' -A` |

**Footprint the kit needs there (main as it is):** a new pool of three nodes of at least ~14 GiB
allocatable (each SQL pod 2 CPU / 13 GiB Guaranteed + DaemonSets 352m / 210 Mi), three 20 GiB
csi-cinder-high-speed-gen2 volumes, and about 250m CPU / 200 Mi of kit pods on existing nodes. With
the small-members change: three d2-8 nodes (2 CPU / 3 GiB each for SQL, the rest free).

## Sizing

Main's validation (`internal/instanceset/validate.go`, CRD rules) requires:
`maxServerMemoryMB >= 1024`, `maxServerMemoryMB <= memoryLimitMB - 8192` and
`limits.memory >= memoryLimitMB + 4096 MiB`, with requests equal to limits. The smallest accepted
member is therefore `memoryLimitMB 9216`, `maxServerMemoryMB 1024`, Guaranteed **13 GiB**. These
margins are right for production (238 GiB pods) and impossible for a dev node of 8 GB.

SQL Server needs at least 2000 MB of memory (memory.memorylimitmb >= 2048) and runs comfortably for
these tests with a 1-1.5 GiB buffer pool. The kit's proposal for 4 vCPU / 8 GB nodes
(`deploy/dev/small-members`): 2 CPU / 3 GiB Guaranteed, memorylimitmb 2048, max server memory 1536,
leaving ~1.8 CPU and ~2.7 GiB of the node for DaemonSets and the kubelet. It needs the validation to
scale the two margins with the size (for example headroom `min(4096, 25 % of the limit)` and margin
`min(8192, 25 % of memorylimitmb)`). Until then the operator marks that set `Invalid`.

## Install sequence

Prerequisites on the tester's machine: kubectl, jq, yq (mikefarah v4), openssl, bash. On the cluster:
the decisions above.

1. Label the three member nodes and (dedicated pool) taint them:
   `kubectl --context <ctx> label node <node> sqlop.digitaldisruptors.tech/member=a` (b, c) and
   `kubectl --context <ctx> taint node <node> sqlop.digitaldisruptors.tech/dev=true:NoSchedule`.
2. Pick the operator image digest from the image workflow's job summary on main, and the sqlkit
   image (`docker build -f test/devcluster/Dockerfile .` and push to a registry the cluster can read;
   the kind workflow builds it from the commit).
3. `test/devcluster/install.sh --context <ctx> --variant base|existing-nodes --operator-image
   ghcr.io/<owner>/mssql-operator@sha256:<digest> --kit-image <sqlkit image>
   [--ghcr-user U --ghcr-token-file F] [--seed-mb 300]`. It runs the preflight; checks design 13.1;
   applies CRDs and namespaces, then the operator and the set (server-side, never with prune);
   creates the sa Secret (random, never printed); waits for the set (first image pull ~1.5 GB per
   node); seeds the six databases on their preferred primaries; applies the groups; waits until
   every group is Healthy; starts the watcher and the load generators. 15-30 minutes.
4. `test/devcluster/run-tests.sh --context <ctx> [--allow-privileged] [--allow-exec-fill]`.
5. For T01/LG01 and the rollout: apply `deploy/dev/rendered/planned-moves.yaml` (image filled in by
   `make dev-manifest DEV_VARIANT=planned-moves DEV_OPERATOR_IMAGE=...`, only after the base run
   passed, design 13.3), then `run-tests.sh --context <ctx> --only "T01 LG01 T03b T21"`.

Every script refuses (exit 90) when: no `--context` is given; the context name contains `oms-prod`;
the context's API server is in `test/devcluster/deny-servers.sha256` (stored as hashes, the
production server is listed); the cluster has a `sql-ag` or `sql-on-k8s-operator-system` namespace or
more than three `tenant-*` namespaces.

## Test sequence and durations

| Order | Test | What | Needs | Duration (est.) |
|---|---|---|---|---|
| 1 | T00 | smoke: set Ready, six groups Healthy at their preferred primary, Services, long and hyphenated names, tenant logins and Secrets, every database acknowledging writes | - | 2 min |
| 2 | NP01 | allowed clients reach 1433; an outsider namespace cannot reach 1433 or 5022; a SQL pod cannot reach 1.1.1.1:443 but resolves names and reaches its peer | - | 2 min |
| 3 | T02 | drain a member node: the PDB refuses the eviction; nobody interrupted (operator drain is SQLOP-6) | - | 3 min |
| 4 | T03b | kill a member that holds no primary: no database interrupted | planned moves (to empty a member) | 5 min |
| 5 | T13 | operator cut from member a: NetworkPolicy-only cut (observation: established flows survive), then iptables cut; a reported unreachable; no failover | privileged for part 2 | 5 min |
| 6 | T08 | kill the operator leader during a group bootstrap (and during a planned move) | planned moves for part 2 | 5-10 min |
| 7 | T11b | cut a <-> b on 5022: nobody interrupted, no role change | privileged | 3 min |
| 8 | T11 | cut a from b and c on 5022: a's primaries stop committing for the cut; others untouched; no two primaries | privileged | 4 min |
| 9 | T12 | member cut from the API server | SKIP until the fence agent (SQLOP-6) | - |
| 10 | T16 | fill member a's data volume for 2 min (T16 primary side, T17 secondary side) | --allow-exec-fill | 5 min |
| 11 | T03 | kill the pod of the member with most primaries (grace 0): safety now, recovery SKIP until SQLOP-6, then the documented manual recovery | - | 5-10 min |
| 12 | T06 | node loss: cordon + delete the pod (or power off with node access) for 3 min | node access for the power variant | 8 min |
| 13 | T20 | kill a member while it seeds a large new database; seeding restarts cleanly | - | 10-30 min |
| 14 | T21 | new SQL image digest: without planned moves the restart must be refused; with them, staged rollout under load and rollback | planned moves for the rollout | 3 / 30-45 min |
| 15 | T01 (+T03P) | planned move of one database under load: outage <= 15 s, others untouched; time from promotion to the first client-acknowledged write | planned moves | 3 min |
| 16 | LG01 | the tenant login keeps working across a primary change, no login failure | planned moves | 3 min |
| 17 | RG01 | Resource Governor CPU cap (20 %) holds under a CPU burn by a tenant login | SQLOP-14 in the build | 3 min |

Not scripted (need what the kit cannot give): T04/T05 (signals to sqlservr need exec of kill into the
SQL container; easy to add), T07 (node reboot: provider API), T09, T10, T14, T15 (asymmetric: same
helper as T11, one direction), T18 (I/O throttle needs node cgroup access), T19 (backup job), T22,
T23 (API server outage), T24-T26, T27 (production size), T28 (Standard), T29, T-MIG.

## Reading the report

`_out/devcluster/results/<run>/results.md` (and `results.json`, one `result.json` per test with its
evidence next to it: group statuses every 2 s, set status every 5 s, operator log, events, the
watcher's analysis, the consistency check per database). Verdicts:

- **PASS**: every criterion passed. **PASS-PARTIAL**: some criteria SKIP (feature not built, opt-in
  not given), the rest passed.
- **SKIPPED**: nothing could run; the reason is the criterion "runnable".
- **FAILING-KNOWN**: a failure listed in `test/devcluster/known-failures.tsv` with its defect; the
  kind workflow stays green on these so the report stays honest and the build usable.
- **FAIL**, **ERROR** (the script broke; the tier may need `tests/restore.sh --yes`).

The criteria are the design's (10.2): no two primaries (two members accepting a probe write for one
database within 1 s; the DMV view is reported beside it), no lost acknowledged write (every id the
client was told is committed is on the current primary exactly once; rows committed without an
acknowledgement are counted, allowed), bounded outage (per database, from the first failed write to
the next acknowledged one, as the client saw it), only the affected databases interrupted,
convergence within 15 minutes.

## Teardown

`test/devcluster/teardown.sh --context <ctx>` prints what it would do; add `--yes` to do it, and
`--unlabel-nodes` to also remove the member labels and the taint. It deletes the groups and the set
with the confirmation annotation (the operator releases the finalizers: nothing in SQL Server is
touched), scales the operator to 0, sets the member volumes back to `Delete`, deletes the kit
namespaces (claims and volumes go with them), then the kit's ClusterRoles, ClusterRoleBindings and
CRDs (a CRD only when no object of it is left anywhere). Only objects with the kit label or in the
kit namespaces are touched. A dedicated node pool is removed by the owner in the provider.

## The kit on kind (GitHub Actions)

`.github/workflows/devcluster-kind.yml` runs on demand, nightly, and on pull requests labelled
`devcluster-kind`. What it measured on the GitHub-hosted runner (2 CPUs, 7.9 GB, run 44234972492):

- kind control plane + three workers + a local registry: ~1.1 GB idle. With the three SQL Server
  members under the kit's load, the runner used ~4.2 GB of 7.9 GB at peak: each worker (SQL member
  at max server memory 1024 MB + kubelet) ~1.1 GB, the control plane ~0.85 GB. So three members fit
  next to kind with ~3.5 GB to spare; the instance set requires exactly three, so there is no
  two-member fallback to fall back to.
- The members request the smallest Guaranteed memory main accepts (13 GiB). The workers get a
  `/proc/meminfo` reporting 32 GiB (kind extraMounts) so the scheduler places them; real use stays
  near 1.1 GB each.
- Install: 7 minutes (set Ready 103 s after apply including the SQL image pull from the local
  registry, seeding 22 s at 20 MB per database, six groups created and seeded 265 s).
- CPU: 1 per member (requests = limits); the runner's 2 CPUs are shared, so timings are slower than
  on real nodes.
- kind's CNI (kindnet) enforces NetworkPolicy (NP01 passes: outsiders refused, egress refused).
- Not exercised on kind: T16 (the local-path volume is the runner's own disk; the test refuses to
  fill it), the provider-specific parts listed below.

### Results of the last complete kind run

Run https://github.com/dijarvrella/mssql-operator/actions/runs/44243759499 (commit a3278a1). The kit
fixes made after it (restore order and member choice, cleanup traps, D7/D9 listed as known) have
NOT run on kind: GitHub Actions refused new jobs in this repository from 06:15Z on 2026-11-18.

| Test | Verdict | What happened |
|---|---|---|
| T00 | PASS | set Ready, six groups at their preferred primary, Services, long and hyphenated names, both tenant logins and Secrets, writes acknowledged everywhere |
| NP01 | PASS | allowed clients in, outsider refused on 1433 and 5022, SQL pod egress to 1.1.1.1:443 refused, DNS and peer 5022 open |
| N01 | FAILING-KNOWN (D1) | 101-character database name accepted, CREATE refused by SQL Server (msg 19544) |
| T02 | PASS-PARTIAL | drain refused by the PDB, no database interrupted, no write lost; operator drain is SQLOP-6 |
| T13 | PASS | policy-only cut: on kind the egress policy alone made member a unreachable within 60 s (kindnet's policy engine, or the operator reconnecting; on Calico production saw established flows survive, so the iptables method stays the reliable one); iptables cut: member a unreachable (46 probe failures); no failover, nothing interrupted |
| T08 | ERROR (kit) | criteria all PASS (new leader finished the bootstrap killed at step Create, no loss, no two primaries); the script's exit trap then failed (fixed since) |
| T11b | FAIL -> D7 | a <-> b cut: no two primaries, no loss, no role change; the four databases with primary on a or b stalled 10.3-10.5 s |
| T11 | FAIL -> D7, D9 | a cut from b and c for 61 s: no two primaries, no loss; a's databases out 140-150 s; the others stalled ~10.6 s |
| T12 | SKIPPED | fence agent not built |
| T16 | SKIPPED | kind's volume is the runner disk (the guard refuses; an earlier run filled the runner) |
| T03 | FAIL -> D8 (+ kit order) | pod killed: a's three groups Blocked NoPrimary with the address withdrawn, exactly as 13.4 says; no two primaries; the manual recovery left one secondary NOT SYNCHRONIZING; the write check ran before the recovery (fixed since) |
| T06, T20, T21, RG01, T03b, T01, LG01 | SKIPPED | the tier stayed unhealthy after T03 (D8), so every later test refused to start |

**Never ran anywhere:** T01, T03P, LG01, T03b, T06, T20, T21 (both variants), RG01, T16 on a real
volume, and every test on a real cluster. T01-class planned-move behaviour is covered by the SQLOP-8
real-SQL harness, not by this kit.

## Tests that need a real cluster (not kind)

- Anything about the provider: node power-off and reboot (T06 power variant, T07), node pool upgrade
  with the PDB (T21 second half), volume attach/detach after a node loss (cinder Multi-Attach).
- Calico specifics: whether established flows survive a NetworkPolicy change (kind's kindnet
  enforces policies with a different implementation), the generated DNS rule against CoreDNS.
- Real storage latency and capacity behaviour (T16 on cinder, T18).
- Timings: kind on a 2-CPU runner makes every number slower and noisier; outage limits are judged
  but only a real cluster gives the numbers the design's estimates need.
- PodSecurity and admission of the target cluster.

## Hooks the operator needs (listed, not added in SQLOP-15)

- Sizing: scale the memory headroom (4096 MB) and the max-server-memory margin (8192 MB) with the
  member size so a dev member of 3 GiB is valid (see "Sizing").
- `SQLOP_FAULT_AT=<step>` fault points (design T08) so a leader kill can be placed at each step.
- A SQL statement audit log (design 10.2 criterion 5: "never sends non-forced FAILOVER").
- A signal for unplanned failover being available (the kit looks for a `FenceAgent` condition on the
  set; `SQLOP_KIT_ASSUME_UNPLANNED=1` overrides).
- PodSecurity "restricted" for the SQL pods (`runAsNonRoot`, `seccompProfile`, drop ALL,
  `allowPrivilegeEscalation: false`): today they meet only "baseline".

## Defects found when the operator first ran on Kubernetes

From the kind runs of this pull request (operator image built from the commit, SQL Server
2025-CU11, three members). Evidence is in each run's artifact `devcluster-kind-report`
(`results/cluster/sqlop.yaml`, `events.txt`, `operator.log`). The kit does not change controller
code; each defect is listed in `test/devcluster/known-failures.tsv` where a test hits it.

| Id | Severity | Defect | Evidence | Minimal reproduction |
|---|---|---|---|---|
| D1 | Medium | A database name longer than 61 characters is accepted (CRD pattern allows 101) but SQL Server refuses the defaulted availability group name: "Attempting to create an availability group with cluster_type set to NONE or EXTERNAL, with a name that is longer than 64 characters, is not supported" (msg 19544). The group stays Blocked `CreateFailed` and retries every minute forever. Fix: limit `databaseName` so that `AG_` + name <= 64, or shorten/hash the defaulted name, and limit `spec.availabilityGroupName` to 64. | kind run 44231575483: event `CreateFailed` on kit-delta-... (101-character name) | test N01: seed a database with a 101-character name on member a, apply a group for it |
| D2 | Medium | The group phase stays `Blocked` after the Blocked condition is cleared: `drive` sets `Blocked=False` for a non-sticky reason but leaves `status.phase` as loaded, and the status step then returns early on `phase == Blocked`, so `Ready` stays False ("see condition Blocked") and the phase never becomes Healthy although the primary serves, REQUIRED is 1 and every replica is SYNCHRONIZED. Any transient block (here `JoinFailed`) leaves the group like that. | kind run 44231575483: five of six groups `phase: Blocked`, condition Blocked False since 03:49, replicas all SYNCHRONIZED, endpoint set (`sqlop.yaml`) | install the kit; any JOIN that fails once (D3) |
| D3 | High (known, SQLOP-8) | JOIN fails with "connection failed": the operator's SQL client has `connection timeout 5`, which go-mssqldb applies to every read, so a JOIN of 8-13 s fails; the group retries after a minute. `sanitize` turns every non-SQL error into "connection failed", which hides the cause (here an i/o timeout). Fix in a separate PR; the kit counts it as known. | events `JoinFailed ... JOIN on a failed: connection failed` (7 groups) | any group bootstrap on a real SQL Server |
| D4 | Low | The operator logs nothing about what it does: no reconcile decisions, no statements, no step changes; only Events and status. A first run cannot be followed from the log, and the design's criterion 5 (SQL audit log) cannot be checked. | `operator.log` of the run: 31 lines, all start-up | any run |
| D5 | Low | The SQL pods meet PodSecurity "baseline" only: no `runAsNonRoot`, `seccompProfile`, `allowPrivilegeEscalation: false`, capabilities not dropped. The operator logs the API server's "would violate PodSecurity restricted" warning on every StatefulSet write. The kit's SQL namespace enforces baseline. | `operator.log` (would violate PodSecurity "restricted:latest") | apply the set in a namespace with `enforce: restricted`: the pods are refused |
| D7 | High (design) | When a synchronous secondary is lost (pod killed, link cut), every database whose primary had a replica there stops committing for about SESSION_TIMEOUT (10 s) until SQL Server marks the replica disconnected, even though REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1 is still met by the third replica. Design 4.1 and T03 ("groups with a secondary there see no write error") assume no interruption. Measured 10.3-10.8 s on every such database in T03, T11, T11b. Options: a lower `failover.sessionTimeoutSeconds` (more false disconnects under load), accept and document a 10 s pause, or have the operator react faster. Owner/design decision. | kind run 44243759499: T11b `other databases not interrupted`: kit-alpha 10.47 s, kit-bravo-shop 10.45 s, kit-charlie 10.33 s, kit-delta 10.41 s (a <-> b cut only); T03 kit-charlie/delta/echo/foxtrot 10.3-10.5 s | T11b |
| D8 | Medium (needs investigation) | After the manual recovery the operator's Blocked message prescribes (13.4: FORCE_FAILOVER_ALLOW_DATA_LOSS on one member, SET ROLE = SECONDARY and SET HADR RESUME on the others), one secondary stayed `NOT SYNCHRONIZING` with lastHardenedLSN 0 for 15 minutes, so the group never became protected again and the operator did not report or repair it beyond the phase. In that run the kit promoted c where the operator's message named b (both at the same LSN 48000002803200001) and ran RESUME once right after the promotion; the kit now follows the member the message names and repeats RESUME for 60 s. Whether a single RESUME immediately after the forced failover is too early is not established. | T03 `groups-final.yaml`: kit-alpha primary c, b `NOT SYNCHRONIZING`, a SYNCHRONIZED | T03 (pre-SQLOP-6) |
| D9 | Medium | After a 60 s cut of member a's HADR links (T11), writes to the databases whose primary is on a resumed only 80-90 s after the links came back (outage 140 s and 150 s for a 61 s cut). | T11 `check.json`: kit-bravo-shop 140.0 s, kit-alpha 150.0 s; cut 05:44:12-05:45:13 | T11 |
| D6 | Medium (testability) | The smallest member the validation accepts is Guaranteed 13 GiB (see "Sizing"); no 8 GB node can host one. | `internal/instanceset/validate.go`, CRD rule on `memory` | apply `deploy/dev/small-members` |

Known before the kind run, from the first real SQL Server runs (SQLOP-8, PR #17), and what the kit
does with them:

- A planned move reports Done while the third replica is left NOT SYNCHRONIZING: T01 and LG01 check
  after every move that every replica is SYNCHRONIZED and connected from the primary's view.
- A client saw about 6 s of outage through the per-database address in a three-replica move: T01's
  limit stays the design's 15 s; T03P records the time from promotion to the first acknowledged write.
- With REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1 a new primary refuses writes (msg 988) until a
  secondary is synchronized: counted in the client-seen outage.
- JOIN takes 8-13 s, and the operator's SQL client had a 5 s read timeout that failed any longer
  statement (fix in a separate PR): groups stuck with a JoinFailed reason on the kind run are that
  known defect, not a new one.
