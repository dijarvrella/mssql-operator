# Testing the operator on a dev cluster (SQLOP-15)

Status: kit ready; nothing installed on any real cluster. Date: 2026-11-18; oms-dev changes 2026-11-23 (SQLOP-18,
section "The kit on `oms-dev-us-east-va`").

## Safety rules (enforced by the scripts)

**Conditions before the kit runs on a dev cluster (reviewer, PR #24 round 2):**

- [ ] A kubeconfig file that holds ONLY the dev cluster (one cluster, one context), passed as
      `--kubeconfig`.
- [ ] The owner has created the marker ConfigMap `kube-public/sqlop-devkit-allowed` (`allowed=true`)
      once on that cluster.
- [ ] The first pass uses the `base` variant: all operator flags off (planned moves, automatic
      resync, automatic rejoin) and no `--allow-privileged`, `--allow-exec-fill` or `--node-access`.
- [ ] `teardown.sh` and `cleanup.sh` are run as dry runs first, and their output read.
- [ ] Drain and cordon tests (T02, T06) only on dedicated, labelled member nodes that carry no other
      workload.
- [ ] A SKIPPED, PASS-PARTIAL or FAILING-KNOWN result is not evidence that the behaviour works.

**First step, always: write a kubeconfig file that holds ONLY the dev cluster** (one cluster, one
context, nothing named like production), for example with
`kubectl config view --minify --flatten --context <dev ctx> > ~/.kube/sqlop-dev.kubeconfig` and
`chmod 600`. Every kit command takes it as `--kubeconfig <file>` together with `--context <name>`.

- Every script requires `--kubeconfig` and `--context` and refuses to start without them; nothing
  reads or changes the current context (`make dev-kit-lint` fails on any `use-context`,
  `current-context`, or `kubectl` call without `--context` in the scripts). The kubectl wrapper of the
  scripts also refuses unless the preflight passed in the same process for exactly that context, so
  a helper run from a hand-sourced library file cannot reach any cluster.
- Before anything else every script runs the preflight (`test/devcluster/lib/preflight.sh`), which
  refuses (exit 90):
  - a context whose name contains `oms-prod` or `prod-us-east`;
  - a kubeconfig file with more than one cluster, or any context or cluster named like production;
  - an API server address on `test/devcluster/deny-servers.sha256` (the production server is listed,
    as hashes of its URL and host), or a cluster whose kube-system namespace UID is listed there (the
    production cluster's is, read 2026-11-18); `make dev-kit-test` checks these refusals offline with
    a stubbed kubectl;
  - a cluster with the namespace `sql-ag` or `sql-on-k8s-operator-system`, more than three
    `tenant-*` namespaces, or any CRD of the production operator's API group
    (`sql.mssql.microsoft.com`) or of this operator's pre-rename group (the CRD alone is enough,
    with or without objects);
  - a cluster WITHOUT the marker ConfigMap `kube-public/sqlop-devkit-allowed` (`allowed=true`),
    which the owner creates once on a cluster the kit may use. Production never carries it.
- Safety settings are flags only; no environment variable switches them on or loosens the
  preflight. Fault injection is off by default, each kind with its own flag: `--allow-privileged`
  (short-lived privileged pods for network cuts), `--allow-exec-fill` (fill a SQL data volume),
  `--node-access kind` (stop kind node containers). Without them those tests are SKIPPED.
- `teardown.sh` is a dry run unless given `--yes-delete --confirm-context <the same context name>`;
  it checks that every kit namespace carries the kit label before it changes anything.
- `cleanup.sh` (dry run unless `--yes`) removes what a killed test left: privileged helper pods, a
  network cut (by restarting that SQL pod, which interrupts its primaries), a fill file, and cordons
  the kit itself made (recorded in ConfigMap `sqlop-dev/sqlop-devkit-state`; other cordons are left).

**What the kit can do on a shared cluster, plainly:**
- The dev operator's ClusterRole is cluster-wide: it may delete pods, read and create Secrets, patch
  PersistentVolumes, and write ConfigMaps, Services, StatefulSets, NetworkPolicies and EndpointSlices
  in ANY namespace. It acts only on its own custom resources, but a bug could reach outside the kit's
  namespaces. On a cluster shared with other workloads that is the risk being accepted.
- The kit itself sends `FORCE_FAILOVER_ALLOW_DATA_LOSS` (dev-only manual recovery, design 13.4) in
  T03, T06 and T20 through `restore_no_primary`, only to the kit's own groups that are Blocked
  `NoPrimary` with every member answering, on the member the operator's message names.
- Its cluster-scoped objects are named `sqlop-dev-*` (ClusterRoles, ClusterRoleBindings); the CRDs
  carry their fixed names and are shared with any other install of this operator on the cluster.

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
   - Before SQLOP-18 every SQL pod had to be Guaranteed 2 CPU / 13 GiB (see "Sizing"), which no
     existing node had free, so a dedicated pool was needed.
   - Decided 2026-11-23 (OQ-06/OQ-08, SQLOP-18, quoted under "Sizing"): no new nodes. The operator takes
     the size written in the spec as given (refusing only what SQL Server cannot start with or what
     cannot be scheduled) and each member can have its own size; the dev tier runs members of 6Gi
     memory (requests = limits), CPU request 400m / limit 1, on the three existing r3-16 dev nodes,
     pinned by `kubernetes.io/hostname`.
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

## The kit on `oms-dev-us-east-va` (SQLOP-18, 2026-11-23)

The SQLOP-18 rehearsal (issue #39, [design/17-dev-rehearsal.md](design/17-dev-rehearsal.md)) runs on the dev
cluster `oms-dev-us-east-va`, which also holds the old SQL tier (OMS_AG in `sql-ag`, the old operator in
`sql-on-k8s-operator-system`, the old operator's CRDs) and an install of this operator in `sqlop-system`. The kit
was changed so it can run there. Nothing below has run on the cluster yet; the dev writes are a later step.

**Preflight.** The old tier still refuses every cluster, except one listed in
`test/devcluster/dev-clusters.sha256` by the SHA-256 of its kube-system namespace UID together with the cluster
name in the dev-only kubeconfig. The file lists `oms-dev-us-east-va` only (UID read read-only on 2026-11-23). On a
listed cluster every other check still applies: the context and kubeconfig names, the deny list (the production
kube-system UID is refused before the dev list is read, and a dev list that repeats any denied UID refuses every
run), at most three `tenant-*` namespaces, no CRD of the pre-rename group, and the owner's marker ConfigMap
`kube-public/sqlop-devkit-allowed` with `allowed=true` (approved in OQ-07, created by the later write step, not by
the kit). `hack/test-preflight.sh` covers each of these.

**Install.** `install.sh` now
- applies only the CRDs that are missing (or are the kit's own); one of this operator's CRDs that exists without the
  kit label, as on oms-dev, is used as it is;
- installs no operator when one of this repository runs outside the kit (on oms-dev
  `sqlop-system/mssql-operator-controller-manager`): it records that operator's namespace and Deployment in the
  install record, points the kit's RoleBindings at its ServiceAccount, takes its image (`--operator-image` is
  optional; when given it must match), and never changes it. The operator's own flags decide; a variant that asks
  for other flags (planned moves) only prints a note. `teardown.sh` leaves that operator running and unchanged;
  T08 (which kills that operator's pods) and T13 (which puts a temporary NetworkPolicy into its namespace) are
  SKIPPED on such an install unless `--allow-shared-operator-faults` is given, because that operator also manages
  other tiers (on oms-dev the rehearsal's new tier in `sqlop`);
- checks each member's nodeSelector from the variant: exactly one node per member, three different nodes.

**Variant `oms-dev`** (`deploy/dev/oms-dev`): members a/b/c on `sql-ag-r3-16-node-87af57`, `-e835dd`, `-49e2e3`
by `kubernetes.io/hostname`, toleration `workload=sql-ag:NoSchedule`, the dev size (the old pair's defined spec:
memory requests = limits = 6Gi, memoryLimitMB 4608, maxServerMemoryMB 3584, CPU limit 1 with request 400m; see
"Sizing"), MAXDOP 1. The base variant has the same placement and size; `oms-dev` states them again so it stays pinned
to this cluster. An operator and CRDs from before the sizing change refuse that size. The kit's
tier and the rehearsal's new tier (namespace `sqlop`) need the same room on these three nodes: one at a time.

    test/devcluster/install.sh --kubeconfig ~/.kube/oms-dev-us-east-va.yaml \
      --context kubernetes-admin@oms-dev-us-east-va --variant oms-dev --kit-image <sqlkit>@sha256:<digest> \
      [--sql-image <FTS image>@sha256:<digest>] [--ghcr-user U --ghcr-token-file F]

**Network cuts** (`netcut-member.sh`, `netcut-node.sh`, `lib/netcut.sh`). Both refuse unless the preflight passes and
`--allow-privileged` is given, and print the plan and change nothing without `--yes`. The cut lasts 1-600 s.
- `netcut-member.sh --target <ns>/<pod> [--ports 5022|all] [--seconds N]`: one SQL pod (namespace `sqlop-dev`,
  `sqlop`, or `sql-ag` on a listed dev cluster), rules inside that pod's network namespace through a privileged
  hostPID helper pod on its node. `5022` drops the HADR endpoint in both directions; `all` drops everything but
  loopback (probes included).
- `netcut-node.sh --node <node> [--peers a,b] [--scope sql-peers|all] [--seconds N]`: a privileged hostNetwork
  helper pod on a SQL node drops the node's traffic to and from the other SQL nodes (their node addresses and pod
  CIDRs). `--scope all` drops everything but loopback (capped at 120 s). On oms-dev the three SQL nodes carry both
  tiers: a node cut hits the old pair and the new tier at once.
- How a cut always ends: every rule carries the kernel time match `-m time --datestop <end>`, so it stops matching at
  the end time even if the helper, its node agent or the script is killed; a kernel without the time match gets no
  cut. The helper also removes its chains after the cut and on TERM/INT/HUP; the script deletes the helper when it
  exits; `activeDeadlineSeconds` ends the helper; `cleanup.sh` deletes any helper left over. `hack/test-netcut.sh`
  tests the helper program with a stubbed iptables and both scripts with a stubbed kubectl.
- Whether a cut stays effective is measured. The CNI agent on the node (Calico Felix in Canal on oms-dev, iptables
  refresh every 60 s) puts its own jumps back at the top of INPUT/OUTPUT/FORWARD when they are displaced, and its
  chains ACCEPT allowed traffic. The helper therefore checks every 5 s that each of its jumps is still rule 1 and
  puts it back when it is not (`REPINNED` in its log; traffic may pass for up to about 5 s in between), prints the
  hooks and its chains' packet counters at the start, middle and end, and, for a node cut, probes each peer node's
  kubelet port (10250) before the cut (baseline) and every 5 s during it. A probe that connects during the cut
  makes the helper report `CUT NOT EFFECTIVE` and the script exit 5. Member cuts are not probed (no CNI agent
  touches a pod's own network namespace). Not yet seen on oms-dev: the first run there is a later step.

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

**Footprint the kit needs there:** each SQL pod requests 400m / 6Gi (deploy/dev/tier, limits 1 CPU /
6Gi), three 20 GiB csi-cinder-high-speed-gen2 volumes, and about 250m CPU / 200 Mi of kit pods. Before
SQLOP-18 it was a new pool of three nodes of at least ~14 GiB allocatable (2 CPU / 13 GiB Guaranteed
per SQL pod). `deploy/dev/small-members` (2 CPU / 3 GiB Guaranteed) fits a d2-8 node.

## Sizing

**Owner decision, 2026-11-23 (SQLOP-18), verbatim.** OQ-06 asked whether to add three dev nodes because
the operator refused a SQL copy under 13 GiB. Answer (20:05Z): "sounds stupid that operator doesn’t allow
you to set your own spec of memory per node etc." OQ-08 then asked the owner to confirm a reading of that
answer ("Yes, that is what I meant" / "Only lower the minimum, keep the other rules" / "Something else").
Answer (21:14Z): "no but if I define a cluster just because operator manages it shouldn’t try to overwrite
those values and bring new nodes etc. to make it match. it should honor the predefined cpu/memory specs".
OQ-08 did not confirm the reading as it was written; its answer is the rule:

- the CPU and memory the user defines (`spec.resources`, `spec.memory`, `spec.members[].resources`,
  `spec.members[].memory`) are taken as given: the operator never rewrites them, never refuses them with
  its own sizing rules, and never asks for new or bigger nodes;
- it refuses only a value SQL Server itself cannot start with, or a spec that cannot be scheduled (a
  request above its limit);
- the old fixed rules (13 GiB minimum, 8 GiB gap, CPU requests = limits) are no longer rules; they are
  at most an informational status line (condition `SizingBelowRecommended`), never an action;
- no new dev nodes.

What the operator does (phase `Invalid`, nothing created or changed, only for these):

- `memoryLimitMB < 2048` (SQL Server does not start below 2000 MB) and `maxServerMemoryMB < 1024`
  (sp_configure rejects it) (CRD and controller);
- a request above its limit (the pod cannot be created) (controller).

Nothing else about the size is refused: a missing container memory limit, a container limit close to
or below `memoryLimitMB`, and `maxServerMemoryMB > memoryLimitMB` (SQL Server caps it) are accepted
and only reported.

These are checked on the set-wide default (`spec.resources` with `spec.memory`) even when every member
overrides it, and on every member's effective size. The former rules are reported, not enforced:
cpu and memory limits set, requests = limits (Guaranteed QoS), `limits.memory >= memoryLimitMB + 4096 MiB` and
`maxServerMemoryMB <= memoryLimitMB - 8192`. A member below one of them is accepted and reported with
condition `SizingBelowRecommended=True` (reason `member:Rule,...`, for example
`a:GuaranteedQoS,a:ContainerHeadroom,a:MaxServerMemoryGap`) and a Warning event; nothing else follows
from it. Limits without requests count as Guaranteed (the API server sets a container's missing
requests to its limits). These margins are still right for production (238 GiB pods).

The operator never writes the size fields: there is no mutating webhook for SQLInstanceSet (the only
webhooks are the validating ones of the legacy kinds in `config/legacy`, off by default), no defaulting
code, and no CRD default on `resources`, `memory` or `members[]`; the controller writes the set only to
add or remove its finalizer (`internal/instanceset/controller.go`, the object as read) and otherwise
patches `status`. It has no RBAC on Node objects and never asks for nodes.

Each member can have its own size: `spec.members[].resources` and `spec.members[].memory` replace
`spec.resources` / `spec.memory` for that member (each as a whole block). Changing one member's size
restarts only that member, through the staged rollout.

The dev tier (`deploy/dev/tier/instanceset.yaml`) uses the old pair's defined spec: memory requests =
limits = 6Gi, `memoryLimitMB 4608`, `maxServerMemoryMB 3584`, CPU limit 1 with CPU request 400m so it
schedules beside the old pods (`SizingBelowRecommended=True` on all three members, informational). Its
members are pinned by `kubernetes.io/hostname` to the three existing dev SQL nodes
(`sql-ag-r3-16-node-87af57` a, `-e835dd` b, `-49e2e3` c) with the toleration `workload=sql-ag:NoSchedule`. `deploy/dev/small-members` is 2 CPU / 3 GiB
Guaranteed, memorylimitmb 2048, max server memory 1536, for 4 vCPU / 8 GB nodes. The kind variants
keep 13 GiB with max server memory 1024 MB (the runner has ~7.6 GB).

## Install sequence

Prerequisites on the tester's machine: kubectl, jq, yq (mikefarah v4), openssl, bash. On the cluster:
the decisions above.

1. Write the dev-only kubeconfig (see "Safety rules") and create the marker once:
   `kubectl --kubeconfig <file> --context <ctx> -n kube-public create configmap sqlop-devkit-allowed --from-literal=allowed=true`.
   The base variant pins the members to the three oms-dev SQL nodes by `kubernetes.io/hostname` and
   tolerates their taint `workload=sql-ag:NoSchedule`: no node is labelled or tainted (install.sh checks
   that each member's nodeSelector selects exactly one node).
   On another cluster (existing-nodes, small-members), label one node per member:
   `kubectl --kubeconfig <file> --context <ctx> label node <node> sqlop.digitaldisruptors.tech/member=a` (b, c).
2. Pick the operator image digest from the image workflow's job summary on main, and the sqlkit
   image (`docker build -f test/devcluster/Dockerfile .` and push to a registry the cluster can read;
   the kind workflow builds it from the commit).
3. `test/devcluster/install.sh --kubeconfig <file> --context <ctx> --variant base|existing-nodes --operator-image
   ghcr.io/<owner>/mssql-operator@sha256:<digest> --kit-image <sqlkit image>@sha256:<digest>
   [--ghcr-user U --ghcr-token-file F] [--seed-mb 300]`. It runs the preflight; checks design 13.1;
   applies CRDs and namespaces, then the operator and the set (server-side, never with prune);
   creates the sa Secret (random, never printed); waits for the set (first image pull ~1.5 GB per
   node); seeds the six databases on their preferred primaries; applies the groups; waits until
   every group is Healthy; starts the watcher and the load generators. 15-30 minutes.
4. `test/devcluster/run-tests.sh --kubeconfig <file> --context <ctx> [--allow-privileged] [--allow-exec-fill]`.
5. For T01/LG01 and the rollout: apply `deploy/dev/rendered/planned-moves.yaml` (or
   `planned-moves-resync.yaml` for the repair checks; image filled in by
   `make dev-manifest DEV_VARIANT=<variant> DEV_OPERATOR_IMAGE=...`, only after the base run
   passed, design 13.3), then `run-tests.sh --kubeconfig <file> --context <ctx> --only "T01 LG01 T03b T21"`.

Every script refuses as described in "Safety rules" at the top.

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

**Operator flags per test (main bf0f346: `--allow-planned-moves`, `--allow-automatic-resync`,
`--allow-automatic-rejoin`, all off in `base`).** With a flag off the operator reports what it would
do (conditions `AutomaticRemedyOff`, `ReplicaSuspendedNotResumed`, `TwoPrimaries`) instead of
repairing. The convergence criterion then asserts that report ("remedy reported while automatic
resync is off") and marks the repair SKIP; with `--allow-automatic-resync` on it requires the repair.

| Test | Variant | With the flag off |
|---|---|---|
| T00, NP01, N01, T02, T12, RG01 | base | nothing to repair |
| T13, T11b, T11, T16, T08 (bootstrap part) | base, and again in planned-moves-resync | asserts the report for any replica left suspended or disconnected |
| T03, T06, T20 | base | no automatic promotion (SQLOP-6 unplanned failover is a separate design step); the kit's own manual recovery (`restore_no_primary`, FORCE_FAILOVER on the member the operator's message names) brings the tier back; afterwards the report is asserted for replicas the operator would resume |
| T03b, T21, T01, T03P, LG01, T08 (move part) | planned-moves (T01, LG01, T03P), planned-moves-resync (T03b, T21) | SKIP without planned moves |
| none | (no variant enables automatic rejoin) | every group sets `spec.resync.automaticRejoin: false`; install refuses a manifest that switches it on |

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

`test/devcluster/teardown.sh --kubeconfig <file> --context <ctx>` prints what it would do; add `--yes-delete
--confirm-context <ctx>` (the same name typed again) to do it, and `--unlabel-nodes` to also remove
the member labels and the taint. It deletes the groups and the set
with the confirmation annotation (the operator releases the finalizers: nothing in SQL Server is
touched), scales the operator to 0, sets the member volumes back to `Delete`, deletes the kit
namespaces (claims and volumes go with them), then the kit's ClusterRoles, ClusterRoleBindings and
CRDs (a CRD only when no object of it is left anywhere). Only objects with the kit label or in the
kit namespaces are touched. A dedicated node pool is removed by the owner in the provider.

## The kit on kind (GitHub Actions)

`.github/workflows/devcluster-kind.yml` runs on demand (workflow_dispatch, input `only`) and when the
label `devcluster-kind` is added to a pull request (only that event: remove and re-add the label to run
again; no nightly run until the owner sets an Actions budget). Billed minutes are in the workflow
header (full run 90 min measured, 120-150 min with every test; one test about 20-25 min). What it measured on the GitHub-hosted runner (2 CPUs, 7.9 GB, run 44234972492):

- kind control plane + three workers + a local registry: ~1.1 GB idle. With the three SQL Server
  members under the kit's load, the runner used ~4.2 GB of 7.9 GB at peak: each worker (SQL member
  at max server memory 1024 MB + kubelet) ~1.1 GB, the control plane ~0.85 GB. So three members fit
  next to kind with ~3.5 GB to spare; the instance set requires exactly three, so there is no
  two-member fallback to fall back to.
- The members request 13 GiB Guaranteed (the smallest main accepted before SQLOP-18). The workers get a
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

**All kind results below predate the read-timeout fix on main eb3f8eb (D3):** the operator image was
built from main before it. Must be re-run with eb3f8eb or later: T03 and everything that was skipped
after it (T06, T20, T21, RG01, T03b, T01, LG01). The passing tests (T00, NP01, T02, T08, T13) should be
re-run with it as well, since JOIN and seeding timings change.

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

- Sizing: done differently in SQLOP-18 (owner decision 2026-11-23): no flag; the operator honours
  the written size, refuses only what SQL Server cannot start with (or a request above its limit)
  and reports the rest with
  `SizingBelowRecommended` (see "Sizing" and design/16-dev-cluster-findings.md, D6).
- `SQLOP_FAULT_AT=<step>` fault points (design T08) so a leader kill can be placed at each step.
- A SQL statement audit log (design 10.2 criterion 5: "never sends non-forced FAILOVER").
- A signal for unplanned failover being available (the kit looks for a `FenceAgent` condition on the
  set; `--assume-unplanned` overrides).
- PodSecurity "restricted" for the SQL pods (`runAsNonRoot`, `seccompProfile`, drop ALL,
  `allowPrivilegeEscalation: false`): today they meet only "baseline".

## Defects found when the operator first ran on Kubernetes

Written up with measurements, sample sizes, what was not determined and proposed fixes in
[design/16-dev-cluster-findings.md](design/16-dev-cluster-findings.md):

| Id | Severity | In one line |
|---|---|---|
| D1 | Medium | database names over 61 characters are accepted but SQL Server refuses the availability group name (msg 19544) |
| D2 | Medium (fixed: SQLOP-5 join follow-up) | the group phase stayed Blocked after the Blocked condition cleared |
| D3 | fixed on main eb3f8eb | JOIN failed after 5 s (per-read timeout in the operator's SQL client) |
| D4 | Low | the operator logs none of its decisions or statements |
| D5 | Low | SQL pods meet PodSecurity baseline, not restricted |
| D6 | Medium (testability; fixed: SQLOP-18) | the smallest accepted member was 2 CPU / 13 GiB; now only what SQL Server cannot start with (or a request above its limit) is refused, the rest is `SizingBelowRecommended` |
| D7 | design claim contradicted (n = 20, kind only) | commits stall ~10 s (session timeout) when a synchronous secondary disappears |
| D8 | Medium | after the documented manual recovery a secondary stayed NOT SYNCHRONIZING |
| D9 | Medium (n = 4, kind only) | writes resumed 50-90 s after a cut HADR link came back |

Known before the kind runs, from the first real SQL Server runs (SQLOP-8), and what the kit does
with them: a planned move reported Done while the third replica was NOT SYNCHRONIZING (T01 and LG01
check every replica after each move); ~6 s client outage in a three-replica move (T01 keeps the
design's 15 s limit; T03P records promotion-to-first-write); msg 988 until a secondary is
synchronized (counted in the client-seen outage).

