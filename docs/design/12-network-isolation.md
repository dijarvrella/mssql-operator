# 12. Network isolation (built into the instance set)

Owner requirement (2026-11-17): SQL pods answer only to their clients inside the cluster and open no
outbound connections except what SQL needs. Today `sql-ag` has no NetworkPolicy. The CNI is canal
(Calico policy), which enforces standard `networking.k8s.io/v1` NetworkPolicy.

## 12.1 Objects the instance set owns

> **As implemented in SQLOP-4 (refined by GOV-129, applied to the old tier on 2026-11-17).** The rules
> below are generated as exactly **two** objects, `sqlop-<set>-ingress` and `sqlop-<set>-egress`. Each one
> is the default deny for its direction *and* all of that direction's allows, because a policy that selects
> the pods isolates them the moment it exists; one object per direction makes every change atomic and
> removes the apply-order problem. Further facts from GOV-129 used here: Calico lets established flows
> continue, so a wrong rule shows only on new connections; BACKUP/RESTORE TO URL is done by `sqlservr`
> itself, so the SQL pods need the S3 egress; the S3 host resolved to one stable address inside
> 51.81.0.0/16 (both the CIDR and the resolved /32 are allowed); exec probes need no rule. The fence-agent
> port (8090) and API-server egress arrive with the fence agent (SQLOP-6); the change guard of 12.5 needs
> availability-group link state and arrives with SQLOP-5/6.
> Validation refuses empty selectors (`{}`), backup CIDRs wider than /16 (the live rule is the provider's
> 51.81.0.0/16), IPv6 CIDRs and any CIDR that overlaps private, cluster or reserved space; resolved backup
> addresses in those ranges are ignored. `network.disabled: true` removes the operator's two policies (only
> objects carrying the set's label) and reports `NetworkPolicyApplied=False/Disabled` plus a Warning event.
> The endpoint certificates the policies protect are created inside SQL Server; their rotation is SQLOP-6
> (see 09-code-plan.md, SQLOP-4 step 5).

All in namespace `sqlop`, selecting the set's SQL pods (`sqlop.digitaldisruptors.tech/instance-set: tier1`),
labelled `sqlop.digitaldisruptors.tech/instance-set: tier1`, no owner reference (section 1.1):

| NetworkPolicy | Content |
|---|---|
| `sqlop-tier1-default-deny` | `podSelector` = set pods, `policyTypes: [Ingress, Egress]`, no rules |
| `sqlop-tier1-peers` | ingress and egress on TCP 5022 (HADR endpoint) and TCP 8090 (fence agent) from/to the set's own pods only |
| `sqlop-tier1-operator` | ingress TCP 1433 and 8090 from pods `app.kubernetes.io/name: mssql-operator` in namespace `sqlop-system` |
| `sqlop-tier1-clients` | ingress TCP 1433 from the union of `SQLInstanceSet.spec.network.clients[]` and every group's `spec.clients[]` (namespaceSelector and/or podSelector entries) |
| `sqlop-tier1-dns` | egress UDP and TCP 53 to `kube-system` pods `k8s-app: kube-dns` |
| `sqlop-tier1-backup` | egress TCP 443 to the backup endpoint (`ipBlock` entries, 12.3) |
| `sqlop-tier1-apiserver` | egress TCP to the API server endpoints for the fence agent (`ipBlock` from the `kubernetes` EndpointSlice in `default`, refreshed by the operator) |

Ingress from the backup and maintenance jobs in `sqlop` is a fixed client entry
(`podSelector: {sqlop.digitaldisruptors.tech/role: sql-job}`).

Apply order on first creation: all allow policies first, then `default-deny`, so there is never a moment where
only the deny exists.

Generated example (clients part):

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: sqlop-tier1-clients
  namespace: sqlop
  labels: {sqlop.digitaldisruptors.tech/instance-set: tier1}
  annotations: {sqlop.digitaldisruptors.tech/sources: "instance-set:monitoring,group:oms-skoolkraft,group:oms-crusters,..."}
spec:
  podSelector: {matchLabels: {sqlop.digitaldisruptors.tech/instance-set: tier1}}
  policyTypes: [Ingress]
  ingress:
  - from:
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: skoolkraft}}
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: crusters}}
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
      podSelector: {matchLabels: {app.kubernetes.io/name: mssql-exporter}}
    - podSelector: {matchLabels: {sqlop.digitaldisruptors.tech/role: sql-job}}
    ports:
    - {protocol: TCP, port: 1433}
```

Tenant namespaces also need egress to `sqlop` pods on 1433 in their own policies (tenant chart
`networkpolicy.yaml`, section 8.8). A selector-less Service is translated by kube-proxy to the pod IP before
policy evaluation, so policies are written against the SQL pods, not the Service.

## 12.2 Granularity: what NetworkPolicy can and cannot do here

NetworkPolicy matches pods and ports. Every database on a member is served by the same pod on the same port
(1433; SQL Server listens on one TCP port per instance). So:
- Achievable: "only these namespaces/pods may open a TCP connection to the SQL tier at all", and "only SQL
  pods may talk to each other on 5022".
- Not achievable: "namespace skoolkraft may reach only OMS_SkoolKraft". Allowing a tenant namespace lets it
  connect to any member on 1433.
- What the per-tenant login adds: authorization per database. The tenant login exists on all members (so
  failover works) but has a user only in its own database and no server rights (section 6). Connecting to
  another tenant's database fails with a login/permission error. `DENY VIEW ANY DATABASE` hides the names.
  `sa` is no longer known to tenant workloads.
- Together: network policy limits who can knock, logins limit which door opens.

## 12.3 The backup endpoint and changing S3 addresses

`BACKUP/RESTORE ... TO URL` connects from `sqlservr` to the S3 host over HTTPS (443). NetworkPolicy has no
host names, only `ipBlock` CIDRs, and the S3 host name can resolve to different addresses over time.

| Option | How | Verdict |
|---|---|---|
| a. Static CIDRs | Declare the object storage provider's address ranges in `spec.network.backupEgress.cidrs` | Simple; breaks silently if the provider adds ranges; ranges must be confirmed with the provider [unverified] |
| b. Operator-resolved ipBlocks (recommended) | Operator resolves `backupEgress.hostnames` every 60 s from inside the `sqlop` namespace's DNS view, keeps the union of every address seen in the last 24 h plus `cidrs`, writes them as `/32` ipBlocks | Follows changes within a minute; a brand-new address can fail a backup that starts in that minute, and the job retries; the backup check (12.4) alerts if it persists |
| c. Forward proxy with a host allowlist | SQL Server would have to use an HTTP proxy for BACKUP TO URL | Proxy support for S3 URLs in SQL Server is [unverified] and not documented to our knowledge; rejected |
| d. FQDN policies in the CNI | Calico Enterprise or Cilium | Not available on canal open source; rejected |
| e. In-cluster S3 gateway | A reverse proxy with an internal name and a certificate the SQL image trusts | Works in principle; adds a component on the backup path; keep as fallback if b proves flaky |

## 12.4 What breaks if a rule is missing, and how it shows

| Missing rule | Effect | Detected by | Surfaced as |
|---|---|---|---|
| Peers 5022 | Replication links drop; with REQUIRED 1 **writes fail on every primary** after 10 s | operator poller: `connected_state_desc = DISCONNECTED` on links between members that the operator itself reaches fine | `PeerLinks=False` on the set, `Protected=False` on groups; automatic rollback of the policy change (12.5) |
| Operator -> 1433 | Operator cannot probe or act; with the peer cross-check (section 3.6) it does **not** fail over | probe failures on all members while peers see each other CONNECTED | `OperatorReachability=False`; alert |
| Operator / peers -> 8090 | Fence agents cannot ask peers; an agent that also loses the API would self-fence when it should have waited | agent reports `peerCheck: failing` in its Lease annotations | `FenceAgent=Degraded` |
| DNS | Endpoint URLs (DNS names) do not resolve after restarts; BACKUP TO URL cannot resolve S3 | reconnect failures after a pod restart; backup errors | `PeerLinks=False`, `BackupEndpoint=False` |
| Backup egress | Backups fail; the log cannot truncate and grows until the disk fills | hourly `RESTORE HEADERONLY FROM URL` of the newest backup run by the operator on each member; backup job errors; `lastLogBackup` age | `BackupEndpoint=False`, alert at 30 min of no log backup |
| API server egress (fence agent) | Agent cannot renew; peers can, so the agent would self-fence | agent arms only after its first successful renewal after start; operator checks Leases renew before arming | `FenceAgent=NotArmed`; no kill |
| Client namespace | That tenant cannot connect (timeouts, Calico drops silently) | tenant errors; operator logs nothing (it cannot see client attempts) | the move verification (8.5) and tenant health checks; the generated policy lists each group's clients in an annotation for review |

Calico drops are silent to both ends (connection timeout, no RST). The operator cannot see a blocked client;
it can see every flow it depends on itself (peers, its own probes, DNS, S3) and reports those as conditions.

## 12.5 Change safety

- Peer, operator, DNS and fence rules are generated and cannot be removed through the spec.
- Every policy update is applied as: write new objects, then within 30 s check `PeerLinks`,
  `OperatorReachability`, `BackupEndpoint`. If any turned False because of the change, restore the previous
  content (kept in annotation `sqlop.digitaldisruptors.tech/previous-spec`) and set `NetworkPolicyApplied=False`
  with the reason.
- The SQL pods' kubelet exec probes (readiness/liveness) are local to the node and not affected by
  NetworkPolicy.
- SQL Server's own outbound telemetry (CEIP, seen as `SQLServerCEIP` sessions in `sec-sessions.txt`) is denied
  by default-deny; `telemetry.customerfeedback = false` in mssql.conf stops the attempts where the edition
  allows it. Azure Arc PAYG billing, if chosen (pricing doc section 5.4), runs in an agent outside the SQL pod and
  is not covered here.
