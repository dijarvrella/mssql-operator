# 2. Client addressing

## 2.1 The problem

With one group per database, member b can be primary for OMS_SkoolKraft and standby for OMS_Crusters at
the same time. v0.46 routes clients with one Service whose selector is the pod label
`ag-role=primary` (`internal/controller/sqlserveravailabilitygroup_controller.go:403-430`). A pod carries one
value per label, so it cannot say "primary for these 28 databases, secondary for those 29". Each tenant
needs an address that follows the primary of its own database.

## 2.2 Options compared

| Option | How | For | Against |
|---|---|---|---|
| **A. One selector-less Service per database + operator-managed EndpointSlice** (chosen) | `Service sql-oms-skoolkraft` with no selector; the operator writes one EndpointSlice with the primary pod's IP:1433 | Stable ClusterIP and DNS name per tenant; no extra network hop; no app change beyond the host name; moves in one API write; per-database granularity; works the same on both editions | ~85 Services and EndpointSlices (trivial for the API server); routing depends on the operator for moves (but not for steady-state traffic, which is kube-proxy) |
| B. Per-instance Services + lookup | `sqlop-a`, `sqlop-b`, `sqlop-c`; the app asks "where is my primary" (a table, DNS TXT, or a ConfigMap) | Three Services only | OMS builds its connection string from `MSSQL_HOST` in the tenant secret (`tenant-mssql-hosts.txt`); a lookup means application code changes in OMS, Android API, QB, ECP and every script; a stale lookup sends writes to a standby |
| C. Proxy (HAProxy/Envoy TCP per database, or a TDS-aware router) | Clients connect to the proxy; the proxy forwards to the primary | Could hide failover longer (hold new connections) | Extra hop on every query for ~1,350 connections; a new component that must itself be highly available; no mature open-source TDS router [unverified]; a plain TCP proxy needs per-database ports or SNI, which TDS pre-login does not give us; ends up equal to option A plus a hop |
| D. Labels per database on pods (`sqlop.digitaldisruptors.tech/primary-<db>=true`) with per-database selector Services | Operator patches ~85 labels on pods | Uses ordinary selectors | Pod label churn; a label patch and a Service selector change are two separate eventually consistent steps; same operator dependency as A with more moving parts |

**Decision: A.** It changes nothing for the application except the host name, keeps the data path
identical to today (ClusterIP -> kube-proxy -> pod), and gives the operator one atomic switch per
database.

## 2.3 Objects

```yaml
apiVersion: v1
kind: Service
metadata:
  name: sql-oms-skoolkraft
  namespace: sqlop
  labels: {sqlop.digitaldisruptors.tech/group: oms-skoolkraft}
spec:
  type: ClusterIP
  ports:
  - {name: mssql, port: 1433, targetPort: 1433, protocol: TCP}
  # no selector: the endpoints controller ignores this Service
---
apiVersion: discovery.k8s.io/v1
kind: EndpointSlice
metadata:
  name: sql-oms-skoolkraft-primary
  namespace: sqlop
  labels:
    kubernetes.io/service-name: sql-oms-skoolkraft
    endpointslice.kubernetes.io/managed-by: sqlop.digitaldisruptors.tech   # not endpointslice-controller.k8s.io
    sqlop.digitaldisruptors.tech/group: oms-skoolkraft
  annotations:
    sqlop.digitaldisruptors.tech/generation: "12"
addressType: IPv4
ports:
- {name: mssql, port: 1433, protocol: TCP}
endpoints:
- addresses: ["10.2.212.4"]
  conditions: {ready: true, serving: true, terminating: false}
  targetRef: {kind: Pod, namespace: sqlop, name: sqlop-tier1-b-0}
```

Rules:
- The slice holds at most one address. It holds an address only when, on that member, the group role is
  PRIMARY, the database is ONLINE and `DATABASEPROPERTYEX(db,'Updateability') = 'READ_WRITE'`, and the
  member is the generation holder in `status.primary`.
- During a role change the slice is emptied first (`endpoints: []`), then filled with the new primary.
  It is never briefly filled with two addresses. (v0.46 labels the new primary before un-labelling the old,
  `sqlserveravailabilitygroup_controller.go:563-575`, which can put two pods behind the listener.)
- **As built (SQLOP-5, after review):** the address is withdrawn only on positive evidence: this
  group's planned move is in progress, two members report PRIMARY, a member other than the recorded
  primary reports PRIMARY, or the recorded primary itself answers and is not PRIMARY or its database is
  not ONLINE / READ_WRITE, or the recorded primary's member no longer has the published IP (pod
  rescheduled to a new IP, no pod, no IP: `PrimaryUnobserved` reason `PodIPChanged` / `NoPodIP`; the new
  IP is published only once that member answers as PRIMARY). Failing to read the recorded primary (a
  failed probe, a peer-certificate reconfigure, endpoint drift, a hung instance) while its pod still has
  the published IP is not evidence: the address is kept and the group shows `PrimaryUnobserved`
  (reason `NotObserved`) with the time since when. **Consequence until SQLOP-6:** a primary that is
  really dead keeps its address published; clients fail fast against it (connection refused or
  timeout) and a person acts. The operator never moves clients on its own outside a planned move.
- Only a Service carrying the group's label and the UID recorded at creation receives an
  EndpointSlice; a same-named foreign Service gets nothing (`AdoptionRequired`).
- The client address is `sql-<group>.sqlop.svc.cluster.local,1433`. It never changes after creation.
- A Service of type ExternalName in the tenant namespace is not used: SQL clients would still resolve to
  the sqlop Service and nothing is gained.

## 2.4 What clients see during a failover

Sequence for one database (planned or unplanned), with expected timings [estimate, measured in T01/T03/T06]:

| Step | Client effect |
|---|---|
| EndpointSlice emptied | New connections to the ClusterIP get rejected immediately by kube-proxy (iptables REJECT for a Service with no endpoints) [unverified on our kube-proxy mode; T01 records it]. Established TCP connections are not cut by kube-proxy; they keep reaching the old primary. |
| Old primary group taken OFFLINE (planned) or instance dead (unplanned) | SQL Server ends user sessions in that database; in-flight statements fail (errors 976/983/connection reset). Uncommitted transactions roll back. Committed ones are on the new primary (section 3). |
| Target promoted, database recovered | Not visible to clients (no endpoint yet). |
| EndpointSlice set to the new primary | New connections succeed after kube-proxy on the client's node syncs, about 1 s [estimate]. |

Expected write outage per affected database: planned 5-15 s; unplanned 40-75 s in the default Enterprise
three-replica mode (includes the fence wait), 25-60 s in Standard mode [estimate; section 5.5]. Databases whose
primary was not on the affected member see nothing in the default mode; in Standard mode those whose standby
was there pause writes about 15-30 s (section 4.1).

DNS: the Service name and ClusterIP never change, so no DNS TTL is involved.

## 2.5 Connection-string implications for OMS pods

- `MSSQL_HOST` changes from `oms-ag-listener.sql-ag.svc.cluster.local` to
  `sql-<group>.sqlop.svc.cluster.local`, and the user from `sa` to the tenant login, in a new Secret the
  operator writes (section 6). The chart switches secret name per tenant during the move (section 8).
- Pooled connections: after a failover every pooled connection of that tenant points at the old primary
  and fails on first use. Microsoft.Data.SqlClient clears a pool after a fatal connection error
  [unverified for the OMS client version; T03 measures the error tail]. Today a whole-group failover
  produced 10-30 minutes of scattered single errors while ~900 pooled connections reconnected
  (`project_oms_ag_fts_and_failover_lessons_oct2026.md`). With per-database groups only the affected
  tenants' pools are hit.
- Recommended connection-string settings (owner/app team to confirm what OMS sets today; not verified
  here): `Connect Timeout=15`, `ConnectRetryCount=3`, `ConnectRetryInterval=5` (idle connection
  resiliency), `Pooling=true`, no `MultiSubnetFailover` (single IP), `ApplicationIntent=ReadWrite`.
  Application-level retry on transient errors (EF `EnableRetryOnFailure` or equivalent) shortens the
  visible error tail; whether OMS has it is unknown.
- `Initial Catalog` must be the tenant database. The tenant login's default database is set to it as well.
- Readable standby is not used (nothing reads the standby today). `oms-ag-readonly` has no successor.
