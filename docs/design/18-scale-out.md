# 18. Scale-out: more members, even layout (SQLOP-19)

Status: reviewed by the coordinator 2026-11-24 (decisions R1-R10 below); no code yet. Date: 2026-11-24. Work item SQLOP-19, issue
[#45](https://github.com/dijarvrella/mssql-operator/issues/45). Capacity numbers and node autoscaling are SQLOP-20
(issue #46); this document only names the hooks it needs. Code facts are from main `57def6f`.

## Summary in plain words

Today a set has exactly three SQL Servers, each pinned to a named node, and every database has a copy on all three.
After this change:
- A set has 2 to 16 SQL Servers ("members"). Each database still has 3 copies (2 on a 2-member set).
- Members are no longer pinned to a node by name. They go to any node of the SQL node pools, one per node in
  production (an OVH pool holds at most 5 such nodes, so a sixth member needs a second pool of the same type; the
  operator does not care which pool). Adding a member is one line in the set: the operator creates its pod; if no node has room the pod
  waits and the cloud's own node autoscaler adds a node of the same type. The operator never talks to OVH.
- Once the new member is healthy, the operator moves copies of databases onto it, one at a time, until every member
  holds about the same number of copies and of primaries (within one of the average). A copy is moved by first
  making a new copy on the new member and only then deleting the old one, so a database never has fewer copies
  than normal during a move.
- Moves happen only in maintenance windows or when a person asks ("rebalance now"), never during a migration move,
  a member restart or while a member is unhealthy. Every step is written down before it runs, so an operator
  restart picks up exactly where it stopped, and until the new copy is complete the move can be undone.
- A member is removed only by a person: drain it (the operator moves its copies and primaries away), then delete it
  from the list. Its disk is kept.
- Everything new is off by default (operator flag plus a switch on the set).

## Decisions S1-S6 (coordinator, 2026-11-24, recorded on SQLOP-19; not reopened here)

| | Decision | What this design adds or where the code makes it hard |
|---|---|---|
| S1 | 2..16 members, permanent names (a, b, c, d, ...). Copies per group = min(3, members). | Holds. Standard edition (basic groups) is capped at 2 replicas by SQL Server, so on Standard the copy count stays 2 and copy moves are refused (section 6.8). |
| S2 | No node pinning. `spec.placement` = pool nodeSelector, tolerations, spread `OnePerNode` (required anti-affinity, default) or `Preferred` (dev only, reported). Per-member nodeSelector stays as an override. | Holds. An OVH anti-affinity pool holds at most 5 nodes, so past 5 members a second pool of the same flavor is needed; the selector names a label common to all SQL pools and spread is per node, never per pool (3.2a). Switching an existing set from per-member pins to the pool selector changes every member's pod template, so it restarts every member once through the staged rollout (section 3.3). |
| S3 | Adding a member = appending to `spec.members`; Pending pod -> `MemberUnschedulable` with the scheduler's reason; the OVH MKS autoscaler adds a node. No cloud credentials in the operator. | Holds. Needs the SQL pool to have autoscaling on (SQLOP-20, infra `dev` branch). A Pending member must not block anything except the planner; today it would block a lot (section 4.2). |
| S4 | Member pods carry `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"`. Removal is manual: drain, then remove from `spec.members`. | Holds. The annotation is in the pod template of sets that use `spec.placement` (review R4, section 3.4). Drain is not implemented today (only `status.members[].draining` mirrors the flag, `internal/instanceset/controller.go:843`), so this design builds it (section 7). |
| S5 | Planner: copies and primaries per member within +-1 of the mean; copy move = ADD, seed, SYNCHRONIZED, REMOVE; primary move = planned failover (T01); one move at a time per set; never during a database move, member rollout or with an unhealthy member; only in windows or on rebalance-now. | Holds. Maintenance windows and rebalance-now are not implemented today (design 4.7 only); built here. The database-move hold is narrowed to the phases `Restoring`, `CuttingOver`, `RollingBack` of a move on the same set (review R7, section 6.6). |
| S6 | `ScaleOutRecommended` from CPU, memory, copies, disk and HADR thread thresholds; acting on it only with `--allow-automatic-scale-out`, 2 h cool-down, `maxMembers`, never scales in. | API and condition named here (section 2); the measurements and the rule are SQLOP-20. |

## Review decisions R1-R10 (coordinator, 2026-11-24, WorkLedger comment on SQLOP-19)

The ten hard points of the first draft (PR #47 at `89cf44e`) were decided as follows; the sections below are written
to them.

| | Point | Decision |
|---|---|---|
| R1 | The API rule that member names never change forbids adding or removing a member | Accepted: the rule is dropped; the controller enforces add, remove and never-reuse with status (sections 1, 7.3) |
| R2 | Empty placement means every member | Accepted: recorded placement in group status; empty spec list = managed by the planner; spec list = fixed; existing groups record their placement from the primary's replicas with no SQL; the planner never writes spec (5.1) |
| R3 | A Pending member blocks peer certificates, rollouts, endpoint repair, tenant logins, Resource Governor bookkeeping | Accepted: Joining/Active lifecycle with the Joining exclusions (4.2) |
| R4 | Where safe-to-evict lives | **Changed:** in the pod template, not a live pod patch (a live patch is lost whenever a pod is recreated and needs pod patch RBAC). The one staged restart when a set moves to `spec.placement` is accepted; sets without `spec.placement` keep today's template unchanged (3.3, 3.4) |
| R5 | Drain, maintenance windows, rebalance-now are not built | Accepted: built here; primary moves keep needing `--allow-planned-moves` (T01 passed at main) |
| R6 | A copy move cannot be a one-step transition | Accepted: its own long-running transition kind, like `PlannedMove` (5.3) |
| R7 | A `SQLDatabaseMove` in `Following` holds the planner for days | Accepted the smaller rule: the planner holds only while a move on the same set is `Restoring`, `CuttingOver` or `RollingBack` (6.6) |
| R8 | Standard edition | Accepted: 2 copies, planner off (6.8) |
| R9 | A 2-member set stalls on losing a member | Accepted as documented; production sets start at 3 or more members |
| R10 | Server logins in the add-member gate | Accepted: they join the gate after SQLOP-7 builds them (4.1) |

Dev proof (section 10): run when the coordinator says so, after the old pair is retired or with the autoscaler
supplying room; the coordinator decides at that time which set it runs on (a new `tier-so` or the existing dev set).

## 1. Where "exactly 3" is assumed today

Every place found in `api/` and `internal/` (production code, tests excluded), and what it becomes:

| Place | Today | Change |
|---|---|---|
| `api/v1alpha1/sqlinstanceset_types.go:277-282` | `MinItems=3`, `MaxItems=3`, CEL `self.map(m, m.name) == oldSelf.map(m, m.name)` (no member can ever be added or removed) | `MinItems=2`, `MaxItems=16`; the permanence rule is replaced by the controller rules of section 7.3 (CEL cannot see status) |
| `api/v1alpha1/sqlinstanceset_types.go:51-52` | `nodeSelector` required, `MinProperties=1` | optional; required only when `spec.placement` is unset (old sets) |
| `internal/instanceset/validate.go:208-227` | "exactly 3 members are required"; every member needs its own distinct nodeSelector | 2..16; nodeSelector rules only without `spec.placement` |
| `internal/group/names.go:95-104` `Members()` | empty `placement.members` = **every member of the set** | the group's recorded placement (section 5.1). Without this, appending member d makes every group with an empty placement want a replica on d, and each one goes `Blocked/MembershipChangeNotSupported` (`internal/group/controller.go:711`) |
| `internal/move/controller.go:170-178` `Members()` | empty `group.members` = every member: a move would pre-seed a full restore onto all N members | min(3, N) members chosen by the planner's placement function when the move starts, recorded in `status.cutover.members` (already exists) |
| `internal/group/controller.go:403-406` `Validate` | Enterprise 2 or 3 placement members | unchanged (a group has at most 3 copies); during a copy move 4 replicas are defined, which `membershipDrift` must accept (section 5.3) |
| `internal/instanceset/controller.go:788-798, 886-893, 1043-1045` peer certificates | every member must trust every other member's certificate, else `Configured=false`; a member without a certificate yet counts as missing | a member that never produced a certificate (Joining, section 4.2) is not required. Today a Pending member d makes a, b and c `Configured=false` ("waiting for peer certificates (2 of 3)") for as long as d is Pending, which stops joins, bootstraps and planned moves of every group |
| `internal/instanceset/rollout.go:97-104` `gate()` | every member healthy | Joining members do not count |
| `internal/instanceset/controller.go:714-722` `repairAllowed` | endpoint repair only while every other member is healthy | Joining members do not count |
| `internal/group/logins.go:153-156, 226, 473` | tenant logins on every member; credential Secret of a new group created only when every member is readable | Joining members excluded: today a Pending member blocks the login (and so the onboarding) of every new tenant |
| `internal/rg/controller.go:282` | Resource Governor applied and its last-good configuration recorded only across all members | Joining members excluded from "all members"; applied to a member before it becomes Active |
| `api/v1alpha1/sqldatabasegroup_types.go:47-56` `GroupPlacement` | doc "default all three" | doc and default per section 5.1 |
| `api/v1alpha1/sqldatabasemove_types.go:66-70` | "Empty means every member" | "empty means min(3, members), chosen when the move starts" |
| `internal/instanceset/builder.go:254-265` | `NodeSelector: member.NodeSelector`, required pod anti-affinity on hostname | section 3.2 |
| Comments | "a set of three SQL Server instances" (`sqlinstanceset_types.go` type doc), design 01 section 1.2 | updated with the code |

Not affected: the headless Service and the NetworkPolicies select the set's pods by label
(`internal/instanceset/netpol.go:119-120`), the PodDisruptionBudget is `maxUnavailable: 0` by label
(`builder.go:176-190`), and member names are any `^[a-z][a-z0-9]{0,7}$`. The ADD/REMOVE REPLICA, DROP AVAILABILITY
GROUP and seeding-slot code a copy move needs already exists for the rejoin rung of the ladder
(`internal/group/sql.go:120-200`, `ladder.go:66-80`, `seeding.go:68`).

## 2. API changes

### 2.1 SQLInstanceSet

```yaml
spec:
  members:                          # 2..16; append to add; removal per section 7
  - name: a                         # nodeSelector optional when spec.placement is set (override, merged over it)
  - name: b
  - name: c
  - name: d
  placement:                        # new; unset = today's behaviour (per-member nodeSelector required, OnePerNode)
    nodeSelector: {workload: sql-ag}
    tolerations:
    - {key: workload, operator: Equal, value: sql-ag, effect: NoSchedule}
    spread: OnePerNode              # OnePerNode (default; required anti-affinity) | Preferred (dev: members may share a node)
  tolerations: []                   # existing; used when placement.tolerations is empty, so old templates do not change
  rebalance:                        # new
    enabled: false                  # the planner acts only with this AND the operator flag --allow-copy-moves
    maxConcurrentMoves: 1           # 1..4; S5 default 1
    settleSeconds: 30               # a new copy must stay SYNCHRONIZED this long before the old one is removed
    maxDataVolumePercent: 75        # a member above this is never a copy target (S6 threshold)
    maxCopiesPerMember: 100         # never a copy target at or above it (S6; T27 confirms the number)
  scaleOut:                         # new, read by SQLOP-20
    maxMembers: 16
  maintenance:
    windows: [...]                  # existing field, implemented here (section 6.5)
    maxPrimaryMovesPerWindow: 30    # existing in design 01, added to the API here
    maxCopyMovesPerWindow: 100      # new
status:
  members:
  - name: d
    phase: Joining                  # new: Joining | Active | Draining | Drained
    activeSince: null               # first time it passed the add-member gate (section 4.3)
    node: ""                        # existing
    pool: ""                        # new, informational: the node's pool label (OVH nodepool name), not used for scheduling
    scheduling: "0/5 nodes are available: 3 Insufficient memory, 2 node(s) didn't match pod anti-affinity rules"
    copies: 0                       # new: replicas of groups defined on it (recorded placement)
    primaries: 0                    # existing
  layout:                           # new, written by the planner
    copies: {a: 64, b: 64, c: 64, d: 63}
    primaries: {a: 22, b: 21, c: 21, d: 21}
    current: {group: oms-skoolkraft, kind: MoveCopy, from: a, to: d, since: "..."}   # what runs now
    window: {open: true, until: "...", copyMoves: 12, primaryMoves: 3}
    lastAction: "..."
  removedMembers:                   # new; names that may never come back (their PVC is kept)
  - {name: e, removedAt: "...", pvc: data-sqlop-tier1-e-0}
  conditions:
  - type: MemberUnschedulable       # True while a member's pod is Pending/Unschedulable; message = scheduler reason
  - type: LayoutUneven              # True when copies or primaries of an Active member are outside mean +-1; numbers in message
  - type: ScaleOutRecommended       # SQLOP-20 (S6); numbers and the rule that fired
  - type: MembersShareNode          # True when two members run on one node (spread Preferred); names them
  - type: MemberRemovalRefused      # True when a member was removed from spec while it still holds copies or primaries
  - type: RebalanceOff              # True with the reason (flag off, spec off, Standard edition) when the planner would act
```

Annotation on the set: `sqlop.digitaldisruptors.tech/rebalance-now=<RFC3339>` (a person's go, honoured for one
hour from the time it names, removed by the operator when the layout is even or the hour has passed).

Operator flags: `--allow-copy-moves` (copy moves of the planner, drain and spec edits; default off),
`--allow-planned-moves` (existing; primary moves), `--allow-automatic-scale-out` (SQLOP-20; default off).

### 2.2 SQLDatabaseGroup

```yaml
spec:
  placement:
    members: []                     # empty (recommended) = managed by the operator; set = fixed by a person
    preferredPrimary: b             # where it is created; afterwards the planner's target wins for managed groups
status:
  placement:                        # new: the replicas the group is meant to have, recorded by the operator
    members: [b, c, d]
    preferredPrimary: b
    source: Planner                 # Spec | Planner | Observed (recorded at upgrade from the primary's replicas)
    change:                         # one change in progress (section 5.3), null otherwise
      kind: MoveCopy                # AddCopy | MoveCopy | RemoveCopy
      from: a
      to: d
      requestedBy: Planner          # Planner | Drain | Spec
      requestID: "..."
      step: Seeding
      generation: 41
      startedAt: "..."
      stepStartedAt: "..."
      seeding: {bytes: 1234, of: 9000, slot: sqlop-seedslot-tier1-d-0}
      abortReason: ""
    lastAbort: {to: d, at: "...", reason: "..."}   # the planner does not retry the same target within 6 h
  conditions:
  - type: CopyMove                  # Running | Done | Aborted | WaitingForSlot | RolledBack, with the step and numbers
```

Annotation on a group, written by the planner (like `move-primary-off` today, `coordinator.go:212-220`):
`sqlop.digitaldisruptors.tech/placement-request=<kind>:<from>:<to>:<id>`. The group reconciler takes it, records
`status.placement.change` under a new generation and removes it. A person aborts a running change with
`sqlop.digitaldisruptors.tech/abort-copy-move=<generation>`.

## 3. Scheduling (S2, S4)

### 3.1 Effective node selection

- `spec.placement` unset (every set that exists today): exactly today's template. Member `nodeSelector` required,
  `spec.tolerations`, required anti-affinity on `kubernetes.io/hostname`. A set without `spec.placement` may still
  have 2..16 members, each pinned by its own selector.
- `spec.placement` set: `nodeSelector` = `placement.nodeSelector` with the member's `nodeSelector` merged over it
  (member wins); tolerations = `placement.tolerations`, or `spec.tolerations` when empty.
- Spread `OnePerNode`: today's `RequiredDuringSchedulingIgnoredDuringExecution` term, unchanged.
  `Preferred`: the same term as `PreferredDuringScheduling` with weight 100. The set reports `MembersShareNode=True`
  naming the node and members whenever two members share one (read from `status.members[].node`). Accepted on every
  set; the production manifests use `OnePerNode` (the default). What sharing costs is in section 9 (T41).

### 3.2 Why the pin has to go

The OVH MKS autoscaler creates nodes from the pool's template; a new node carries the pool's labels, not a per-node
member label, and gets a new random name. A member pinned by `sqlop.digitaldisruptors.tech/member=d` or by
`kubernetes.io/hostname` can never land on an autoscaled node, so S3 needs the pool selector. On dev today the
members are pinned by hostname (design 17, "Where it runs").

### 3.2a Members across more than one pool (OVH MKS limits)

An OVH node pool with `anti_affinity=true` (its nodes on different hypervisors) holds at most 5 nodes ("The maximum
number of nodes is set to 5 if this feature is activated", OVH managing-nodes guide, SQLOP-20 research). So one SQL
pool carries at most 5 members under `OnePerNode`; a 6th member needs a second pool of the same flavor. The design
does not care which pool a member is in:
- `placement.nodeSelector` names a label that every SQL pool carries (for example `workload: sql-ag`), plus the
  taint every SQL pool carries in `placement.tolerations`. Each additional pool is created (in `squiderp/infra`) with
  the same label and taint and its own pool label (for example `sqlop.digitaldisruptors.tech/pool: sql-2`), which the
  operator ignores for scheduling and reports in `status.members[].pool` for people.
- Spread is per node (`kubernetes.io/hostname`), never per pool: two members in one pool is normal.
- The MKS autoscaler's expander is fixed to `random`, so when several pools could take a Pending member, any of them
  may grow; that is fine for the operator. Per pool only three scale-down settings exist (unneeded time, unready
  time, utilization threshold).
- Hypervisor separation exists only inside one anti-affinity pool. Members in two pools may share a hypervisor;
  whether that matters is SQLOP-20's call (the sixth member is far away today).

### 3.3 Changing an existing set to `spec.placement`

A changed `nodeSelector`, toleration or affinity is a new pod template, so every member becomes outdated and the
staged rollout restarts them one at a time (design 1.2: primaries moved off first, `--allow-planned-moves` needed for
a member that holds primaries). The new template also carries the safe-to-evict annotation (3.4). The pod may then
come up on another node of the pool: its Cinder volume is reattached there (RWO, detach then attach). This one staged
restart is accepted (R4). Recommendation: switch once, in a window, before the first scale-out. New sets start with
`spec.placement`. Nothing changes for a set that does not set the field (T40 proves the templates are byte-identical,
so no member restarts on the operator upgrade).

### 3.4 Autoscaler safety (S4)

- `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"` is in the **pod template** of every member of a set that
  uses `spec.placement` (R4), so every pod the StatefulSet creates carries it from its first moment and no pod RBAC
  change is needed. Adding it changes the template, which restarts each member once through the staged rollout
  (`builder.go:319`, `rollout.go:61-63`); that happens together with the move to `spec.placement` (3.3), never on an
  operator upgrade. A set without `spec.placement` keeps today's template without the annotation: its members are
  pinned to named nodes the autoscaler did not create, and the PDB (`maxUnavailable: 0`) already makes the
  autoscaler's drain simulation refuse those nodes.
- The autoscaler never removes a node that holds a member. It may remove a node that held a member after the member
  was drained and removed (section 7).
- **The annotation stops only the cluster autoscaler.** OVH's own node upgrades and reinstalls drain a node while
  respecting PodDisruptionBudgets for at most 10 minutes and then force-drain it; a node NotReady for more than 10
  minutes can be reinstalled (SQLOP-20 research). The operator therefore keeps its PodDisruptionBudget
  (`maxUnavailable: 0` over the set's pods, `builder.go:176-190`), which makes OVH wait the full 10 minutes, and node
  maintenance should go through the operator's drain first (section 7.1, in a window). If a member's node is
  force-drained anyway, the member's pod is deleted: its secondary copies are lost for the time being (every group
  keeps at least one other synchronous copy; writes continue after a stall whose length is open, see 4.4); its
  primaries need a failover, which today is the manual path of design 3.6 (automatic unplanned failover is not built,
  SQLOP-6). The StatefulSet recreates the pod with the same PVC on another node with room (or it stays Pending and
  the autoscaler adds one); it returns RESOLVING, is set SECONDARY and catches up from the log, or the ladder rejoins
  it (design 3.5.2). A copy change running on the group pauses or aborts (5.4).
- **Known risk: the pool's labels and taint arrive late.** OVH writes a pool's template labels and taint 1-30 s after
  a new node is Ready (field manager `OpenAPI-Generator`, measured on dev, SQLOP-20). A member pod needs the label,
  so it cannot land early, but another Pending pod without a node selector can land on the new SQL node in that
  window and take its room; the member may then stay Pending until the autoscaler adds another node or the pod is
  moved by hand. The operator cannot prevent it; `MemberUnschedulable` shows it. Mitigation outside the operator: the
  cluster's other Pending workloads carry selectors for their own pools (to be checked on dev, T38).

## 4. Adding a member (S3)

### 4.1 Sequence

1. A person appends `{name: d}` to `spec.members` (and, for a pinned set, its nodeSelector). Validation: 2..16,
   unique, not in `status.removedMembers` (section 7.3), `len(members) <= scaleOut.maxMembers`.
2. The set controller creates `sqlop-<set>-d` (StatefulSet, one replica, `OnDelete`, PVC from the claim template,
   `reconcileStatefulSets`, `controller.go:534`). `status.members[d].phase = Joining`.
3. Pod Pending: `MemberUnschedulable=True` with the pod's `PodScheduled` condition message (the scheduler's reason).
   If the autoscaler wrote `TriggeredScaleUp` / `NotTriggerScaleUp` events for the pod, the newest is appended
   (needs `events: list` on core events; optional). Nothing else waits on d (4.2).
4. Pod scheduled and Ready, then the normal per-member configuration (`probeAndConfigure`, `configureMember`,
   `controller.go:946-1053`): database master key, endpoint certificate of d (stored in the certificate ConfigMap),
   `sp_configure`, backup credential (`CREATE CREDENTIAL`), Resource Governor when `spec.resourceGovernor` is set.
5. The other members learn d's certificate: their peer set changes, each is reconfigured once (certificate, login and
   `CONNECT` grant for d) and is `Configured=false` for that one reconcile. That is harmless: `Configured` only gates
   joins, bootstraps, planned moves and rollouts, never a role change.
6. Server logins (`spec.serverLogins`): not reconciled today (type doc "accepted and stored, not acted on yet");
   when SQLOP-7 builds them they are part of this gate.
7. Gate passed (4.3): `phase = Active`, `activeSince` recorded, Event `MemberActive`.
8. Tenant logins arrive on d through each group's own reconcile (the login loop covers Active members); a group
   joins d only once its login is on d (`loginOnMember`, `logins.go:771`, unchanged).
9. Re-protection and spreading are the planner's work (section 6): on a 2-member set growing to 3, every managed
   group gets its third copy (`AddCopy`); from 3 members up, copies and primaries are moved onto d (`MoveCopy`, planned
   moves).

### 4.2 Joining members do not block the set

A Joining member (never Active since it was added) is left out of: the rollout health gate, the endpoint repair
gate, the peer-certificate requirement of the other members (until it has a certificate), the tenant login loops and
the "every member readable" check before a new credential Secret, the Resource Governor "all members" bookkeeping,
and group placement (no copy is put on it). It is counted by the planner's gate: the planner does not start while any
member is not Active and healthy, so it waits for the autoscaler. An Active member that later becomes unhealthy is
handled as today (it is never Joining again). A Joining member whose PVC already holds data is impossible by
construction (names are never reused, 7.3).

### 4.3 The add-member gate (Joining -> Active)

All of: StatefulSet exists; one pod, not terminating, Ready; reachable over TDS; `Configured` with every Active
member's certificate installed **and** its own certificate trusted by every Active member (each Active member's
`PeerCertsHash` includes d); backup credential hash current when `spec.backupCredential` is set; Resource Governor
state `Applied` when set; edition and product version equal to the other members' (a member must not join on another
build: version rule of design 1.2); healthy for 2 consecutive minutes.

### 4.4 A member loses its network: commits held until the link comes back (input for SQLOP-6)

Measured on the dev old pair (SQLOP-18 phase 2 baseline, `_work/sqlop-18/phase2/baseline.md`, 21 network cuts of
the synchronous secondary, 0 acknowledged writes lost), `CLUSTER_TYPE = EXTERNAL`, `SYNCHRONOUS_COMMIT`,
`REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 0`, two replicas:
1. The primary holds every commit of the group in `HADR_SYNC_COMMIT` for the **whole** network loss, not only for the
   session timeout. Both sides log the timeout at about +10 s, but commits are released only when the HADR link
   reconnects.
2. SQL Server reconnects at fixed points, about +27 s, +56-59 s and +80-81 s after the loss starts, the same for a
   5022-only cut, an all-ports cut and a whole-node cut. A 25 s loss stalled writes about 27-35 s, 35 s about
   57-67 s, 45 s about 82-88 s.
3. The old operator's re-seats are not the cause: a 35 s node cut with no operator action stalled 59-66 s.

This differs from design 16 D7 (kind, three replicas, REQUIRED 1, pod kill or 5022 cut: stalls of 10.3-10.9 s, n =
20). Which behaviour our tier has (three replicas, REQUIRED 1, on real nodes) is not known; it must be measured
(T45) before either number is used.

**Consequence if the dev behaviour holds for our tier:** one member losing its network stalls writes on every group
that has a synchronous copy on that member, primary or not, until the next reconnect point after the network
returns. Scale-out reduces how many groups that is (a member holds copies of about 3/N of the groups: all of them at
N = 3, 75 % at N = 4, 60 % at N = 5) but not how long. That is a failover-and-member-loss question for SQLOP-6, not a
copy-move question; it is recorded here because it decides how bad a single member loss is at any N.

**Remedy to evaluate (an experiment, not a fact):** after the session timeout, on each affected group's primary,
`ALTER AVAILABILITY GROUP [ag] MODIFY REPLICA ON N'<lost member>' WITH (AVAILABILITY_MODE = ASYNCHRONOUS_COMMIT)`
(or `REMOVE REPLICA`, or suspend), so the held commits are released; back to `SYNCHRONOUS_COMMIT` once the replica
has reconnected and is SYNCHRONIZED again. Whether changing the mode releases commits that are already waiting, on an
EXTERNAL group, is unproven. Consequences that hold either way:
- A replica switched to asynchronous no longer hardens every commit: it is **not** a safe failover target and must be
  marked `promotable: false` (generation bump first, design 3.1 mechanism 2) **before** the statement, and becomes
  promotable again only after it is back to synchronous and SYNCHRONIZED under REQUIRED >= 1 (the same continuity rule
  as after seeding).
- With three copies and REQUIRED 1 the group still has one synchronous secondary carrying every commit, so the
  no-loss rule holds. With two copies (a 2-member set) switching the only secondary to asynchronous leaves one copy:
  that is the Exposed state of design 3.2 and needs the same order (not promotable first) and the same visibility.
- The switch is a membership-level change sent by the operator on many groups at once (every group with a copy on
  the lost member); it is throttled like role changes (`maxParallelRoleChanges`) and recorded per group so a restart
  can undo it.
- REMOVE REPLICA releases with certainty but costs a re-add and catch-up or a re-seed (design 4.4); suspend has the
  ladder's resume problems (design 3.5.2).
T45 measures the stall on our tier and the experiment's three variants on real SQL Server 2025 before SQLOP-6
designs on it. During a copy move (5.3) a lost T or S is just a lost member: the move aborts or continues as in 5.4;
the remedy, if adopted, applies to them like to any replica.

## 5. Placement of a group

### 5.1 Recorded placement

A group's replicas are `status.placement.members`, recorded by the operator:
- at bootstrap: `spec.placement.members` if set (source `Spec`), else the planner's choice of min(3, Active members)
  members (source `Planner`): fewest copies first, then fewest primaries, then name;
  `preferredPrimary` = spec value if it is one of them, else the chosen member with the fewest primaries;
- on upgrade, for a group already bootstrapped with nothing recorded: the replicas the primary defines for the group
  (from the snapshot, `sys.availability_replicas`), source `Observed`. No SQL is sent. A group whose primary is not
  observed records nothing and is left out of the planner until it is;
- by a completed `status.placement.change`.

`Members(g, set)` returns `status.placement.members`, then `spec.placement.members`, then (bootstrap only) the
planner's choice. Never "every member of the set".

Managed vs fixed: a group with an empty `spec.placement.members` is managed and the planner may move its copies. A
group with members in its spec is fixed: the planner never moves its copies (it counts them), and a person's edit of
that list is executed as copy changes (section 5.4). Why not let the planner rewrite the spec: groups applied from Git
under Argo CD with selfHeal would be reverted, and the operator would move the copy back and forth.

Groups created by a `SQLDatabaseMove`: the move restores onto the members it chose (recorded in
`status.cutover.members`) and creates the group with an empty `spec.placement.members` and the annotation
`sqlop.digitaldisruptors.tech/initial-members=<a,b,c>` that bootstrap records as source `Planner` (`cutover.go:873`).
A move that names its members keeps them as a fixed placement, as today.

### 5.2 Copy count

min(3, Active members) for managed groups (2 on a 2-member set); the length of the spec list for fixed groups;
always 2 on Standard edition. `requiredSynchronizedSecondaries` must stay <= copies - 1 (`controller.go:411`), checked
against the recorded placement.

### 5.3 Copy changes, step by step

One change per group at a time, recorded in `status.placement.change`. Every step is written (with the group's
optimistic lock) before its statement runs, and every membership statement is preceded by a generation bump (design
3.1, mechanism 3). The kind is a long-running transition like `PlannedMove`, not a one-step one: today a non-planned
transition left over from a previous pass is cleared and re-planned (`controller.go:678`), which would lose a copy
move's state.

`MoveCopy` from S to T (S holds a secondary; T is Active, holds no copy of the group):

| Step | Action | Preconditions (checked from a fresh read) | Done when |
|---|---|---|---|
| `Planned` | record change, generation +1 | group `Healthy`, no transition, no ladder rung, every replica `SYNCHRONIZED` and promotable, REQUIRED in effect = spec, no backup Lease, T has no database or group of that name (stale-copy check, `controller.go:883`), T below `maxCopiesPerMember`, and T's data volume, read from T itself (`sys.dm_os_volume_stats`), known, with at least 1.5 x the database's size free and not above `maxDataVolumePercent` with the copy (as built, review of #53) | recorded; a refusal is recorded as `lastAbort` ("refused: ...", T or none) and the planner backs off from that target (or, without one, that group) for 30 min |
| `AddReplica` | on the primary: `ADD REPLICA ON T` with `SEEDING_MODE = AUTOMATIC` whatever `spec.seeding.mode` says (as built after dev 2026-11-25: a group created by a SQLDatabaseMove is `Manual`, its copy move added T with `MANUAL` and waited for a restored copy nobody makes; `seedingModeFor`), `SYNCHRONOUS_COMMIT`, `FAILOVER_MODE = EXTERNAL`, `SESSION_TIMEOUT` of the set (`AddReplicaSQL`, `sql.go:186`) | as above | the primary defines T |
| `Join` | take a seeding slot on T (`sqlop-seedslot-<set>-T-<n>`, `seeding.go:68`) and the seed Lease; on T: `JOIN WITH (CLUSTER_TYPE = EXTERNAL)` + `GRANT CREATE ANY DATABASE` (`JoinSQL`), then `SET (ROLE = SECONDARY)` if RESOLVING | tenant login on T (`loginOnMember`) | T's local role is SECONDARY |
| `Seeding` | watch `sys.dm_hadr_automatic_seeding` / `sys.dm_hadr_physical_seeding_stats` on the primary | | the primary shows T `SYNCHRONIZED`, connected, not suspended |
| `Settle` | for a `Manual` group, once T has settled: on the primary `MODIFY REPLICA ON T WITH (SEEDING_MODE = MANUAL)` (`SeedingModeSQL`), before the change ends (`AddCopy`) or S is removed (`MoveCopy`), and only once the `RemoveSource` preconditions hold (nothing is sent while it waits); idempotent, sent again only after a failed status write. T keeps the `GRANT CREATE ANY DATABASE` of its JOIN after the revert, by design: the grant only lets automatic seeding create the database, and with `MANUAL` nothing seeds | | T stayed so for `settleSeconds` (30 s); slot and seed Lease released |
| `RemoveSource` | generation +1; on the primary: `REMOVE REPLICA ON S` (`RemoveReplicaSQL`, `sql.go:120`); `status.placement.members` = members - S + T in the same status write that records the step | S is not the primary; without S at least REQUIRED (1) secondaries are `SYNCHRONIZED` (T counts); for `MoveCopy` also every other replica of the group (the placement and T, besides the primary and S) `SYNCHRONIZED` on the primary, else it waits and takes the way back after 1 h (as built, review of #53: with a third replica down T alone would meet REQUIRED and S's removal would leave one healthy secondary); no planned move open | the primary no longer defines S |
| `DetachSource` | generation +1; on S: `DROP AVAILABILITY GROUP` (`DropGroupSQL`, guarded in the batch: refuses on a PRIMARY or a writable database, `sql.go:129-150`) | S reachable (else deferred, below) | S has no group of that name |
| `DropSourceCopy` | on S: `DROP DATABASE` of the RESTORING copy (`DropCopySQL`, guarded; never an ONLINE copy) | S reachable | no copy on S |
| `Done` | change cleared, Event `CopyMoved` with durations and bytes | | |

`AddCopy` (2 -> 3 copies) is `Planned` .. `Settle`, then T is added to `status.placement.members`. `RemoveCopy` (a
fixed group's spec shrinks, or a member is drained when only 2 others remain) is `RemoveSource` .. `DropSourceCopy`
with the same preconditions.

If S is unreachable at `DetachSource`/`DropSourceCopy` for 10 minutes, the move is `Done` and the leftover is named in the
group's `CopyMove` condition and a Warning event (as built: `status.members[S].staleCopies` is not in the API and the set's
member status belongs to the set controller); the stale-copy check keeps every group off S's leftover until a person drops
it. The
disk of an unreachable member is not reclaimed until then.

`REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT` during a move: never changed. It stays 1. During `Seeding` the new
replica is not SYNCHRONIZED and is not waited for (a primary waits only for secondaries that are currently
SYNCHRONIZED, design 3.2); from `Settle` to `RemoveSource` the group has 3 synchronous secondaries and a commit waits
for the slowest of them (higher commit latency for those seconds, measured in T31). The rule "at least REQUIRED
SYNCHRONIZED secondaries remain without S" is what keeps a REMOVE from ever leaving the primary unable to commit.
SQL Server 2019 and later allow five synchronous-commit replicas, so 4 during the overlap is within limits
[verified: Microsoft, "Differences between availability modes"]. Basic groups allow only 2 replicas, so add-then-remove
is impossible on Standard (6.8).

### 5.3a Seeding back-pressure on the target (SQLOP-24, #63; as built)

Dev 2026-11-25 (4th-server test, operator e699336): four copies and a primary moved onto the new member d cleanly
(1.4-7.9 GB each, about 50 MB/s). During the fifth (oms-devsynthb, 10.6 GB) d's data disk (80 Gi
`csi-cinder-high-speed-gen2`) saturated: seeding fell to about 6 MB/s while full-text indexing of the newly seeded
databases ran on d; CPU was not the limit (0.35 of 1 core). From 22:21:09Z d stopped answering the member check and
every group with a synchronous copy on d stalled its commits for 46-71 s (oms-devsmall1, primary on d: 70.6 s);
no write was lost. The planner was turned off and the move aborted by hand. The 10 min "target unhealthy" rule of 5.4
was far too slow.

While a copy change is at `Join` or `Seeding` the group reconciler watches the target T (`seedpressure.go`), every
pass; each read is bounded by 3 s (`Pool.QueryWithin`; `Pool.Query`'s 30 s bound would slow a pass on a hung member):

| Signal | Class | Read how | Pressure when |
|---|---|---|---|
| T's member check fails | commit | the check every pass already runs (`SnapshotCache.CheckState`) | the last check failed |
| T's log write latency | commit | `SeedPressureSQL` on T, at most every 10 s: deltas of `sys.dm_io_virtual_file_stats` over log files (`sys.master_files.type = 1`) | average log write over 200 ms (at least 20 writes) |
| T's check is slow | load | as above | answered in more than 5 s |
| T's I/O latency | load | `SeedPressureSQL`, all files | average I/O over 1000 ms (at least 20 I/Os) |
| Commit wait on primaries with a copy on T | load, not attributed | `CommitWaitSQL`, in parallel, on each member that is the primary of a group with a copy on T (from the groups' statuses), at most every 10 s: deltas of `HADR_SYNC_COMMIT` | average wait over 200 ms (at least 5 waits) |

The commit class is what the other groups feel: a group with a synchronous copy on T waits at commit for T to harden
the log, so T's own log write latency is read on T. `HADR_SYNC_COMMIT` on a primary's host is the total over all its
primaries and their secondaries: a slow secondary elsewhere shows the same, so it cannot be attributed to T. It is
read only on hosts with a primary that has a copy on T, counts as load (90 s), and a way back caused by it alone is
recorded as `seeding stopped for commit waits: ` and is not counted against T (re-review of #64). A previous sample
older than 30 s is not compared (an interval over hours would hide the last seconds).

- **Pause.** Any pressure is reported on the change's `CopyMove` condition ("paused: T is under pressure (...)") and
  keeps every other seed off T (below). SQL Server cannot pause an automatic seed, only cancel it.
- **Way back early.** Slow log writes on T for 30 s, load pressure for 90 s, or a T whose member check has failed for
  30 s takes the way back (5.4): `REMOVE REPLICA ON T` on the primary cancels the seed. With 10 s samples and 5 s passes
  the other groups' commits stall at most about 40 s from T's log, against 46-71 s on dev with a manual abort. A pass
  whose only held member (SQLOP-21 grace) is that T is not held once T has not answered for 30 s, so the way back does
  not wait for the 60 s grace. The group never had fewer copies than before, so nothing is lost.
- **Counted per member.** A way back for pressure measured on T (reason `seeding back-pressure: `) is counted in T's
  seed-pressure Lease `sqlop-seedpressure-<set>-<T>` (annotations `seed-pressure-aborts`, `-last`, `-last-reason`;
  once per change), whatever the group. The planner reads it every pass: after one, no group receives a copy on T for
  6 h; after the second, none at all, and `LayoutUneven` has reason `SeedPressure`, names T and the reset. Reset, once
  T's data volume is sized for the I/O: `kubectl -n <ns> delete lease sqlop-seedpressure-<set>-<T>`. The group's own
  `lastAbort` (6 h for that target) is kept as before; another abort overwriting it does not reopen T.
- **One seed onto a member at a time, and a cool-down.** A copy change does not send `ADD REPLICA` (it waits at
  `Planned`, condition `Waiting`) while another seed onto T is open: another group's change at `AddReplica`, `Join` or
  `Seeding` toward T, or another group's valid seeding slot Lease on T (any automatic seed). Nor while T is under
  pressure (read in the last 2 min), nor within 5 min of the last seed onto T ending (`Settle` reached or the way back
  taken; kept in the operator process: after a restart only the other rules apply). At `Join` the change takes T's
  seeding slot only when no other group holds one (`seedingSlot`), whatever `maxConcurrentPerInstance` allows: two
  changes that passed the gate together are serialised by the slot Leases. Every other seed (a group's own joins, the
  ladder's re-seed) keeps `maxConcurrentPerInstance` but does not start onto a member under pressure. The default stays
  2 per member (a CRD default; onboarding many groups seeds in parallel); a set that wants strict serialisation sets 1.
- **Not done here:** throttling the seed itself (no SQL Server control for it) and seeding only outside heavy write
  periods (a maintenance window already bounds the planner's copy moves, 6.5).

**Sizing note (issue #63, item 4).** Volume I/O capacity is part of member sizing for scale-out. OVH Cinder volumes'
IOPS and throughput scale with their size; d's 80 Gi `high-speed-gen2` volume sustained about 50 MB/s of seeding but
saturated when a 10.6 GB seed met full-text indexing of the databases seeded just before. A new member that will
receive many copies needs a data volume sized for the I/O of seeding plus its tenants, not only for their bytes;
the thresholds above are a guard, not a substitute.

### 5.4 Failure and restart during a change

- **Operator restart, leader change.** The new leader reads `status.placement.change` and continues from its step.
  Each step is checked by observation before it is (re)sent: `AddReplica` advances when the primary already defines
  T; `Join` when T is SECONDARY; `RemoveSource` when the primary no longer defines S; `DetachSource` when S has no
  group; `DropSourceCopy` when S has no database. A deposed leader's late status write fails on the generation /
  resourceVersion check before any statement (design 3.1). T32 kills the operator at every step.
- **Way back (abort), allowed up to and including `Settle`:** generation +1; on the primary `REMOVE REPLICA ON T` if
  defined; on T `DROP AVAILABILITY GROUP` and `DROP DATABASE` of its RESTORING copy (guarded); slot and seed Lease
  released; recorded placement unchanged; condition `CopyMove=False/RolledBack`; `lastAbort` stops the planner from
  choosing the same target for this group for 6 h. Causes: seeding failed (failure state in
  `sys.dm_hadr_automatic_seeding`), no progress in `sys.dm_hadr_physical_seeding_stats` for 15 min, seeding longer than
  `max(30 min, 3 x size / 20 MB/s)`, T unhealthy for 10 min, the `abort-copy-move` annotation, a ladder rung started on
  another replica of the group. The group never had fewer than its copies at any point, so the abort loses nothing.
  To let the planner try that target again before the 6 h (or a refused target before its 30 min) are over, once the
  cause is fixed, a person first keeps a copy of the record (`kubectl get sqldatabasegroup <g> -o
  jsonpath='{.status.placement.lastAbort}'`, it names the target, the time and the reason of the rollback), then removes
  it from the group's status:
  `kubectl patch sqldatabasegroup <g> --subresource=status --type=json -p '[{"op":"remove","path":"/status/placement/lastAbort"}]'`
  (and `/status/placement/lastRefusal` for a refusal). The group's reconciler writes status with a merge patch from
  what it read and never restores either field from memory; the next planner pass sees no back-off.
- **After `RemoveSource` there is no way back**, only forward: the new layout is complete (T is SYNCHRONIZED); the
  remaining steps only clean S.
- **The primary changes during a change** (a person's planned move, a manual failover): every step reads and acts on
  the current primary; `ADD REPLICA` and `REMOVE REPLICA` are availability-group metadata, which the new primary has.
  If S itself becomes primary before `RemoveSource`, the change waits (a planned move off S in a window, or abort
  after 1 h). If T becomes primary (a person's failover to it), the change only goes forward: T holds the database,
  it is never removed, an abort request is refused; AddCopy ends with T in the placement, MoveCopy removes S once the
  quorum and the every-replica-SYNCHRONIZED rule allow. A role change does not abort the change by itself (as built;
  6.6 said otherwise): every step acts on the current primary, and the removal rules above already wait for a group
  that is not fully SYNCHRONIZED after the failover.
- **The way back never stops commits:** `REMOVE REPLICA ON T` is not sent while T is the primary, and, while T is
  SYNCHRONIZED, only when at least REQUIRED other secondaries are SYNCHRONIZED without it (T may be the one that keeps
  the commit quorum); otherwise the way back holds. A ladder rung on another replica aborts only while T is not yet
  SYNCHRONIZED; afterwards the change finishes forward (review of #53).
- **S fails during the change:** before `RemoveSource` the change continues (it is replacing S anyway); REQUIRED is
  still met by the other secondary and T once it is SYNCHRONIZED. **T fails:** abort as above once T is unhealthy for
  10 min; T's leftovers are cleaned when it answers. **The primary fails:** no automatic failover exists today
  (design 3.6 not built); the change pauses with the group (every step needs the primary observed), and continues or
  aborts after the person's recovery.
- **The member holding T is a Joining or draining member:** never chosen.

## 6. The planner (S5)

### 6.1 Where it runs

A pure function `internal/placement.Plan(layout) Action` (new package; no I/O, unit-tested) and a runner in the
group package next to the rollout coordinator (`internal/group/coordinator.go`), triggered by the set's reconcile and
every 30 s. The runner reads the set, its groups (the same list the coordinator uses, `coordinator.go:55`) and the
`SQLDatabaseMove` objects, builds the layout from recorded state only, and writes at most one request annotation per
pass. It never sends SQL; the group reconciler does, under its own generation.

### 6.2 Layout and goal

For Active, non-draining members M (|M| = N): copies(m) = number of groups whose recorded placement contains m;
primaries(m) = groups whose recorded primary is m. Means: C/N and P/N. Even = every m has copies(m) within
[floor(C/N), ceil(C/N)] and primaries(m) within [floor(P/N), ceil(P/N)] (equivalently: the largest and the smallest
count differ by at most 1); one helper, `instanceset.CountsEven`, used by the planner and by every other reader of the
rule. Draining and Drained members are not counted. A draining member's target is 0 copies and 0 primaries.
`LayoutUneven` is True with the numbers whenever the layout is not even.

### 6.3 Choice (deterministic, one action per pass)

In this order, first that applies:
1. A fixed group whose spec list differs from its recorded placement (a person's request; no window needed).
2. Drain: a copy or a primary on a draining member (no window needed; the person chose the time, as for
   `move-primary-to`, design 4.2). Primaries first (planned move to the member with fewest primaries among those with
   a SYNCHRONIZED copy), then copies (MoveCopy to the target chosen as in 4 below, or RemoveCopy when fewer than 3
   other Active members exist).
3. Protection: a managed group with fewer copies than its count -> AddCopy to the eligible member with fewest
   copies, then fewest primaries, then name. Allowed outside windows (it adds protection and changes no role), one at
   a time, within seeding slots.
4. Copies: if not even, source = member with most copies (ties: most primaries, then name), target = member with
   fewest copies (ties: fewest primaries, then name). Candidate groups: managed, eligible (5.3 `Planned`
   preconditions), holding a **secondary** on the source and nothing on the target, no `lastAbort` for that target in
   6 h. Pick the smallest database, then name. As built (dev 2026-11-25): the runner reads every database's size
   (`DatabaseSizesSQL`, data and log files, the same as `SizeMB` of the member check) from each member before it
   acts, together with the data volumes, and takes a group's size from its recorded primary; a size it could not read
   counts as unknown and sorts after every known size. Before, no size reached the planner and "smallest" was "first
   by name". Ties between sources are broken by name ascending (`a` before `b`; the code took `b` first by reversing
   the target comparator), also for rule 5. A move is
   planned only when copies(source) - copies(target) >= 2; then it strictly lowers the spread, so the planner
   converges and never oscillates. No candidate: next target, then next source; none at all: `LayoutUneven` reason
   `NoCandidate`.
5. Primaries (after copies are even): source = most primaries, target = fewest primaries among members holding a
   SYNCHRONIZED copy of some group whose primary is on the source; pick the smallest such group, then name; request
   the existing planned move (annotation `move-primary-to`, `move.go:69-90`) and record the target as
   `status.placement.preferredPrimary`. Needs `spec.failover.plannedMoves` and `--allow-planned-moves`, else
   `LayoutUneven` reason `PrimaryMovesDisabled` and nothing is sent.

**No primary onto a copy target (SQLOP-24, #63).** Rule 5 moves no primary onto a member that is the target of an
open copy change (not on its way back) or of a request not taken yet, or onto which a copy is still pending: an
eligible managed group short of copies whose best target is that member (rule 3), or an eligible group rule 4 could
move onto it. Only eligible groups that are not backed off count, so a group that stays ineligible cannot block
primary moves for ever. Rules 1 and 2 (a person's request) avoid only open targets and fall back to waiting for those
changes, which always end; a speculative pending copy never blocks a drain. With no candidate the reason is
`CopyPending`. Dev 2026-11-25: the planner moved a primary onto the new member d at 22:09 while d's copy moves were
still pending, so d took primary load during its own seeding.

### 6.4 Gates (all must hold before any request; the reason goes to `RebalanceOff` or `LayoutUneven`)

`--allow-copy-moves` and `spec.rebalance.enabled` (primary moves: also the planned-move switches); Enterprise edition;
every member Active and healthy (a Joining or Pending member stops the planner, S5); no rollout recorded
(`status.rollout == nil`); no `SQLDatabaseMove` on the set in `Restoring`, `CuttingOver` or `RollingBack` (6.6, R7); fewer than `maxConcurrentMoves` changes and
planned moves open in the set; the per-window counters below their caps; inside a window or a valid `rebalance-now`
(not needed for 6.3 items 1-3).

### 6.5 Windows and rebalance-now

`spec.maintenance.windows` (weekly, time zone per window, no midnight crossing; the type exists,
`sqlinstanceset_types.go:193-210`) and `rebalance-now=<RFC3339>`, accepted when the time named is in the past and less
than 1 hour old. A change started inside a window runs to its end even past the window (stopping half-way is worse);
no new one starts after. Counters per window in `status.layout.window`, counted when a request was really sent.
As built, the operator does not remove the annotation: the group package (where the planner's runner lives) keeps
instance sets read only (`TestRBACMarkers`: no update or patch on `sqlinstancesets`), so a stale annotation is ignored
after its hour and reported in `LayoutUneven`; a person removes it. The runner writes the set's status only when it
changed. The planner's `maxDataVolumePercent` works on each member's data volume read by the runner
(`sys.dm_os_volume_stats`, read only); the group checks the target again when it takes the request.

### 6.6 Interplay with the other operations

| Other operation | Rule |
|---|---|
| `SQLDatabaseMove` | Planner does not start while a move on the same set is `Restoring`, `CuttingOver` or `RollingBack` (R7). A move in `Following` (which can last days) does not hold it; the move's own members were chosen when it started (5.1) and its group is placed by the move, so a copy change cannot collide with it. |
| Member rollout | Planner does not start while `status.rollout` is set. A rollout's `PrepareRestart` already treats a group with a transition as "primary unknown" (`coordinator.go:83-84`), so a running copy change holds the restart of every member that has a replica of that group until it ends. |
| Planned move of a group | Refused while the group has an open copy change; a copy change does not start while a planned move is open. |
| Failover (future SQLOP-6 path) and the resync ladder | A ladder rung on another replica aborts a copy change before `RemoveSource` while T is not yet SYNCHRONIZED. A role change does not abort it (5.4, as built): the change acts on the new primary, T made primary ends it forward, and `RemoveSource` waits until every other replica is SYNCHRONIZED again. |
| Drain | Is the planner with a 0 target (6.3 item 2). |
| New group (bootstrap) | Placed by 5.1, never on a Joining or draining member. |

### 6.7 Expected size [estimate]

Production 85 groups: 3 -> 4 members moves about 63 copies (255 copies, mean 63.75) and about 21 primaries. At ~45 s
seeding of an average 9 GB database (design 5.3, 220 MB/s) plus 30 s settle and cleanup, about 1.5 h of copy moves
and a few minutes of primary moves (2-7 s write outage each, design 4.2): one 4-hour window. 2 -> 3 members on 85
groups is 85 AddCopy, about 1.8 h, outside windows. Dev is slower (r3-16 nodes); T31 measures.

### 6.8 Standard edition

Basic availability groups have at most two replicas and REQUIRED is refused there (msg 41199, T28), so neither the
add-then-remove copy move nor the no-loss guarantee exists: copies stay 2, copy moves and the planner are off
(`RebalanceOff` reason `StandardEdition`), a member can still be added and receives new groups.

## 7. Drain and removal (S4)

### 7.1 Drain

`spec.members[].drain: true` -> `phase = Draining`; the planner (6.3 item 2) moves the member's primaries off
(planned moves, needs the planned-move switches) and then its copies (MoveCopy, or RemoveCopy when no other Active
member is free). No new copy and no new group is placed on it. When it holds 0 copies and 0 primaries by recorded
state **and** by its own probe (no availability group replica at all): `phase = Drained`, Event `MemberDrained`.
`drain: false` before that: the member returns to Active; nothing moves back until the planner's next window.

### 7.2 Removal

A person deletes the member from `spec.members`:
- `Drained`: the operator deletes the member's StatefulSet (and so its pod), keeps the PVC and the PV (reclaim policy
  Retain), records `{name, removedAt, pvc}` in `status.removedMembers`, drops its certificate from the other members'
  peer sets (their peer login and certificate for it are dropped on their next configure). The node, now without a
  member pod, may be removed by the autoscaler.
- Not `Drained`: nothing is deleted. The member keeps being managed and observed as before,
  `MemberRemovalRefused=True` names what it still holds, Warning event. The person puts it back or drains it.

### 7.3 Names are never reused

A name in `status.removedMembers` is refused in `spec.members` (`Invalid` with the reason): its retained PVC still
holds old copies, and a pod of the same name would attach it. The PVC is released by a person (design 13, storage
reclaim).

## 8. The capacity hook (S6, SQLOP-20)

The set gets `ScaleOutRecommended` (True with numbers and the rule that fired) and `spec.scaleOut.maxMembers`. The
measurements (CPU against limits, page life expectancy, memory grants pending, copies per member, data volume use,
HADR worker threads) and the rule are SQLOP-20. Acting on it means appending one member named after the last one
(`d` after `c`), only with `--allow-automatic-scale-out`, 2 h after the last scale event, below `maxMembers`, never
removing one. The planner already refuses targets above `maxCopiesPerMember` and `maxDataVolumePercent`, so a full tier
shows up as `LayoutUneven/NoCandidate` plus `ScaleOutRecommended`.

## 9. Failure tests to add (design 10)

| ID | Case | Expected |
|---|---|---|
| T30 | Append a member to a running set under write load; first with no room (Pending 30 min), then with room | No write error, no role change, no group Blocked; `MemberUnschedulable` with the scheduler's reason; joins, bootstraps, login creation and rollouts of the other members unaffected while d is Pending; d Active within the gate |
| T31 | MoveCopy and AddCopy under load (writer through the EndpointSlice), largest test database | Copies never below the count (primary's replica list sampled every second); REQUIRED stays 1; zero failed commits; commit latency during the 4-replica overlap recorded; duration and bytes recorded |
| T32 | Operator killed at every step of MoveCopy, AddCopy, RemoveCopy (`SQLOP_FAULT_AT=<step>`), and two operators with leader election off | Resumes from the recorded step; never two copies removed; no replica defined that the placement does not know; generation conflict stops the second actor |
| T33 | Target pod killed during seeding; seeding made to fail (target volume full) | Abort and way back: target removed, its copy dropped, placement unchanged, planner does not retry it for 6 h |
| T34 | Source member killed before `RemoveSource`, and between `RemoveSource` and `DropSourceCopy` | Before: change completes with T; after: Done, stale copy recorded and dropped when S returns |
| T35 | Primary member killed during a copy change (manual recovery, no automatic failover today) | The change pauses; no statement to a non-primary; continues or aborts after recovery |
| T36 | Planner (unit and envtest): 85 groups over 2->3->4->5 members, random fixed groups and sizes, operator restarts between passes | Deterministic, converges to even in the minimum number of moves for the chosen rule, never oscillates, idempotent across restarts |
| T37 | Gates: outside a window, stale rebalance-now, rollout open, a SQLDatabaseMove open, a member unhealthy, flags off | Nothing requested; the reason in `RebalanceOff` / `LayoutUneven` |
| T38 | Autoscaler: Pending member triggers a scale-up of the SQL pool; then leave an underused node holding one member for longer than the autoscaler's scale-down delay | Node added; member scheduled; the member node is never removed (safe-to-evict on the pod and the PDB); whether another pod landed on the new node before its taint arrived is recorded |
| T43 | Node of a member force-drained (simulate OVH: PDB held 10 min, then the pod deleted) and a member's node NotReady over 10 min | Secondaries: writes continue after the stall of 4.4 (length recorded); primaries: manual failover path today; the pod returns with its PVC and catches up or is rejoined; no copy change left half-done |
| T44 | Members in two pools of the same flavor (sixth member) | Scheduled in either pool, one per node; layout even regardless of pool |
| T45 (SQLOP-6 input) | Network loss of one secondary member for 15, 25, 35, 45 s: three replicas with REQUIRED 1, and two with REQUIRED 1; real-SQL CI (`sql-integration.yml`) and dev nodes. Then the 4.4 experiment: after the session timeout switch the lost replica to `ASYNCHRONOUS_COMMIT` / `REMOVE REPLICA` / suspend on the primary | Recorded per write: commit latency and failures; whether commits are held for the whole loss or ~session timeout on our tier; whether each variant releases commits already waiting, how fast, and what it costs to return to synchronous; no acknowledged write lost |
| T39 | Drain d and remove it; then try to re-add `d` | Primaries and copies moved, `Drained`, StatefulSet deleted, PVC retained, name refused; removing an undrained member is refused |
| T40 | Upgrade the operator under a 3-member set whose groups have an empty placement; then add member d | No pod template change (no restart); every group records placement from its replicas; no `MembershipChangeNotSupported` |
| T41 | Spread Preferred: two members on one node, kill that node | Recorded: groups with two of three copies there keep writing only if their primary and one copy survive; groups whose primary was there need the manual path; the condition named the risk beforehand |
| T42 | 2-member set: lose one member | Recorded: every group stalls writes (two replicas with REQUIRED 1, design 3.2; nothing lowers it automatically today). Then 2 -> 3 members and AddCopy restores single-loss tolerance |

T27 (scale) adds: copies per member at 85, 100 and 128 to confirm `maxCopiesPerMember`.

## 10. Dev proof sequence (after the code lands; when and on which set is the coordinator's decision, see the note under the review decisions)

On `oms-dev-us-east-va`, synthetic test databases only (OQ-07); the real test customer (upstateproduce-test) is not part
of this proof; its move follows the SQLOP-18 rehearsal (OQ-09 answered 2026-11-24: merge k8s#642). The dev SQL pool `sql-ag-r3-16` is being set to autoscale 3..5 nodes with 24 h scale-down unneeded and
unready times and a 0.1 utilization threshold (`squiderp/infra#17`, merged to `dev`, SQLOP-20). Measured on dev: a
node is added in about 2-3 min to the Node object and Ready seconds later; its labels and taint follow 1-30 s after
Ready (3.4). Member size as in design 17 (6Gi, CPU limit 1, request 400m).

1. **2 members.** A new set `tier-so` with `members: [a, b]`, `placement: {nodeSelector: {workload: sql-ag},
   tolerations: [workload=sql-ag:NoSchedule], spread: Preferred}`, `rebalance.enabled: true`, flags
   `--allow-copy-moves --allow-planned-moves`. Six test groups with a writer each. Expect: 2 copies each, primaries
   3/3, REQUIRED 1. Record the node of each member.
2. **2 -> 3.** Append `c`. Expect: StatefulSet, pod on a node with room (with Preferred it may share node `87af57`
   with a: `MembersShareNode=True`), Joining -> Active within minutes, six AddCopy (outside a window), then with
   `rebalance-now` primaries 2/2/2. Measure each AddCopy, writer errors (expect 0), the primary moves' write outage.
3. **4th member Pending.** Append `d`. Expect: Pending, `MemberUnschedulable` with the scheduler's reason, everything
   else unaffected (T30), planner held ("member d is not Active").
4. **Autoscaler adds a node.** Expect a new node of `sql-ag-r3-16` in about 2-3 min (pool max 5), its label and
   taint within 30 s of Ready, d scheduled, Active, safe-to-evict on all four pods. Record whether any other pod landed
   on the new node before its taint (3.4 risk).
5. **Even over 4.** `rebalance-now`. 18 copies over 4 members: mean 4.5, so copies end within 4..5 and primaries
   within 1..2 (6 primaries, mean 1.5). Measure moves, durations, writer errors (0 expected), commit latency.
6. **Failure tests on dev:** T32 (operator kill at each step), T33 (target pod kill during seeding), T38 (scale-down
   wait), then T39 (drain and remove d; the node may then be removed by the autoscaler).
7. **Clean-up:** the test set and its groups are deleted with their confirmation annotations; PVCs released by hand.

Stop rules of the worker rules apply throughout (unexpected failover, a database not SYNCHRONIZED 10 min after an
action, operator crash loop, a node NotReady over 2 min).

## 11. Code plan (after review)

| Part | Files | Notes |
|---|---|---|
| API | `api/v1alpha1/sqlinstanceset_types.go`, `sqldatabasegroup_types.go`, `sqldatabasemove_types.go`, `keys.go`; CRDs regenerated | 2.1, 2.2 |
| Set controller | `internal/instanceset/validate.go`, `builder.go`, `controller.go`, `rollout.go`, `controller_rollout.go` | 2..16, placement rendering identical when unset, member phase, Joining exclusions, safe-to-evict in the template of placement sets, removal, `MemberUnschedulable`, `MembersShareNode` |
| Recorded placement | `internal/group/names.go` (`Members`), `controller.go` (bootstrap, `membershipDrift`), `logins.go`, `coordinator.go`; `internal/move/controller.go`, `cutover.go`; `internal/rg/controller.go` | 5.1, 5.2, Joining exclusions |
| Copy changes | new `internal/group/placement.go` (steps), reusing `sql.go`, `seeding.go`, ladder's guarded statements | 5.3, 5.4; T32 fault points |
| Planner | new `internal/placement` (pure), runner `internal/group/rebalance.go`, windows | 6 |
| Drain and removal | runner + set controller | 7 |
| Tests | unit (planner, steps), envtest (gates, restart at every step), `sql-integration.yml` new part `copy-move` (MoveCopy, AddCopy, abort on real SQL Server 2025) | T30-T40 in CI where they fit; T38, T41, T42 on dev |

As built (SQLOP-19 instance-set behaviour, branch `sqlop-19-members`): the three temporary rules below are removed;
a renamed or removed member is now stored and refused by the set controller, which keeps probing the members of the
last valid state, and every other controller reads members through `instanceset.EffectiveMembers` /
`ServingMembers`: the spec only once the set controller accepted that generation (Valid True with
`observedGeneration` equal to `metadata.generation`), otherwise the last valid members from status, so a spec edit
never reaches a group before the set controller has judged it (review of PR #52); a member in the spec but not in
the status is Joining. Groups take their membership from the recorded placement (PR #55) and never read the set's
member list; one rule decides where something new may go (`instanceset.Placeable`, which the groups' `MemberActive`
uses): listed by the accepted spec, not asked to drain, not Joining (a member without a status entry is Joining),
Draining or Drained; it also applies to a fixed `spec.placement.members` list at bootstrap. The drain coordinator
only reports what still holds a member and decides Drained; the rebalance planner moves primaries and copies. New replicas, a new group's primary, planned-move targets and move restores go only to
Active members (never Joining, Draining or Drained). A member is Drained only when no group lists it, no unfinished
`SQLDatabaseMove` restores onto it, and its probe shows no replica and no user database outside a group; removal
re-checks all of this in the same pass before the StatefulSet is scaled to 0, and keeps the member in status
(`removal pending`) until it holds. Removal scales the member's
StatefulSet to 0 instead of deleting it (the operator keeps no destructive verb on StatefulSets); a person may
delete the empty StatefulSet later, and the name stays in `status.removedMembers` and is never accepted again.
`status.members[].pool` stays empty (no cluster-wide Node RBAC in this step). The add-member gate compares the new
member's SQL Server product version with the other members' (probe, `SERVERPROPERTY('ProductVersion')`) and waits on
a difference. The members of a new set are Active at once; Joining is for members appended to a running set. API
rule added: `spec.scaleOut.maxMembers` may not be below the member count.

Temporary API rules (review of PR #48, coordinator 2026-11-24): until the instance-set behaviour PR is installed,
the CRD keeps three rules that the behaviour PR removes: `size(spec.members) == 3`, the transition rule
`oldSelf.all(o, self.exists(m, m.name == o.name))` on `spec.members` (no member removed or renamed by editing the
list; it still allows appends once the size rule is gone) and `!has(spec.placement)`. Without them a stored rename,
removal or fourth member would be acted on at once by the group and move controllers, which still read
`spec.members` (empty EndpointSlices, `MembershipChangeNotSupported`, invalid groups).

Order: API + recorded placement + Joining exclusions first (safe on its own: lets a set have 2..16 members with no
moves); then copy changes with real-SQL tests; then the planner and windows; then drain and removal.
