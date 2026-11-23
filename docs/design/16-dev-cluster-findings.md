# 16. Findings from the first runs of the operator on Kubernetes (SQLOP-15)

Status: findings, no code change in SQLOP-15. Date: 2026-11-18. Source: the dev-cluster kit
(`docs/dev-cluster-testing.md`) on a kind cluster in GitHub Actions: three SQL Server 2025-CU11
members (EnterpriseDeveloper, max server memory 1024 MB, 1 CPU each) on a 2-CPU / 7.9 GB runner,
six databases with the kit's load (one INSERT every 200 ms per database, 5 s statement timeout).

Runs (artifact `devcluster-kind-report` holds every number quoted here):

| Run | Commit | Operator built from | What it reached |
|---|---|---|---|
| [44231575483](https://github.com/dijarvrella/mssql-operator/actions/runs/44231575483) | ac790ea | main before eb3f8eb (5 s read timeout present) | install, groups created; cancelled to collect state |
| [44234972492](https://github.com/dijarvrella/mssql-operator/actions/runs/44234972492) | c29e7a7 | same | install and 11 tests; results partly lost to a kit bug |
| [44243759499](https://github.com/dijarvrella/mssql-operator/actions/runs/44243759499) | a3278a1 | same | install and 18 tests (11 ran, 7 skipped) |

**Every result here was taken with the operator BEFORE the read-timeout fix of main eb3f8eb (D3).**
Kind timings are from a shared 2-CPU runner and are slower and noisier than real nodes.

## D3 (fixed on main eb3f8eb): JOIN failed with "connection failed"

The operator's TDS clients set go-mssqldb's `connection timeout 5`, which applies to every read, so any
statement longer than 5 s failed; JOIN takes 8-13 s. Seen in run 44231575483 as 7 `JoinFailed ...
connection failed` events (the group retried after a minute and then joined). Fixed on main by
469f321 / 27f1882 / eb3f8eb. Still open from this finding: `sanitize` (internal/group/tds.go) reports
every non-SQL error as "connection failed", which hid that this was an i/o timeout; proposed: keep
the error class (timeout, refused, reset, TLS) in the message.

## D1: database names over 61 characters are accepted but cannot get a group

- **Measured:** a group for a 101-character database name (the CRD pattern allows up to 101) is
  Valid; CREATE AVAILABILITY GROUP for the defaulted name `AG_` + 101 characters fails with SQL
  error 19544 ("... cluster_type set to NONE or EXTERNAL, with a name that is longer than 64
  characters, is not supported"); the group stays Blocked `CreateFailed` and retries every minute.
- **Runs, sample:** 44231575483 (kit's own long group, 1 group) and 44234972492, 44243759499 (test
  N01, 1 group each): 3 of 3.
- **Not determined:** whether other places (seeding lease names, login names `oms_<db>__b`, 128-character
  SQL identifiers) have their own limits below what the CRD allows; only the AG name was hit.
- **Proposed fix:** reject at admission what cannot work: `databaseName` such that `len("AG_" +
  sanitized name) <= 64`, `spec.availabilityGroupName` max 64; or derive the default AG name as a
  truncated name plus the 6-hex hash the design already uses for collisions (design 1.1), so long
  database names stay possible. Test: N01.

## D2 (fixed by the SQLOP-5 join follow-up): the group phase stays Blocked after the Blocked condition clears

- **Measured:** five of six groups showed `phase: Blocked`, condition `Blocked=False` (reason None),
  `Ready=False` "see condition Blocked", while the primary served (endpoint set), REQUIRED was 1 and
  every replica was SYNCHRONIZED; it lasted until the run ended (20 minutes). After T03's manual
  recovery the same state appeared on three groups.
- **Runs, sample:** 44231575483 (5 groups, after transient `JoinFailed`), 44243759499 (3 groups
  after T03). Not seen in 44234972492/44243759499 installs where no JOIN failed.
- **Cause (from the code, not confirmed by a debugger):** `drive` (internal/group/controller.go)
  sets `Blocked=False` for a non-sticky reason but leaves `status.phase` as loaded from the object
  (Blocked); the status step returns early on `phase == Blocked`, so the phase is never re-derived.
- **Not determined:** whether anything acts on the phase (planned-move and rollout gates read
  conditions or the phase?): if a gate reads the phase, a stuck group would also refuse moves.
- **Proposed fix:** derive the phase from the conditions on every reconcile (reset it before the
  derivation, or have `drive` set it when it clears Blocked); envtest case: a block with a non-sticky
  reason followed by a healthy observation must end Healthy.
- **Fixed:** `drive` (`clearBlocked`) resets the phase when it clears a non-sticky Blocked condition,
  and summarize derives it from the replicas unless the same pass blocks again.
  `TestJoinFailedThenJoinedPhaseRecovers`: Blocked JoinFailed after four failed JOINs, then a JOIN
  that takes effect, ends phase Healthy with Blocked=False. The six T00 `D2` entries of
  `test/devcluster/known-failures.tsv` can go once this is on main.

## D4: the operator logs nothing about what it does

- **Measured:** the operator log of a whole install (6 groups created, joined, seeded) is 31 lines,
  all start-up messages; decisions, statements and steps are visible only as Events and status.
- **Runs, sample:** all three.
- **Not determined:** nothing further; it is a property of the code.
- **Proposed fix:** one structured log line per changing step (group, generation, step, member,
  statement kind, result, duration) and per Blocked decision; the SQL audit log of design 10.2
  criterion 5 ("never a non-forced FAILOVER") can then be checked from the log.

## D5: the SQL pods meet PodSecurity "baseline", not "restricted"

- **Measured:** the API server answers every StatefulSet write with "would violate PodSecurity
  restricted:latest: allowPrivilegeEscalation != false, unrestricted capabilities, runAsNonRoot !=
  true, seccompProfile"; the kit's SQL namespace enforces baseline so the pods run.
- **Runs, sample:** all three.
- **Not determined:** whether SQL Server 2025 (uid 10001) runs with all capabilities dropped and
  RuntimeDefault seccomp (expected yes; not tried).
- **Proposed fix:** set `runAsNonRoot: true`, `runAsUser/runAsGroup: 10001`, `seccompProfile:
  RuntimeDefault` on the pod and `allowPrivilegeEscalation: false`, `capabilities: {drop: [ALL]}` on
  the container; verify on a restricted namespace in the SQLOP-8 harness.

## D6: the smallest member the operator accepts was 2 CPU / 13 GiB Guaranteed

- **Measured (from the code, before SQLOP-18):** `maxServerMemoryMB >= 1024`, `maxServerMemoryMB <=
  memoryLimitMB - 8192`, `limits.memory >= memoryLimitMB + 4096 MiB`, requests = limits: smallest
  member 13 GiB. No node of the candidate dev cluster (d2-8, 5.77 GiB allocatable) can host one. The
  kind run needed a faked node memory size (32 GiB) to schedule the members; real use was ~1.1 GB
  each.
- **Not determined:** the smallest sizes at which the failure tests still give meaningful numbers
  (seeding speed, commit latency under load).
- **Decided 2026-11-23 by the owner, implemented in SQLOP-18.** OQ-06 (add three dev nodes?), answer
  verbatim: "sounds stupid that operator doesn’t allow you to set your own spec of memory per node
  etc." OQ-08 (confirm a reading of that answer), answer verbatim: "no but if I define a cluster just
  because operator manages it shouldn’t try to overwrite those values and bring new nodes etc. to make
  it match. it should honor the predefined cpu/memory specs". OQ-08 did not confirm the reading as
  written; the rule taken from it: the CPU/memory the user defines are taken as given; the operator
  never rewrites them, never refuses them with its own sizing rules and never asks for new or bigger
  nodes; it refuses only a value SQL Server itself cannot start with or a spec that cannot be
  scheduled (a request above its limit); the old fixed rules (13 GiB minimum, 8 GiB gap, CPU requests
  = limits) are at most an informational status line, never an action; no new dev nodes. Each member
  can have its own size. The proposal above (an `--allow-small-members` flag with
  `spec.memory.smallMember`) was not taken.
  - **Refused (spec Invalid, nothing created or changed)** only for a value SQL Server itself cannot
    start with or a spec that cannot be scheduled: `memoryLimitMB < 2048`; `maxServerMemoryMB <
    1024`; a request above its limit. The CRD refuses the first two (on `spec.memory` and on every
    `spec.members[].memory`); the controller's validation checks all three on the set-wide default
    (even when every member overrides it) and on each member's effective size. A missing container
    memory limit, a container limit close to or below `memoryLimitMB`, and `maxServerMemoryMB >
    memoryLimitMB` (SQL Server caps it) are not refused (they were until the SQLOP-18 review).
  - **Recommended (accepted, reported):** cpu and memory limits set, requests = limits for cpu and
    memory (Guaranteed QoS), `limits.memory >= memoryLimitMB + 4096 MiB`, `maxServerMemoryMB <=
    memoryLimitMB - 8192`. A
    member below any of them sets condition `SizingBelowRecommended=True`; the reason lists
    `member:Rule` pairs (rules `GuaranteedQoS`, `ResourcesSet`, `ContainerHeadroom`,
    `MaxServerMemoryGap`, for example `a:GuaranteedQoS,a:ContainerHeadroom`), the message has the
    numbers, and a Warning event `SizingBelowRecommended` is emitted when the findings change.
    Nothing else follows from it. Limits without requests count as Guaranteed (the API server
    defaults a container's missing requests to its limits).
  - **The operator never writes the size:** no mutating webhook for SQLInstanceSet, no defaulting
    code, no CRD default on `resources`, `memory` or `members[]`; the controller updates the set
    object only to add or remove its finalizer and otherwise patches `status`. It has no RBAC on
    Node objects.
  - **Per member:** `spec.members[].resources` and `spec.members[].memory` override `spec.resources`
    and `spec.memory` for that member, each as a whole block. The member's StatefulSet carries its
    effective resources; its mssql.conf (`memory.memorylimitmb`) comes from the ConfigMap key
    `mssql-<member>.conf` when it differs from the default (`mssql.conf`), and `sp_configure 'max
    server memory (MB)'` gets its effective value (re-applied for the new generation, no restart).
    A size change alters only that member's pod template, so the staged rollout restarts only that
    member, one member at a time behind the health gate and the group coordinator, as for any
    template change. A set without overrides keeps its pod templates byte for byte (no restart on
    upgrade).
  - Production keeps its Guaranteed sizing and gets `SizingBelowRecommended=False`.
  - Dev size (deploy/dev/tier), the old pair's defined spec: memory requests = limits = 6Gi,
    memorylimitmb 4608, max server memory 3584, CPU limit 1 with CPU request 400m (to schedule beside
    the old pods); members pinned by `kubernetes.io/hostname` to the three existing r3-16 dev SQL nodes
    (a 87af57, b e835dd, c 49e2e3) with toleration `workload=sql-ag:NoSchedule`. No new nodes.
  - Tests: `TestValidateSizingHardRefusals`, `TestSizingWarnings`, `TestEffectiveSizePrecedence`,
    `TestBuilderPerMemberEffectiveSize` (unit), `TestEnvMemberSizeOverride` and the CRD cases of
    `TestEnvSchemaValidation` (envtest).

## D7: commits stall for about the session timeout when a synchronous secondary disappears

Severity: **design claim contradicted** (n = 20, kind only; to be measured on real nodes before a severity is set).


- **Statement:** when one synchronous secondary of a group becomes unreachable (its pod is killed or
  its 5022 link is cut), commits on that group's primary **stall, they do not fail,** for about
  SESSION_TIMEOUT (10 s here), until SQL Server marks the replica disconnected; then commits continue
  with the remaining synchronized secondary (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1 still met).
  The client in the kit gives up after 5 s (its statement timeout), so it records one failed write and
  then acknowledged writes again: the client-seen interruption is the stall.
- **Measured:** interruption per affected database 10.30-10.88 s, **n = 20** database-events in 2
  runs and 5 faults: run 44234972492 T11b (4: 10.44, 10.55, 10.44, 10.55 s) and T11 (4 not-cut
  primaries: 10.86, 10.31, 10.31, 10.88 s); run 44243759499 T11b (4: 10.45, 10.41, 10.47, 10.33 s),
  T11 (4: 10.79, 10.61, 10.56, 10.67 s) and T03 (4: 10.43, 10.43, 10.53, 10.30 s). Only databases whose
  primary lost a synchronous partner were affected (in T11b, cut a <-> b, the two groups with primary
  on c saw nothing). No acknowledged write was lost in any of them; 0-2 timed-out writes per database
  had committed (the kit counts these as "committed without acknowledgement", allowed).
- **Not determined:** the stall with another SESSION_TIMEOUT (5 s, 15 s); whether a clean pod
  shutdown (endpoint closes, TCP reset) stalls less than a kill or a cut (all five faults here were
  hard); behaviour under heavier write load; whether the 0.3-0.9 s above 10 s is SQL Server or the
  kit's sampling (200 ms writes, backoff).
- **Design impact:** design section 4.1 ("secondary on X: status only ... writes are not affected")
  and T03's expectation ("groups with a secondary there see no write error") do not hold as written;
  a note in 4.1 points here. The decision (accept a ~10 s pause for every group with a replica on a
  lost member, lower `failover.sessionTimeoutSeconds`, or something else) is the owner's.
  `failover.sessionTimeoutSeconds` was accepted but not read until SQLOP-18; it is now applied at
  CREATE / ADD REPLICA and corrected on the primary (design 4.5, "Session timeout"), so the 5 s and
  15 s runs below can be made by changing the set's spec.
- **Next run must capture:** commit latency per write (not only failures: log the duration of every
  acknowledged write), `sys.dm_hadr_availability_replica_states.connected_state_desc` and
  `last_connect_error_*` per replica from the primary every 500 ms, and the same fault with
  SESSION_TIMEOUT 5 and 15.

## D8: after the manual recovery a secondary stayed NOT SYNCHRONIZING

- **Measured:** T03 (pod of member a killed, grace 0) left a's three groups Blocked `NoPrimary` with
  the address withdrawn, as design 13.4 says. The kit then ran the manual recovery: FORCE_FAILOVER
  _ALLOW_DATA_LOSS on c, then SET (ROLE = SECONDARY) where RESOLVING and SET HADR RESUME on the others,
  once, right after the promotion. 15 minutes later kit-alpha showed primary c, a SYNCHRONIZED, b
  `NOT SYNCHRONIZING` with lastHardenedLSN 0, and the group never became protected (and D2 kept the
  phase Blocked). The operator's Blocked message had named b, not c (b and c had the same
  last_hardened_lsn, 48000002803200001); the kit took the other one of the tie.
- **Runs, sample:** 44243759499, 3 groups after one fault (state of the other two not recorded in
  detail).
- **Not determined:** the cause. Candidates: RESUME sent before b saw c as the new primary;
  b suspended with a reason that RESUME does not clear (for example after the forced failover's new
  recovery fork); the tie (promoting c while the message named b) making no difference or a difference.
- **Next run must capture:** from EVERY replica's own view and from the primary's view, every
  10 s for 5 minutes after the recovery: `sys.dm_hadr_database_replica_states` (synchronization_state,
  is_suspended, suspend_reason_desc, last_hardened_lsn, recovery_lsn, truncation_lsn) and
  `sys.dm_hadr_availability_replica_states` (role, connected_state, last_connect_error_*); the
  operator's conditions and Events over time (the kit samples them every 2 s); the SQL error log of b.
  The kit now follows the member the operator's message names and repeats RESUME for 60 s, so the
  next run also tells whether either change matters.
- **Proposed fix:** none until the cause is known; at least the operator should report a joined
  secondary that stays NOT SYNCHRONIZING / suspended (with the suspend reason) as a condition, since
  the group is unprotected.

## D9: writes resumed 50-90 s after a cut HADR link came back

Severity: Medium (n = 4, kind only).


- **Measured:** T11 cut member a's 5022 traffic to and from b and c for 60-61 s (iptables in a's
  network namespace). The databases whose primary is on a (REQUIRED 1, both partners gone) stopped
  committing for the whole cut, as expected, but resumed only well after the links were back: total
  interruption 113.7 s and 152.2 s (run 44234972492), 140.0 s and 150.0 s (run 44243759499); n = 4
  database-events in 2 runs, i.e. 50-90 s after the cut ended.
- **Not determined:** the cause. Candidates: SQL Server's reconnect back-off on the mirroring
  endpoint; the kit's client (5 s statement timeout, 2 s back-off) waiting on stuck connections; the
  operator (no step logged, D4).
- **Next run must capture:** both views of every replica (as D8) every 2 s from the cut until 2
  minutes after it ends, including `connected_state_desc` and `last_connect_error_timestamp`; the
  SQL error logs of all three members for the window; per-write latency from the client; the
  operator's conditions over time.
- **Proposed fix:** none until the cause is known.

## D10 (legacy controller, reported only): the active-seeding check queries a column the view does not have

`internal/sqlutil/agscripts.go` `ActiveAutomaticSeedingSQL` (used by the legacy
`SQLServerAvailabilityGroup` controller to hold SET ROLE during a seed) selects
`internal_state_desc` from `sys.dm_hadr_automatic_seeding`, which has no such column (it is in
`sys.dm_hadr_physical_seeding_stats`; the automatic seeding view has `current_state`). The query
should then fail every time and `activeAutomaticSeeding` returns nil: the check never holds anything.
Found while reviewing PR #35 (SQLOP-6) by reading only; not run, not changed.

## What the runs did not cover

T01, T03P, LG01, T03b, T06, T20, T21, RG01, T16 on a real volume, and any real cluster. T03 and every
test after it in run 44243759499 must be re-run with the operator of main eb3f8eb or later (D3 fix):
T03, T06, T20, T21, RG01, T03b, T01, LG01. The passing results (T00, NP01, T02, T08, T13) should be
re-run with it too, since JOIN and seeding timings change.
