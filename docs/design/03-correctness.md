# 3. Correctness: at most one writable primary per database

## 3.1 The rule

> A database may have committed writes on at most one replica per generation, and a replica is promoted
> only if it provably holds every write that was ever acknowledged to a client.

It rests on four mechanisms, each of which is checkable:

1. **Commit needs a partner (SQL Server enforces it).** Steady state `REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1`.
   In synchronous-commit mode the primary waits for every SYNCHRONIZED synchronous secondary to harden the
   log; REQUIRED sets the minimum below which commits are refused: "If the minimum number of replicas
   isn't available, then commits on the primary fail." [verified: ALTER AVAILABILITY GROUP reference]
2. **Promotable set (operator records it).** `status.replicas[].promotable` is true only for a replica that
   has been SYNCHRONIZED under REQUIRED >= 1 continuously since the last generation change. Anything
   that could make it miss a commit (disconnect, seeding, REQUIRED lowered to 0, suspend) sets it false
   in the same status write that precedes the action.
3. **Generation lease (API server enforces it).** Before any role or membership change the operator writes
   `status.generation = g+1` and `status.transition` with an update conditioned on the object's
   `resourceVersion`. If the write fails (conflict, API unreachable, not leader) no SQL statement is sent.
   One writer per group per generation, even if two operator processes ever run.
4. **A restarted replica never promotes itself.** `CLUSTER_TYPE = EXTERNAL`: after a restart a replica is
   RESOLVING until the cluster manager sets its role [verified: v0.46 relies on it,
   `sqlserveravailabilitygroup_controller.go:236-250`; incident 2026-10-01: "restarting the old primary is
   what demoted it"]. With `CLUSTER_TYPE = NONE` a recovered old primary "will assume the primary role"
   [verified: planned manual failover doc], which is why NONE is not used.

The operator is the only component that issues role-changing statements. It runs with leader election
(controller-runtime Lease, 15 s lease / 10 s renew / 2 s retry), and the generation write is the
per-database guard on top, so a deposed leader that still has a request in flight cannot act on stale
state: its conditional status write fails first.

## 3.2 REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT

### Main case: three synchronous replicas (Enterprise, default)

One primary and two synchronous secondaries, one replica per member. A commit is acknowledged when every
secondary that is currently SYNCHRONIZED has hardened it; a secondary that stops responding is marked
NOT SYNCHRONIZING after the session timeout (10 s) and is no longer waited for [verified: ALTER AVAILABILITY
GROUP reference]. REQUIRED decides how few synchronized secondaries are still enough.

| Value | All 3 up | One secondary out (e.g. a node lost) | Both secondaries out | Primary lost: can automatic failover lose committed data? |
|---|---|---|---|---|
| 0 | writes OK | writes OK | **writes continue on the primary alone** (one copy) | **Yes**, if the primary was committing alone and then dies, or is cut off while still serving some clients |
| **1 (recommended)** | writes OK | **writes OK** (the other secondary carries every commit) | writes fail until a secondary returns or the operator lowers the value (it does, after marking both lost copies not promotable: ~15-30 s pause [estimate], then one copy) | **No**, provided the promoted secondary has the highest hardened LSN of all promotable secondaries (rule below) |
| 2 | writes OK | **writes fail** on every group whose secondary was on the lost node, about 2/3 of all groups after one node loss, until the value is lowered | writes fail | No; any synchronized secondary is complete |

Microsoft's table for three synchronous replicas on EXTERNAL groups gives the same picture: value 1 is the
default, "primary outage: automatic failover, new primary is R/W"; value 2 makes the primary unavailable
while any secondary is out [verified: HA and data protection doc].

**Recommendation: 1.** Cost in write availability:
- With three members up: none beyond synchronous commit itself. Commit latency is that of the slower of the
  two synchronized secondaries [estimate; T18 measures it against today's two-replica latency].
- One member lost or restarting (node death, drain, image upgrade): no write impact on any group; every
  group still has a promotable synchronous secondary. This is the property the owner asked for.
- Two members lost at the same time: groups whose primary is on the last member pause writes about
  15-30 s, then run on one copy (Exposed) until a member returns; groups whose primary was on a lost member
  wait for a human (no complete copy is reachable to promote), see P3.
- Value 2 would turn every single-node event into a write pause for about two thirds of the tenants, and
  value 0 gives up the no-loss guarantee; neither is used.

Promotion rule with value 1: a secondary that dropped out a few seconds before the primary died may still
believe it is SYNCHRONIZED while the primary went on committing with the other secondary. So the operator
reads `last_hardened_lsn` on **every** promotable secondary and promotes the highest. If a promotable
secondary does not answer, no automatic promotion (Pacemaker's rule: `total - required` replicas must answer
the pre-promote check [verified: HA doc]). A secondary already marked `promotable: false` (observed out
earlier, generation bumped) does not need to answer, because every commit since then was hardened by the
remaining one.

Lowering to 0 (both secondaries lost): the operator (a) marks both lost secondaries `promotable: false`
(generation +1), and only after that write succeeds (b) sets the value to 0 on the primary. The group is
then **Exposed** (one copy). When a secondary is SYNCHRONIZED again: value back to 1, then mark it promotable
(in that order).

### Secondary mode: two replicas (Standard basic groups; Enterprise with `replicas: 2`)

| Value | Primary keeps writing when the standby is lost? | Automatic failover can lose committed data? | Split brain with committed writes on both sides possible? |
|---|---|---|---|
| 0 (today's live value on OMS_AG) | Yes, alone, after the session timeout (10 s) | **Yes.** The primary commits alone once it marks the standby NOT SYNCHRONIZED; the standby does not know and still looks failover-ready. | **Yes**, if the primary is cut off from the standby and the operator but alive for some clients. |
| 1 | No. Commits fail until the standby returns or the operator lowers the value. | **No.** Every acknowledged commit is on the standby. | **No.** Once the standby is promoted it no longer hardens log for the old primary, so the old primary cannot commit. |

Microsoft: two synchronous replicas with value 1 give "no data loss", and a secondary outage makes the primary
reject writes [verified: HA doc]. The operator uses 1 and handles a lost standby exactly as the
"both secondaries out" case above (mark not promotable, then 0, Exposed). With two replicas the write fence is
complete without the instance fence (P4c below); with three it is not, because the old primary can keep
committing with the other secondary.

## 3.3 Promotion preconditions (all must hold)

```
P1 leader:      this process holds the operator leader Lease
P2 generation:  conditional status write of generation g+1 with transition{to: T} succeeded
P3 candidate:   T.promotable == true in generation g
                AND T.sequence_number == status.sequenceNumber (equal; higher => Blocked, human)
                AND T has the max last_hardened_lsn of all promotable secondaries, all of which answered
P4 old primary: one of
   (a) demoted: old primary reachable and its group role is RESOLVING or SECONDARY (after OFFLINE), or
   (b) stopped: pod deleted and its container reported terminated by the kubelet; or Node object deleted;
       or the fence Lease of that member expired >= leaseDuration + safetyMargin ago and is not renewed, or
   (c) two-replica groups only (Standard mode): the old primary had REQUIRED >= 1 in generation g and T is its only
       data partner. (Write fence by construction, 3.2. Stale reads on old sessions remain possible until (a) or (b).)
P5 not blocked: status condition Blocked is False
```

If P3 fails the group goes to `Blocked` and the operator does nothing more for it. A human can force
with data loss by annotating `sqlop.digitaldisruptors.tech/force-promote: "<member>/<generation>"`; the operator
then records the loss window (LSN difference) in an Event.

## 3.4 Fencing

Two layers, independent of each other:

1. **Instance fence (required for every unplanned promotion in the default three-replica mode).** A `fence-agent` sidecar in each SQL pod:
   - Renews Lease `sqlop-fence-<pod>` in `sqlop` every 3 s (duration 15 s).
   - Serves `GET /peer` on port 8090 to other members: "can you renew your lease?".
   - If it cannot renew for 10 s, it asks its peers. If any peer answers "I can renew" (API is up, I am
     the isolated one), or no peer answers at all (I am fully isolated), it sends SIGKILL to `sqlservr`
     and keeps the container from restarting it until its own lease renews again. If a peer answers
     "I cannot renew either" (API server down for everyone), it does nothing: no promotion can happen
     while the API server is down, because P2 cannot be satisfied.
   - It arms only after its first successful renewal after pod start, so a broken network rule at start
     cannot kill SQL in a loop.
   - The operator treats a member as stopped (P4b) only when its Lease `renewTime` is older than
     `leaseDuration + safetyMargin` = 20 s by the API server's clock (no cross-node clock comparison:
     the operator measures elapsed time since it last saw `renewTime` change, with its own monotonic clock).
2. **SQL-level write fence (two-replica groups, Standard mode).** REQUIRED = 1 plus promotion of the only
   partner (3.2). Needs no extra component; the instance fence then only bounds stale reads.
3. **Also for three replicas:** after the promotion the remaining secondary is resumed against the new
   primary, so the old primary has no synchronized partner left and REQUIRED = 1 refuses its commits even if
   the fence acted late. This is a second line, not a replacement for P4.

v0.46 has no fencing; its single operator pod is the only arbiter and nothing stops a deposed primary
(`reference_sql_operator_facts.md`). Microsoft's Pacemaker setup uses STONITH and the sequence-number
pre-promote check for the same purpose [verified: HA doc].

## 3.5 Planned failover sequence (one group, both editions)

Statement prefix for every cluster-manager statement: `EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes';`
in the same batch [verified: v0.46 `internal/sqlutil/agscripts.go:84`; upstream `docs/LESSONS.md` L14].

```mermaid
sequenceDiagram
  participant Op as operator
  participant API as API server
  participant Old as old primary (b)
  participant New as target (c)
  participant Third as third replica (a)
  Op->>API: status gen g+1, transition Planned b->c (conditional on resourceVersion)
  Op->>New: check SYNCHRONIZED, REQUIRED=1, sequence_number equal
  Op->>API: EndpointSlice endpoints = []
  Op->>Old: ALTER AVAILABILITY GROUP [ag] OFFLINE
  Op->>Old: verify role RESOLVING (group no longer PRIMARY)
  Op->>New: ALTER AVAILABILITY GROUP [ag] FORCE_FAILOVER_ALLOW_DATA_LOSS
  Op->>Old: ALTER AVAILABILITY GROUP [ag] SET (ROLE = SECONDARY)
  Op->>Old: ALTER DATABASE [db] SET HADR RESUME
  Op->>Third: (3 replicas) SET (ROLE = SECONDARY) if RESOLVING, then SET HADR RESUME
  Op->>New: wait ONLINE + READ_WRITE, record sequence_number
  Op->>API: EndpointSlice endpoints = [c]
  Op->>API: status primary=c, transition=null, sequenceNumber
```

Notes:
- Target choice with three replicas: the preferred or requested member, provided it is SYNCHRONIZED; the
  third replica must also be SYNCHRONIZED or already marked not promotable, so no complete copy is left behind.
- This is Microsoft's documented manual failover without data loss for groups without a cluster manager
  (REQUIRED 1, OFFLINE on the primary, FORCE_FAILOVER on the target, SET ROLE = SECONDARY on the old
  primary, RESUME) [verified: planned manual failover doc]. For EXTERNAL groups the same statements with the
  session-context prefix are what a cluster manager would do; that equivalence is [unverified] and is test T01.
- `FORCE_FAILOVER_ALLOW_DATA_LOSS` loses nothing here: with REQUIRED 1 and the old primary OFFLINE,
  every committed transaction is already hardened on the target. The operator still logs the
  `last_hardened_lsn` of both sides before and after.
- OFFLINE on a group with one database is expected to return in seconds. v0.46 notes an OFFLINE that hung
  for minutes on a 30-database group in a broken state (`project_oms_ag_fts_and_failover_lessons_oct2026.md`);
  T01/T02 measure it and the operator times out after 60 s, leaving the group Blocked with the endpoint
  empty only if the old primary is still PRIMARY (then it restores the endpoint to the old primary: no
  role change happened).
- The non-forced `ALTER AVAILABILITY GROUP ... FAILOVER` is never sent. On EXTERNAL groups it promoted the
  target without demoting the old primary (incident 2026-10-01). v0.46 sends it from the preStop hook
  (`internal/controller/ag_helpers.go:94-96`) and from automatic failover (`sqlserveravailabilitygroup_controller.go:2639-2640`).

### 3.5.1 As built (SQLOP-5): the promotion rule after OFFLINE, and its limits

The decision to promote the target after OFFLINE rests on two things only:

1. **The fresh check immediately before every OFFLINE** (also when a restarted operator resends it):
   the old primary is observed PRIMARY; the target is a placement member with its endpoint
   configured, seen by the primary as connected, SYNCHRONIZED and not suspended; REQUIRED >= 1 is in
   effect on the primary; both report the same sequence number. The other SYNCHRONIZED secondaries
   at that moment are recorded as candidates.
2. **A secondary-to-secondary comparison after OFFLINE**: the target's own `last_hardened_lsn`
   (`sys.dm_hadr_database_replica_states`, `is_local = 1`) must be readable and not lower than that of
   any candidate. A candidate that cannot be read or is ahead keeps the move waiting; after 60 s from
   the step start it blocks (`TargetBehind`) with nothing promoted.

The old primary's own values are **evidence only**: its `end_of_log_lsn` and `last_hardened_lsn` are
recorded in `status.transition.evidence` and an Event, NULL recorded as NULL, and never decide. Reason:
on a synchronous-commit primary `last_hardened_lsn` is documented as the minimum across the
secondaries rather than the primary's own end of log, and its value on a replica that has just gone
RESOLVING is undocumented. The old primary must, however, be **observed** out of PRIMARY (RESOLVING or
SECONDARY) before anything is promoted; if it cannot be read after OFFLINE, nothing is promoted
(`OldPrimaryUnobserved`), because OFFLINE may not have taken effect.

Limits, stated plainly: (a) the protection against losing commits is synchronous commit with REQUIRED
>= 1 plus a target that was SYNCHRONIZED immediately before OFFLINE; nothing compares the target with
the old primary's own log end. (b) Between the check and OFFLINE (one statement, sub-second) the
target could drop out of SYNCHRONIZED; with three replicas and REQUIRED = 1 the primary could then
commit with only the third replica, and that third replica is a candidate, so the comparison catches
it if the third replica is readable; with two replicas a drop makes the primary stop committing
(REQUIRED = 1 cannot be met). (c) Whether `last_hardened_lsn` on two secondaries is comparable
byte-for-byte right after OFFLINE, and what the old primary reports when RESOLVING, is settled only by
the first real run: the T01 test records every member's role, `last_hardened_lsn` and `end_of_log_lsn`
(and the primary's view of each replica) at every step.

## 3.6 Unplanned failover sequence (primary member dead or unreachable)

Detection, per member, by the operator's instance poller (one TDS connection per member, every 2 s):
1. 3 consecutive failed probes (connect + one batch, 3 s timeout) => member **Suspect** (6-9 s).
2. Cross-check through the peers: for each group whose primary is on the suspect member, every secondary's
   `sys.dm_hadr_availability_replica_states.connected_state_desc` for the suspect member. If any secondary
   still sees it CONNECTED, the primary can still commit and the problem is a path, not the instance: no
   failover, condition `OperatorReachability=False` or `PeerLinks=False`, alert. If all reachable
   secondaries see DISCONNECTED (after the 10 s session timeout), continue. If the operator reaches no
   member at all, it does nothing (it is the isolated one).
3. For each affected group, in parallel up to `maxParallelRoleChanges` per target member:
   1. Status write gen g+1, `transition{kind: Unplanned, from, to}`, old primary `promotable: false`; on
      conflict skip the group.
   2. EndpointSlice emptied.
   3. Check P3 and P4. Default (3 replicas): wait for P4a/P4b (fence lease expired, ~20 s after the last
      renewal; usually overlapping detection) and read `last_hardened_lsn` on both secondaries; the target is
      the higher one. Standard mode (2 replicas): P4c holds.
   4. On target: `FORCE_FAILOVER_ALLOW_DATA_LOSS`.
   5. Default (3 replicas): on the other secondary `ALTER DATABASE [db] SET HADR RESUME` (data movement is
      suspended after a forced failover) and, if it shows RESOLVING, `SET (ROLE = SECONDARY)`; REQUIRED stays 1
      and is satisfied by it. Standard mode: on the new primary
      `SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 0)`; phase Exposed.
   6. Wait ONLINE + READ_WRITE (timeout 120 s). EndpointSlice -> target. Status primary, transition null.
4. Groups whose **secondary** was on the dead member: default (3 replicas): status write `promotable: false`
   and `connected: false` for that replica; no SQL change, writes continue with the other secondary.
   Standard mode: the same status write, then REQUIRED 0 on the primary (Exposed).

[unverified] Whether a target promoted with FORCE_FAILOVER accepts writes right away or waits for the old
primary to return. On 2026-11-10 a non-forced FAILOVER on the two-replica OMS_AG with REQUIRED 1 left the new
primary unusable until the old one reconnected (~123 s), and lowering REQUIRED to 0 during the wait did not
end it (`project_oms_ag_fts_and_failover_lessons_oct2026.md`). For three synchronous replicas with REQUIRED 1
Microsoft states "automatic failover, new primary is R/W" (one secondary remains), while for two replicas it
says the new primary "rejects all connections until former primary recovers" [verified: HA doc]. So the
three-replica default is expected to be writable at once once the remaining secondary is resumed
[estimate]. Test T03 measures it in both modes; for two-replica groups it compares:
- U1: FORCE_FAILOVER, then REQUIRED 0 on the new primary.
- U2: FORCE_FAILOVER, then `REMOVE REPLICA ON N'<old>'`, then REQUIRED 0 (Microsoft's documented
  forced-failover follow-up for groups without a cluster manager [verified]). The old replica then needs a
  re-add and catch-up or re-seed when it returns (section 4.4).
- U3 (fallback if both leave the database unavailable): U2 followed by an immediate re-add of a replica on
  the third member with automatic seeding.
If the three-replica case also waits for the old primary, U2 applies there too (remove the dead replica, keep
REQUIRED 1 with the remaining secondary).

## 3.7 The epoch trap and the non-demoting FAILOVER, avoided by construction

- The trap needs two replicas that both believe they are PRIMARY, with the promoted one ahead in
  `sequence_number`; the higher one then refuses `SET (ROLE = SECONDARY)` with a misleading 41104
  (incident 2026-10-01). It arose from `FAILOVER` on the target while the old primary stayed PRIMARY.
- This design never promotes while the old primary is PRIMARY and reachable: planned moves take it OFFLINE
  first (3.5); unplanned moves promote only when it is unreachable from operator and peers.
- When an old primary comes back still PRIMARY (unplanned case), the operator: reads `sequence_number` on
  both; if the returning replica's is lower than the generation holder's, issues `OFFLINE` on it (per-group,
  PRIMARY -> RESOLVING, upstream lesson L13), then `SET (ROLE = SECONDARY)`, then `RESUME`. If the returning
  replica's sequence number is **higher** or equal and it claims PRIMARY, the group goes Blocked: that state
  cannot come from this design and a human looks.
- With U2, the returning replica is no longer a member; the operator runs `DROP AVAILABILITY GROUP [ag]` on it
  and handles the left-behind database copy (section 4.4, stale copy rule).
- The HADR endpoint is never restarted on a member that holds a primary. v0.46 restarts endpoints on both
  sides when it sees 41104 (`sqlserveravailabilitygroup_controller.go:1877-1950`, `internal/sqlutil/agscripts.go:185-197`).
  The endpoint is shared by every group on the instance [verified: prerequisites doc], so on a shared
  instance that stops replication for all ~57-85 groups for 3 s and, with REQUIRED 1, stalls their writes.
  Our escalation for a stuck group is per group: OFFLINE + SET ROLE, then REMOVE/re-add the replica. An
  endpoint restart is allowed only on a member with zero primaries (drain first), once per 10 minutes.

## 3.8 Network splits

| Split | What SQL does | What the operator does | Outcome |
|---|---|---|---|
| Member a cut off from b and c, still reaches API and operator | a's primaries: commits fail after 10 s (REQUIRED 1). b, c see a DISCONNECTED. | Probes to a succeed, peers report a DISCONNECTED. Fails over a's primaries (peers' view decides; a is reachable, so P4a: OFFLINE on a first). Groups with a secondary on a keep writing with their other secondary (Standard mode: Exposed). | Writes back on b/c in ~30-60 s [estimate]. a's fence agent reaches the API, so no self-kill. |
| Member a cut off from b only (a-c and b-c fine) | a's primaries keep committing with c. b's copies of those groups stop receiving log. | Peers disagree (c sees a CONNECTED): no failover. b's replicas of a-primary groups marked not promotable; a's replicas of b-primary groups likewise. Condition `PeerLinks=False`. | No customer impact; each affected group runs with one synchronous secondary until the link returns. |
| Member a cut off from the API server only | Replication fine. | a's Lease stops renewing. a's agent asks peers; they can renew; a self-fences (SIGKILL sqlservr). Operator then sees a dead and fails over. | A false failover of a's primaries, but no split brain. Accepted cost; alternative (no self-fence) would allow a stale-reads window in 3-replica mode. |
| Operator cut off from a only | Replication fine. | Probes fail; peers report CONNECTED -> no failover, `OperatorReachability=False`, alert. | No customer impact. |
| a fully isolated (no API, no peers, no operator) | a's commits fail after 10 s. | Peers report DISCONNECTED -> failover. a's agent cannot renew, cannot reach peers -> self-fence. | Same as node death. |
| Asymmetric (a -> b works, b -> a dropped) | Mirroring sessions break; treated as disconnected. | As the first row. | T15 checks. |
| API server down for everyone | Replication fine; nothing changes roles. | Leader Lease lost; operator stops acting (P1, P2 fail). Agents see peers also failing -> no self-fence. | Customers unaffected unless a member also dies; then no automatic failover until the API returns. Accepted. |
| Operator down (crash, rollout, node) | SQL keeps running; REQUIRED 1 keeps data safe. | Nothing acts. On restart the new leader reads every `transition` left non-null and resumes or rolls back each from its recorded step (all steps idempotent). | No automatic failover while the operator is down. Run the operator with 2 replicas (one leader) on non-SQL nodes to keep that window to the leader lease (~15 s). |

## 3.9 Residual risks (honest list)

1. **Stale reads.** Sessions already connected to a cut-off old primary may read data that is seconds old
   until the fence acts or the instance dies (~20 s). Writes are safe.
2. **Exposed periods.** While REQUIRED is 0 the group has one copy; losing it loses everything since the last
   log backup (at most 15 min). In the default three-replica mode this happens only when two members are out
   at once, or while a new group seeds its first secondary. Standard mode has such periods after every
   single member loss, drain or upgrade (section 7).
3. **[unverified] SQL behaviour this design depends on**: OFFLINE + FORCE_FAILOVER + SET ROLE on EXTERNAL
   groups (T01), write availability after a forced failover with REQUIRED 1 (T03), 57-85 groups on one
   instance (T27), basic groups on EXTERNAL with Standard edition on Linux (T28). If any fails, the design
   changes before production.
4. **Operator bugs.** The rule is only as good as the code. Mitigation: the state machine is small and
   table-driven (section 9), every transition step is a crash point in T08, and the generation write makes
   a second actor harmless.
5. **API server as a dependency for failover.** No automatic failover while it is down. Customers keep
   running on whatever primaries exist.
6. **Clock and timing.** The fence relies on the agent killing SQL within 10 s of losing the lease and the
   operator waiting 20 s. A paused node (VM freeze) that resumes after 25 s could serve stale reads for a
   moment before its agent notices. Writes are still fenced by REQUIRED (2 replicas) or by the peers having
   moved on (3 replicas: the other secondary was told SET ROLE = SECONDARY to the new primary).
