# 3. Correctness: at most one writable primary per database

## 3.1 The rule

> A database may have committed writes on at most one replica per generation, and a replica is promoted
> only if it provably holds every write that was ever acknowledged to a client.

It rests on four mechanisms, each of which is checkable:

1. **Commit needs a partner (SQL Server enforces it).** Steady state `REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1`.
   A commit on the primary succeeds only after a synchronous secondary hardened the log. "If the minimum
   number of replicas isn't available, then commits on the primary fail."
   [verified: ALTER AVAILABILITY GROUP reference]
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

### Two replicas (Standard always; Enterprise when `replicas: 2`)

| Value | Primary keeps writing when the standby is lost? | Automatic failover can lose committed data? | Split brain with committed writes on both sides possible? |
|---|---|---|---|
| 0 (today's live value) | Yes, alone, after the session timeout (10 s) | **Yes.** The primary commits alone once it marks the standby NOT SYNCHRONIZED; the standby does not know and still looks failover-ready. Promoting it loses those commits. | **Yes**, if the primary is cut off from the standby and the operator but alive for some clients: it keeps committing while the standby is promoted. |
| 1 (this design, steady state) | No. Commits fail until the standby returns or the operator lowers the value. | **No.** Every acknowledged commit is on the standby. | **No.** Once the standby is promoted it no longer hardens log for the old primary, so the old primary cannot commit. |

Microsoft's tables for EXTERNAL groups say the same: two synchronous replicas with value 1 give
"no data loss", and the price is that a secondary outage makes the primary reject writes
[verified: HA and data protection doc]. Pacemaker uses 1 by default for two replicas.

Consequence handled by the operator: with value 1 a lost standby blocks writes. The operator then
(a) marks the lost standby `promotable: false` (generation +1), and only after that write succeeds
(b) sets the value to 0 on the primary. The group is then **Exposed** (one copy). This keeps safety:
the only replica that could ever be promoted instead (the lost standby) is excluded before the primary
starts committing alone. When a standby is SYNCHRONIZED again, the operator sets the value back to 1 and
then marks the standby promotable (in that order).

### Three replicas (Enterprise, `replicas: 3`)

Value 1: a commit is on the primary and at least one of the two secondaries. Losing one secondary does not
block writes. On primary loss, a single secondary may miss commits that only the other one hardened.
Rules:
- Promote only after reading `last_hardened_lsn` of the database on **both** surviving secondaries and
  picking the higher. If only one secondary answers, do not promote automatically (Pacemaker's rule:
  `total - required` replicas must answer the pre-promote check [verified: HA doc]).
- The old primary must be fenced (3.4) before promotion, because with value 1 it can keep committing with
  the other secondary if only the operator's path to it is broken.

Value 2: every secondary must harden; any secondary loss blocks writes. Not used.

## 3.3 Promotion preconditions (all must hold)

```
P1 leader:      this process holds the operator leader Lease
P2 generation:  conditional status write of generation g+1 with transition{to: T} succeeded
P3 candidate:   T.promotable == true in generation g
                AND T.sequence_number == status.sequenceNumber (equal; higher => Blocked, human)
                AND (3 replicas) T has the max last_hardened_lsn of all surviving secondaries, all of which answered
P4 old primary: one of
   (a) demoted: old primary reachable and its group role is RESOLVING or SECONDARY (after OFFLINE), or
   (b) stopped: pod deleted and its container reported terminated by the kubelet; or Node object deleted;
       or the fence Lease of that member expired >= leaseDuration + safetyMargin ago and is not renewed, or
   (c) Standard only (2 replicas): the old primary had REQUIRED >= 1 in generation g and T is its only
       data partner. (Write fence by construction, 3.2. Stale reads on old sessions remain possible until (a) or (b).)
P5 not blocked: status condition Blocked is False
```

If P3 fails the group goes to `Blocked` and the operator does nothing more for it. A human can force
with data loss by annotating `sqlop.squiderp.net/force-promote: "<member>/<generation>"`; the operator
then records the loss window (LSN difference) in an Event.

## 3.4 Fencing

Two layers, independent of each other:

1. **SQL-level write fence (both editions, 2 replicas).** REQUIRED = 1 plus promotion of the partner
   (3.2). Needs no extra component.
2. **Instance fence (all cases, required for 3 replicas).** A `fence-agent` sidecar in each SQL pod:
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
  Op->>API: status gen g+1, transition Planned b->c (conditional on resourceVersion)
  Op->>New: check SYNCHRONIZED, REQUIRED=1, sequence_number equal
  Op->>API: EndpointSlice endpoints = []
  Op->>Old: ALTER AVAILABILITY GROUP [ag] OFFLINE
  Op->>Old: verify role RESOLVING (group no longer PRIMARY)
  Op->>New: ALTER AVAILABILITY GROUP [ag] FORCE_FAILOVER_ALLOW_DATA_LOSS
  Op->>Old: ALTER AVAILABILITY GROUP [ag] SET (ROLE = SECONDARY)
  Op->>Old: ALTER DATABASE [db] SET HADR RESUME
  Op->>New: wait ONLINE + READ_WRITE, record sequence_number
  Op->>API: EndpointSlice endpoints = [c]
  Op->>API: status primary=c, transition=null, sequenceNumber
```

Notes:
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

## 3.6 Unplanned failover sequence (primary member dead or unreachable)

Detection, per member, by the operator's instance poller (one TDS connection per member, every 2 s):
1. 3 consecutive failed probes (connect + one batch, 3 s timeout) => member **Suspect** (6-9 s).
2. Cross-check through the peers: for each group whose primary is on the suspect member, the standby's
   `sys.dm_hadr_availability_replica_states.connected_state_desc` for the suspect member. If the peers
   still see it CONNECTED, the problem is the operator's path, not the instance: no failover, condition
   `OperatorReachability=False`, alert. If the peers see DISCONNECTED (after the 10 s session timeout) or
   the peers are unreachable too, continue.
3. For each affected group, in parallel up to `maxParallelRoleChanges` per target member:
   1. Status write gen g+1, `transition{kind: Unplanned, from, to}`; on conflict skip the group.
   2. EndpointSlice emptied.
   3. Check P3 and P4. Standard: P4c holds. Enterprise: wait for P4a/P4b (fence lease expiry, ~20 s after
      the last renewal) and require both secondaries to answer.
   4. On target: `FORCE_FAILOVER_ALLOW_DATA_LOSS`.
   5. Standard: status write marking the old primary `promotable: false`, then on the new primary
      `SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 0)`; phase Exposed.
      Enterprise: on the remaining secondary `ALTER DATABASE [db] SET HADR RESUME` if suspended; REQUIRED stays 1.
   6. Wait ONLINE + READ_WRITE (timeout 120 s). EndpointSlice -> target. Status primary, transition null.
4. Groups whose **standby** was on the dead member (Standard only): status write `promotable: false` for
   that replica, then REQUIRED 0 on the primary. Writes resume. Enterprise: nothing to do.

[unverified] Whether a target promoted with FORCE_FAILOVER while REQUIRED was 1 accepts writes right away
or waits for the old primary to return. On 2026-11-10 a non-forced FAILOVER with REQUIRED 1 left the new
primary unusable until the old one reconnected (~123 s), and lowering REQUIRED to 0 during the wait did not
end it (`project_oms_ag_fts_and_failover_lessons_oct2026.md`). Microsoft's table for two replicas with
REQUIRED 1 says "new primary rejects all connections until former primary recovers" (Pacemaker's automatic
FAILOVER) [verified: HA doc]. Test T03 measures three variants and the implementation uses the fastest
correct one:
- U1: FORCE_FAILOVER, then REQUIRED 0 on the new primary.
- U2: FORCE_FAILOVER, then `REMOVE REPLICA ON N'<old>'`, then REQUIRED 0 (Microsoft's documented
  forced-failover follow-up for groups without a cluster manager [verified]). The old replica then needs a
  re-add and catch-up or re-seed when it returns (section 4.4).
- U3 (fallback if both leave the database unavailable): U2 followed by an immediate re-add of a replica on
  the third member with automatic seeding (Standard re-protection, section 4.4).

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
| Member a cut off from b and c, still reaches API and operator | a's primaries: commits fail after 10 s (REQUIRED 1). b, c see a DISCONNECTED. | Probes to a succeed, peers report a DISCONNECTED. Fails over a's primaries (peers' view decides; a is reachable, so P4a: OFFLINE on a first). Standard: groups with standby on a go Exposed. | Writes back on b/c in ~30-60 s [estimate]. a's fence agent reaches the API, so no self-kill. |
| Member a cut off from the API server only | Replication fine. | a's Lease stops renewing. a's agent asks peers; they can renew; a self-fences (SIGKILL sqlservr). Operator then sees a dead and fails over. | A false failover of a's primaries, but no split brain. Accepted cost; alternative (no self-fence) would allow a stale-reads window in 3-replica mode. |
| Operator cut off from a only | Replication fine. | Probes fail; peers report CONNECTED -> no failover, `OperatorReachability=False`, alert. | No customer impact. |
| a fully isolated (no API, no peers, no operator) | a's commits fail after 10 s. | Peers report DISCONNECTED -> failover. a's agent cannot renew, cannot reach peers -> self-fence. | Same as node death. |
| Asymmetric (a -> b works, b -> a dropped) | Mirroring sessions break; treated as disconnected. | As the first row. | T15 checks. |
| API server down for everyone | Replication fine; nothing changes roles. | Leader Lease lost; operator stops acting (P1, P2 fail). Agents see peers also failing -> no self-fence. | Customers unaffected unless a member also dies; then no automatic failover until the API returns. Accepted. |
| Operator down (crash, rollout, node) | SQL keeps running; REQUIRED 1 keeps data safe. | Nothing acts. On restart the new leader reads every `transition` left non-null and resumes or rolls back each from its recorded step (all steps idempotent). | No automatic failover while the operator is down. Run the operator with 2 replicas (one leader) on non-SQL nodes to keep that window to the leader lease (~15 s). |

## 3.9 Residual risks (honest list)

1. **Stale reads.** Sessions already connected to a cut-off old primary may read data that is seconds old
   until the fence acts or the instance dies. Writes are safe. Two-replica groups rely only on the SQL
   write fence; the instance fence bounds this to ~20 s.
2. **Exposed periods.** While REQUIRED is 0 (seeding, standby lost, standby being upgraded) the group has
   one copy. Losing that copy loses everything since the last log backup (at most 15 min). Standard has
   more of these periods than Enterprise with 3 replicas (section 7).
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
