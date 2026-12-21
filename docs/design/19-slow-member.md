# 19. Slow member: detect it, take it out of the commit path, move its primaries off (SQLOP-48)

Status: draft for review; no code yet. Date: 2026-12-15. Work item SQLOP-48, issue
[#79](https://github.com/dijarvrella/mssql-operator/issues/79). Incident: SQLOP-46 (2026-12-15). Related: SQLOP-33 (group
queue, PR #78), SQLOP-6 (automatic failover, PR #72, not deployed), SQLOP-24 (seeding back-pressure, design 18 5.3a).
Code facts are from main `17b7865`. Every file cited below is identical at the deployed commit `e8ad3a4` (`git diff
e8ad3a4 17b7865` is empty for `internal/group/{controller,move,ladder,coordinator,seedpressure,tds,sql}.go`), so the line
numbers hold for what runs in production. Production facts were read on 2026-12-15 about 21:17-21:20Z with `kubectl get`
and Prometheus queries only (section 0.2); no SQL was sent to any member.

This document is part 2 of SQLOP-48 (the operator's own handling). The alert rules that reach the ops portal live in
`squiderp/k8s` (`platform/sqlop-monitoring/alerts.yaml`); section 7 lists the operator metrics and status they read
and proposes the rules, which the alerting part of SQLOP-48 may already name differently: the names are to be
reconciled there, not here. The queue fix (scope item 4 of SQLOP-48) is SQLOP-33; this design depends on it (2.6).

## Summary in plain words

On 2026-12-15 one SQL server's disk (member b) became several times slower than the other two. Every database had a
"must confirm before commit" copy on b, so every customer's saves waited for b's disk, about 2 seconds each, and the
whole fleet stalled while the servers were mostly idle. Nothing said "b is the cause". A person fixed it by hand: told
the other two servers not to wait for b (asynchronous copy), then moved b's live databases away. The operator's own move
never started because its work queue was 70-82 items deep with one worker.

After this change the operator does the same by itself, in four separate pieces, each off by default, each first in a
"report only" mode that says exactly what it would do, and each switched on by a person after it has been tested on the
dev cluster with an artificially slowed disk:

1. **Notice.** Every 10 seconds the operator reads, on each member, how long its log writes take and how long the
   commits of its live databases wait for their copies. A member is "slow" when its log writes are several times slower
   than its peers' **and** commits elsewhere are waiting for it, for 4 of the last 5 minutes. A short burst (a
   checkpoint, a copy being seeded, the known 25-second node freezes) does not count. The verdict, the numbers and the
   cause are in the set's status, in events, and in metrics that the ops portal alerts on.
2. **Stop waiting for it.** For every database whose live copy is elsewhere, the operator tells the live copy not to wait
   for the slow member (asynchronous), but only where another copy is fully in step, so a saved write is always on a
   second machine. It marks the slow copy "never promote" first. When the member has been healthy for 30 minutes it
   puts the copies back one at a time, watching each one, and gives up after a few failed tries instead of flapping.
3. **Move its live databases off.** The databases whose live copy is on the slow member are moved to the healthier of
   the other members, the busiest first, one or two at a time, using the existing planned move (a few seconds of outage
   each).
4. **Never make it worse.** It never removes the last in-step copy, never makes an asynchronous copy the live one, never
   changes more than one member at a time, never lowers the "copies needed to commit" setting, never judges a member
   slow just because it is the busiest, and when a server is lost (gone for over a minute, so the known short freezes
   do not count) while another copy is asynchronous, it puts that copy back to "must confirm", resuming it if a failover
   suspended it: slow saves are better than refused saves (today, losing a or c refuses every save on the survivor
   until a person acts).

Revision 2 (after review, 2026-12-15): re-protection now resumes a suspended copy itself and triggers only on a
sustained loss with its own limits (5); a busy member is never Slow and Slow needs the commit waits to point at that
member alone (2.3); evacuation cannot pile the primaries onto one member (4.2); failover decisions re-read the target's
mode instead of trusting status, and a person's manual switch is covered (3.5); section 13 covers replacing the member.

## 0. The incident in the operator's terms

### 0.1 What happened (from the SQLOP-46 notes; not re-measured here)

| Time (UTC) | Fact | Source |
|---|---|---|
| 15:45 | b's volume shows write latency spikes; 15-min node-level write latency b 5-10 ms against 3-5 ms on a and c | `_work/sqlop-46/ovh-ticket-b-volume.md` (node_exporter, /dev/sdb) |
| ~17:00 | b's volume 100 % busy (io_time) continuously at ~400-1,300 write IOPS, the others 60-90 % at the same load | same |
| 19:30-20:57 | b 10-36 ms per write against 2-14 ms (a) and 2-11 ms (c), same write IOPS | same; 15-min table `_work/sqlop-46/out/tl-today-io.txt` (wms.b 12.0-17.9 ms, wms.a 5.4-5.8, wms.c 5.2-6.4 from 19:30 to 20:15) |
| 20:25 | SQL Server's own file stats over 30 s: log writes of b's secondary copies 8.0 ms average, of a's 1.6 ms (ratio 5); b's tempdb log 16.8 ms, data 22.3 ms | `_work/sqlop-46/out/07-filestats-{a,b}.txt` |
| 20:39 | Fleet-wide stall; commits on a and c wait about 2 s in `HADR_SYNC_COMMIT`; CPU 16-27 % | task brief (SQLOP-46 timeline) |
| 20:42 | On b: `WRITELOG` waits of 4.6 s (b's own primaries hardening their log) and `HADR_SYNC_COMMIT` waits of 1.0 s | `_work/sqlop-46/out/17-live-b-2042.txt` |
| 20:49 | By hand, b set to `ASYNCHRONOUS_COMMIT` in the 58 groups whose primary was on a or c; commit waits fell to 16-40 ms | `_work/sqlop-44/apply/async-{a,c}.sql`; brief |
| 20:49-20:59 | The operator's planned moves (`move-primary-to`) did not start: workqueue `sqldatabasegroup` 70-82 deep, p90 queue wait 860 s, p90 work 5.7 s, one worker; b's member checks failing on lock timeouts (msg 1222) | brief |
| 20:59-21:12 | 23 primaries forced off b by script (`_work/sqlop-44/apply/cut3.sh`: pre-check, OFFLINE, LSN compare, FORCE_FAILOVER on the target, b set asynchronous on the new primary, third copy re-attached, EndpointSlice and group status patched); address back after 28-74 s (median 36 s, n = 23, from `cut-*.log`) | `_work/sqlop-44/apply/cut-*.log` |

Inference (not measured): the 2 s commit waits are much larger than b's average log write (8 ms at 20:25). A
synchronous commit waits for the log to be sent, hardened on the secondary and acknowledged; with b's device saturated
(queue depth 5-23 against 1.5-8) the wait is dominated by queueing on b, not by the average write time. So **the impact
signal (commit waits on the primaries' hosts) and the attribution signal (which member's log is slow) are different
reads, and both are needed** (section 2).

### 0.2 State read now (2026-12-15 ~21:17-21:20Z, read only)

- `kubectl get sqldatabasegroups` (86 groups; `_work/sqlop-48/reads/groups-2117.json`): primaries a 42, c 39, b 5.
  81 groups `Phase=Seeding`, `Protected=False/NotProtected`, message "not SYNCHRONIZED on the primary: b
  (CONNECTED/SYNCHRONIZING suspended=false)"; their replicas show b `promotable=false`. The 5 groups with the primary on
  b are `Healthy`, `Protected=True`. So the operator today **misreads an asynchronous copy as an unfinished seed** and
  calls 81 groups unprotected, although each has one synchronized standby (section 1, F1).
- Other conditions True: `MemberCheckContended` 11 groups, `PrimaryUnobserved` 5, `ReplicaDisconnected` 8 (all naming
  b, last transition 20:56-21:13Z), `EpochChanged` 19 (the forced moves), `AutomaticRemedyOff` 1 (oms-skoolkraft: b
  `SUSPEND_FROM_PARTNER`, "would send SET ROLE / RESUME").
- Prometheus: `workqueue_depth{name="sqldatabasegroup"}` = 85 at 21:20Z (still saturated). Member checks in the last
  10 min: a 11.6 failed (timeout) and 35.8 slow of ~51; c 2.1 failed, 30.5 slow; b 3.2 failed. Member-check p90 at
  21:15Z: a 13.6 s, b 11.8 s, c 5.3 s. **a is now the member whose checks time out most** (it holds 42 primaries); this
  is a live observation for the incident owners, not analysed here.
- The exporter series `sqlop_ag_replica_synchronized` carries the label `availability_mode`, and shows b's copies as
  `ASYNCHRONOUS_COMMIT`. The existing alerts `SqlopReplicaNotSynchronized` and `SqlopGroupUnprotected` select
  `availability_mode="SYNCHRONOUS_COMMIT"` (`squiderp/k8s` `platform/sqlop-monitoring/alerts.yaml`), so an asynchronous
  copy is invisible to them, and a group with exactly one synchronized standby raises nothing.
- Exposure today (inferred from the code, section 1 F6, and the brief): every group on a or c has one synchronous
  standby; if a or c is lost, the survivor refuses writes (msg 988) for every group it is primary of, because nothing
  returns b to synchronous and the operator never lowers REQUIRED. Section 5 (re-protection) is the rule that removes
  this; until it is built it is a manual step (section 11).

## 1. What the operator has today (code facts)

| # | Fact | Where | Consequence for this design |
|---|---|---|---|
| F1 | The member check does not read `availability_mode`; `ReplicaInfo` has no mode field | `internal/group/tds.go:70-80` (SnapshotSQL replica set), `observe.go:46-61` | An asynchronous copy (always `SYNCHRONIZING`) looks like a copy that has not caught up: `Phase=Seeding`, `Protected=False` (`controller.go:1778-1798`) |
| F2 | `synchronized()` = SECONDARY, CONNECTED, SYNCHRONIZED, not suspended; `Promotable` = synchronized and REQUIRED >= 1 | `controller.go:1471-1473`, `1845` | An asynchronous copy is never promotable (correct; SQL Server never shows an asynchronous-commit secondary SYNCHRONIZED). The guard is implicit; this design makes it explicit (4.2) |
| F3 | A planned move's target must be synchronized | `move.go:144-175` (`targetReady`) | Asynchronous copies are never move targets (correct) |
| F4 | A planned move ends only when every other replica is SYNCHRONIZED on the new primary; after 2 min it ends `DoneDegraded` with `ResyncIncomplete=True`, which refuses further planned moves of the group, its copy changes, and the restart of a member holding its primary | `ladder.go:1455-1525` (`resync`; `resyncExit`, `move.go:489`), `move.go:249-251`, `copychange.go:1055`, `coordinator.go:151-157` | With an asynchronous copy, **every** planned move of that group ends degraded and then blocks the next one. Evacuation (section 4) must not run on today's resync rule |
| F5 | After FORCE_FAILOVER the remaining secondaries are SUSPEND_FROM_PARTNER; the ladder RESUMEs them and expects SYNCHRONIZED within 2-30 s (`resumeWaits`), else retries, then `RoundsDone` -> rejoin (drop and re-seed with `--allow-automatic-rejoin`) | `ladder.go:715-805` (`rounds`), `872` (`startRejoin`) | A resumed asynchronous copy stays SYNCHRONIZING: the ladder would declare it failed and, with rejoin allowed, re-seed a healthy copy onto the slow disk. In steady state a connected, unsuspended, SYNCHRONIZING copy is left alone (`ladder.go:416-424`, `rcOther`) |
| F6 | REQUIRED is raised to the spec value when enough copies are synchronized and never lowered after a loss | `controller.go:1477-1505` | A group with one synchronous standby plus an asynchronous copy stops writes (988) when that standby is lost (design 3.2 "both secondaries out" with REQUIRED 0 / Exposed is not built) |
| F7 | `acceptsWrites` counts only synchronized secondaries against REQUIRED | `controller.go:1650-1670` | Matches SQL Server: an asynchronous copy never satisfies REQUIRED |
| F8 | New and re-added replicas are always `SYNCHRONOUS_COMMIT` | `sql.go:68` (CREATE), `sql.go:195` (ADD REPLICA), `ladder.go:860` (rejoin re-add) | A rejoin of a copy on a slow member would bring it back into the commit path |
| F9 | Seed pressure already reads log write latency on a seed target (`SeedPressureSQL`, deltas of `sys.dm_io_virtual_file_stats` over log files) and `HADR_SYNC_COMMIT` on the primaries' hosts (`CommitWaitSQL`), every 10 s, bounded by 3 s per read; thresholds 200 ms (log) and 200 ms (commit wait) | `seedpressure.go:70-90`, `119-131`, `206-221`, `248-298` | Reused (2.2), but only while a copy change seeds, only for its target, and with absolute thresholds far above the incident's 8 ms log writes: it would not have fired on 2026-12-15 |
| F10 | The capacity sampler is a leader-only `manager.Runnable` with its own ticker and its own one-connection-per-member pool, independent of the group queue; live in production (`--capacity-sampler=true`) | `internal/capacity/runner.go:52-100`, `sample.go:121-140` | The model for the detector (2.1): it keeps working when the group queue is saturated |
| F11 | The group controller has one worker (no `WithOptions`), and a pass is held while a member check fails within the 60 s grace, re-checked every 10 s | `internal/group/setup.go:129-135`, `controller.go:157`, `363`, `575` | The incident: requests queued behind 70-82 groups; held passes for every group with a copy on b. SQLOP-33 (#78) adds `--group-concurrency` and a priority queue |
| F12 | The rollout's `PrepareRestart` checks only the primaries on the member to restart | `coordinator.go:109-175` | Restarting c while b is asynchronous would leave groups with primary on a without a synchronized standby: 988 for the restart's duration |
| F13 | Automatic failover (PR #72, not deployed) promotes only copies with `replicas[].promotable` confirmed within 2 min | `origin/sqlop-6-automatic-failover:internal/group/failover.go:209-229` | Asynchronous copies are excluded through F2; after a failover the new primary has no synchronized standby if the third copy is asynchronous (F6) |

## 2. Detection (a)

### 2.1 Where it runs

A new leader-only runner, `internal/health.Runner` (a `manager.Runnable` like the capacity sampler, F10), one pass every
10 s per set, its own connection pool (one idle connection per member, its own login), every read bounded by 3 s
(`seedReadBound`). It never sends a write statement. It writes:
- the set's status (`status.memberHealth`, conditions `MemberSlow`, `SlowMemberHandling`, `CommitPathReduced`), with a
  merge patch and the optimistic lock, only when the verdict or the action counts change, otherwise at most every 5 min
  (the capacity runner's `messageRefresh` pattern);
- request annotations on groups (sections 3 and 4), which the group reconciler executes;
- Prometheus metrics (section 7) on every pass;
- events on verdict changes.

It runs whatever the group queue does: on 2026-12-15 it would have kept reading and reporting while the group queue
waited 860 s.

### 2.2 Reads (one batch per member per 10 s)

`MemberHealthSQL`, a superset of `SeedPressureSQL` and `CommitWaitSQL` (F9), `SET LOCK_TIMEOUT 2000`, DMVs only (no
lock on user data):
1. `sys.dm_io_virtual_file_stats` joined to `sys.master_files`: cumulative `io_stall_write_ms` and `num_of_writes` of
   **log files of availability-group databases whose local replica is SECONDARY** (what a primary elsewhere waits for),
   the same for log files of local PRIMARY databases, tempdb separately, and data files. Split by
   `sys.dm_hadr_database_replica_states.is_local` + role, as `07-filestats.sql` did in the incident.
2. `sys.dm_os_wait_stats` for `HADR_SYNC_COMMIT` and `WRITELOG` (cumulative ms and count).
3. Per database: `Log Bytes Flushed/sec` (`sys.dm_os_performance_counters`, object `Databases`, cumulative counter) for
   the activity ranking of section 4.
4. Per replica, on a primary: `sys.dm_hadr_database_replica_states` `log_send_queue_size`, `redo_queue_size`,
   `synchronization_state_desc`, `is_suspended`, `secondary_lag_seconds`, and `sys.availability_replicas.availability_mode_desc`
   (the mode is AG metadata; read it on the primary).
5. Per availability replica (`sys.dm_os_performance_counters`, object `Availability Replica`, instance = replica):
   `Flow Control Time (ms/sec)` and `Resent Messages/sec`. **To verify on SQL Server 2025 (T58):** that the counters exist
   per remote replica and rise when that replica is slow; if they do, they attribute commit waits to a replica directly
   and replace the triangulation of 2.3.

Deltas between two reads give the averages of the interval. A read is compared only with the one directly before it
(at most 15 s older). The first version said 30 s; a 25 s node freeze (2.5) fits into that, and the first interval after
it would have held the whole freeze and read as a slow disk. Counters that went backwards (instance restart) are not
compared either, and a log file whose database changed role in between is left out of that interval. A member whose read
fails or times out has **no sample** for that interval; that is not slowness (2.5).

### 2.3 Signals per 1-minute window (six 10-s intervals)

For member m of a set with Active members M (|M| >= 3; a 2-member set has no peer median, see 2.6):

| Signal | Kind | Rule (defaults; spec fields of 2.7) |
|---|---|---|
| L: m's secondary-log write latency | attribution | average over the window, at least 100 log writes; **outlier** when `L(m) >= max(logWriteFloorMs = 4, peerRatio = 3 x median(L of the other members))` |
| W: commit wait on primary host p | impact | average `HADR_SYNC_COMMIT` per wait on p over the window, at least 20 waits; **impact** when `W(p) >= commitWaitMs = 50` |
| T: triangulation | attribution | m is **implicated** when every host p that has impact holds at least one primary with a connected synchronous copy on m (read on p), and m is the only such member. **A host whose own L is an outlier is not heard**: its commits wait for its own disk too. With three members: impact on a implicates {b, c}, impact on c implicates {a, b}; b is the one implicated by both |
| G: m's own primaries | informative | average `WRITELOG` on m; reported, never a trigger (moving m's primaries away is section 4's job) |

A window of m is:
- **Busy** (never Slow) when m's log writes or log bytes in the window are above `busyRatio = 2` x the median of the
  other members', **and its latency is no further from theirs than its work is** (L / median(L) <= work / median(work)).
  Latency per write rises with queue depth, so a member doing much more work than its peers is not compared on L alone:
  the window is reported (reason `Busy`) and counts as Suspect at most. Review 2026-12-15: member a, holding 42 of 86
  primaries with checks timing out, would otherwise be the likeliest false Slow, and evacuating it could only target c;
- **Slow** when m is not Busy, L is an outlier **and** T implicates m **uniquely** (m is the only member implicated by
  every host with impact). When impact implicates more than one member (for example impact on c alone implicates a and
  b) the window is at most Suspect; the earlier clause "impact anywhere and L >= 2 x the floor" is dropped, because it
  let a member be judged Slow without the commit waits pointing at it;
- **Suspect** when L is an outlier without impact (quiet hours: the disk is slow but nobody waits yet), or impact with T
  implicating m but L not an outlier;
- **Healthy** when L(m) < 1.5 x the peer median (or below the floor) and no host's impact implicates m;
- **Unknown** when m's sample is missing for 2 or more of the window's intervals, or the window is excluded (2.5).

The **tier** is slow in a window when at least two members could be judged and L of every one of them is at least
`tierLogWriteMs`; then no member's window is worse than Suspect.

#### Changes made while building it, with the recorded numbers (accepted for report-only mode)

1. **Busy needs the work to explain the latency.** At 2026-12-15 20:25Z (30 s `07-filestats` samples of a and b) b wrote
   382 log writes/s against a's 175, 2.2 x, over `busyRatio`. The first version of this rule would have called the
   incident Busy and never Slow. b's secondary-log latency was 8.0 ms against 1.6 ms, 5 x: more than 2.2 x the work
   explains, so it is Slow.
2. **A host with a slow disk of its own does not vote.** In the same sample the average `HADR_SYNC_COMMIT` wait was
   992 ms on a and 171 ms on b. b's waits implicate {a, c}, a's {b, c}; with b heard, the waits never point at b alone.
3. **Short stalls: a second signal, report only. PROVISIONAL.** 4 of 5 one-minute windows cannot see a disk that stops
   for seconds. On 2026-12-17, with b synchronous again from 19:09Z to 19:57Z, commits waited on average 109 ms on a and
   155 ms on c in the 8 s sample of 19:22:14Z, and 238 ms on a (longest wait 1257 ms) in the one of 19:56:18Z; the
   samples of that hour were mostly at 10-40 ms. b's own `WRITELOG` averaged 11.9 and 11.2 ms then
   (median by the minute that evening: 1.3 ms), because thousands of fast writes hide the stop in the average. The rule: a 10 s interval in which m's secondary-log latency is
   at least 10 ms and 4 x the peers' median, and a host with synchronous copies on m waited at least 100 ms per commit in
   the same or the next interval. Intervals within 60 s are one stall; two stalls in an hour give the event
   `MemberStalls` and `memberHealth[].stalls`. It never changes the verdict. Missing readings, the interval after one,
   and seeding are excluded, so the node freezes of 2.5 do not count. The limits rest on one evening, and b's *secondary*
   log latency was not recorded then: the 10 ms is taken from its `WRITELOG` waits. T46/T47 and report-only must confirm
   them.
4. **`tierLogWriteMs = 5` ms, on SQL Server's own log latency. PROVISIONAL.** Not the node-level 10 ms of the alerts
   (squiderp/k8s#1138): the two scales differ. What exists at SQL level: a healthy member's secondary log 1.6 ms
   (a, 20:25Z); b's in the incident 8.0 ms; b's `WRITELOG` wait by the minute after the incident, median 2.5 ms
   (9 minutes, 2026-12-15 22:04-22:20Z) and 1.3 ms, 95th percentile 4.3 ms, stalls included (48 minutes, 2026-12-17
   19:07-19:56Z; minutes with under 100 waits left out). 5 ms
   is about 3 x the healthy value and above that 95th percentile. In the one minute of that evening in which all three
   disks were at 10 ms or more at node level (b 24.9 ms), b's `WRITELOG` was 1.2 ms. There is no SQL-level record of a
   tier-wide slow spell, so whether 5 ms catches one is not known. The state ends `healthyFor` after the last bad
   window: ending it at the first five good windows made it switch about 60 times in the 32 hours recorded on
   2026-12-16/17 (node-level data, limit 10 ms); now there are two spells, the first lasting more than a day.

Replay of the node-level one-minute data (`internal/health/testdata`). Commit waits were not recorded by the minute, so
they are assumed. 2026-12-15 15:30-21:15Z, waits on every host: b is Slow from 19:59Z, 40 minutes before the stall at
20:39Z; a and c never. 2026-12-16 12:00Z to 12-17 20:20Z, with b's real asynchronous and synchronous times and every
combination of waiting hosts: no member is ever Slow. Node-level latency is not what the detector reads (at 20:25Z: node
b 8.6 and a 1.2 ms in that minute, SQL log 8.0 and 1.6 ms), so this tests the rule, not the thresholds at SQL level.
The thresholds are deliberately low because the cost of acting (an asynchronous copy while another is synchronized) is
small and reversible; the gates of section 6 and the sustain rule below carry the safety.

### 2.4 Verdict

| Verdict | Enters when | Leaves when |
|---|---|---|
| `Healthy` | default | 2 Suspect or Slow windows in the last 5 |
| `Suspect` | 2 Suspect or Slow windows in the last 5 | Slow, or 5 Healthy windows in a row |
| `Slow` | **4 Slow windows in the last 5** (Unknown windows neither count nor break the run, but 3 Unknown in the last 5 make the verdict `Unknown`) | `Recovering` after 5 Healthy windows in a row |
| `Recovering` | from Slow, 5 Healthy windows | `Healthy` after `healthyFor = 30 min` of Healthy windows (any Suspect or Slow window returns it to Slow) |
| `Unknown` | 3 Unknown windows in the last 5 | the next 2 known windows decide |

At most one member of a set may be `Slow` for action. If two or more members are Slow or Suspect at once, the set is
`TierSlow` (condition `MemberSlow` reason `TierSlow`): reported, alerted, nothing acted on (making two of three copies
asynchronous leaves no synchronized standby).

The verdict, its start and the last 10 windows are kept in memory and in `status.memberHealth`; a restarted operator
reads them back from status and continues (the sustain clock restarts only if the recorded window is older than 2 min).

### 2.5 Blips that must not make a verdict

| Blip | Why it looks like slowness | How it is kept out |
|---|---|---|
| Checkpoint burst | data-file write burst on the shared device can lift log latency for seconds | needs 4 of 5 one-minute windows; checkpoints are shorter. Data-file latency is not a signal |
| Seeding onto m (copy change, rejoin, ladder re-seed) | seeding saturates the target (design 18 5.3a) | windows in which m is the target of an open seed (copy change at AddReplica/Join/Seeding, a valid seeding slot Lease on m) are Unknown; seed pressure (F9) keeps handling that case |
| Pre-seed restore or `SQLDatabaseMove` restore onto m | same | windows with a restore job toward m (the move runner's jobs, `internal/move/runner.go`) are Unknown |
| ~25 s node freeze (2026-12-04/05: each node stops answering ~25 s, rotating, gaps of 16-94 min) | commits elsewhere wait for the frozen member; its own reads time out | m's reads time out: its intervals have no sample, so the window is Unknown, not Slow; one freeze covers at most 3 of 6 intervals of one or two windows. Impact on other hosts during a freeze implicates m but L(m) is missing, so the window is at most Suspect. A member that stops answering for long is the failover path (SQLOP-6), not this one |
| Backups (full, log) and `sql-stats-refresh` | read I/O and some log writes | reads are not a signal; a log backup on m does not write log |
| Very low traffic (night) | averages of 3 writes are noise | minimum counts (100 log writes, 20 commit waits per window); below them the signal is "no data", not Healthy |
| Short log stalls (seconds, 2026-12-17) | real, but not a lasting slowness | no verdict; counted and reported as `MemberStalls` (2.3, change 3) |
| Operator restart | no previous sample | first interval after start is never compared (2.2) |
| All members slow together (OVH-wide storage event; the week-long rise from ~1.5 ms to 4-5 ms on all three volumes, OVH ticket notes) | every L rises | the rule is relative to peers; a uniform rise is never member-slow. `TierSlow` reports it when every member is over `tierLogWriteMs` (2.3); a rise of the median above 4 x its 7-day level is an alert (section 7) |

### 2.6 Limits of detection

- A 2-member set has no peer median: detection reports L and W only, verdicts are `Unknown`, nothing acts (and making
  the only standby asynchronous would leave none anyway).
- With 4 or more members and 3 copies per group, triangulation narrows to the members shared by the impacted hosts'
  copies; if more than one candidate remains, no member is Slow: the windows are Suspect and only the alerts act.
- A member that is both the busiest and slow by no more than its extra work is reported `Busy`, not Slow, so nothing acts
  on it. The alerting layer (squiderp/k8s#1138) has no absolute limit for that case any more: it was the main source of
  false pages on 2026-12-16/17.
- One lost reading costs two of a window's six intervals, which makes that window Unknown. A member whose reads fail often
  is therefore reported `Unknown` rather than Slow.
- The detector reads cumulative DMVs; a member restart resets them (2.2). It knows nothing of the storage backend: the
  node-level view (node_exporter) stays the alerting layer's input (section 7), not the operator's.

### 2.7 API

```yaml
# SQLInstanceSet
spec:
  slowMember:
    detection: Report            # Off | Report (default Off; Report = verdicts, status, events, metrics)
    commitPath: Off              # Off | Report | Act   (section 3)
    returnToSync: Off            # Off | Report | Act   (section 3.4; Act needs commitPath Act)
    evacuation: Off              # Off | Report | Act   (section 4)
    reprotect: Off               # Off | Report | Act   (section 5)
    logWriteFloorMs: 4
    peerRatio: 3
    commitWaitMs: 50
    slowWindows: 4               # of the last 5
    healthyFor: 30m
    maxAsyncPerPass: 8           # groups switched to asynchronous per 10 s pass
    maxConcurrentEvacuations: 1  # 1..4, and never above failover.maxParallelRoleChanges
    maxEvacuationsPerHour: 30
    busyRatio: 2                 # a member writing over 2 x its peers' median is Busy unless its latency is further off (2.3)
    tierLogWriteMs: 5            # every member at least this slow: TierSlow (2.3, provisional)
    maxPrimaryShare: 60          # percent; evacuation never concentrates more primaries on one member (4.2)
    reprotectAfter: 60s          # sustained loss before re-protection, longer than the ~25 s freezes (5)
    maxReprotectsPerMemberPerHour: 2
    replaceAfter: 6h             # Slow this long -> SlowMemberHandling reason ReplaceSuggested (13)
status:
  memberHealth:
  - name: b
    verdict: Slow                # Healthy | Suspect | Slow | Recovering | Unknown
    since: "2026-12-15T19:41:00Z"
    windows: "SSSUS"             # last 5 windows, newest last (S slow, s suspect, H healthy, U unknown)
    logWriteMs: 8.0              # last window, secondary log files
    peerMedianMs: 1.6
    ratio: 5.0
    commitWaitMs: {a: 2100, c: 1900}   # impact on the hosts that implicated it
    implicatedBy: [a, c]
    writeLogMs: 4600             # informative (its own primaries)
    excluded: ""                 # why the last window was Unknown, if it was
    asyncCopies: {operator: 0, person: 58}   # copies on this member that are asynchronous now, by whom
    primaries: 5
    actions: "Report: would switch 58 copies on b to asynchronous (81 eligible, 0 refused); would move 5 primaries off b"
  conditions:
  - type: MemberSlow             # True naming the member and the numbers; reason Slow | TierSlow | Suspect
  - type: SlowMemberHandling     # what was done or would be done; reason ReportOnly | Acting | Stalled | Done | Off |
                                 #   EvacuationCapped | ReprotectLimited | ReplaceSuggested
  - type: CommitPathReduced      # True while any group of the set has an asynchronous copy; counts by member and by whom
```

Operator flags: `--slow-member-detection` (runs the runner; default false), `--allow-slow-member-async` (commit path and
return), `--allow-slow-member-evacuation` (also needs `spec.failover.plannedMoves` and `--allow-planned-moves`),
`--allow-reprotect`. Without its flag a spec mode `Act` behaves as `Report`, and `SlowMemberHandling` says which flag is
missing (the `AutomaticRemedyOff` pattern, `ladder.go:1633`).

## 3. Commit path (b): asynchronous while slow, synchronous again when healthy

### 3.1 Which groups

When m is `Slow` (never `Suspect`, `Recovering`, `Unknown` or `TierSlow`), a group g is a candidate when:
- its recorded primary is not m (m's own primaries are section 4's);
- m holds a replica of g in `SYNCHRONOUS_COMMIT` (observed mode, F1 fixed by 3.5);
- **another** secondary s != m of g is, on a fresh read of the primary, SYNCHRONOUS_COMMIT, CONNECTED, SYNCHRONIZED,
  not suspended, and s is not Suspect or Slow;
- REQUIRED in effect on the primary is >= 1 and, after the switch, the number of synchronized synchronous secondaries is
  still >= REQUIRED;
- no transition, copy change or ladder rung is open on g (a request waits for them), and g's primary is observed.

The runner orders candidates by their primary host's impact (W), then by the group's log bytes flushed in the last
window (most active first), and writes at most `maxAsyncPerPass` requests per pass:
annotation `sqlop.digitaldisruptors.tech/commit-path=async:<member>:<request-id>`.

### 3.2 The switch (group reconciler)

1. Fresh read of the primary (`refresh`, `move.go:206`), all 3.1 conditions again.
2. Status write with the group's optimistic lock and generation + 1 (design 3.1 mechanism 2, as design 18 4.4 required):
   `replicas[m].promotable = false`, `status.commitPath.asyncCopies += {member: m, by: Operator, requestID, since,
   reason}`. Only after that write succeeds:
3. On the primary: `ALTER AVAILABILITY GROUP [ag] MODIFY REPLICA ON N'<m pod>' WITH (AVAILABILITY_MODE =
   ASYNCHRONOUS_COMMIT);` (new `AvailabilityModeSQL`, with the `external_cluster` session context like every other
   statement, `sql.go`).
4. Verify on the next read: the primary shows m `ASYNCHRONOUS_COMMIT`. Event `CommitPathAsync` with W before and after.
   The annotation is removed.

The pass is **not held** for m's member check (as `heldSeedTargetSilent` already does for a silent seed target,
`controller.go:363`): the statement goes to the primary, and on 2026-12-15 b's checks were losing locks (1222) and
holding every group with a copy on b.

What it costs: none of the group's writes are lost (every commit is still hardened on s); a later loss of s while m is
asynchronous is section 5. SQL Server's own documentation states that an asynchronous secondary does not take part in
the commit; whether the switch releases commits **already waiting** is shown by the incident (waits fell to 16-40 ms
after 20:49, brief) but not measured per statement; T58 measures it.

### 3.3 What an asynchronous copy is, everywhere in the operator

| Place | Today | Change |
|---|---|---|
| Member check (`tds.go:70`) | no mode | read `ar.availability_mode_desc`; `ReplicaInfo.Mode`; `status.replicas[].availabilityMode` (both views, the primary's decides) |
| `replicaStatuses`, Phase, Protected (`controller.go:1778-1857`) | async copy = not synchronized: `Seeding`, `Protected=False` | `allSynced` counts only synchronous-commit secondaries; an async copy that is CONNECTED, not suspended and SYNCHRONIZING is "in step as asynchronous". Phase `Healthy`; `Protected=True` reason `SynchronizedWithAsyncCopy` when the synchronous secondaries are all SYNCHRONIZED and >= REQUIRED (no acknowledged write can be lost to a single failure); a new condition `CommitPathReduced=True` on the group names the async copy, who made it, since when, and that one more loss stops writes unless re-protection (section 5) is on |
| `Promotable` (`controller.go:1845`) | synchronized && REQUIRED >= 1 | additionally `Mode == SYNCHRONOUS_COMMIT`; after a return to synchronous it becomes true only once the primary shows it SYNCHRONIZED in synchronous mode (the continuity rule of design 18 4.4) |
| Planned move `targetReady` (`move.go:159`) | synchronized | plus mode synchronous (belt and braces; F3) |
| Automatic failover candidate (PR #72 `failover.go:215-218`) | promotable flags | plus mode synchronous; FORCE_FAILOVER is never sent to an asynchronous copy (SQL Server would accept it: to verify in T58). The mode is read **at decision time**, not taken from status: immediately before the statement the operator reads `sys.availability_replicas.availability_mode` for the target from the primary when it answers, and the target's own `sys.dm_hadr_database_replica_cluster_states.is_failover_ready` for the group's database; the target is refused unless both say synchronous and failover-ready, or, when the primary does not answer, unless the target's own view says so and status recorded it synchronous at its last read. See 3.5 for why status alone is not enough |
| Ladder `replicaCase` (`ladder.go:297-345`) | async copy = `rcOther`; after a failover it is RESUMEd and then expected SYNCHRONIZED | new case `rcAsync`: CONNECTED, not suspended, SYNCHRONIZING, mode asynchronous = done. A SUSPEND_FROM_PARTNER async copy is RESUMEd as today; "SYNCHRONIZED after RESUME" is "SYNCHRONIZING and not suspended" for it; it never reaches `RoundsDone`/rejoin for staying asynchronous |
| `resyncExit` (`move.go:489-510`) | every replica SYNCHRONIZED | an `rcAsync` copy counts as done; so a planned move of a group with an async copy ends `Done`, not `DoneDegraded` (F4) |
| Rejoin re-add (`ladder.go:860`), `ADD REPLICA` (`sql.go:195`) | always synchronous | `ASYNCHRONOUS_COMMIT` when the member is Slow or the group records it async; recorded the same way |
| Copy changes, planner (`copychange.go:1063-1067`, `rebalance.go:117-121`) | need every replica SYNCHRONIZED | unchanged: a group with an async copy is not eligible; a Slow member is not `Placeable` for new copies, primaries, bootstraps or move restores (like Draining) |
| Seeding | `maxConcurrentPerInstance` and seed pressure | no seed starts onto a Slow member |
| `adjustRequired` (`controller.go:1477`) | counts synchronized | counts synchronized **synchronous** secondaries (unchanged in effect, F7) |

### 3.4 Return to synchronous

Starts when m is `Healthy` again (that is, `Recovering` for `healthyFor`, 30 min) and `returnToSync` is `Act`:
1. One group at a time per member, least active first (canaries), the runner's annotation
   `commit-path=sync:<member>:<id>`.
2. Preconditions on a fresh read of the primary: m CONNECTED, not suspended, SYNCHRONIZING, `log_send_queue_size` below
   10 MB and `redo_queue_size` below 100 MB (a copy far behind would make the commits wait while it catches up), no
   transition on g.
3. On the primary `MODIFY REPLICA ... AVAILABILITY_MODE = SYNCHRONOUS_COMMIT`. Status: the async record moves to
   `status.commitPath.returning` with `startedAt`; `promotable` stays false.
4. Watch 2 min: the primary shows m SYNCHRONIZED (expected within seconds; T50 measures), and W on the primary's host does
   not reach `commitWaitMs`. Then the record is cleared, `promotable` follows the normal rule, event `CommitPathRestored`,
   and the next group may start after 30 s.
5. If W reaches `commitWaitMs` within the watch, or m is not SYNCHRONIZED in 2 min: back to asynchronous (3.2 order:
   status first, then statement), event `CommitPathReturnFailed`, the member's verdict goes back to `Slow`, and the next
   return starts no sooner than `2 h`. After 3 failed returns of a member within 24 h the returns stop for that member
   until a person resets them with the set annotation
   `sqlop.digitaldisruptors.tech/reset-commit-path-returns=<member>` (reported in `SlowMemberHandling`).

### 3.5 Copies a person made asynchronous

The 58 groups switched by hand on 2026-12-15 (and the 23 the script switched on the new primary) carry no operator
record. On the first pass of the new code each observed asynchronous copy without a record is recorded as `by: Person`.

A person's `ALTER ... ASYNCHRONOUS_COMMIT` skips the operator's "status first" order (3.2), so between the statement and
the group's next pass (60-300 s with today's queue) status can still say `promotable=true` from before the switch, and
PR #72 accepts a promotable flag confirmed within 2 minutes. Today this is masked only because the operator misreads
asynchronous copies as not caught up (F1); once F1 is fixed it no longer protects. Two guards, both required:
1. Every FORCE_FAILOVER decision (automatic failover, planned move, evacuation) re-reads the target's mode and
   failover readiness at decision time, as in 3.3 ("Automatic failover candidate"); status is never the only source.
2. The runbook (section 11) sets the group annotation `sqlop.digitaldisruptors.tech/never-promote=<member>` **before**
   any manual switch to asynchronous; the operator treats it like its own record (promotable false for that member) and
   removes it only when the copy is synchronous and SYNCHRONIZED again.
The operator **never** returns a person's copy to synchronous by itself (except section 5, re-protection, which applies to
every asynchronous copy). A person hands them to the operator with the set annotation
`sqlop.digitaldisruptors.tech/adopt-async-copies=<member>` (recorded as `by: Operator`, then 3.4 applies once the member
is Healthy), or returns them by hand.

## 4. Evacuation (c): primaries off a slow member

### 4.1 When and what

When m is `Slow` and `evacuation` is `Act` (with `--allow-slow-member-evacuation`, `spec.failover.plannedMoves` and
`--allow-planned-moves`), the runner requests planned moves for the groups whose primary is m. Order:
1. most active first: log bytes flushed in the last 5 min (2.2 item 3), then `WRITELOG` share, then name;
2. at most `maxConcurrentEvacuations` open at once (planned moves open on the set, `PrepareRestart`'s in-flight count,
   `coordinator.go:160-175`), at most `maxEvacuationsPerHour`;
3. never while a rollout, a `SQLDatabaseMove` in `Restoring`/`CuttingOver`/`RollingBack`, or another member's Slow or
   Suspect verdict is open.

The commit-path step goes first: on 2026-12-15 making b asynchronous helped every tenant in seconds, the moves helped
b's own tenants and cost each an outage. Evacuation runs in parallel with 3.4's opposite only never: while m is Slow
nothing returns.

### 4.2 Target by headroom

For each group, the candidates are its synchronized synchronous secondaries that are `Healthy` (not Suspect). Score per
member from the capacity sampler's last minute (`internal/capacity`, live): CPU used / CPU limit, active workers / max
workers, memory grants pending, page life expectancy, data volume percent, primaries held, plus this runner's W and L. A
member is not a target when CPU used is above 70 % of its limit, grants are pending, or its W is above half of
`commitWaitMs`. Among the rest: lowest of (CPU share + workers share), then fewest primaries, then name. The choice and
the numbers go into the request reason and the event.

Concentration guard: no evacuation move is requested if, after it, one member would hold more than
`maxPrimaryShare = 60 %` of the set's primaries, or if the moved group would be left with no synchronized synchronous
standby on its new primary (its only other copy is the Slow member's, made asynchronous by the move). With three
members and b Slow this caps a or c at about 52 of 86 primaries; the remaining groups stay on the Slow member with its
copies elsewhere synchronous, and the set reports `SlowMemberHandling=True/EvacuationCapped` for a person to decide
(replace the member, section 13).

The request is today's `move-primary-to=<target>` annotation (`move.go:73`), so the move runs the proven T01 sequence
(EmptyEndpoint, OFFLINE, LSN compare, FORCE_FAILOVER, SET ROLE, Resync) with its existing checks. Two changes inside
the move when the old primary is the Slow member:
- right after the target is observed PRIMARY, the move sends `MODIFY REPLICA ON <m> ... ASYNCHRONOUS_COMMIT` on the
  new primary (status first, 3.2), as `cut3.sh` step 5 did, so the new primary's commits never wait for m;
- `resyncExit` accepts m as `rcAsync` (3.3), so the move ends `Done`.

Expected outage per move: 2-7 s (design 18 6.7, T01 on dev), against the manual 28-74 s of 2026-12-15 (the script waited
for SQL statements over `kubectl exec` and patched the EndpointSlice last). Measured in T53.

### 4.3 The queue

On 2026-12-15 the requested moves did not start for several minutes: the group queue was 70-82 deep with one worker and a
p90 wait of 860 s (F11). The slow-member requests are worthless behind such a queue, so `Act` for sections 3, 4 and 5 is
accepted only by an operator built with SQLOP-33 (PR #78: `--group-concurrency`, observation-only status changes no
longer requeue, priority queue). On top of it:
- a group with a `commit-path`, `reprotect` or slow-member `move-primary-to` request is queued with priority 100 (the
  priority #78 gives cutover-waiting moves);
- the runner measures the age of every request it wrote; a request not taken within 60 s raises
  `SlowMemberHandling=True/Stalled` with the queue depth and the oldest wait (metric
  `sqlop_slow_member_request_age_seconds`, alert in section 7).

The runner itself never sends the statement as a fallback: the generation bump and the status write before every
membership statement belong to the group's reconciler (design 3.1), and two writers on one group is the race the
generation exists to stop.

## 5. Re-protection: a loss while another copy is asynchronous

The rule that removes today's exposure (0.2). When a group's primary p is observed with **no** synchronized synchronous
secondary (so with REQUIRED 1 it refuses writes, msg 988; `acceptsWrites` false, F7), the loss is **sustained** (below),
and an asynchronous copy x of the group is CONNECTED on p, suspended or not:
1. Status: event `Reprotect`, record `commitPath.reprotected = {member: x, lost: <member>, at, reason}` (generation + 1).
2. On p: `MODIFY REPLICA ON <x> ... AVAILABILITY_MODE = SYNCHRONOUS_COMMIT`.
3. If p shows x suspended (after a FORCE_FAILOVER every other copy is SUSPEND_FROM_PARTNER on the new primary, F5;
   live on 2026-12-15 for oms-skoolkraft), re-protection resumes x itself with the ladder's own attempts rung for that
   one copy (SET ROLE once, wait for the end of x's recovery and the primary's SUSPEND_FROM_PARTNER, then
   `ALTER DATABASE ... SET HADR RESUME` on x; `ladder.go:36-45, 84-87`). This runs under `--allow-reprotect`, not under
   `--allow-automatic-resync` (off in production, `ladder.go:1590, 1633`), because without it re-protection does nothing
   after a failover: the copy stays suspended and writes stay refused. Only SUSPEND_FROM_PARTNER is resumed; any other
   suspend reason (a fence or a person's act, D2) is reported and left alone, and rejoin is never started from here.
4. x catches up and becomes SYNCHRONIZED (it was connected and receiving log, so the gap is small: T52 measures); from
   then on p accepts writes again, at x's speed. `promotable` for x follows the normal rule.
5. Whatever x's verdict: slow commits are better than refused commits.
6. Undo, controlled: when the lost member is back, synchronous and SYNCHRONIZED on p for 5 minutes, and x's member is
   still Slow or Recovering, x goes back to asynchronous through 3.2's order (status first, the same N1 guard), without
   waiting for new detection windows, one group at a time per member. If x's member is Healthy the record is just closed.

Sustained loss, not a freeze. The known ~25 s node freezes (2.5) exceed the 10 s SESSION_TIMEOUT, so "the standby is
disconnected" alone would make every freeze of a or c put b back into the commit path of every group whose primary is
on the other member, and section 3 would switch it out again minutes later. Re-protection therefore triggers only when:
- the lost standby's pod is gone or NotReady, or its node is NotReady; or
- p has shown no synchronized synchronous secondary on every read for `reprotectAfter = 60 s` (longer than any freeze
  measured, 2.5), confirmed by a fresh read of p at the end; or
- a failover (manual or SQLOP-6) left the new primary with only an asynchronous copy (F13); this is not a blip.
The cost: on a real loss, writes of the affected groups stay refused for up to about 60 s plus x's catch-up, instead of a
few seconds. A short freeze refuses those writes for its own duration anyway; a slow x needs time to become SYNCHRONIZED,
so re-protecting during a 25 s freeze would not have shortened it much (inferred).

Limits (N3): at most `maxReprotectsPerMemberPerHour = 2` re-protection episodes per lost member (an episode covers every
group affected by one loss), and none while the set is `TierSlow`. A third loss of the same member within the hour is
reported (`SlowMemberHandling=True/ReprotectLimited`) and left to a person, because a member that keeps dropping out is
the failover path's case (SQLOP-6), not this one.

It needs no new trust: it adds a synchronous replica, which never loses data, and it is the opposite of 3.2. It does not
lower REQUIRED (F6; design 3.2's Exposed path stays SQLOP-6's) and it never promotes x. Of the four pieces it is the
cheapest and the most valuable, and the first proposed for `Act` (section 9).

## 6. What it must never do (d)

| # | Never | Enforced by |
|---|---|---|
| N1 | Leave a group without a synchronized synchronous standby by its own action | 3.1: another synchronous secondary SYNCHRONIZED on a fresh read of the primary, and the count after the switch >= REQUIRED, checked in the group reconciler immediately before the statement; at most one asynchronous copy per group made by the operator; one Slow member per set (TierSlow acts on nothing) |
| N2 | Promote an asynchronous copy | `promotable=false` written before the switch (3.2); promotable needs synchronous mode (3.3); `targetReady` and the failover candidate re-read the target's mode and `is_failover_ready` at decision time, not from status (3.3, 3.5); the `never-promote` annotation for copies a person switches; FORCE_FAILOVER is never sent to a copy the latest read shows asynchronous |
| N3 | Flap | verdict hysteresis (4 of 5 slow windows in; 30 min healthy out); returns one group at a time with a 2-min watch; a failed return blocks returns for 2 h and 3 failures in 24 h stop them; per-pass and per-hour caps; nothing acts while another member is Suspect; re-protection only on a sustained loss (60 s, pod or node down, or a failover), at most 2 episodes per lost member per hour, undone in the controlled way of section 5 step 6 |
| N4 | Act on a blip | 4 of 5 one-minute windows; exclusions of 2.5 (seeding, restores, freezes as Unknown, minimum counts, uniform rises); impact and attribution both required |
| N5 | Lower `REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT` | not in any path of this design |
| N6 | Touch a person's asynchronous copy (except re-protection) | 3.5 |
| N7 | Run against an unseen state | every statement is preceded by a fresh read of the primary and a status write under the group's generation; a deposed leader's late write fails the optimistic lock before any statement (design 3.1) |
| N8 | Seed or place onto a Slow member | 3.3 (not `Placeable`, no seed) |
| N9 | Restart a member that is the last synchronized synchronous standby of any group | 6.1 |

### 6.1 Interplay with the other operations

| Operation | Rule |
|---|---|
| `Protected` | Means "no single failure loses an acknowledged write": True with an asynchronous copy as long as the synchronous standbys are SYNCHRONIZED (3.3). The new `CommitPathReduced` carries "one more loss stops writes" |
| Planned moves (person or planner) | Targets must be synchronous and SYNCHRONIZED (F3, 3.3). An async copy no longer makes the move end degraded (3.3). A move off the Slow member makes the old primary asynchronous on the new primary (4.2). A move between two healthy members of a group whose third copy is async leaves the async record unchanged (mode is AG metadata; T48 checks it carries over a FORCE_FAILOVER) |
| Member restart / rollout (`PrepareRestart`, `coordinator.go:109`) | New check: restarting r is refused when some group would be left, during the restart, with fewer than REQUIRED synchronized synchronous secondaries outside r; the message names the groups and the async copies. With `reprotect: Act` it is allowed only if every such group's async copy is CONNECTED (re-protection then covers the restart at the async member's speed). Restarting the Slow member itself is allowed after its primaries are off (rollout gate unchanged); its copies return RESOLVING, then SECONDARY, still asynchronous |
| Automatic failover (SQLOP-6, PR #72) | Never promotes an async copy (N2). After its promotion, if the new primary has no synchronized synchronous standby, section 5 runs; #72's own resync accepts `rcAsync` (3.3). Its trigger reads remain #72's; this runner's verdicts are not failover triggers |
| Resync ladder | `rcAsync` is done; no RESUME loop, no rejoin of a healthy async copy (3.3). A ladder rung on another replica of the group holds 3.2 and 3.4 for that group |
| Copy changes and the planner | A group with an async copy is not eligible (unchanged); a Slow member is not a target; a copy change already seeding onto m is handled by seed pressure (F9), whose way back is counted against m as today |
| `SQLDatabaseMove` | No restore onto a Slow member; a cutover's `groupReady` (`internal/move/cutover.go:1155`) requires every placement member SYNCHRONIZED today; it is changed to accept an `rcAsync` copy, otherwise a cutover onto a set with an async copy waits for ever |
| Session timeout correction (`sessiontimeout.go`) | Unaffected (separate `MODIFY REPLICA` option) |
| Leader change / operator restart | Verdict and windows read back from `status.memberHealth` (2.4); every group step is recorded before its statement and re-checked by observation (3.2 step 4, 3.4 step 4); an annotation not yet taken is taken by the new leader |

## 7. What the portal and the alerts see

### 7.1 Status and events (for `kubectl` and the ops-portal views that read them)

- Set: `status.memberHealth[]` (2.7), conditions `MemberSlow`, `SlowMemberHandling`, `CommitPathReduced`.
- Group: `status.replicas[].availabilityMode`, `status.commitPath` (`asyncCopies[]` with `by`, `since`, `reason`,
  `requestID`; `returning`; `reprotected`), condition `CommitPathReduced`.
- Events (set): `MemberSuspect`, `MemberSlow`, `MemberRecovering`, `MemberHealthy`, `TierSlow`, `SlowMemberActionStalled`.
  Events (group): `CommitPathAsync`, `CommitPathRestored`, `CommitPathReturnFailed`, `Reprotect`, and the existing
  `PlannedMove*` with the evacuation reason. In `Report` mode the same events with reason prefix `WouldDo`.

### 7.2 Operator metrics (new)

| Metric | Labels | Meaning |
|---|---|---|
| `sqlop_member_log_write_ms` | set, member, kind (`secondary`, `primary`, `tempdb`) | average log write latency of the last window |
| `sqlop_member_log_write_peer_ratio` | set, member | L / median of peers |
| `sqlop_member_commit_wait_ms` | set, member | average `HADR_SYNC_COMMIT` wait on the member as a primary host |
| `sqlop_member_writelog_wait_ms` | set, member | average `WRITELOG` wait |
| `sqlop_member_health` | set, member, verdict | 1 for the current verdict |
| `sqlop_member_health_slow_windows` | set, member | slow windows in the last 5 |
| `sqlop_group_sync_standbys` | set, group | synchronized synchronous secondaries now |
| `sqlop_group_async_copies` | set, member, by | asynchronous copies on the member |
| `sqlop_slow_member_actions_total` | set, member, action (`async`, `return`, `evacuate`, `reprotect`), mode (`report`, `act`), outcome (`done`, `refused`, `failed`) | every decision, including would-do |
| `sqlop_slow_member_request_age_seconds` | set, action | age of the oldest request not yet taken by a group |

Existing and useful: `workqueue_depth{name="sqldatabasegroup"}`, `workqueue_queue_duration_seconds_bucket`, the member
check metrics, the exporter's `sqlop_ag_replica_synchronized{availability_mode}`.

### 7.3 Proposed rules (`squiderp/k8s` `platform/sqlop-monitoring/alerts.yaml`; Alertmanager's single receiver is the ops
hub: critical pages, warning shows on the portal)

| Alert | Expression (sketch) | For | Severity |
|---|---|---|---|
| `SqlopMemberSlow` | `sqlop_member_health{verdict="Slow"} == 1` | 1m | critical (names member, ratio, commit wait, what the operator did or would do) |
| `SqlopMemberStorageSlowerThanPeers` | `sqlop_member_log_write_peer_ratio >= 3 and sqlop_member_log_write_ms >= 4` | 10m | warning |
| `SqlopCommitWaitHigh` | `sqlop_member_commit_wait_ms >= 500` | 3m | critical ("saves wait for a synchronous copy; see SqlopMemberSlow or the set's memberHealth") |
| `SqlopGroupOneSyncStandby` | `count(sqlop_group_sync_standbys == 1) > 0` | 15m | warning ("one more loss stops writes for N groups"); `== 0` is the existing `SqlopGroupUnprotected` |
| `SqlopAsyncCopyByPerson` | `sqlop_group_async_copies{by="Person"} > 0` | 30m | warning |
| `SqlopSlowMemberActionStalled` | `sqlop_slow_member_request_age_seconds > 60` | 1m | critical |
| `SqlopGroupQueueBacklog` | p90 of `workqueue_queue_duration_seconds{name="sqldatabasegroup"}` over 5m > 60 s | 5m | warning |
| `SqlopTierLogLatencyRising` | median of `sqlop_member_log_write_ms{kind="secondary"}` > 4 x its 7-day median | 30m | warning |
| `SqlopReplicaAsynchronous` (exporter only, works before this code) | `max by (ag, database, replica) (sqlop_ag_replica_synchronized{is_local="0", availability_mode="ASYNCHRONOUS_COMMIT"} >= 0)` counted per replica | 15m | warning |

`SqlopReplicaAsynchronous` and `SqlopGroupOneSyncStandby` can be built from the exporter alone (count of
`availability_mode="SYNCHRONOUS_COMMIT"` series with value 1 per database) and close today's blind spot without waiting
for this code.

## 8. Failure tests (design 10; next free numbers after T45)

On `oms-dev-us-east-va`, set `dev` (members a, b, c, d on `sql-ag-r3-16` nodes, 11 groups at the time of writing),
synthetic writers on every test group (the sqlkit `load` tool), only with the coordinator's go for each run (writes on
dev). Disk slowed with cgroup v2 `io.max` on the member pod's cgroup for its data volume's device from a node debug pod
(`kubectl debug node/<node> --profile=sysadmin`; `echo "<maj:min> wiops=<n> wbps=<n>" > .../io.max`), stepped so the
member's log writes are 3-10 x its peers'. **Not verified:** that the OVH MKS nodes run cgroup v2 with the blk-throttle
controller on the Cinder (virtio) device; the fallback is a write-heavy `dd oflag=direct` loop on the member's volume
from a sidecar sharing the pod (same device queue), which is less controllable.

| ID | Case | Expected |
|---|---|---|
| T46 | Detection, all modes Report: throttle b's volume under load; then remove the throttle | `Suspect` then `Slow` within 4-6 min of the commit waits starting; numbers in `memberHealth` agree with a manual `sys.dm_io_virtual_file_stats` read; would-do events list the right groups; nothing sent (no `ALTER` in the SQL error log / audit); `Recovering`, `Healthy` after 30 min |
| T47 | Blips: CHECKPOINT on a large dirty database; a copy seeded onto b; SIGSTOP of b's sqlservr for 25 s (the freeze), repeated every 10 min for 1 h; a full backup; a uniform throttle on all members | no `Slow` verdict; the freeze windows are `Unknown`; the uniform case raises `TierSlow`/`SqlopTierLogLatencyRising` only |
| T48 | Commit path Act: throttle b | candidate groups switched within 1 min of `Slow`, at most 8 per pass, `promotable=false` persisted before each statement (status history vs SQL error log time); W on primary hosts back under 50 ms; no write error; a planned move a -> c of one of those groups keeps b asynchronous on c and ends `Done` |
| T49 | Last-standby guard: for group X, suspend c's copy (or cut c's network for X's port) before throttling b | X is not switched; `SlowMemberHandling` says why; a group where b is the only standby stays as is |
| T50 | Return: remove the throttle; then re-apply it in the middle of the returns | groups return one at a time after 30 min healthy, each SYNCHRONIZED within the 2 min watch (time recorded), promotable only after that; the re-throttled group goes back to asynchronous, returns pause 2 h; 3 failures in 24 h stop them |
| T51 | Flap: toggle the throttle every 3 min for 1 h, then every 10 min for 2 h | at most one switch to asynchronous per group, no oscillation, return attempts within the caps |
| T52 | Re-protection: with b's copies asynchronous, kill c's pod; separately cut c's node network 90 s; separately fail over a group from a to c by hand (b's copy then SUSPEND_FROM_PARTNER), all with `--allow-automatic-resync=false` as in production | groups with primary on a: b synchronous (and, after the failover, resumed) within 2-5 s of the loss being confirmed, writes resume (988 duration recorded per group); with `reprotect: Off`, 988 until a person acts (baseline recorded); b never promoted; when c is back SYNCHRONIZED for 5 min, b returns to asynchronous one group at a time |
| T52a | Freeze is not a loss: SIGSTOP c's sqlservr for 25 s every 10 min for 1 h while b's copies are asynchronous | no re-protection; b's mode unchanged in every group; 988 only for the freeze's duration |
| T52b | Busy is not slow: give a 3 x the log writes of b and c (synthetic writers) with all disks equal, then throttle a's disk too | first a reported `Busy`, not Slow; throttled to more than 3 x the latency its work explains, Slow (2.3, change 1); no switch, no evacuation; the alerting layer's critical fires for the throttled case once a is over 15 ms and 2.5 x its peers |
| T52c | Person's switch: set b's copy asynchronous by hand on one group with and without the `never-promote` annotation, then trigger an automatic failover (PR #72 on dev) within 30 s | b is never chosen; the decision log shows the fresh mode read |
| T53 | Evacuation: b Slow holding 3 primaries, group queue artificially saturated (#78's test harness or a flood of no-op annotations) | moves start within 60 s of the request, most active first, at most `maxConcurrentEvacuations`, target by headroom (choice and numbers in the event), outage per move recorded (expect 2-7 s), each move `Done` with b asynchronous on the new primary |
| T54 | Operator killed / leader changed at every step of 3.2, 3.4, 4.2, 5 (`SQLOP_FAULT_AT`) | resumes from the record, no duplicate statement effect, no copy marked promotable early, verdict continues from status |
| T55 | Rollout restart of c while b is asynchronous for groups with primary on a; restart of b | c refused naming the groups (or, with reprotect Act, allowed and covered); b's restart allowed after its primaries are off; b's copies return asynchronous |
| T56 | With PR #72 on dev: kill the primary member of a group whose third copy is asynchronous | the synchronous standby is promoted, never the async copy; re-protection makes the async copy synchronous on the new primary; writes resume |
| T57 | Two members throttled | `TierSlow`; nothing acted on |
| T58 | Real SQL Server 2025 (`sql-integration.yml`, new part `slow-member`): async switch with commits waiting on a paused secondary; mode carried over a FORCE_FAILOVER; SYNCHRONIZING state of an async copy; time to SYNCHRONIZED after the return; whether FORCE_FAILOVER_ALLOW_DATA_LOSS on an async copy is accepted; `Availability Replica` counters per remote replica (2.2 item 5) | each recorded as measured; the design's assumptions marked verified or corrected |

## 9. Rollout

1. SQLOP-33 (#78) merged and deployed (queue). Exporter-only alerts `SqlopReplicaAsynchronous` and
   `SqlopGroupOneSyncStandby` added now (no operator change).
2. Detection code with all modes `Report`; dev T46, T47, T54 (detection part). Production with
   `--slow-member-detection`, `detection: Report` and everything else `Report` for two weeks: thresholds calibrated
   from the recorded windows (false Suspect/Slow counted against real events), numbers added to this document.
3. `reprotect: Act` (dev T52, T52a, T55, T56 first). Lowest risk, removes the "lose a or c and saves stop" exposure.
   It needs `--allow-reprotect` only, not `--allow-automatic-resync` (section 5 step 3).
4. `commitPath: Act`, then `returnToSync: Act` (dev T48-T51).
5. `evacuation: Act` (dev T53).

Each step needs its operator flag and the owner's go; each can be set back to `Report` by a spec edit without a restart.

## 10. Code plan (after review)

| Part | Files | Notes |
|---|---|---|
| Mode in the snapshot | `internal/group/tds.go`, `observe.go`, `controller.go` (`replicaStatuses`, Phase, Protected, Promotable), `api/v1alpha1/sqldatabasegroup_types.go` | 3.3; fixes F1 on its own and is safe to ship first (status only) |
| Async-aware ladder and moves | `ladder.go` (`rcAsync`, rounds), `move.go` (`targetReady`, `resyncExit`), `sql.go` (`AvailabilityModeSQL`, async re-add) | 3.3, 4.2 |
| Detector | new `internal/health` (runner, reads, windows, verdicts; pure verdict function unit-tested on recorded series, including a replay of the 2026-12-15 15-min and 30-s data), metrics | 2 |
| Commit path, return, re-protection | `internal/group/commitpath.go` (request handling, records, the never-hold exception), set and group API | 3, 5 |
| Evacuation | runner + existing `move-primary-to`; headroom from `internal/capacity` | 4 |
| Rollout gate | `internal/group/coordinator.go` | 6.1 |
| Alerts | `squiderp/k8s` `platform/sqlop-monitoring/alerts.yaml` + rule tests | 7.3 |
| Tests | unit, envtest (gates, restarts at every step), `sql-integration.yml` part `slow-member` | 8 |

## 11. Until this is built (manual equivalents, for the runbook)

- Re-protection by hand: if a (or c) is lost while b's copies are asynchronous, on the surviving primary of each group:
  `ALTER AVAILABILITY GROUP [<ag>] MODIFY REPLICA ON N'sqlop-prod-b-0' WITH (AVAILABILITY_MODE = SYNCHRONOUS_COMMIT);`
  (with the `external_cluster` session context, as in `cut3.sh`). It adds a synchronous standby; it never loses data.
  Then check b's copy on that primary (`sys.dm_hadr_database_replica_states`, `is_suspended`, `suspend_reason_desc`).
  If it is suspended (always after a FORCE_FAILOVER: SUSPEND_FROM_PARTNER), resume it **on b**:
  `ALTER DATABASE [<db>] SET HADR RESUME;` Without the RESUME writes stay refused. Writes resume once b is
  SYNCHRONIZED, at b's disk speed.
- Before switching any copy to asynchronous by hand, annotate the group
  `sqlop.digitaldisruptors.tech/never-promote=<member>` once the operator supports it (3.5). Until then: automatic
  failover is off in production (`failover.automatic=false`), so nothing promotes it, and nobody fails over to it by hand.
- Never fail over by hand to b's copies while they are asynchronous (they do not hold every acknowledged write).
- Do not restart a or c while b's copies are asynchronous: every group whose primary is on the other one would refuse
  writes for the restart's duration (F12).
- The 81 groups reported `Protected=False/Seeding` are not seeding (0.2, F1).

## 12. Open questions

1. Thresholds (floor 4 ms, ratio 3, commit wait 50 ms, 4 of 5 windows, 30 min healthy) are starting values chosen from
   one incident with one SQL-level sample; the report-only period decides them.
2. Whether `Availability Replica` per-replica counters attribute commit waits directly on SQL Server 2025 (T58); if so,
   triangulation becomes a fallback.
3. Whether evacuation should also run for a member that is merely `Suspect` for a long time (hours) with impact below
   the threshold; proposed no.
4. Whether `commitPath` should act on a member whose volume is near its OVH IOPS limit before latency rises (a capacity
   question for SQLOP-20, not this design).
5. Whether the hub should show `status.memberHealth` directly (a K8s view in the ops portal) beyond the alerts; the
   portal work is outside this repository.

## 13. Replacing a slow member instead of waiting for it

The pieces above keep the tier safe and fast while a member is slow; they do not make it whole. While b's copies are
asynchronous every group has one synchronized standby, so the tier survives no further loss without re-protection,
and re-protection puts the slow disk back in the commit path. When the storage provider gives no cause and no date, the
quicker way back to three synchronous copies is a new member: scale out to d (the set allows `maxMembers 4`), seed d's
copies (synchronous, on a healthy disk), and only then remove b. That is a person's decision (cost, OVH volume, the
seeding load on a and c; about 850 GB per member), and design 18's copy changes carry it; `--allow-copy-moves` is off
in production. This design only reports `SlowMemberHandling=True/ReplaceSuggested` when a member has been Slow for
`replaceAfter = 6 h`, with its async copy count.

## What was measured, what is inferred, what was not verified

- Measured or read: code facts F1-F13 (file:line at `17b7865`, identical to `e8ad3a4`); production group status and
  Prometheus series at 21:17-21:20Z (0.2, files in `_work/sqlop-48/reads/`); incident numbers from the SQLOP-46 and
  SQLOP-44 work folders as cited (0.1).
- Inferred: that the 2 s commit waits are device queueing on b rather than average write time; when the proposed rule
  would have fired before 20:39; that the async switch releases already-waiting commits (consistent with the brief's
  16-40 ms after 20:49, not measured per statement); re-protection's catch-up time.
- Not verified: per-replica `Availability Replica` counters on SQL Server 2025; whether SQL Server accepts
  FORCE_FAILOVER on an async copy; that the async mode survives FORCE_FAILOVER on an EXTERNAL group (the manual script
  set it again on each new primary); cgroup v2 `io.max` on the OVH dev nodes; the evacuation outage on production
  hardware.
