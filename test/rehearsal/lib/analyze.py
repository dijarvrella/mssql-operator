#!/usr/bin/env python3
"""Offline analysis for the SQLOP-18 rehearsal tools (test/rehearsal). Standard library only.

Every subcommand reads files the shell tools wrote (or rows they fetched) and prints a summary. Nothing here
talks to a cluster or a database. Subcommands:

  probe     writes lost / unacked-present / stall / commit latency from a probe-writer log and the ids present
  stop      outage windows (first failed read -> first good read) from a stop-probe log
  primaries primary per group and counts per node from primaries.sh rows
  hadr      per replica/database summary of a 500 ms HADR sampler CSV
  oldop     old-operator actions (re-seat, endpoint restart, failover ...) from the watcher's raw files
  pitr      the restore chain for a point in time from msdb backup history rows, as T-SQL
"""

import argparse
import csv
import datetime as dt
import json
import os
import re
import sys

EXIT_FAIL = 1


def pct(values, p):
    """Nearest-rank percentile (p in 0..100) of a list; None when empty."""
    if not values:
        return None
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(-(-p * len(s) // 100)) - 1))
    return s[k]


def iso_ms(ms):
    if ms is None:
        return "-"
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def fmt(v, unit=""):
    return "-" if v is None else f"{v}{unit}"


# ---------------------------------------------------------------------------------------------- probe

def read_probe_log(path):
    """Probe-writer log lines:
      A <seq> <start_ms> <end_ms> <server_us> <server>
      E <seq> <start_ms> <end_ms> <rc> <message...>
      # comments
    """
    acks, errs, seen = {}, {}, set()
    for n, line in enumerate(open(path, encoding="utf-8", errors="replace"), 1):
        line = line.rstrip("\n")
        if not line or line.startswith("#"):
            continue
        f = line.split(" ", 5)
        try:
            kind, seq, t0, t1 = f[0], int(f[1]), int(f[2]), int(f[3])
        except (IndexError, ValueError):
            print(f"warning: {path}:{n}: unreadable line skipped", file=sys.stderr)
            continue
        seen.add(seq)
        if kind == "A":
            try:
                us = int(f[4])
            except (IndexError, ValueError):
                us = None
            acks[seq] = (t0, t1, us, f[5] if len(f) > 5 else "")
        elif kind == "E":
            errs[seq] = (t0, t1, f[4] if len(f) > 4 else "", f[5] if len(f) > 5 else "")
    return acks, errs, seen


def cmd_probe(a):
    acks, errs, seen = read_probe_log(a.log)
    present = set()
    for line in open(a.present, encoding="utf-8"):
        line = line.strip()
        if line.isdigit():
            present.add(int(line))
    acked = set(acks)
    lost = sorted(acked - present)
    unacked_present = sorted(set(errs) & present)
    unknown = sorted(present - acked - set(errs))
    missing_in_log = []
    if seen:
        missing_in_log = sorted(set(range(min(seen), max(seen) + 1)) - seen)

    ends = sorted((v[1], s) for s, v in acks.items())
    gaps = []
    for (pe, ps), (ce, cs) in zip(ends, ends[1:]):
        gaps.append((ce - pe, pe, ce, ps, cs))
    gaps.sort(reverse=True)
    client = [v[1] - v[0] for v in acks.values()]
    server = [v[2] / 1000.0 for v in acks.values() if v[2] is not None]
    servers = []
    for _, s in ends:
        name = acks[s][3]
        if not servers or servers[-1][0] != name:
            servers.append((name, acks[s][1]))

    out = []
    out.append(f"database {a.db or '-'}  run {a.run or '-'}")
    out.append(f"attempts in log    {len(seen)}  (acked {len(acked)}, errors {len(errs)})")
    out.append(f"rows present       {len(present)}")
    out.append(f"WRITES LOST        {len(lost)}" + (f"  first ids {lost[:20]}" if lost else "  (acked ids all present)"))
    out.append(f"unacked but stored {len(unacked_present)}  (error reported, row committed: ambiguous commits, not loss)")
    out.append(f"present, not in log {len(unknown)}" + ("  (log incomplete?)" if unknown else ""))
    if missing_in_log:
        out.append(f"WARNING: {len(missing_in_log)} sequence numbers have no line in the log (stream lost?) "
                   f"first {missing_in_log[:10]}; writes-lost is only proven for the ids that are in the log")
    if gaps:
        g = gaps[0]
        out.append(f"longest ack gap    {g[0]} ms  ({iso_ms(g[1])} -> {iso_ms(g[2])}, seq {g[3]} -> {g[4]})")
        stalls = [x for x in gaps if x[0] >= a.stall_ms]
        out.append(f"stalls >= {a.stall_ms} ms  {len(stalls)}")
        for x in sorted(stalls, key=lambda x: x[1])[:50]:
            out.append(f"  {iso_ms(x[1])} -> {iso_ms(x[2])}  {x[0]} ms")
    out.append(f"client latency ms  p50 {fmt(pct(client, 50))}  p99 {fmt(pct(client, 99))}  max {fmt(max(client) if client else None)}"
               "  (new connection per write: includes login)")
    p50, p99 = pct(server, 50), pct(server, 99)
    out.append("commit latency ms  p50 {}  p99 {}  (server side, BEGIN TRAN..COMMIT, includes the sync-commit wait)".format(
        "-" if p50 is None else f"{p50:.1f}", "-" if p99 is None else f"{p99:.1f}"))
    if errs:
        e = sorted(errs.items())
        out.append(f"errors             first {iso_ms(e[0][1][0])}  last {iso_ms(e[-1][1][0])}")
        kinds = {}
        for _, v in e:
            key = re.sub(r"\d+", "N", v[3])[:90]
            kinds[key] = kinds.get(key, 0) + 1
        for k, c in sorted(kinds.items(), key=lambda x: -x[1])[:8]:
            out.append(f"  {c:6d}  {k}")
    if len(servers) > 1:
        out.append("served by (changes = primary moved):")
        for name, t in servers:
            out.append(f"  from {iso_ms(t)}  {name}")
    print("\n".join(out))
    if a.json:
        json.dump({"db": a.db, "run": a.run, "attempts": len(seen), "acked": len(acked), "errors": len(errs),
                   "present": len(present), "writes_lost": len(lost), "lost_ids": lost[:1000],
                   "unacked_present": len(unacked_present), "present_not_in_log": len(unknown),
                   "log_missing_seq": len(missing_in_log),
                   "longest_gap_ms": gaps[0][0] if gaps else None,
                   "client_p50_ms": pct(client, 50), "client_p99_ms": pct(client, 99),
                   "commit_p50_ms": p50, "commit_p99_ms": p99}, open(a.json, "w"), indent=1)
    return EXIT_FAIL if lost else 0


# ----------------------------------------------------------------------------------------------- stop

def cmd_stop(a):
    """Stop-probe log: '<ms> OK|FAIL <code> <latency_ms> <detail...>'."""
    rows = []
    for line in open(a.log, encoding="utf-8", errors="replace"):
        if line.startswith("#") or not line.strip():
            continue
        f = line.rstrip("\n").split(" ", 4)
        try:
            rows.append((int(f[0]), f[1], f[2] if len(f) > 2 else "", f[4] if len(f) > 4 else ""))
        except (ValueError, IndexError):
            continue
    rows.sort()
    windows, cur = [], None
    for t, st, code, detail in rows:
        if st != "OK" and cur is None:
            cur = [t, None, 0, code, detail]
        if cur is not None:
            if st == "OK":
                cur[1] = t
                windows.append(cur)
                cur = None
            else:
                cur[2] += 1
    if cur is not None:
        windows.append(cur)
    ok = sum(1 for r in rows if r[1] == "OK")
    print(f"attempts {len(rows)}  ok {ok}  failed {len(rows) - ok}")
    if rows:
        print(f"from {iso_ms(rows[0][0])} to {iso_ms(rows[-1][0])}")
    print(f"outages (first failed read -> first good read): {len(windows)}")
    for w in windows:
        dur = "still failing at end" if w[1] is None else f"{(w[1] - w[0]) / 1000:.1f} s"
        print(f"  {iso_ms(w[0])} -> {iso_ms(w[1])}  {dur}  ({w[2]} failed; first: {w[3]} {w[4][:100]})")
    if windows:
        done = [w for w in windows if w[1] is not None]
        if done:
            longest = max(done, key=lambda w: w[1] - w[0])
            print(f"longest {((longest[1] - longest[0]) / 1000):.1f} s")
    return 0


# ------------------------------------------------------------------------------------------ primaries

def cmd_primaries(a):
    """Rows: ts|ns|pod|node|group|replica|role|connected|health  (role ERROR: group holds the message)."""
    rows = list(csv.reader(open(a.rows, encoding="utf-8"), delimiter="|"))
    groups, nodes, errors, standalone = {}, {}, [], {}
    for r in rows:
        if len(r) < 7:
            continue
        _, ns, pod, node, grp, _, role = r[:7]
        nodes.setdefault(node, {"pod": f"{ns}/{pod}", "primary": 0, "secondary": 0, "standalone": 0})
        if role == "ERROR":
            errors.append((pod, grp))
            continue
        if role == "STANDALONE":
            nodes[node]["standalone"] += 1
            standalone.setdefault(grp, []).append(pod)
            continue
        groups.setdefault(grp, {"PRIMARY": [], "SECONDARY": [], "other": []})
        key = role if role in ("PRIMARY", "SECONDARY") else "other"
        groups[grp][key].append(f"{pod}({role})" if key == "other" else pod)
        if role == "PRIMARY":
            nodes[node]["primary"] += 1
        elif role == "SECONDARY":
            nodes[node]["secondary"] += 1
    bad = 0
    print(f"{'group':40} primary                    secondaries")
    for g in sorted(groups):
        p = groups[g]["PRIMARY"]
        flag = "" if len(p) == 1 else ("   <-- NO PRIMARY" if not p else "   <-- MORE THAN ONE PRIMARY")
        bad += 1 if flag else 0
        print(f"{g:40} {','.join(p) or '-':26} {','.join(groups[g]['SECONDARY'] + groups[g]['other']) or '-'}{flag}")
    print()
    print(f"{'node':36} {'pod':28} primaries secondaries standalone")
    for n in sorted(nodes):
        v = nodes[n]
        print(f"{n:36} {v['pod']:28} {v['primary']:9} {v['secondary']:11} {v['standalone']:10}")
    counts = [nodes[n]["primary"] for n in sorted(nodes)]
    print(f"\nprimaries per node: {'/'.join(str(c) for c in counts)}  (nodes in name order)")
    if standalone:
        print("databases outside any group: " + ", ".join(f"{d}@{'+'.join(p)}" for d, p in sorted(standalone.items())))
    for pod, msg in errors:
        print(f"ERROR {pod}: {msg}")
    return EXIT_FAIL if (bad or errors) else 0


# ----------------------------------------------------------------------------------------------- hadr

HADR_COLS = ["sample_ms", "pod", "ag", "replica", "is_local", "role", "connected_state", "replica_health",
             "database", "db_sync_state", "db_sync_health", "log_send_queue_kb", "log_send_rate_kbs",
             "redo_queue_kb", "redo_rate_kbs", "is_suspended", "suspend_reason", "last_commit_time",
             "secondary_lag_s"]


def _num(v):
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def cmd_hadr(a):
    interval = a.interval_ms
    per = {}
    samples_by_pod = {}
    errors = {}
    for path in a.csv:
        with open(path, encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                t = _num(r.get("sample_ms"))
                pod = r.get("pod", "")
                if t is None:
                    continue
                if r.get("ag") == "ERROR":
                    errors.setdefault(pod, []).append((t, r.get("replica", "")))
                    continue
                if r.get("ag") == "GAP":
                    errors.setdefault(pod, []).append((t, "stream gap: " + r.get("replica", "")))
                    continue
                samples_by_pod.setdefault(pod, set()).add(t)
                key = (pod, r["ag"], r["replica"], r.get("database", ""))
                s = per.setdefault(key, {"n": 0, "disc": [], "notsync": [], "send": 0, "redo": 0, "lag": 0,
                                         "roles": set(), "susp": 0, "local": r.get("is_local") == "1"})
                s["n"] += 1
                s["roles"].add(r.get("role", ""))
                s["disc"].append((t, r.get("connected_state") not in ("CONNECTED", "")))
                st = r.get("db_sync_state", "")
                s["notsync"].append((t, bool(r.get("database")) and st not in ("SYNCHRONIZED", "")))
                s["send"] = max(s["send"], _num(r.get("log_send_queue_kb")) or 0)
                s["redo"] = max(s["redo"], _num(r.get("redo_queue_kb")) or 0)
                s["lag"] = max(s["lag"], _num(r.get("secondary_lag_s")) or 0)
                s["susp"] += 1 if r.get("is_suspended") == "1" else 0

    def longest(seq):
        best, start, prev = 0, None, None
        for t, bad in sorted(seq):
            if bad:
                start = t if start is None else start
                prev = t
                best = max(best, prev - start + interval)
            else:
                start = None
        return best, sum(1 for _, b in seq if b)

    print(f"{'pod':12} {'group':24} {'replica':12} {'database':26} {'samples':>7} {'disc':>5} {'disc max ms':>11}"
          f" {'not sync':>8} {'nsync max ms':>12} {'send q max KB':>13} {'redo q max KB':>13} {'lag max s':>9}")
    for key in sorted(per):
        s = per[key]
        dmax, dn = longest(s["disc"])
        nmax, nn = longest(s["notsync"])
        print(f"{key[0][:12]:12} {key[1][:24]:24} {key[2][:12]:12} {(key[3] or '(replica)')[:26]:26} {s['n']:7} {dn:5}"
              f" {dmax:11} {nn:8} {nmax:12} {s['send']:13} {s['redo']:13} {s['lag']:9}")
    for pod, ts in sorted(samples_by_pod.items()):
        t = sorted(ts)
        gaps = [(b - a_, a_, b) for a_, b in zip(t, t[1:])]
        g = max(gaps) if gaps else (0, None, None)
        print(f"{pod}: {len(t)} samples, longest gap between samples {g[0]} ms" +
              (f" ({iso_ms(g[1])} -> {iso_ms(g[2])})" if g[1] else ""))
    for pod, errs in sorted(errors.items()):
        print(f"{pod}: {len(errs)} failed samples/gaps, first {iso_ms(errs[0][0])}: {errs[0][1][:120]}")
    return 0


# ---------------------------------------------------------------------------------------------- oldop

OLDOP_CATEGORIES = [
    ("primary_notready", re.compile(r"Primary pod NotReady", re.I)),
    ("failover", re.compile(r"failover|NotReady threshold|selecting failover target", re.I)),
    ("offline_resolving", re.compile(r"OFFLINE|RESOLVING", re.I)),
    ("endpoint_restart_deferred", re.compile(r"restart deferred", re.I)),
    ("endpoint_restart", re.compile(r"endpoint restart|Restarting HADR endpoint|bilateral", re.I)),
    ("reseat", re.compile(r"re-?seat", re.I)),
    ("join_or_role", re.compile(r"JOIN command|SECONDARY role|role label", re.I)),
    ("repair", re.compile(r"repair|reseed|re-?create", re.I)),
]


def classify(msg, level):
    """Category of an old-operator log message; '_failed' when it was logged at error level."""
    for name, rx in OLDOP_CATEGORIES:
        if rx.search(msg):
            return name + ("_failed" if level == "error" else "")
    return "error" if level == "error" else "other"


def cmd_oldop(a):
    actions, seen = [], set()
    for line in open(a.log, encoding="utf-8", errors="replace"):
        line = line.rstrip("\n")
        if not line or line.startswith("#"):
            continue
        if line in seen:  # a stream that reconnected may repeat lines; count each once
            continue
        seen.add(line)
        ts, _, rest = line.partition(" ")
        pod = ""
        if rest.startswith("[pod/"):
            pod, _, rest = rest.partition(" ")
        level, msg = "", rest
        try:
            j = json.loads(rest)
            level, msg = j.get("level", ""), j.get("msg", "")
            extra = {k: v for k, v in j.items() if k in ("replica", "pod", "error", "target", "name")}
            if extra:
                msg += " " + json.dumps(extra, sort_keys=True)
        except ValueError:
            if re.match(r"^[EW]\d{4} ", rest):
                level = "error" if rest.startswith("E") else "warning"
        if "Reconciling SQLServerAvailabilityGroup" in msg:
            continue
        actions.append((ts, classify(msg, level), level, msg.replace(",", ";")[:300], pod))
    with open(a.out, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["time", "category", "level", "message", "pod"])
        w.writerows(actions)
    counts = {}
    for x in actions:
        c = counts.setdefault(x[1], [0, x[0], x[0]])
        c[0] += 1
        c[2] = x[0]
    print("old operator actions (Reconciling lines left out):")
    for k, (n, first, last) in sorted(counts.items(), key=lambda x: x[1][1]):
        print(f"  {k:26} {n:5}  first {first}  last {last}")
    if not counts:
        print("  none")
    # state.csv: ts,pod,ready,restarts,last_reason,last_finished,mem_mi,cpu_m
    if a.state and os.path.exists(a.state):
        peak, restarts = {}, {}
        for r in csv.DictReader(open(a.state, encoding="utf-8")):
            m = _num(r.get("mem_mi"))
            if m is not None:
                peak[r["pod"]] = max(peak.get(r["pod"], 0), m)
            rc = _num(r.get("restarts"))
            if rc is not None:
                lo, hi = restarts.get(r["pod"], (rc, rc))
                restarts[r["pod"]] = (min(lo, rc), max(hi, rc))
        for pod in sorted(set(peak) | set(restarts)):
            lo, hi = restarts.get(pod, (0, 0))
            print(f"  pod {pod}: restarts during the watch {hi - lo} (count {lo} -> {hi}), peak memory "
                  f"{fmt(peak.get(pod), ' Mi')}")
    return 0


# ----------------------------------------------------------------------------------------------- pitr

PITR_COLS = ["backup_set_uuid", "family_guid", "type", "is_copy_only", "first_lsn", "last_lsn", "checkpoint_lsn",
             "database_backup_lsn", "differential_base_lsn", "start_local", "finish_local", "tz_offset_min",
             "family_seq", "device", "server", "differential_base_guid"]


def _parse_local(s, off_min):
    s = s.strip().replace(" ", "T")
    if "." in s:
        head, frac = s.split(".", 1)
        s = head + "." + (frac + "000000")[:6]
        t = dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%f")
    else:
        t = dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S")
    return (t - dt.timedelta(minutes=off_min)).replace(tzinfo=dt.timezone.utc)


def load_backupsets(path):
    sets = {}
    for r in csv.reader(open(path, encoding="utf-8"), delimiter="|"):
        if len(r) < len(PITR_COLS):
            continue
        d = dict(zip(PITR_COLS, r))
        off = int(d["tz_offset_min"])
        u = d["backup_set_uuid"].lower()
        b = sets.get(u)
        if b is None:
            b = sets[u] = {
                "uuid": u, "family": d["family_guid"].lower(), "type": d["type"], "copy_only": d["is_copy_only"] == "1",
                "first": int(d["first_lsn"]), "last": int(d["last_lsn"]), "ckpt": int(d["checkpoint_lsn"]),
                "dbbase": int(d["database_backup_lsn"] or 0), "diffbase": int(d["differential_base_lsn"] or 0),
                "diffbase_guid": (d["differential_base_guid"] or "").strip().lower(),
                "start": _parse_local(d["start_local"], off), "finish": _parse_local(d["finish_local"], off),
                "devices": {}, "servers": set()}
        b["devices"][int(d["family_seq"])] = d["device"]
        b["servers"].add(d["server"])
    return sets


def chain_for(sets, stopat, family=None, allow_copy_only=False):
    """Pick full [+ diff] + logs that restore to stopat. Returns (chain, problems)."""
    all_sets = list(sets.values())
    if family is None:
        newest = max(all_sets, key=lambda b: b["finish"], default=None)
        if newest is None:
            return [], ["no backup history for this database"]
        family = newest["family"]
    fam = [b for b in all_sets if b["family"] == family]
    fulls = [b for b in fam if b["type"] == "D" and b["finish"] <= stopat and (allow_copy_only or not b["copy_only"])]
    if not fulls:
        return [], [f"no full backup of family {family} finished before {stopat.isoformat()}"]
    full = max(fulls, key=lambda b: b["finish"])
    chain = [full]
    # A differential belongs to the full whose backup_set_uuid is its differential_base_guid (the
    # documented link); the LSN match is only a fallback for history without the guid.
    diffs = [b for b in fam if b["type"] == "I" and b["finish"] <= stopat and
             (b["diffbase_guid"] == full["uuid"] if b["diffbase_guid"] else b["diffbase"] == full["ckpt"])]
    base = full
    if diffs:
        base = max(diffs, key=lambda b: b["finish"])
        chain.append(base)
    # Copy-only log backups are not part of the log chain (they do not truncate it, and the next
    # regular log backup starts where the previous regular one ended), so they are left out.
    logs = sorted((b for b in fam if b["type"] == "L" and not b["copy_only"]), key=lambda b: (b["first"], b["last"]))
    need = base["last"]
    problems = []
    if base["finish"] >= stopat:
        return chain, problems
    # first log: first_lsn <= base.last_lsn < last_lsn
    cur = next((b for b in logs if b["first"] <= need < b["last"]), None) or \
        next((b for b in logs if b["first"] <= need <= b["last"]), None)
    if cur is None:
        return chain, [f"no log backup continues the chain after the base (LSN {need}); the chain is broken or "
                       "the history of another instance is missing (add --tier all / --pod)"]
    # A log backup holds the log up to some moment between its start and finish, so the chain goes on
    # until a log that STARTED at or after the stop time (or the last log, if it finished after it).
    while True:
        chain.append(cur)
        if cur["start"] >= stopat:
            break
        nxt = next((b for b in logs if b["first"] == cur["last"]), None)
        if nxt is None:
            if cur["finish"] >= stopat:
                break
            later = [b for b in logs if b["first"] > cur["last"]]
            problems.append(f"log chain ends at LSN {cur['last']} ({cur['finish'].isoformat()}), before the stop time"
                            + (f"; next log starts at {later[0]['first']} (GAP)" if later else ""))
            break
        cur = nxt
    return chain, problems


def _from_clause(b):
    parts = []
    for _, dev in sorted(b["devices"].items()):
        kind = "URL" if re.match(r"^(s3|https?)://", dev, re.I) else "DISK"
        parts.append(f"{kind} = N'{dev.replace(chr(39), chr(39) * 2)}'")
    return ", ".join(parts)


def cmd_pitr(a):
    stopat = dt.datetime.strptime(a.stopat.rstrip("Z"), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=dt.timezone.utc)
    sets = load_backupsets(a.rows)
    chain, problems = chain_for(sets, stopat, a.family, a.allow_copy_only)
    print(f"database {a.db}  stop at {stopat.isoformat()} (UTC)  backup sets in history {len(sets)}")
    for b in chain:
        print(f"  {b['type']}  {b['finish'].isoformat()}  LSN {b['first']}..{b['last']}  on {'+'.join(sorted(b['servers']))}"
              f"  {list(b['devices'].values())[0]}{' (+%d stripes)' % (len(b['devices']) - 1) if len(b['devices']) > 1 else ''}")
    for p in problems:
        print("PROBLEM: " + p)
    if problems or not chain:
        return EXIT_FAIL
    files = []
    if a.files:
        for r in csv.reader(open(a.files, encoding="utf-8"), delimiter="|"):
            if len(r) >= 3 and r[0].lower() == chain[0]["uuid"]:
                files.append((r[1], r[2]))
    if not files:
        print("PROBLEM: no file list (msdb.dbo.backupfile) for the full backup; cannot write the MOVE clauses")
        return EXIT_FAIL
    scratch = a.scratch
    data_dir = a.data_dir.rstrip("/")
    moves = []
    for i, (logical, ftype) in enumerate(files):
        ext = {"D": "mdf" if i == 0 else "ndf", "L": "ldf"}.get(ftype, "dat")
        moves.append(f"MOVE N'{logical}' TO N'{data_dir}/{scratch}_{re.sub(r'[^A-Za-z0-9_]', '_', logical)}.{ext}'")
    stop_local = (stopat + dt.timedelta(minutes=a.restore_tz_offset)).strftime("%Y-%m-%dT%H:%M:%S")
    sql = [f"-- point-in-time restore of {a.db} to {stopat.isoformat()} UTC into scratch database {scratch}",
           f"-- generated by test/rehearsal/pitr-check.sh; restore instance UTC offset {a.restore_tz_offset} min",
           "SET NOCOUNT ON;",
           f"IF DB_ID(N'{scratch}') IS NOT NULL THROW 50000, 'scratch database already exists', 1;"]
    for i, b in enumerate(chain):
        if b["type"] == "D":
            sql.append(f"RESTORE DATABASE [{scratch}] FROM {_from_clause(b)} WITH NORECOVERY, {', '.join(moves)}, STATS = 25;")
        elif b["type"] == "I":
            sql.append(f"RESTORE DATABASE [{scratch}] FROM {_from_clause(b)} WITH NORECOVERY;")
        else:
            sql.append(f"RESTORE LOG [{scratch}] FROM {_from_clause(b)} WITH NORECOVERY, STOPAT = N'{stop_local}';")
    sql.append(f"RESTORE DATABASE [{scratch}] WITH RECOVERY;")
    open(a.out, "w").write("\n".join(sql) + "\n")
    print(f"restore script: {a.out} ({len(chain)} backups)")
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("probe")
    s.add_argument("--log", required=True)
    s.add_argument("--present", required=True, help="file with one present sequence number per line")
    s.add_argument("--db")
    s.add_argument("--run")
    s.add_argument("--stall-ms", type=int, default=1000)
    s.add_argument("--json")
    s = sub.add_parser("stop")
    s.add_argument("--log", required=True)
    s = sub.add_parser("primaries")
    s.add_argument("--rows", required=True)
    s = sub.add_parser("hadr")
    s.add_argument("--interval-ms", type=int, default=500)
    s.add_argument("csv", nargs="+")
    s = sub.add_parser("oldop")
    s.add_argument("--log", required=True)
    s.add_argument("--state")
    s.add_argument("--out", required=True)
    s = sub.add_parser("pitr")
    s.add_argument("--rows", required=True)
    s.add_argument("--files")
    s.add_argument("--db", required=True)
    s.add_argument("--stopat", required=True, help="UTC, YYYY-MM-DDTHH:MM:SS")
    s.add_argument("--scratch", required=True)
    s.add_argument("--family")
    s.add_argument("--allow-copy-only", action="store_true")
    s.add_argument("--data-dir", default="/var/opt/mssql/data")
    s.add_argument("--restore-tz-offset", type=int, default=0, help="minutes local-minus-UTC of the restoring instance")
    s.add_argument("--out", required=True)
    a = p.parse_args()
    return {"probe": cmd_probe, "stop": cmd_stop, "primaries": cmd_primaries, "hadr": cmd_hadr,
            "oldop": cmd_oldop, "pitr": cmd_pitr}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
