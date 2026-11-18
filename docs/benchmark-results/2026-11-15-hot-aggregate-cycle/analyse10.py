"""Step 10: one run of run-step10.sh cut into the spans before, during and after the held snapshot (hold10.sh's
<label>_hold.log; a control run is cut at the same nominal seconds, 30 and 30 + hold), then the same figures every
5 s, then the autovacuum passes on tandem_outbox.
Per span: events received and writer commits per second; the hot aggregate's and the others' deliveries per second,
queue (PENDING + IN_FLIGHT, mean and max of the 1 s samples) and oldest unfinished row (max), and the mean latency
Little's law gives (queue over deliveries); the per second latency of all events (median of the per second p50, median
and max of the per second p99); the claims (both claim statements together: calls per event, ms per call, µs per
event, shared buffers per event, the share of calls on the per-aggregate claim); entries read per scan of
idx_tandem_outbox_aggregate, idx_tandem_outbox_dispatch and idx_tandem_outbox_pending_id; dead tuples of tandem_outbox at the span's end; mark DONE
and INSERT ms per call; PostgreSQL CPU ms per event from /proc; CPU and memory per container from <label>_resources.csv
(docker stats: the harness JVM holds the relay and the load generator together).
pg_stat_statements and the table statistics are read every 5 s, /proc every 2 s, the timeline and the queue every 1 s:
span edges snap to those.
usage: python3 -I analyse10.py <runs dir> <label> [nominal hold s for a control run, default 45]"""
import collections, csv, datetime, glob, json, os, re, statistics, sys

d, lab = sys.argv[1], sys.argv[2]
NOMINAL = float(sys.argv[3]) if len(sys.argv) > 3 else 45
s = json.loads(open(os.path.join(d, lab + "_summary.jsonl")).readline())
T0, T1 = s["measure_start_ms"], s["measure_end_ms"]
tl = list(csv.DictReader(open(glob.glob(os.path.join(d, lab + "_S*timeline.csv"))[0])))

hs = he = None
hf = os.path.join(d, lab + "_hold.log")
if os.path.exists(hf):
    for line in open(hf):
        if line.startswith("hold_start_ms"):
            hs = int(line.split()[1])
        elif line.startswith("hold_end_ms"):
            he = int(line.split()[1])
held = hs is not None
if not held:
    hs, he = T0 + 30_000, T0 + 30_000 + NOMINAL * 1000


def at(rows, key, t):
    return min(rows, key=lambda r: abs(int(r[key]) - t))


def nearest(snaps, t):
    return min(snaps, key=lambda x: abs(x[0] - t))


# pg_stat_statements, 5 s: per snapshot {queryid: (calls, exec_ms, buffers, text)}
pgss = collections.defaultdict(dict)
for r in csv.reader(open(os.path.join(d, lab + "_pgss.tsv")), delimiter="\t"):
    if len(r) >= 13 and r[0].isdigit():
        pgss[int(r[0]) * 1000][r[1]] = (float(r[2]), float(r[3]), float(r[5]) + float(r[6]), r[12])
PG = sorted(pgss.items())
GROUPS = {"claim": lambda q: q.startswith(("WITH claimed AS", "WITH RECURSIVE")),
          "claim_agg": lambda q: q.startswith("WITH RECURSIVE"),
          "done": lambda q: q.startswith("UPDATE tandem_outbox o SET status") and "acked" in q,
          "insert": lambda q: q.startswith("INSERT INTO tandem_outbox")}


def pgss_delta(a, b):
    (ta, A), (tb, B) = nearest(PG, a), nearest(PG, b)
    out = {g: [0.0, 0.0, 0.0] for g in GROUPS}
    for k, v in B.items():
        base = A.get(k, (0, 0, 0, ""))
        for g, f in GROUPS.items():
            if f(v[3]):
                for i in range(3):
                    out[g][i] += v[i] - base[i]
    return ta, tb, out


tab = collections.defaultdict(dict)
for r in csv.reader(open(os.path.join(d, lab + "_tabstat.tsv")), delimiter="\t"):
    if len(r) >= 15 and r[0].isdigit():
        tab[int(r[0]) * 1000][r[3]] = [int(x) for x in r[4:15]]
TB = sorted(tab.items())


def idx_per_scan(a, b, name):
    (_, I), (_, J) = nearest(TB, a), nearest(TB, b)
    if name not in I or name not in J:
        return float("nan")
    return (J[name][1] - I[name][1]) / max(1, J[name][0] - I[name][0])


def dead_at(t):
    return nearest(TB, t)[1].get("tandem_outbox", [0] * 11)[5]


proc, cur = [], None
for line in open(os.path.join(d, lab + "_proc.raw"), errors="replace"):
    if line.startswith("T "):
        cur = (int(line.split()[1]), {}); proc.append(cur); continue
    try:
        rest = line[line.rindex(")") + 2:].split()
        cur[1][int(line.split()[0])] = int(rest[11]) + int(rest[12])
    except (ValueError, IndexError, TypeError):
        pass


def received(a, b):
    return int(at(tl, "ts_epoch_ms", b)["received_total"]) - int(at(tl, "ts_epoch_ms", a)["received_total"])


def pg_proc_ms_per_event(a, b):
    (xa, X), (xb, Y) = nearest(proc, a), nearest(proc, b)
    cpu_ms = sum(v - X.get(p, 0) for p, v in Y.items()) * 10
    return cpu_ms / max(1, received(xa, xb))


Q = []
qf = os.path.join(d, lab + "_queue.tsv")
if os.path.exists(qf):
    for r in csv.reader(open(qf), delimiter="\t"):
        if len(r) >= 12 and r[0].isdigit():
            Q.append([int(r[0])] + [int(x) if x.lstrip("-").isdigit() else 0 for x in r[1:8]] + [r[8], r[9],
                                                                                                int(r[10] or 0), int(r[11] or 0)])
RES = [r for r in csv.DictReader(open(os.path.join(d, lab + "_resources.csv"))) if r["ts_ms"].isdigit()]


def resources(a, b, events):
    out = {}
    secs = (b - a) / 1000
    v = [r for r in RES if a <= int(r["ts_ms"]) <= b and r["cpu_pct"] not in ("", "?")]
    total = 0.0
    for key, match in (("JVM", lambda r: r["source"] == "harness-jvm"),
                       ("PostgreSQL", lambda r: r["image"].startswith("postgres") and r["source"] != "tandem-step8"),
                       ("Kafka", lambda r: "kafka" in r["image"])):
        w = [r for r in v if match(r)]
        if w:
            cpu = statistics.fmean(float(r["cpu_pct"]) for r in w)
            per = cpu / 100 * secs * 1000 / max(1, events)
            total += per
            out[key] = (cpu, per, statistics.fmean(float(r["mem_mb"]) for r in w), max(float(r["mem_mb"]) for r in w))
    out["total"] = total
    return out


def queue_stats(a, b):
    w = [q for q in Q if a <= q[0] <= b]
    if len(w) < 2:
        return None
    secs = (w[-1][0] - w[0][0]) / 1000
    hot_q = [q[2] + q[4] for q in w]
    oth_q = [q[3] + q[5] for q in w]
    hot_c = w[-1][1] - w[0][1]
    tot_c = int(at(tl, "ts_epoch_ms", w[-1][0])["committed_total"]) - int(at(tl, "ts_epoch_ms", w[0][0])["committed_total"])
    hot_del = (hot_c - (hot_q[-1] - hot_q[0])) / secs
    oth_del = (tot_c - hot_c - (oth_q[-1] - oth_q[0])) / secs
    return dict(hot_del=hot_del, oth_del=oth_del, hot_q=statistics.fmean(hot_q), hot_qmax=max(hot_q),
                oth_q=statistics.fmean(oth_q), oth_qmax=max(oth_q), hot_old=max(q[6] for q in w),
                oth_old=max(q[7] for q in w), hot_little=statistics.fmean(hot_q) / hot_del * 1000 if hot_del > 0 else float("nan"),
                oth_little=statistics.fmean(oth_q) / oth_del * 1000 if oth_del > 0 else float("nan"),
                hold_age=max(q[10] for q in w), other_snap=max(q[11] for q in w))


def lat(a, b):
    w = [r for r in tl if a <= int(r["ts_epoch_ms"]) <= b and int(r["lat_n"] or 0) > 0]
    if not w:
        return (float("nan"),) * 3
    return (statistics.median(float(r["lat_p50_ms"]) for r in w), statistics.median(float(r["lat_p99_ms"]) for r in w),
            max(float(r["lat_p99_ms"]) for r in w))


def span_row(name, a, b):
    secs = (b - a) / 1000
    ev = received(a, b)
    com = int(at(tl, "ts_epoch_ms", b)["committed_total"]) - int(at(tl, "ts_epoch_ms", a)["committed_total"])
    ta, tb, g = pgss_delta(a, b)
    pev = received(ta, tb)
    c = g["claim"]
    qs = queue_stats(a, b) or {}
    l50, l99, l99max = lat(a, b)
    rs = resources(a, b, ev)
    f = lambda k, fmt="{:.0f}": fmt.format(qs[k]) if k in qs else ""
    row = dict(
        span=name, secs=f"{secs:.0f}", ev_s=f"{ev / secs:.0f}", com_s=f"{com / secs:.0f}",
        hot_del=f("hot_del"), oth_del=f("oth_del"), hot_q=f"{f('hot_q')} / {f('hot_qmax')}",
        oth_q=f"{f('oth_q')} / {f('oth_qmax')}", hot_old=f("hot_old"), oth_old=f("oth_old"),
        hot_little=f("hot_little", "{:.1f}"), oth_little=f("oth_little", "{:.1f}"),
        lat=f"{l50:.1f} / {l99:.0f} / {l99max:.0f}",
        claims_ev=f"{c[0] / max(1, pev):.2f}", claim_ms=f"{c[1] / max(1, c[0]):.3f}",
        claim_us_ev=f"{c[1] * 1000 / max(1, pev):.0f}", claim_buf_ev=f"{c[2] / max(1, pev):.0f}",
        agg_share=f"{g['claim_agg'][0] / max(1, c[0]):.2f}",
        idx_agg=f"{idx_per_scan(a, b, 'idx_tandem_outbox_aggregate'):.1f}",
        idx_disp=f"{idx_per_scan(a, b, 'idx_tandem_outbox_dispatch'):.1f}",
        idx_pend=f"{idx_per_scan(a, b, 'idx_tandem_outbox_pending_id'):.1f}",
        dead=str(dead_at(b)),
        done_ms=f"{g['done'][1] / max(1, g['done'][0]):.3f}", ins_ms=f"{g['insert'][1] / max(1, g['insert'][0]):.3f}",
        pg_proc=f"{pg_proc_ms_per_event(a, b):.2f}",
        snap=f"{qs.get('hold_age', 0) / 1000:.1f}", other_snap=f"{qs.get('other_snap', 0):.0f}")
    for k in ("JVM", "PostgreSQL", "Kafka"):
        if k in rs:
            cpu, per, mm, mx = rs[k]
            row[k] = f"{cpu:.0f}, {per:.2f}, {mm:.0f} / {mx:.0f}"
    row["total"] = f"{rs['total']:.2f}"
    return row


load = [r for r in tl if r["phase"] != "warmup" and float(r["committed_ps"]) > 0]
busy = [r for r in tl if r["phase"] != "warmup" and float(r["received_ps"]) > 0]
t_end = max(T1, int(busy[-1]["ts_epoch_ms"])) if busy else T1
print(f"{lab}: {'held' if held else 'control, nominal'} span {(hs - T0) / 1000:.1f} to {(he - T0) / 1000:.1f} s of the "
      f"window ({(he - hs) / 1000:.1f} s); window {(T1 - T0) / 1000:.0f} s, last event received at "
      f"{(t_end - T0) / 1000:.0f} s; duplicates {s['duplicates']}, lost {s['lost']}, ordering violations "
      f"{s['ordering_violations']}, drain after stop {s['drain_after_stop_s']:.1f} s, timed out {s['drain_timed_out']}; "
      f"whole window: hot p50 / p99 {s.get('hot_p50_ms', float('nan')):.1f} / {s.get('hot_p99_ms', float('nan')):.1f} ms, "
      f"others {s.get('cold_p50_ms', float('nan')):.1f} / {s.get('cold_p99_ms', float('nan')):.1f} ms, all "
      f"{s['lat_p50_ms']:.1f} / {s['lat_p99_ms']:.1f} ms, write p50 / p99 {s['write_p50_ms']:.1f} / {s['write_p99_ms']:.1f} ms")
spans = [("before", T0, hs), ("held", hs, he), ("after", he, T1), ("after, first 10 s", he, he + 10_000),
         ("after, 10 s to end", he + 10_000, T1)]
if t_end > T1 + 2000:
    spans.append(("drain", T1, t_end))
rows = [span_row(*x) for x in spans]
heads = [("Span", "span"), ("s", "secs"), ("Events/s received", "ev_s"), ("Writer commits/s", "com_s"),
         ("Hot delivered/s", "hot_del"), ("Others delivered/s", "oth_del"), ("Hot queue mean / max", "hot_q"),
         ("Others queue mean / max", "oth_q"), ("Hot oldest unfinished max (ms)", "hot_old"),
         ("Others oldest max (ms)", "oth_old"), ("Hot mean latency, Little (ms)", "hot_little"),
         ("Others mean latency, Little (ms)", "oth_little"), ("All events: per s p50 median / p99 median / p99 max (ms)", "lat"),
         ("Claims per event", "claims_ev"), ("Claim ms per call", "claim_ms"), ("Claim µs per event", "claim_us_ev"),
         ("Claim buffers per event", "claim_buf_ev"), ("Share of claims per aggregate", "agg_share"),
         ("idx_tandem_outbox_aggregate entries per scan", "idx_agg"), ("idx_tandem_outbox_dispatch entries per scan", "idx_disp"),
         ("idx_tandem_outbox_pending_id entries per scan", "idx_pend"),
         ("Dead tuples at the span's end", "dead"), ("Mark DONE ms per call", "done_ms"), ("INSERT ms per call", "ins_ms"),
         ("PostgreSQL CPU ms/event (/proc)", "pg_proc"), ("Held snapshot age max (s)", "snap"),
         ("Other backends' oldest snapshot max (ms)", "other_snap"),
         ("JVM CPU %, ms/event, mem mean / max (MB)", "JVM"), ("PostgreSQL CPU %, ms/event, mem mean / max", "PostgreSQL"),
         ("Kafka CPU %, ms/event, mem mean / max", "Kafka"), ("Total CPU ms/event (docker stats)", "total")]
print("| " + " | ".join(r["span"] for r in [dict(span="")] + rows) + " |")
print("|---" * (len(rows) + 1) + "|")
for h, k in heads[1:]:
    print(f"| {h} | " + " | ".join(r.get(k, "") for r in rows) + " |")

print()
print("Every 5 s (pg_stat_statements and table statistics intervals; t is the interval's end, in s of the window)")
print("| t | Held snapshot age (s) | Events/s | Claim ms/call | Claim µs/event | Claim buffers/event | Per-aggregate share "
      "| idx_agg entries/scan | Dead tuples | Hot queue max | Hot oldest max (ms) | Others oldest max (ms) | All events p99 max (ms) |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
snaps = [t for t, _ in PG if T0 - 5000 <= t <= t_end + 5000]
for a, b in zip(snaps, snaps[1:]):
    ev = received(a, b)
    _, _, g = pgss_delta(a, b)
    c = g["claim"]
    w = [q for q in Q if a < q[0] <= b]
    l = [float(r["lat_p99_ms"]) for r in tl if a < int(r["ts_epoch_ms"]) <= b and int(r["lat_n"] or 0) > 0]
    print(f"| {(b - T0) / 1000:.0f} | {max((q[10] for q in w), default=0) / 1000:.1f} | {ev / ((b - a) / 1000):.0f} | "
          f"{c[1] / max(1, c[0]):.3f} | {c[1] * 1000 / max(1, ev):.0f} | {c[2] / max(1, ev):.0f} | "
          f"{g['claim_agg'][0] / max(1, c[0]):.2f} | {idx_per_scan(a, b, 'idx_tandem_outbox_aggregate'):.1f} | {dead_at(b)} | "
          f"{max((q[2] + q[4] for q in w), default=0)} | {max((q[6] for q in w), default=0)} | "
          f"{max((q[7] for q in w), default=0)} | {max(l) if l else 0:.0f} |")

print()
print("Autovacuum passes on tandem_outbox (s of the window: removed, remain, dead but not yet removable, index entries removed)")
pl = os.path.join(d, lab + "_pg.log")
if os.path.exists(pl):
    txt = open(pl, errors="replace").read()
    for m in re.finditer(r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+) UTC \[\d+\] LOG:  automatic vacuum of table \"[^\"]*tandem_outbox\"(.*?)(?=\n\d{4}-|\Z)", txt, re.S):
        t = datetime.datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=datetime.timezone.utc).timestamp() * 1000
        body = m.group(2)
        tu = re.search(r"tuples: (\d+) removed, (\d+) remain, (\d+) are dead but not yet removable", body)
        ix = re.search(r"had (\d+) dead item identifiers removed", body)
        if tu:
            print(f"- {(t - T0) / 1000:.1f} s: removed {tu.group(1)}, remain {tu.group(2)}, not yet removable {tu.group(3)}, "
                  f"dead item identifiers removed {ix.group(1) if ix else 0}")

cyc = []
for f in glob.glob(os.path.join(d, lab + "-cycle", "*.csv")):
    for r in csv.DictReader(open(f)):
        cyc.append((int(r["epoch_ms"]), int(r["claim_us"]), int(r["run_len"] or 0)))
if cyc:
    print()
    print("Hot aggregate per second around the hold's end, from the cycle timing (rows marked DONE, claim ms p50 / max of "
          "the claims that brought them)")
    by = collections.defaultdict(list)
    for t, c, _ in cyc:
        by[int((t - he) // 1000)].append(c / 1000)
    print("| s from release | " + " | ".join(str(k) for k in range(-5, 21)) + " |")
    print("|---" * 27 + "|")
    print("| rows | " + " | ".join(str(len(by.get(k, []))) for k in range(-5, 21)) + " |")
    print("| claim ms p50 | " + " | ".join(f"{statistics.median(by[k]):.2f}" if by.get(k) else "" for k in range(-5, 21)) + " |")
    print("| claim ms max | " + " | ".join(f"{max(by[k]):.1f}" if by.get(k) else "" for k in range(-5, 21)) + " |")
