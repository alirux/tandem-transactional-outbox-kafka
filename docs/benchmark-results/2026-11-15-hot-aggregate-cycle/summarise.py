"""One line per run of run-one.sh: the scenario's headline numbers (<label>_summary.jsonl, the timeline), the claims
from pg_stat_statements (<label>_claim.csv, pgss-sampler.sh: all claims, and the share of them run id-ordered with
their mean cost) and, for S3, the hot aggregate's cycle from the spike's
per-row timing (<label>-cycle/*.csv) over the drain (its *_in_gap columns count everything the worker did since
the previous row of the aggregate was marked DONE, so they are per cycle), the phase after the load stops, when the hot aggregate is the
only work left. Since step 6 also, for S3, the hot rows marked DONE per second during the load and how fast the queue
grew meanwhile, and the mean run length (rows of one aggregate a claim returned: over all claims from the cycle timing's
log lines, and for the hot aggregate from its per-row lines), and for every run the mean CPU and peak memory of the
harness JVM (relay and driver), PostgreSQL and Kafka from <label>_resources.csv over the measured window and the drain.
usage: python3 -I summarise.py <runs dir> [label...]"""
import csv, glob, json, os, statistics, sys

d = sys.argv[1]
only = set(sys.argv[2:])


def pct(values, p):
    if not values:
        return float("nan")
    s = sorted(values)
    return s[max(0, int(-(-len(s) * p // 1)) - 1)]


def claims_between(label, t0, t1):
    """pg_stat_statements claim calls and exec ms between two epoch seconds (nearest samples)."""
    f = os.path.join(d, label + "_claim.csv")
    rows = [r for r in csv.DictReader(open(f)) if r["calls"]] if os.path.exists(f) else []
    rows = [r for r in rows if t0 <= int(r["t"]) <= t1]
    if len(rows) < 2:
        return None
    a, b = rows[0], rows[-1]
    return (int(b["calls"]) - int(a["calls"]), float(b["exec_ms"]) - float(a["exec_ms"]),
            int(a["t"]), int(b["t"]), int(b["agg_calls"]) - int(a["agg_calls"]),
            float(b["agg_exec_ms"]) - float(a["agg_exec_ms"]))


def id_claims(c):
    """Share of the claims run id-ordered (all workers) and their mean database cost."""
    n, ms = c[0] - c[4], c[1] - c[5]
    return dict(id_claim_share=f"{n / c[0]:.3f}" if c[0] else "", id_claim_ms_per_call=f"{ms / n:.2f}" if n else "")


def timeline_at(tl, t):
    """The timeline row closest to epoch second t."""
    return min(tl, key=lambda r: abs(int(r["ts_epoch_ms"]) // 1000 - t))


def cycle_rows(label, t0_ms, t1_ms):
    rows = []
    for f in glob.glob(os.path.join(d, label + "-cycle", "*.csv")):
        for r in csv.DictReader(open(f)):
            if t0_ms <= int(r["epoch_ms"]) <= t1_ms:
                rows.append({k: int(v) for k, v in r.items()})
    return rows


PHASES = ["cycle", "gap", "claim", "send_to_ack", "ack_to_flush", "mark_done"]

cols = ["label", "scenario", "props", "events", "p50_ms", "p99_ms", "hot_n", "hot_p50_ms", "hot_p99_ms", "cold_p50_ms",
        "cold_p99_ms", "write_p50_ms", "write_p99_ms", "load_commits_per_s", "fsync_ms_per_sync", "left_queued", "drain_s", "hot_drain_per_s", "claims_per_event", "commits_per_event",
        "claim_ms_per_call", "id_claim_share", "id_claim_ms_per_call", "slow_cycle_share", "wal_per_event"]
cols += [f"{p}_{s}" for p in PHASES for s in ("mean_ms", "p50_ms", "p99_ms")]
cols += ["claims_per_cycle", "empty_claims_per_cycle", "waits_per_cycle", "wait_ms_per_cycle", "dups", "lost_minus_queued",
         "ordering"]
cols += ["p95_ms", "load_claims_per_event", "load_commits_per_event", "hot_load_per_s", "queue_growth_per_s", "empty_s", "run_len_all", "hot_run_len_load", "hot_run_len_drain",
         "jvm_cpu_pct", "jvm_mem_mean_mb", "jvm_mem_max_mb", "pg_cpu_pct", "pg_mem_mean_mb", "pg_mem_max_mb",
         "kafka_cpu_pct", "kafka_mem_mean_mb", "kafka_mem_max_mb", "window_s", "window_events",
         "jvm_cpu_ms_per_event", "pg_cpu_ms_per_event", "kafka_cpu_ms_per_event"]
print("\t".join(cols))


def run_length_all(label):
    """Rows over runs claimed, all workers, whole run, from the cycle timing's INFO lines (step 6 on)."""
    f = os.path.join(d, label + "_driver.log")
    rows = runs = 0
    if os.path.exists(f):
        for line in open(f, errors="replace"):
            if "Spike cycle timing" in line and "runsClaimed:" in line:
                rows += int(line.split("rowsClaimed:", 1)[1].split(",", 1)[0])
                runs += int(line.split("runsClaimed:", 1)[1].split(",", 1)[0])
    return f"{rows / runs:.2f}" if runs else ""


def hot_run_length(rows):
    """Mean length of the hot aggregate's runs, per claim: each row carries the length of the run it came in."""
    lens = [r["run_len"] for r in rows if r.get("run_len")]
    return f"{len(lens) / sum(1 / n for n in lens):.2f}" if lens else ""


def resources(label, t0_ms, t1_ms, events):
    """Mean CPU (% of one core) and mean / peak memory per process over [t0, t1], and CPU ms per event received
    in that window. The harness JVM holds the relay and the load generator together."""
    f = os.path.join(d, label + "_resources.csv")
    out = {}
    if not os.path.exists(f):
        return out
    samples = [r for r in csv.DictReader(open(f)) if r["ts_ms"].isdigit() and t0_ms <= int(r["ts_ms"]) <= t1_ms]
    secs = (t1_ms - t0_ms) / 1000
    out["window_s"] = f"{secs:.0f}"
    out["window_events"] = events
    # tandem-step8 is step 8's offline PostgreSQL (step8-explain/), which was running beside the harness during S3Pc
    for key, match in (("jvm", lambda r: r["source"] == "harness-jvm"),
                       ("pg", lambda r: r["image"].startswith("postgres") and r["source"] != "tandem-step8"),
                       ("kafka", lambda r: "kafka" in r["image"])):
        v = [r for r in samples if match(r) and r["cpu_pct"] not in ("", "?")]
        if v:
            cpu = statistics.fmean(float(r["cpu_pct"]) for r in v)
            out[key + "_cpu_pct"] = f"{cpu:.0f}"
            out[key + "_mem_mean_mb"] = f"{statistics.fmean(float(r['mem_mb']) for r in v):.0f}"
            out[key + "_mem_max_mb"] = f"{max(float(r['mem_mb']) for r in v):.0f}"
            if events:
                out[key + "_cpu_ms_per_event"] = f"{cpu / 100 * secs * 1000 / events:.2f}"
    return out
    samples = [r for r in csv.DictReader(open(f)) if r["ts_ms"].isdigit() and t0_ms <= int(r["ts_ms"]) <= t1_ms]
    for key, match in (("jvm", lambda r: r["image"] == "jvm"), ("pg", lambda r: r["image"].startswith("postgres")),
                       ("kafka", lambda r: "kafka" in r["image"])):
        v = [r for r in samples if match(r)]
        if v:
            out[key + "_cpu_pct"] = f"{statistics.fmean(float(r['cpu_pct']) for r in v):.0f}"
            if key == "jvm":
                out["jvm_mem_max_mb"] = f"{max(float(r['mem_mb']) for r in v):.0f}"
    return out
props = {}
held = {}
prog = os.path.join(d, "progress.txt")
if os.path.exists(prog):
    for line in open(prog):
        parts = line.split()
        if len(parts) > 2 and parts[1] == "start" and "props:[" in line:
            p = line.split("props:[", 1)[1].split("]", 1)[0]
            props[parts[2]] = " ".join(x.replace("-Dtandem.spike.", "").replace("-Dbench.generator.", "").replace("=true", "")
                                       for x in p.split()) or "none"
            if "tree:[" in line:
                # step 12: a run of another tree's build (run-one.sh with TANDEM_TREE), named after the tree's folder
                props[parts[2]] += " tree:" + os.path.basename(line.split("tree:[", 1)[1].split("]", 1)[0].rstrip("/"))
            # step 13: a held snapshot (hold line) or a paused broker (pause line) logged just before the start line
            props[parts[2]] += held.get(parts[2], "")
        elif len(parts) > 3 and parts[1] == "start" and parts[3].startswith("arm:"):
            # run-diag8.sh names the arm instead of listing the switches (step 8), and the generator's switch (step 9)
            # step 10 runs main from its own tree (home:[...tandem-baseline]), not this tree with the switches off
            arm = "main" if "home:[" in line and "tandem-baseline" in line else \
                {"arm:C": "C", "arm:R": "R", "arm:main": "none"}.get(parts[3], parts[3])
            props[parts[2]] = arm + " diag8" + (" updateReturning" if "bench.generator.updateReturning=true" in line else "") \
                + held.get(parts[2], "")
        elif len(parts) > 4 and parts[1] == "hold" and parts[4].startswith("hold_s:") and parts[4] != "hold_s:0":
            # step 10: a snapshot held open from 30 s into the window for hold_s seconds (hold10.sh)
            held[parts[2]] = " held" + parts[4].split(":", 1)[1] + "s"
        elif len(parts) > 4 and parts[1] == "pause" and parts[4].startswith("pause_s:"):
            # step 13: the Kafka broker paused for pause_s seconds from 20 s into the window (pause13.sh)
            held[parts[2]] = " brokerPaused" + parts[4].split(":", 1)[1] + "s"
for f in sorted(glob.glob(os.path.join(d, "*_summary.jsonl"))):
    label = os.path.basename(f)[:-len("_summary.jsonl")]
    if only and label not in only:
        continue
    s = [json.loads(l) for l in open(f) if l.strip()][-1]
    sc = s["scenario"]
    tl_f = sorted(glob.glob(os.path.join(d, f"{label}_{sc}*_timeline.csv")))
    tl = list(csv.DictReader(open(tl_f[0]))) if tl_f else []
    out = {c: "" for c in cols}
    out.update(label=label, scenario=sc, props=props.get(label, "?"), dups=s["duplicates"],
               ordering=s["ordering_violations"],
               lost_minus_queued=s["lost"] - (s.get("native_backlog_at_end") or 0))
    out["run_len_all"] = run_length_all(label)
    meas_all = [r for r in tl if r["phase"] != "warmup"]
    if meas_all:
        # From the measured window's start to the timeline's end (the drain included), events received over it.
        busy = [r for r in meas_all if float(r["received_ps"]) > 0] or meas_all
        w0, w1 = int(meas_all[0]["ts_epoch_ms"]), int(busy[-1]["ts_epoch_ms"])
        ev = int(busy[-1]["received_total"]) - int(meas_all[0]["received_total"])
        out.update(resources(label, w0, w1, ev))
    if sc == "S2":
        meas = [r for r in tl if r["phase"] not in ("warmup",)]
        t0, t1 = int(meas[0]["ts_epoch_ms"]) // 1000, int(meas[-1]["ts_epoch_ms"]) // 1000
        c = claims_between(label, t0, t1)
        events = None
        if c:
            ev = int(timeline_at(tl, c[3])["received_total"]) - int(timeline_at(tl, c[2])["received_total"])
            events = ev
            out.update(claims_per_event=f"{c[0] / ev:.2f}", claim_ms_per_call=f"{c[1] / c[0]:.3f}", **id_claims(c))
        out.update(events=events or "", p50_ms=f"{s['lat_p50_ms']:.1f}", p95_ms=f"{s['lat_p95_ms']:.1f}",
                   p99_ms=f"{s['lat_p99_ms']:.1f}",
                   commits_per_event=f"{s['pg_xact_per_event']:.2f}", wal_per_event=f"{s['wal_bytes_per_event']:.0f}")
    elif sc == "S3":
        out.update(hot_n=s["hot_n"], hot_p50_ms=f"{s['hot_p50_ms']:.0f}", hot_p99_ms=f"{s['hot_p99_ms']:.0f}",
                   cold_p50_ms=f"{s['cold_p50_ms']:.1f}", cold_p99_ms=f"{s['cold_p99_ms']:.1f}",
                   left_queued=s.get("native_backlog_at_end") if s.get("drain_timed_out") else 0)
        load = [r for r in tl if r["phase"] != "warmup" and float(r["committed_ps"]) > 0]
        t0_ms = int(load[-1]["ts_epoch_ms"]) + 1000   # the first full second without writes
        drain = [r for r in tl if int(r["ts_epoch_ms"]) >= t0_ms]
        # No timeline row after the load: the relay kept up and the queue was empty when the writes stopped.
        t1_ms = int(drain[-1]["ts_epoch_ms"]) if drain else t0_ms
        secs = (t1_ms - t0_ms) / 1000
        rows = cycle_rows(label, t0_ms, t1_ms)
        # During the load: the hot rows marked DONE per second, and how fast the queue (nearly all hot rows) grew.
        l0_ms, l1_ms = int(load[0]["ts_epoch_ms"]), int(load[-1]["ts_epoch_ms"])
        load_rows = cycle_rows(label, l0_ms, l1_ms)
        out["hot_load_per_s"] = f"{len(load_rows) / ((l1_ms - l0_ms) / 1000):.1f}"
        out["hot_run_len_load"] = hot_run_length(load_rows)
        # Claims and relay transactions per event received over the load (warmup excluded); the drain's own columns
        # are empty for a run whose queue was empty when the writes stopped.
        lc = claims_between(label, l0_ms // 1000, l1_ms // 1000)
        if lc:
            a_, b_ = timeline_at(tl, lc[2]), timeline_at(tl, lc[3])
            lev = int(b_["received_total"]) - int(a_["received_total"])
            if lev > 0:
                out["load_claims_per_event"] = f"{lc[0] / lev:.2f}"
                out["load_commits_per_event"] = f"{(int(b_['xact_commit']) - int(a_['xact_commit'])) / lev:.2f}"
        out["hot_run_len_drain"] = hot_run_length(rows)
        out["queue_growth_per_s"] = f"{(int(load[-1]['native_backlog']) - int(load[0]['native_backlog'])) / ((l1_ms - l0_ms) / 1000):.1f}"
        out["empty_s"] = f"{s['drain_after_stop_s']:.0f}" if not s.get("drain_timed_out") else ">timeout"
        # Over the time the hot queue lasted: a drain that empties it before the timeout is not slowed by the idle end.
        busy = (max(r["epoch_ms"] for r in rows) - t0_ms) / 1000 if rows else 0
        out.update(drain_s=f"{secs:.0f}", hot_drain_per_s=f"{len(rows) / busy:.1f}" if busy > 0 else "")
        busy_end_ms = max(r["epoch_ms"] for r in rows) if rows else t1_ms
        c = claims_between(label, t0_ms // 1000, busy_end_ms // 1000)
        if c:
            a, b = timeline_at(tl, c[2]), timeline_at(tl, c[3])
            ev = int(b["received_total"]) - int(a["received_total"])
            xact = int(b["xact_commit"]) - int(a["xact_commit"])
            if ev > 0:
                out.update(events=ev, claims_per_event=f"{c[0] / ev:.2f}", commits_per_event=f"{xact / ev:.2f}",
                           claim_ms_per_call=f"{c[1] / c[0]:.3f}", **id_claims(c))
        for p in PHASES:
            v = [r[p + "_us"] / 1000 for r in rows]
            if v:
                out[p + "_mean_ms"] = f"{statistics.fmean(v):.2f}"
                out[p + "_p50_ms"] = f"{pct(v, 0.5):.2f}"
                out[p + "_p99_ms"] = f"{pct(v, 0.99):.2f}"
        if rows:
            # Share of the hot drain spent in cycles over 50 ms: the id-ordered claim's retries over the hot chain.
            total = sum(r["cycle_us"] for r in rows)
            out["slow_cycle_share"] = f"{sum(r['cycle_us'] for r in rows if r['cycle_us'] > 50_000) / total:.3f}"
            out["claims_per_cycle"] = f"{statistics.fmean(r['claims_in_gap'] for r in rows):.2f}"
            out["empty_claims_per_cycle"] = f"{statistics.fmean(r['empty_claims_in_gap'] for r in rows):.2f}"
            out["waits_per_cycle"] = f"{statistics.fmean(r['waits_in_gap'] for r in rows):.2f}"
            out["wait_ms_per_cycle"] = f"{statistics.fmean(r['wait_us_in_gap'] for r in rows) / 1000:.2f}"
    out.update(write_p50_ms=f"{s['write_p50_ms']:.1f}", write_p99_ms=f"{s['write_p99_ms']:.1f}")
    load = [r for r in tl if r["phase"] != "warmup" and float(r["committed_ps"]) > 0]
    if load:
        out["load_commits_per_s"] = f"{statistics.fmean(float(r['committed_ps']) for r in load):.0f}"
        l0, l1 = int(load[0]["ts_epoch_ms"]), int(load[-1]["ts_epoch_ms"])
        pf = os.path.join(d, label + "_pg.csv")
        if os.path.exists(pf):
            pg = [r for r in csv.DictReader(open(pf)) if l0 <= int(r["ts_ms"]) <= l1 and r["wal_sync_s"]]
            syncs = sum(float(r["wal_sync_s"]) for r in pg)
            if syncs:
                out["fsync_ms_per_sync"] = f"{sum(float(r['wal_sync_ms_s']) for r in pg) / syncs:.2f}"
    print("\t".join(str(out[c]) for c in cols))
