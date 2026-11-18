"""Step 13: one block of figures per run of run-step13.sh, for every scenario of the step (summarise.py covers S2 and
S3 only, and over fixed spans; this one cuts each run where its scenario has a phase that matters).

Per run: the writer (commits per second over the load, write p50 / p99 from the harness's summary, or the median of
the per second figures where the summary has none), end to end latency (S2 p50 / p95 / p99; S3 hot and others p50 /
p99; S11 the outage window's), deliveries per second, the queue (peak of the timeline's native backlog, left at the
end, drain after the load), correctness, and the claims from pg_stat_statements (pgss-sampler.sh, 5 s readings):
claims and relay transactions per event received, ms per call, the share of claims run per aggregate (the adaptive
fallback; 0 when it is off) and each statement's mean and slowest call, over the spans named below. CPU and memory per
process from <label>_resources.csv (docker stats; the harness JVM holds the relay and the load generator together):
mean CPU in percent of one core, mean / peak memory in MB, CPU ms per event received over the span.
Spans: S2 the measured window; S3 the load (measured window) and the drain after it, the whole run for the resources;
S3 with a broker pause (pause13.sh) also before, during and after the pause, and the hot queue from <label>_queue.tsv;
S1 the whole ramp and each step; S11 the outage and the recovery.
usage: python3 -I analyse13.py <runs dir> <label>..."""
import csv, glob, json, os, statistics, sys

d = sys.argv[1]


def f2(x, n=2):
    return "" if x is None else f"{x:.{n}f}"


def load(label):
    s = [json.loads(l) for l in open(os.path.join(d, label + "_summary.jsonl")) if l.strip()]
    tl = list(csv.DictReader(open(glob.glob(os.path.join(d, label + "_S*_timeline.csv"))[0])))
    cl = [r for r in csv.DictReader(open(os.path.join(d, label + "_claim.csv"))) if r.get("calls")]
    res = [r for r in csv.DictReader(open(os.path.join(d, label + "_resources.csv"))) if r["ts_ms"].isdigit()]
    return s, tl, cl, res


def at(rows, key, t, scale=1):
    return min(rows, key=lambda r: abs(int(r[key]) * scale - t))


def claims(cl, tl, t0_ms, t1_ms):
    """Claims between two instants (nearest 5 s readings), against events received and commits between the same."""
    a, b = at(cl, "t", t0_ms, 1000), at(cl, "t", t1_ms, 1000)
    if int(b["t"]) <= int(a["t"]):
        return None
    ta, tb = at(tl, "ts_epoch_ms", int(a["t"]) * 1000), at(tl, "ts_epoch_ms", int(b["t"]) * 1000)
    ev = int(tb["received_total"]) - int(ta["received_total"])
    xact = int(tb["xact_commit"]) - int(ta["xact_commit"])
    n = int(b["calls"]) - int(a["calls"])
    ms = float(b["exec_ms"]) - float(a["exec_ms"])
    na = int(b["agg_calls"]) - int(a["agg_calls"])
    msa = float(b["agg_exec_ms"]) - float(a["agg_exec_ms"])
    o = dict(span_s=int(b["t"]) - int(a["t"]), events=ev, calls=n)
    if n:
        o.update(claims_per_event=n / ev if ev else None, xact_per_event=xact / ev if ev else None, ms_per_call=ms / n,
                 agg_share=na / n, id_ms=(ms - msa) / (n - na) if n > na else None, agg_ms=msa / na if na else None,
                 us_per_event=ms * 1000 / ev if ev else None)
    return o


def fmt_claims(name, c):
    if not c or not c.get("calls"):
        return f"  claims {name}: none"
    return (f"  claims {name} ({c['span_s']} s, {c['events']} events): {f2(c['claims_per_event'])} claims/event, "
            f"{f2(c['xact_per_event'])} xact/event, {f2(c['ms_per_call'], 3)} ms/call, {f2(c['us_per_event'], 0)} us/event, "
            f"per-aggregate share {f2(c['agg_share'], 3)}, id-ordered {f2(c['id_ms'], 3)} ms, per-aggregate "
            f"{f2(c['agg_ms'], 3)} ms")


def resources(res, t0, t1, ev):
    secs = (t1 - t0) / 1000
    out = []
    tot = 0.0
    for key, match in (("JVM", lambda r: r["source"] == "harness-jvm"),
                       ("PostgreSQL", lambda r: r["image"].startswith("postgres") and r["source"] != "tandem-step8"),
                       ("Kafka", lambda r: "kafka" in r["image"])):
        v = [r for r in res if match(r) and t0 <= int(r["ts_ms"]) <= t1 and r["cpu_pct"] not in ("", "?")]
        if not v:
            continue
        cpu = statistics.fmean(float(r["cpu_pct"]) for r in v)
        per = cpu / 100 * secs * 1000 / ev if ev else None
        tot += per or 0
        out.append(f"{key} {cpu:.0f}% {f2(per)} ms/ev mem {statistics.fmean(float(r['mem_mb']) for r in v):.0f}/"
                   f"{max(float(r['mem_mb']) for r in v):.0f}")
    return f"  resources ({secs:.0f} s, {ev} events): " + "; ".join(out) + f"; total {tot:.2f} ms/ev"


def received(tl, t0, t1):
    a, b = at(tl, "ts_epoch_ms", t0), at(tl, "ts_epoch_ms", t1)
    return int(b["received_total"]) - int(a["received_total"])


def writer(s, tl):
    load = [r for r in tl if r["phase"] != "warmup" and float(r["committed_ps"]) > 0]
    cps = statistics.fmean(float(r["committed_ps"]) for r in load) if load else 0
    if "write_p50_ms" in s:
        w = f"{s['write_p50_ms']:.1f} / {s['write_p99_ms']:.1f}"
    else:
        w = (f"{statistics.median(float(r['write_p50_ms']) for r in load):.1f} / "
             f"{statistics.median(float(r['write_p99_ms']) for r in load):.1f} (per second medians)")
    return f"  writer: {cps:.0f} commits/s, write p50 / p99 {w} ms"


def correctness(s):
    lost = s.get("lost", 0) - (s.get("native_backlog_at_end") or 0)
    return (f"  dups {s.get('duplicates')}, lost minus queued {lost}, ordering {s.get('ordering_violations')}, "
            f"drain after stop {s.get('drain_after_stop_s')} s, timed out {s.get('drain_timed_out')}, "
            f"left {s.get('native_backlog_at_end') if s.get('drain_timed_out') else 0}")


def maxima(cl, t0, t1):
    v = [r for r in cl if t0 <= int(r["t"]) * 1000 <= t1]
    if not v or "agg_max_ms" not in v[-1]:
        return ""
    return f"  slowest single claim so far: per-aggregate {v[-1]['agg_max_ms']} ms, id-ordered {v[-1]['id_max_ms']} ms"


def queue_spans(label, marks):
    """Hot and other queue (PENDING + IN_FLIGHT) from <label>_queue.tsv."""
    f = os.path.join(d, label + "_queue.tsv")
    if not os.path.exists(f):
        return []
    q = [r for r in csv.DictReader(open(f), delimiter="\t") if r["t_ms"].isdigit()]
    return q


for label in sys.argv[2:]:
    s_all, tl, cl, res = load(label)
    s = s_all[-1]
    sc = s["scenario"]
    print(f"== {label} {sc}")
    meas = [r for r in tl if r["phase"] != "warmup"]
    T0 = int(meas[0]["ts_epoch_ms"]) if meas else int(tl[0]["ts_epoch_ms"])
    busy = [r for r in tl if float(r["received_ps"]) > 0]
    TEND = int(busy[-1]["ts_epoch_ms"])
    print(writer(s, tl))
    print(f"  peak queue (native backlog, whole run) {max(int(r['native_backlog']) for r in tl)}")
    if sc == "S2":
        print(f"  e2e p50 / p95 / p99 {s['lat_p50_ms']:.1f} / {s['lat_p95_ms']:.1f} / {s['lat_p99_ms']:.1f} ms")
        T1 = int(meas[-1]["ts_epoch_ms"])
        print(f"  delivered {statistics.fmean(float(r['received_ps']) for r in meas):.0f}/s")
        print(fmt_claims("window", claims(cl, tl, T0, T1)))
        print(maxima(cl, T0, T1))
        print(resources(res, T0, TEND, received(tl, T0, TEND)))
    elif sc == "S3":
        load_rows = [r for r in meas if float(r["committed_ps"]) > 0]
        L1 = int(load_rows[-1]["ts_epoch_ms"])
        print(f"  hot p50 / p99 {s['hot_p50_ms']:.0f} / {s['hot_p99_ms']:.0f} ms (n {s['hot_n']}), others "
              f"{s['cold_p50_ms']:.1f} / {s['cold_p99_ms']:.1f} ms")
        print(f"  delivered during the load {statistics.fmean(float(r['received_ps']) for r in load_rows):.0f}/s, "
              f"queue at the load's end {load_rows[-1]['native_backlog']}, emptied {s.get('drain_after_stop_s')} s after")
        print(fmt_claims("load", claims(cl, tl, T0, L1)))
        if TEND > L1 + 6000:
            print(fmt_claims("drain", claims(cl, tl, L1 + 1000, TEND)))
        print(maxima(cl, T0, TEND))
        pf = os.path.join(d, label + "_pause.log")
        if os.path.exists(pf):
            ps = pe = None
            for line in open(pf):
                if line.startswith("pause_start_ms"):
                    ps = int(line.split()[1])
                elif line.startswith("pause_end_ms"):
                    pe = int(line.split()[1])
            q = queue_spans(label, None)
            hot = lambda r: int(r["hot_pending"]) + int(r["hot_in_flight"])
            oth = lambda r: int(r["other_pending"]) + int(r["other_in_flight"])
            before = [r for r in q if T0 <= int(r["t_ms"]) < ps]
            during = [r for r in q if ps <= int(r["t_ms"]) <= pe]
            after = [r for r in q if int(r["t_ms"]) > pe]
            base_hot = statistics.fmean(hot(r) for r in before) if before else 0
            peak = max(during + after[:5], key=hot)
            # caught up: the first second after the pause from which the hot queue stays within 2 x its mean before
            # the pause plus 20 rows for 5 s
            thr = 2 * base_hot + 20
            caught = None
            for i, r in enumerate(after):
                if all(hot(x) <= thr for x in after[i:i + 5]):
                    caught = (int(r["t_ms"]) - pe) / 1000
                    break
            print(f"  pause {(pe - ps) / 1000:.1f} s at {(ps - T0) / 1000:.1f} s into the window; hot queue before mean "
                  f"{base_hot:.1f}, peak {hot(peak)} (others {oth(peak)}), hot oldest at peak {int(peak['hot_oldest_ms'])} ms; "
                  f"caught up (hot queue <= {thr:.0f} for 5 s) {caught} s after the pause ended")
            if caught is not None:
                ce = pe + int(caught * 1000)
                hd = (int(at(q, "t_ms", ce)["hot_committed"]) - int(at(q, "t_ms", pe)["hot_committed"]))
                print(f"  hot rows drained per second over the catch-up {(hot(at(q, 't_ms', pe)) - hot(at(q, 't_ms', ce)) + hd) / max(caught, 1e-9):.0f} "
                      f"(queue at the pause's end {hot(at(q, 't_ms', pe))}, hot written meanwhile {hd})")
                print(fmt_claims("pause", claims(cl, tl, ps, pe)))
                print(fmt_claims("catch-up", claims(cl, tl, pe, ce)))
                print(fmt_claims("after catch-up to load end", claims(cl, tl, ce, L1)))
                print(resources(res, pe, ce, received(tl, pe, ce)).replace("resources", "resources catch-up"))
        print(resources(res, T0, TEND, received(tl, T0, TEND)))
    elif sc == "S1":
        print(f"  ceiling {s['ceiling_per_s']}, lowest failing {s['lowest_failing_per_s']}, bracketed {s['bracketed']}")
        print(f"  steps {s['steps']}")
        phases = []
        for r in tl:
            if not phases or phases[-1][0] != r["phase"]:
                phases.append([r["phase"], []])
            phases[-1][1].append(r)
        for ph, rows in phases:
            a, b = int(rows[0]["ts_epoch_ms"]), int(rows[-1]["ts_epoch_ms"])
            c = claims(cl, tl, a, b) if b - a >= 10000 else None
            print(f"  {ph}: {len(rows)} s, commits {statistics.fmean(float(r['committed_ps']) for r in rows):.0f}/s, "
                  f"delivered {statistics.fmean(float(r['received_ps']) for r in rows):.0f}/s, backlog max "
                  f"{max(int(r['native_backlog']) for r in rows)}"
                  + (f", claims {f2(c.get('claims_per_event'))}/event, {f2(c.get('ms_per_call'), 3)} ms/call, per-aggregate "
                     f"share {f2(c.get('agg_share'), 3)}" if c and c.get("calls") else ""))
        print(fmt_claims("whole ramp", claims(cl, tl, int(tl[0]["ts_epoch_ms"]), TEND)))
        print(maxima(cl, 0, 10 ** 15))
        print(resources(res, int(tl[0]["ts_epoch_ms"]), TEND, received(tl, int(tl[0]["ts_epoch_ms"]), TEND)))
    elif sc == "S11":
        cell = s_all[0]
        print(f"  backlog at restart {cell['native_backlog_at_restart']}, recovery {cell['recovery_s']:.1f} s, peak "
              f"{cell['peak_native_backlog']}, outage window e2e p50 / p99 {cell['lat_outage_window_p50_ms']:.0f} / "
              f"{cell['lat_outage_window_p99_ms']:.0f} ms")
        rec = [r for r in tl if r["phase"].startswith("recovery")]
        out = [r for r in tl if r["phase"].startswith("outage")]
        r0 = int(rec[0]["ts_epoch_ms"])
        # emptied: the first second of the recovery whose native backlog is within 50 rows of the baseline
        empty = next((r for r in rec if int(r["native_backlog"]) <= cell.get("baseline_backlog", s.get("baseline_backlog", 5)) + 50), None)
        e_s = (int(empty["ts_epoch_ms"]) - r0) / 1000 if empty else None
        print(f"  queue back to baseline {e_s} s after the restart; delivered over that span "
              f"{received(tl, r0, int(empty['ts_epoch_ms'])) / max(e_s, 1e-9):.0f}/s" if empty else "  queue never back")
        print(f"  steady before the outage: delivered "
              f"{statistics.fmean(float(r['received_ps']) for r in tl if r['phase'] == 'warmup'):.0f}/s")
        print(fmt_claims("outage", claims(cl, tl, int(out[0]["ts_epoch_ms"]), int(out[-1]["ts_epoch_ms"]))))
        if empty:
            print(fmt_claims("recovery (restart to empty, 5 s readings)", claims(cl, tl, r0 - 2500, int(empty["ts_epoch_ms"]) + 2500)))
        print(fmt_claims("whole run", claims(cl, tl, int(tl[0]["ts_epoch_ms"]), TEND)))
        print(maxima(cl, 0, 10 ** 15))
        if empty:
            print(resources(res, r0, int(empty["ts_epoch_ms"]), received(tl, r0, int(empty["ts_epoch_ms"])))
                  .replace("resources", "resources recovery"))
        print(resources(res, int(tl[0]["ts_epoch_ms"]), TEND, received(tl, int(tl[0]["ts_epoch_ms"]), TEND)))
    print(correctness(s))
