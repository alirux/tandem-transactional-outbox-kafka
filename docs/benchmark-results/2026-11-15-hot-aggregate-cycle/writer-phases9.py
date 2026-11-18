"""Step 9: writer-phases.py for both shapes of the harness's generator. The step 8 shape (SELECT ... FOR UPDATE, then
UPDATE) is followed as writer-phases.py follows it. The step 9 shape locks and bumps the row in one statement
(UPDATE bench_aggregate SET version = version + 1 ... RETURNING version): a sample of it that is active and waits on a
heavyweight lock (Lock:*) or on the lock manager (LWLock:LockManager) counts as waiting for the row, any other active
sample of it as the statement's execution, and the backend idle in transaction after it as the client sending the
INSERT. Also prints the mean number of writers waiting for the row per 50 ms sample, by wait event.
By Little's law, the mean number of backends in a phase over the writer's commit rate is the mean time per write.
A label may carry a span of the measured window in seconds, label@from-to (S3Qa@20-50).
usage: python3 -I writer-phases9.py <runs dir> <label>[@from-to]..."""
import collections, csv, glob, json, os, sys

WRITER = ("SELECT version FROM bench_aggregate", "UPDATE bench_aggregate", "INSERT INTO tandem_outbox")
RETURNING = "UPDATE bench_aggregate SET version = version + 1"
PH = ("wait", "c1", "upd", "c2", "ins", "c3", "commit")

d = sys.argv[1]
print("| Run | Writes/s | Waiting for the row | Lock granted, client to send UPDATE | UPDATE (step 9: lock and bump) "
      "| Client to send INSERT | INSERT | Client to send COMMIT | COMMIT | Row held in all (ms) | Writers waiting (mean) |")
print("|---|---|---|---|---|---|---|---|---|---|---|")
detail = []
for arg in sys.argv[2:]:
    lab, _, span = arg.partition("@")
    s = json.loads(open(os.path.join(d, lab + "_summary.jsonl")).readline())
    t0, t1 = s["measure_start_ms"], s["measure_end_ms"]
    if span:
        a, b = (float(x) for x in span.split("-"))
        t0, t1 = s["measure_start_ms"] + a * 1000, s["measure_start_ms"] + b * 1000
    tl = list(csv.DictReader(open(glob.glob(os.path.join(d, lab + "_S*timeline.csv"))[0])))
    at = lambda t: min(tl, key=lambda r: abs(int(r["ts_epoch_ms"]) - t))
    rate = (int(at(t1)["committed_total"]) - int(at(t0)["committed_total"])) / ((t1 - t0) / 1000)
    last = {}
    c, ts, why = collections.Counter(), set(), collections.Counter()
    for r in csv.reader(open(os.path.join(d, lab + "_waits.tsv")), delimiter="\t"):
        if len(r) < 7 or not r[0].isdigit() or r[2] != "client backend":
            continue
        t, pid, state, wt, we, q = int(r[0]), r[1], r[3], r[4], r[5], r[6]
        if q.startswith("SELECT version FROM bench_aggregate"):
            ph = "wait" if state == "active" else "c1"
        elif q.startswith(RETURNING):
            locked = wt == "Lock" or (wt == "LWLock" and we == "LockManager")
            ph = ("wait" if locked else "upd") if state == "active" else "c2"
        elif q.startswith("UPDATE bench_aggregate"):
            ph = "upd" if state == "active" else "c2"
        elif q.startswith("INSERT INTO tandem_outbox"):
            ph = "ins" if state == "active" else "c3"
        elif q.startswith("COMMIT") and last.get(pid, "").startswith(WRITER):
            ph = "commit"
        else:
            ph = None
        if not q.startswith("COMMIT"):
            last[pid] = q
        if t0 <= t <= t1:
            ts.add(t // 50)
            if ph:
                c[ph] += 1
            if ph == "wait":
                why[(wt + ":" + we) if wt else "on CPU (no wait event)"] += 1
    n = len(ts)
    ms = {k: c[k] / n / rate * 1000 for k in PH}
    held = sum(v for k, v in ms.items() if k != "wait")
    print(f"| {arg} | {rate:.0f} | " + " | ".join(f"{ms[k]:.2f}" for k in PH) + f" | {held:.2f} | {c['wait'] / n:.2f} |")
    detail.append(f"{arg}: writers waiting for the row by wait event (mean per sample): "
                  + ", ".join(f"{k} {v / n:.2f}" for k, v in why.most_common()))
print()
print("\n".join(detail))
