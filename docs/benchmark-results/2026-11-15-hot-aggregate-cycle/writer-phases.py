"""Step 8: the generator's write transaction phase by phase, from the wait samples of a run-diag8.sh run (<label>_waits.tsv,
every 50 ms) over the measured window. A writer backend is followed through its transaction: waiting for the
aggregate row (SELECT ... FOR UPDATE, active), holding it while the client sends the next statement (idle in
transaction after the lock, the UPDATE or the INSERT), running UPDATE bench_aggregate, running Tandem's INSERT, and
its COMMIT (a COMMIT whose backend was last seen running\none of the writer's statements: the samples are 50 ms apart and a write takes a few ms, so a transaction's steps are\nmostly seen one at a time). By Little's law, the mean number of backends in a phase over
the writer's commit rate is the mean time a transaction spends in it.
usage: python3 -I writer-phases.py <runs dir> <label>..."""
import collections, csv, glob, json, os, sys

WRITER = ("SELECT version FROM bench_aggregate", "UPDATE bench_aggregate", "INSERT INTO tandem_outbox")

d = sys.argv[1]
print("| Run | Writes/s | Lock wait | Lock granted, client to send UPDATE | UPDATE | Client to send INSERT | INSERT "
      "| Client to send COMMIT | COMMIT | Held in all (ms) |")
print("|---|---|---|---|---|---|---|---|---|---|")
for lab in sys.argv[2:]:
    s = json.loads(open(os.path.join(d, lab + "_summary.jsonl")).readline())
    t0, t1 = s["measure_start_ms"], s["measure_end_ms"]
    tl = list(csv.DictReader(open(glob.glob(os.path.join(d, lab + "_S*timeline.csv"))[0])))
    at = lambda t: min(tl, key=lambda r: abs(int(r["ts_epoch_ms"]) - t))
    rate = (int(at(t1)["committed_total"]) - int(at(t0)["committed_total"])) / ((t1 - t0) / 1000)
    last = {}
    c, ts = collections.Counter(), set()
    for r in csv.reader(open(os.path.join(d, lab + "_waits.tsv")), delimiter="\t"):
        if len(r) < 7 or not r[0].isdigit() or r[2] != "client backend":
            continue
        t, pid, state, q = int(r[0]), r[1], r[3], r[6]
        if q.startswith("SELECT version FROM bench_aggregate"):
            ph = "wait" if state == "active" else "c1"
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
    n = len(ts)
    ms = {k: c[k] / n / rate * 1000 for k in ("wait", "c1", "upd", "c2", "ins", "c3", "commit")}
    held = sum(v for k, v in ms.items() if k != "wait")
    print(f"| {lab} | {rate:.0f} | " + " | ".join(f"{ms[k]:.2f}" for k in ("wait", "c1", "upd", "c2", "ins", "c3", "commit"))
          + f" | {held:.2f} |")
