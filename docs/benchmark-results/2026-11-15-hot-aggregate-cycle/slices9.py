"""Step 9: one run-diag8.sh run cut into spans of the measured window (seconds from measure_start_ms), so a span with
the writers' queue and a span without it can be read apart. Per span: writer commits per second, writers waiting for
the aggregate row and how long a write holds it (as writer-phases9.py counts them), PostgreSQL CPU per event received
(/proc), the claims' shared buffers per event and the entries read per scan of idx_tandem_outbox_aggregate.
pg_stat_statements and the table statistics are read every 5 s and /proc every 2 s, so span edges snap to those.
usage: python3 -I slices9.py <runs dir> <label> <edge seconds>...   e.g. slices9.py runs S3Qa 0 19 50 60"""
import collections, csv, glob, json, os, sys

d, lab = sys.argv[1], sys.argv[2]
edges = [float(x) for x in sys.argv[3:]]
s = json.loads(open(os.path.join(d, lab + "_summary.jsonl")).readline())
T0 = s["measure_start_ms"]
tl = list(csv.DictReader(open(glob.glob(os.path.join(d, lab + "_S*timeline.csv"))[0])))
at = lambda t: min(tl, key=lambda r: abs(int(r["ts_epoch_ms"]) - t))
WRITER = ("SELECT version FROM bench_aggregate", "UPDATE bench_aggregate", "INSERT INTO tandem_outbox")
RETURNING = "UPDATE bench_aggregate SET version = version + 1"


def nearest(snaps, t):
    return min(snaps, key=lambda x: abs(x[0] - t))


pgss = collections.defaultdict(dict)
for r in csv.reader(open(os.path.join(d, lab + "_pgss.tsv")), delimiter="\t"):
    if len(r) >= 13 and r[0].isdigit():
        pgss[int(r[0]) * 1000][r[1]] = (float(r[2]), float(r[5]) + float(r[6]), r[12])
PG = sorted(pgss.items())
tab = collections.defaultdict(dict)
for r in csv.reader(open(os.path.join(d, lab + "_tabstat.tsv")), delimiter="\t"):
    if len(r) >= 15 and r[0].isdigit() and r[3] == "idx_tandem_outbox_aggregate":
        tab[int(r[0]) * 1000] = (int(r[4]), int(r[5]))
TB = sorted(tab.items())
proc, cur = [], None
for line in open(os.path.join(d, lab + "_proc.raw"), errors="replace"):
    if line.startswith("T "):
        cur = (int(line.split()[1]), {}); proc.append(cur); continue
    try:
        rest = line[line.rindex(")") + 2:].split()
        cur[1][int(line.split()[0])] = int(rest[11]) + int(rest[12])
    except (ValueError, IndexError, TypeError):
        pass
waits = []
last = {}
for r in csv.reader(open(os.path.join(d, lab + "_waits.tsv")), delimiter="\t"):
    if len(r) < 7 or not r[0].isdigit() or r[2] != "client backend":
        continue
    t, pid, state, wt, we, q = int(r[0]), r[1], r[3], r[4], r[5], r[6]
    if q.startswith("SELECT version FROM bench_aggregate"):
        ph = "wait" if state == "active" else "held"
    elif q.startswith(RETURNING):
        ph = ("wait" if wt == "Lock" or (wt == "LWLock" and we == "LockManager") else "held") if state == "active" else "held"
    elif q.startswith(WRITER) or (q.startswith("COMMIT") and last.get(pid, "").startswith(WRITER)):
        ph = "held"
    else:
        ph = None
    if not q.startswith("COMMIT"):
        last[pid] = q
    waits.append((t, ph))

print("| Span (s of the window) | Writes/s | Writers waiting | Row held per write (ms) | PostgreSQL CPU ms/event (/proc) "
      "| Claim buffers/event | idx_tandem_outbox_aggregate entries/scan |")
print("|---|---|---|---|---|---|---|")
for a, b in zip(edges, edges[1:]):
    ta, tb = T0 + a * 1000, T0 + b * 1000
    ra, rb = at(ta), at(tb)
    secs = (int(rb["ts_epoch_ms"]) - int(ra["ts_epoch_ms"])) / 1000
    rate = (int(rb["committed_total"]) - int(ra["committed_total"])) / secs
    c, ts = collections.Counter(), set()
    for t, ph in waits:
        if ta <= t <= tb:
            ts.add(t // 50)
            if ph:
                c[ph] += 1
    n = max(1, len(ts))
    (pa, A), (pb, B) = nearest(PG, ta), nearest(PG, tb)
    ev = int(at(pb)["received_total"]) - int(at(pa)["received_total"])
    buf = sum(v[1] - A.get(k, (0, 0, ""))[1] for k, v in B.items() if v[2].startswith(("WITH claimed AS", "WITH RECURSIVE")))
    (xa, X), (xb, Y) = nearest(proc, ta), nearest(proc, tb)
    cpu_ms = sum(v - X.get(p, 0) for p, v in Y.items()) * 10
    pev = int(at(xb)["received_total"]) - int(at(xa)["received_total"])
    (ia, I), (ib, J) = nearest(TB, ta), nearest(TB, tb)
    scans = J[0] - I[0]
    print(f"| {a:.0f} to {b:.0f} | {rate:.0f} | {c['wait'] / n:.1f} | {c['held'] / n / rate * 1000:.2f} | "
          f"{cpu_ms / max(1, pev):.2f} | {buf / max(1, ev):.0f} | {(J[1] - I[1]) / max(1, scans):.1f} |")
