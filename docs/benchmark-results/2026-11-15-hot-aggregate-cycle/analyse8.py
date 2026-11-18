"""Step 8: where PostgreSQL's time goes in one run of run-diag8.sh, over the measured window (measure_start_ms to
measure_end_ms of <label>_summary.jsonl).
Prints, per statement group, the pg_stat_statements deltas (calls, execution time, rows, shared buffers, WAL) in total
and per event received in the window; the CPU of the server's processes from /proc (user and system time, by backend
type); the wait events seen every 50 ms; the tables' and indexes' statistics; and the same per 10 s slice of the
window, to see whether cost per event grows during the run. With claimRun set (arm C) the two claims are the run claims
(CLAIM_RUN_SQL, CLAIM_RUN_BY_AGGREGATE_SQL).
usage: python3 -I analyse8.py <runs dir> <label> [slice seconds]"""
import collections, csv, glob, json, os, sys

d, lab = sys.argv[1], sys.argv[2]
SLICE = int(sys.argv[3]) if len(sys.argv) > 3 else 10
s = json.loads(open(os.path.join(d, lab + "_summary.jsonl")).readline())
T0, T1 = s["measure_start_ms"], s["measure_end_ms"]
tl = list(csv.DictReader(open(glob.glob(os.path.join(d, lab + "_S*timeline.csv"))[0])))


def received_between(a_ms, b_ms):
    def at(t):
        return min(tl, key=lambda r: abs(int(r["ts_epoch_ms"]) - t))
    return int(at(b_ms)["received_total"]) - int(at(a_ms)["received_total"])


GROUPS = [
    ("generator: lock the aggregate row (SELECT ... FOR UPDATE)", lambda q: q.startswith("SELECT version FROM bench_aggregate")),
    ("generator: bump its version (UPDATE bench_aggregate)", lambda q: q.startswith("UPDATE bench_aggregate")),
    ("Tandem write: INSERT INTO tandem_outbox", lambda q: q.startswith("INSERT INTO tandem_outbox")),
    ("relay: claim, id-ordered", lambda q: q.startswith("WITH claimed AS")),
    ("relay: claim, per aggregate", lambda q: q.startswith("WITH RECURSIVE")),
    ("relay: mark DONE", lambda q: q.startswith("UPDATE tandem_outbox o SET status") and "acked" in q),
    ("relay: release unsent rows of a run", lambda q: q.startswith("UPDATE tandem_outbox o SET status") and "unsent" in q),
    ("relay: lease reclaim", lambda q: q.startswith("UPDATE tandem_outbox SET attempts")),
    ("relay: cleanup", lambda q: q.startswith("DELETE FROM tandem_outbox")),
    ("relay: bucket lease, membership, control", lambda q: any(t in q for t in ("tandem_bucket_lease", "tandem_relay_member", "tandem_meta"))),
    ("transaction control (BEGIN, COMMIT, SET)", lambda q: q.split(" ")[0] in ("BEGIN", "COMMIT", "ROLLBACK", "SET", "SHOW")),
    ("benchmark monitoring (lag probe, samplers)", lambda q: True),
]


def group(q):
    for name, f in GROUPS:
        if f(q):
            return name


def pgss_snapshots():
    snaps = collections.defaultdict(dict)
    with open(os.path.join(d, lab + "_pgss.tsv")) as f:
        next(f)
        for line in f:
            r = line.rstrip("\n").split("\t")
            if len(r) < 13 or not r[0].isdigit():
                continue
            snaps[int(r[0]) * 1000][r[1]] = ([float(x) for x in r[2:12]], r[12])
    return sorted(snaps.items())


SN = pgss_snapshots()


def nearest(snaps, t):
    return min(snaps, key=lambda x: abs(x[0] - t))


def pgss_delta(a_ms, b_ms):
    (ta, a), (tb, b) = nearest(SN, a_ms), nearest(SN, b_ms)
    out = collections.defaultdict(lambda: [0.0] * 10)
    texts = {}
    for qid, (v, q) in b.items():
        base = a.get(qid, ([0.0] * 10, q))[0]
        g = group(q)
        texts.setdefault(g, q)
        for i in range(10):
            out[g][i] += v[i] - base[i]
    return ta, tb, out


# columns of the pgss vectors: calls, exec_ms, rows, hit, read, dirtied, written, wal_records, wal_fpi, wal_bytes
def statement_table(a_ms, b_ms, show=True):
    ta, tb, out = pgss_delta(a_ms, b_ms)
    ev = received_between(ta, tb)
    total = sum(v[1] for v in out.values())
    if show:
        print(f"pg_stat_statements from {ta} to {tb} ({(tb - ta) / 1000:.0f} s), events received {ev}, "
              f"execution time {total:.0f} ms ({total / (tb - ta) * 100:.0f}% of one core)")
        print("| Statement | Calls per event | Mean ms | Share of execution time | Exec µs per event | Rows per call "
              "| Buffers hit per event | Read | Dirtied per event | WAL bytes per event |")
        print("|---|---|---|---|---|---|---|---|---|---|")
        for g, v in sorted(out.items(), key=lambda kv: -kv[1][1]):
            if v[0] <= 0:
                continue
            print(f"| {g} | {v[0] / ev:.3f} | {v[1] / v[0]:.3f} | {v[1] / total * 100:.1f}% | {v[1] * 1000 / ev:.1f} "
                  f"| {v[2] / v[0]:.2f} | {v[3] / ev:.1f} | {v[4] / ev:.2f} | {v[5] / ev:.2f} | {v[9] / ev:.0f} |")
        tw = sum(v[9] for v in out.values())
        print(f"WAL bytes per event, all statements: {tw / ev:.0f}")
    return ev, out


def proc_snapshots():
    snaps, cur = [], None
    for line in open(os.path.join(d, lab + "_proc.raw"), errors="replace"):
        if line.startswith("T "):
            cur = (int(line.split()[1]), {})
            snaps.append(cur)
            continue
        try:
            pid = int(line.split()[0])
            rest = line[line.rindex(")") + 2:].split()
            cur[1][pid] = (int(rest[11]), int(rest[12]))
        except (ValueError, IndexError, TypeError):
            pass
    return snaps


PS = proc_snapshots()
BT = {}
for name in ("_activity.tsv", "_waits.tsv"):
    for r in csv.reader(open(os.path.join(d, lab + name)), delimiter="\t"):
        if len(r) >= 3 and r[1].isdigit():
            BT.setdefault(int(r[1]), r[2])


def cpu(a_ms, b_ms, show=True):
    (ta, a), (tb, b) = nearest(PS, a_ms), nearest(PS, b_ms)
    dt = (tb - ta) / 1000
    by = collections.defaultdict(lambda: [0, 0])
    for pid, (u, st) in b.items():
        u0, s0 = a.get(pid, (0, 0))
        k = BT.get(pid, "short-lived or unnamed")
        by[k][0] += u - u0
        by[k][1] += st - s0
    tu, tst = sum(v[0] for v in by.values()), sum(v[1] for v in by.values())
    if show:
        print(f"CPU of the container's processes from {ta} to {tb} ({dt:.0f} s): {(tu + tst) / dt:.0f}% of one core, "
              f"user {tu / dt:.0f}%, system {tst / dt:.0f}%")
        for k, v in sorted(by.items(), key=lambda kv: -sum(kv[1])):
            if sum(v):
                print(f"  {k}: user {v[0] / dt:.1f}%, system {v[1] / dt:.1f}%")
        clients = sorted(((v[0] + v[1] - sum(a.get(p, (0, 0)))) / dt for p, v in b.items() if BT.get(p) == "client backend"),
                         reverse=True)
        print(f"  client backends: {len(clients)}, CPU each (%): " + ", ".join(f"{c:.1f}" for c in clients))
    return (tu + tst) / dt * (tb - ta) / 1000 * 10  # ms of CPU


def waits(a_ms, b_ms, top=30):
    c, ts = collections.Counter(), set()
    for r in csv.reader(open(os.path.join(d, lab + "_waits.tsv")), delimiter="\t"):
        if len(r) < 7 or not r[0].isdigit():
            continue
        t = int(r[0])
        if a_ms <= t <= b_ms:
            ts.add(t // 50)
            if r[2] == "client backend" or r[2].startswith("autovacuum worker"):
                c[(r[2], r[3], (r[4] + ":" + r[5]) if r[4] else "on CPU (no wait event)", r[6][:45])] += 1
    n = len(ts)
    print(f"Wait events, {n} samples 50 ms apart: mean number of server processes in each state")
    print("| Backend | State | Wait | Statement | Mean processes |")
    print("|---|---|---|---|---|")
    for k, v in c.most_common(top):
        print(f"| {k[0]} | {k[1]} | {k[2]} | `{k[3]}` | {v / n:.2f} |")


def tabstat(a_ms, b_ms):
    rows = collections.defaultdict(dict)
    with open(os.path.join(d, lab + "_tabstat.tsv")) as f:
        next(f)
        for line in f:
            r = line.rstrip("\n").split("\t")
            if len(r) >= 15 and r[0].isdigit():
                rows[int(r[0]) * 1000][(r[1], r[2], r[3])] = [int(x) for x in r[4:15]]
    sn = sorted(rows.items())
    (ta, a), (tb, b) = nearest(sn, a_ms), nearest(sn, b_ms)
    ev = received_between(ta, tb)
    print(f"Table and index statistics from {ta} to {tb}, events {ev}")
    for k, v in sorted(b.items()):
        v0 = a.get(k, [0] * 11)
        dv = [x - y for x, y in zip(v, v0)]
        if k[0] == "table":
            print(f"  table {k[1]}: inserted {dv[0]}, updated {dv[1]} (HOT {dv[2]}), deleted {dv[3]}, live {v[4]}, "
                  f"dead {v[5]} (at start {v0[5]}), autovacuums {dv[7]}, size {v[8] / 1e6:.1f} MB (at start {v0[8] / 1e6:.1f}), "
                  f"heap blocks hit per event {dv[9] / ev:.1f}")
        else:
            print(f"  index {k[2]}: scans {dv[0]} ({dv[0] / ev:.2f} per event), entries read {dv[1]} "
                  f"({dv[1] / max(1, dv[0]):.1f} per scan), size {v[8] / 1e6:.2f} MB (at start {v0[8] / 1e6:.2f}), "
                  f"blocks hit per event {dv[9] / ev:.1f}")


def slices():
    print(f"Per {SLICE} s slice of the window: events/s, PostgreSQL CPU ms per event (from /proc), execution µs per event "
          "of the main statement groups")
    keys = ["generator: lock the aggregate row (SELECT ... FOR UPDATE)", "Tandem write: INSERT INTO tandem_outbox",
            "relay: claim, id-ordered", "relay: claim, per aggregate", "relay: mark DONE"]
    print("| Slice start (s) | Events/s | CPU ms/event | " + " | ".join(k.split(": ")[1] for k in keys) + " | claim buffers/event |")
    print("|---|---|---|" + "---|" * len(keys) + "---|")
    t = T0
    while t + SLICE * 1000 <= T1 + 1000:
        ta, tb, out = pgss_delta(t, t + SLICE * 1000)
        if tb <= ta:
            break
        ev = received_between(ta, tb)
        c = cpu(ta, tb, show=False)
        claim_buf = sum(out[k][3] + out[k][4] for k in out if "claim" in k)
        print(f"| {(ta - T0) / 1000:.0f} | {ev / ((tb - ta) / 1000):.0f} | {c / ev:.2f} | "
              + " | ".join(f"{out[k][1] * 1000 / ev:.0f}" if k in out else "" for k in keys) + f" | {claim_buf / ev:.1f} |")
        t += SLICE * 1000


ev, _ = statement_table(T0, T1)
print()
c = cpu(T0, T1)
print(f"  PostgreSQL CPU per event received: {c / ev:.2f} ms")
print()
waits(T0, T1)
print()
tabstat(T0, T1)
print()
slices()
