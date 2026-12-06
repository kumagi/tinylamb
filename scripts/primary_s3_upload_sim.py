"""Discrete-event simulation of the WAL uploader policies in docs/primary-s3.md.

Commits arrive as a Poisson stream; each appends `rec_bytes` to the WAL. The
uploader keeps up to W conditional PUTs in flight and cuts everything not yet
sent (at most c_max bytes per chunk) when a slot is free and the policy
allows it:
  - eager: always;
  - adaptive (linger, c_bw): when nothing is in flight, when the unsent
    backlog reaches c_bw, or when `linger` seconds passed since the last cut.
A PUT of s bytes takes a lognormal fixed latency plus s / bw. The S3 durable
LSN is the end of the contiguous acknowledged prefix. Optional hedging
re-sends a PUT that has not finished after `hedge` seconds; the earlier
completion wins. W bounds chunk requests and W + hedge_slots all physical
requests: a hedge needs a free physical slot and holds it until its chunk
completes. Each connection gets bw; a NIC limit is
not modelled.

Reported: commit latency (append -> S3 durable) percentiles, achieved
throughput, PUT rate (hedges included) and the unsent backlog at the end.
The latency distributions are assumptions; calibrate them with measurements.

Usage: python3 scripts/primary_s3_upload_sim.py [simulated seconds, default 20]
"""
import argparse
import heapq
import math
import random
import sys


def lognormal(rng, median, p99_over_median):
    sigma = math.log(p99_over_median) / 2.3263
    return median * math.exp(sigma * rng.gauss(0.0, 1.0))


def simulate(rate, rec_bytes, W, c_max, median, p99x, bw, hedge=None,
             duration=60.0, seed=1, linger=None, c_bw=None, hedge_slots=0):
    """W bounds chunk PUTs in flight; W + hedge_slots bounds all physical
    requests, hedges included.

    A hedge is sent `hedge` seconds after its chunk started, only if a
    physical slot is free then, and it holds that slot until the chunk
    completes (the losing request is cancelled at that moment).
    """
    P = W + hedge_slots
    rng = random.Random(seed)
    next_arrival = rng.expovariate(rate)
    lsn = 0            # bytes appended
    cut = 0            # bytes assigned to chunks
    pending = []       # (end_lsn, arrival_time) of commits not yet durable
    done_heap = []     # (completion_time, seq, version)
    hedge_heap = []    # (hedge_time, seq)
    chunk = {}         # seq -> dict(end, done, version, hedged, size, live)
    acked = set()
    next_seq = 0
    durable_seq = 0
    durable = 0
    lat = []
    puts = 0
    live_chunks = 0
    live_hedges = 0
    last_cut = [-1.0]
    wake = [math.inf]

    def occupancy():
        return live_chunks + live_hedges

    def put_time(size):
        return lognormal(rng, median, p99x) + size / bw

    def allowed(now):
        if linger is None or live_chunks == 0:
            return True
        if c_bw is not None and lsn - cut >= c_bw:
            return True
        return now >= last_cut[0] + linger

    def try_cut(now):
        nonlocal cut, next_seq, puts, live_chunks
        while live_chunks < W and occupancy() < P and cut < lsn and allowed(now):
            last_cut[0] = now
            size = min(lsn - cut, c_max)
            cut += size
            seq = next_seq
            next_seq += 1
            d1 = put_time(size)
            puts += 1
            live_chunks += 1
            chunk[seq] = dict(end=cut, done=now + d1, version=0, hedged=False,
                              size=size, live=True)
            heapq.heappush(done_heap, (now + d1, seq, 0))
            if hedge is not None and d1 > hedge:
                heapq.heappush(hedge_heap, (now + hedge, seq))
        if linger is not None and cut < lsn and live_chunks < W and occupancy() < P:
            wake[0] = min(wake[0], last_cut[0] + linger)

    def next_done():
        while done_heap:
            t, seq, ver = done_heap[0]
            c = chunk[seq]
            if c["live"] and c["version"] == ver:
                return t
            heapq.heappop(done_heap)
        return math.inf

    while True:
        t_done = next_done()
        t_hedge = hedge_heap[0][0] if hedge_heap else math.inf
        t_next = min(next_arrival, t_done, t_hedge, wake[0])
        if t_next > duration:
            break
        if t_next == wake[0]:
            wake[0] = math.inf
            try_cut(t_next)
        elif t_next == t_hedge:
            _, seq = heapq.heappop(hedge_heap)
            c = chunk[seq]
            if c["live"] and not c["hedged"] and occupancy() < P:
                c["hedged"] = True
                live_hedges += 1
                puts += 1
                d2 = put_time(c["size"])
                if t_next + d2 < c["done"]:
                    c["done"] = t_next + d2
                    c["version"] += 1
                    heapq.heappush(done_heap, (c["done"], seq, c["version"]))
        elif t_next == next_arrival:
            lsn += rec_bytes
            pending.append((lsn, t_next))
            next_arrival = t_next + rng.expovariate(rate)
            try_cut(t_next)
        else:
            _, seq, _ = heapq.heappop(done_heap)
            c = chunk[seq]
            c["live"] = False
            live_chunks -= 1
            if c["hedged"]:
                live_hedges -= 1
            acked.add(seq)
            while durable_seq in acked:
                durable = chunk[durable_seq]["end"]
                durable_seq += 1
            i = 0
            while i < len(pending) and pending[i][0] <= durable:
                lat.append(t_next - pending[i][1])
                i += 1
            pending = pending[i:]
            try_cut(t_next)
    lat.sort()
    n = len(lat)
    if n == 0:
        return None

    def pct(p):
        return lat[min(n - 1, int(p * n))] * 1000.0

    return {
        "p50_ms": pct(0.50), "p99_ms": pct(0.99), "p999_ms": pct(0.999),
        "mb_s": durable / duration / 1e6, "put_s": puts / duration,
        "backlog_mb": (lsn - durable) / 1e6,
    }


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "Discrete-event simulation of the WAL uploader policies in "
            "docs/primary-s3.md."
        )
    )
    parser.add_argument(
        "duration",
        nargs="?",
        type=float,
        default=20.0,
        help="Simulated duration in seconds (default: 20.0).",
    )
    args = parser.parse_args(argv)
    if not math.isfinite(args.duration) or args.duration <= 0:
        parser.error(f"duration must be a finite positive number (got {args.duration!r})")
    return args


def main(argv=None):
    args = parse_args(argv)
    MiB = 1 << 20
    scenarios = [
        # name, median latency, p99/median, per-connection bandwidth (bytes/s)
        ("S3 Standard (assumed: median 30 ms, p99 150 ms)", 0.030, 5.0, 80e6),
        ("S3 Express One Zone (assumed: median 5 ms, p99 20 ms)", 0.005, 4.0, 80e6),
    ]
    loads = [
        ("100 commit/s x 1 KiB", 100, 1024),
        ("2,000 commit/s x 1 KiB", 2000, 1024),
        ("20,000 commit/s x 4 KiB (80 MB/s)", 20000, 4096),
        ("40,000 commit/s x 8 KiB (330 MB/s)", 40000, 8192),
    ]
    policies = [
        ("serial W=1 (old draft)", dict(W=1)),
        ("serial W=1 + hedge", dict(W=1, hedge=True, hedge_slots=1)),
        ("eager W=8", dict(W=8)),
        ("eager W=8 + hedge", dict(W=8, hedge=True, hedge_slots=1)),
        ("adaptive W=8, linger=median/2, c_bw=1MiB", dict(W=8, linger=0.5, c_bw=1 << 20)),
        ("adaptive W=8, linger=median/2, c_bw=1MiB + hedge", dict(W=8, linger=0.5, c_bw=1 << 20, hedge=True, hedge_slots=1)),
        ("adaptive W=8, linger=median, c_bw=1MiB + hedge", dict(W=8, linger=1.0, c_bw=1 << 20, hedge=True, hedge_slots=1)),
        ("adaptive W=8, linger=median/2, c_bw=1MiB + hedge, 2 hedge-only slots",
         dict(W=8, linger=0.5, c_bw=1 << 20, hedge=True, hedge_slots=2)),
    ]
    dur = args.duration
    for sname, med, p99x, bw in scenarios:
        print(f"## {sname}, {bw/1e6:.0f} MB/s per connection")
        print("| load | policy | p50 ms | p99 ms | p99.9 ms | MB/s | PUT/s | backlog MB |")
        print("|---|---|---:|---:|---:|---:|---:|---:|")
        for lname, rate, rb in loads:
            for pname, kw in policies:
                kw = dict(kw)
                hedge = 3 * med if kw.pop("hedge", False) else None
                if "linger" in kw:
                    kw["linger"] *= med
                W = kw.pop("W")
                r = simulate(rate, rb, W, 16 * MiB, med, p99x, bw, hedge=hedge,
                             duration=dur, **kw)
                if r is None:
                    print(f"| {lname} | {pname} | - | - | - | 0.0 | 0 | - |")
                else:
                    print(f"| {lname} | {pname} | {r['p50_ms']:.1f} | {r['p99_ms']:.1f} | "
                          f"{r['p999_ms']:.1f} | {r['mb_s']:.1f} | {r['put_s']:.0f} | "
                          f"{r['backlog_mb']:.1f} |")
        print()


if __name__ == "__main__":
    main()
