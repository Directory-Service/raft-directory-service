import argparse
import statistics
import threading
import time

from client import RegistryClient


def pct(samples, p):
    s = sorted(samples)
    return s[min(len(s) - 1, int(p * len(s)))] * 1000


def row(label, samples, wall=None):
    extra = f"  {len(samples) / wall:8.1f} ops/s" if wall else ""
    print(f"{label:<34} n={len(samples):<5} mean {statistics.mean(samples) * 1000:7.2f} ms  "
          f"p50 {pct(samples, .5):7.2f}  p95 {pct(samples, .95):7.2f}  "
          f"max {max(samples) * 1000:7.2f}{extra}")


def timed(fn):
    t = time.perf_counter()
    fn()
    return time.perf_counter() - t


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config.json")
    ap.add_argument("--writes", type=int, default=200, help="sequential writes for latency")
    ap.add_argument("--reads", type=int, default=300)
    ap.add_argument("--threads", type=int, default=8, help="concurrent writers for throughput")
    ap.add_argument("--per-thread", type=int, default=50)
    args = ap.parse_args()

    c = RegistryClient.from_config(args.config)
    c.register("bench", "10.250.0.1:1", ttl=3600)

    seq = [timed(lambda i=i: c.register("bench-seq", f"10.250.1.{i % 60 + 1}:{i // 60 + 1}", ttl=3600))
           for i in range(args.writes)]
    row("write, one client at a time", seq)

    row("read, consistent (ReadIndex)", [timed(lambda: c.lookup("bench")) for _ in range(args.reads)])
    row("read, leader without confirm", [timed(lambda: c.lookup("bench", consistent=False))
                                         for _ in range(args.reads)])
    row("read, stale_ok from any node", [timed(lambda: c.lookup("bench", stale_ok=True))
                                         for _ in range(args.reads)])

    lat, lock = [], threading.Lock()

    def worker(w):
        mine = RegistryClient.from_config(args.config)
        mine.leader = c.leader
        for i in range(args.per_thread):
            d = timed(lambda: mine.register(f"bench-par{w}", f"10.251.{w}.1:{i + 1}", ttl=3600))
            with lock:
                lat.append(d)

    threads = [threading.Thread(target=worker, args=(w,)) for w in range(args.threads)]
    start = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    row(f"write, {args.threads} concurrent clients", lat, wall=time.perf_counter() - start)


if __name__ == "__main__":
    main()