import argparse
import csv
import json
import multiprocessing as mp
import time
from collections import Counter
from pipeline.common import merge_partials, parse_line


def parse_worker(in_path, out_q, chunk_size, timeline_q):
    buf = []
    idx = 0
    with open(in_path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            buf.append(line)
            if len(buf) >= chunk_size:
                t0 = time.perf_counter()
                parsed = [parse_line(x) for x in buf]
                t1 = time.perf_counter()
                timeline_q.put(("parse", idx, t0, t1))
                out_q.put((idx, parsed))
                idx += 1
                buf = []
        if buf:
            t0 = time.perf_counter()
            parsed = [parse_line(x) for x in buf]
            t1 = time.perf_counter()
            timeline_q.put(("parse", idx, t0, t1))
            out_q.put((idx, parsed))
    out_q.put(None)


def filter_worker(in_q, out_q, timeline_q):
    while True:
        item = in_q.get()
        if item is None:
            out_q.put(None)
            break
        idx, records = item
        t0 = time.perf_counter()
        filtered = [
            (ip, path, f"{status // 100}xx", size)
            for rec in records
            if rec is not None
            for ip, path, status, size in (rec,)
        ]
        t1 = time.perf_counter()
        timeline_q.put(("filter", idx, t0, t1))
        out_q.put((idx, len(records), filtered))


def agg_worker(in_q, out_q, timeline_q):
    partials = []
    while True:
        item = in_q.get()
        if item is None:
            break
        idx, total_lines, rows = item
        t0 = time.perf_counter()
        sc, pc, ir, ib = Counter(), Counter(), Counter(), Counter()
        for ip, path, cls, size in rows:
            sc[cls] += 1
            pc[path] += 1
            ir[ip] += 1
            ib[ip] += size
        partials.append({
            "total_lines": total_lines,
            "matched_lines": len(rows),
            "status_classes": dict(sc),
            "path_counts": dict(pc),
            "ip_requests": dict(ir),
            "ip_bytes": dict(ib),
        })
        t1 = time.perf_counter()
        timeline_q.put(("aggregate", idx, t0, t1))
    out_q.put(partials)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True)
    p.add_argument("--chunk-size", type=int, default=20_000)
    p.add_argument("--timeline", default="pipeline_timeline.csv")
    p.add_argument("--out", required=True)
    args = p.parse_args()

    q1 = mp.Queue(maxsize=4)
    q2 = mp.Queue(maxsize=4)
    out_q = mp.Queue(maxsize=1)
    tl_q = mp.Queue()

    t_start = time.perf_counter()
    p1 = mp.Process(target=parse_worker, args=(args.input, q1, args.chunk_size, tl_q))
    p2 = mp.Process(target=filter_worker, args=(q1, q2, tl_q))
    p3 = mp.Process(target=agg_worker, args=(q2, out_q, tl_q))

    for proc in (p1, p2, p3):
        proc.start()

    partials = out_q.get()
    for proc in (p1, p2, p3):
        proc.join()
    elapsed = time.perf_counter() - t_start

    rows = []
    while not tl_q.empty():
        stage, idx, t0, t1 = tl_q.get()
        rows.append((stage, idx, round(t0 - t_start, 6), round(t1 - t_start, 6), round((t1 - t0) * 1000, 3)))

    with open(args.timeline, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["stage", "chunk_idx", "start_s", "end_s", "duration_ms"])
        w.writerows(sorted(rows))

    summary = merge_partials(partials)
    summary["elapsed_seconds"] = round(elapsed, 4)
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)


if __name__ == "__main__":
    main()