import argparse
import json
import multiprocessing as mp
import time
from concurrent.futures import ThreadPoolExecutor
from pipeline.common import merge_partials, process_chunk


def iter_chunks(path: str, chunk_size: int = 20_000):
    buf = []
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            buf.append(line)
            if len(buf) >= chunk_size:
                yield buf
                buf = []
        if buf:
            yield buf


def run_sequential(path: str, chunk_size: int = 20_000):
    t0 = time.perf_counter()
    partials = [process_chunk(c) for c in iter_chunks(path, chunk_size)]
    summary = merge_partials(partials)
    return summary, time.perf_counter() - t0


def run_processes(path: str, workers: int, chunk_size: int = 20_000):
    t0 = time.perf_counter()
    chunks = list(iter_chunks(path, chunk_size))
    if workers == 1:
        with mp.Pool(processes=1) as pool:
            partials = pool.map(process_chunk, chunks)
    else:
        with mp.Pool(processes=workers) as pool:
            partials = pool.map(process_chunk, chunks)
    summary = merge_partials(partials)
    return summary, time.perf_counter() - t0


def run_threads(path: str, workers: int, chunk_size: int = 20_000):
    t0 = time.perf_counter()
    chunks = list(iter_chunks(path, chunk_size))
    with ThreadPoolExecutor(max_workers=workers) as ex:
        partials = list(ex.map(process_chunk, chunks))
    summary = merge_partials(partials)
    return summary, time.perf_counter() - t0


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True)
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--mode", choices=["seq", "proc", "thread"], default="proc")
    p.add_argument("--out", required=True)
    args = p.parse_args()

    if args.mode == "seq":
        summary, elapsed = run_sequential(args.input)
    elif args.mode == "proc":
        summary, elapsed = run_processes(args.input, args.workers)
    else:
        summary, elapsed = run_threads(args.input, args.workers)

    summary["elapsed_seconds"] = round(elapsed, 4)
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)


if __name__ == "__main__":
    main()