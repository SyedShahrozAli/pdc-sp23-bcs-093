import argparse
import csv
import statistics
import time
from pipeline.data_parallel import run_processes, run_sequential, run_threads
from pipeline.pipeline_parallel import main as run_pipe_cli


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True)
    p.add_argument("--roll", required=True)
    p.add_argument("--rounds", type=int, default=7)
    p.add_argument("--out", default="results.csv")
    args = p.parse_args()

    configs = [
        ("seq", 1),
        ("proc", 1), ("proc", 2), ("proc", 4), ("proc", 8),
        ("thread", 1), ("thread", 2), ("thread", 4), ("thread", 8),
        ("pipe", 3),
    ]

    records = []
    for rnd in range(1, args.rounds + 1):
        for mode, n in configs:
            if mode == "seq":
                _, dt = run_sequential(args.input)
            elif mode == "proc":
                _, dt = run_processes(args.input, n)
            elif mode == "thread":
                _, dt = run_threads(args.input, n)
            else:
                t0 = time.perf_counter()
                import sys
                sys.argv = ["pipeline_parallel.py", "--input", args.input, "--out", "/tmp/pipe_bench.json"]
                run_pipe_cli()
                dt = time.perf_counter() - t0
            records.append((rnd, mode, n, round(dt, 4)))

    with open(args.out, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["round", "mode", "workers", "elapsed_s"])
        w.writerows(records)

    by_cfg = {}
    for _, mode, n, dt in records:
        by_cfg.setdefault((mode, n), []).append(dt)

    for (mode, n), vals in by_cfg.items():
        print(f"{mode:6s} N={n}: median={statistics.median(vals):.4f}s  runs={vals}")


if __name__ == "__main__":
    main()