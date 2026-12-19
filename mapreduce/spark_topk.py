import argparse
import json
import re
import statistics
import time
from pyspark import SparkConf, SparkContext

PATH_RE = re.compile(r'"\S+\s+(\S+)\s+\S+"')


def run_once(master: str, input_path: str, roll: str, workers: int, splits: int):
    app_name = f"top20-paths-{roll}-{workers}w-{splits}s"
    conf = (
        SparkConf()
        .setMaster(master)
        .setAppName(app_name)
        .set("spark.cores.max", str(workers))
        .set("spark.executor.memory", "1g")
        .set("spark.executor.cores", "1")
    )
    sc = SparkContext(conf=conf)
    t0 = time.perf_counter()
    try:
        rdd = sc.textFile(input_path, minPartitions=splits)
        counts = (
            rdd.flatMap(lambda line: [PATH_RE.search(line).group(1)] if PATH_RE.search(line) else [])
            .map(lambda path: (path, 1))
            .reduceByKey(lambda a, b: a + b)
        )
        top_items = counts.takeOrdered(20, key=lambda kv: -kv[1])
        elapsed = time.perf_counter() - t0
        return elapsed, top_items
    finally:
        sc.stop()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--master", default="local[*]")
    p.add_argument("--input", required=True)
    p.add_argument("--roll", required=True)
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--splits", type=int, default=8)
    p.add_argument("--out", default="mapreduce_metrics.json")
    args = p.parse_args()

    # Interleaved order across 1 and 2 workers
    runs_by_w = {1: [], 2: []}
    top_items = []
    for _ in range(args.runs):
        for w in (1, 2):
            dt, items = run_once(args.master, args.input, args.roll, w, args.splits)
            runs_by_w[w].append(round(dt, 2))
            if items:
                top_items = items

    metrics = []
    for w in (1, 2):
        med = round(statistics.median(runs_by_w[w]), 2)
        metrics.append({
            "roll": args.roll,
            "workers": w,
            "runs_seconds": runs_by_w[w],
            "elapsed_seconds": med,
            "top_path": top_items[0][0] if top_items else "",
            "top_count": top_items[0][1] if top_items else 0,
        })

    with open(args.out, "w", encoding="utf-8") as f:
        json.dump({"metrics": metrics, "top_paths": top_items}, f, indent=2)

    print(json.dumps({"metrics": metrics, "top_paths": top_items}, indent=2))


if __name__ == "__main__":
    main()