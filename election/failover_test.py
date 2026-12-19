import argparse
import os
import subprocess
import sys
import time
import xmlrpc.client
from datetime import datetime

NODES = {i: f"http://127.0.0.1:{9000 + i}" for i in range(5)}


def log_test(log_file, msg):
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    line = f"{ts} TEST   | {msg}\n"
    print(line, end="")
    with open(log_file, "a", encoding="utf-8") as f:
        f.write(line)
        f.flush()


def wait_for_agreement(alive_ids, expected, timeout=12.0):
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout:
        leaders = {}
        for nid in alive_ids:
            try:
                p = xmlrpc.client.ServerProxy(NODES[nid], allow_none=True)
                leaders[nid] = p.get_leader()
            except Exception:
                leaders[nid] = None
        if all(v == expected for v in leaders.values()):
            return time.perf_counter() - t0
        time.sleep(0.15)
    return None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--log", default="election_log.txt")
    args = p.parse_args()

    if os.path.exists(args.log):
        os.remove(args.log)

    procs = {}
    for nid in range(5):
        procs[nid] = subprocess.Popen(
            [sys.executable, "election/node.py", "--id", str(nid), "--log", args.log],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    try:
        alive = [0, 1, 2, 3, 4]
        dt = wait_for_agreement(alive, 4, timeout=10.0)
        log_test(args.log, f"cluster of 5 nodes converged: leader = node4 (pids {[procs[i].pid for i in alive]}) in {dt:.2f}s")

        for kill_id, expected in [(4, 3), (3, 2)]:
            t_kill = time.perf_counter()
            log_test(args.log, f"KILLING leader node{kill_id} (pid {procs[kill_id].pid}) with SIGKILL")
            procs[kill_id].kill()
            procs[kill_id].wait()
            alive.remove(kill_id)
            agree_dt = wait_for_agreement(alive, expected, timeout=10.0)
            status = "PASS" if agree_dt is not None else "FAIL"
            log_test(
                args.log,
                f"all survivors {[f'node{i}' for i in alive]} agree: NEW LEADER = node{expected} {agree_dt:.2f}s after the kill [{status}, limit 10 s]",
            )
    finally:
        for nid, proc in procs.items():
            if proc.poll() is None:
                proc.kill()


if __name__ == "__main__":
    main()