import argparse
import os
import threading
import time
import xmlrpc.client
from datetime import datetime
from xmlrpc.server import SimpleXMLRPCServer

NODES = {i: f"http://127.0.0.1:{9000 + i}" for i in range(5)}


def log_event(log_file, node_name, msg):
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    line = f"{ts} {node_name:6s} | {msg}\n"
    with open(log_file, "a", encoding="utf-8") as f:
        f.write(line)
        f.flush()


class TimeoutTransport(xmlrpc.client.Transport):
    def __init__(self, timeout=0.8):
        super().__init__()
        self.timeout = timeout

    def make_connection(self, host):
        conn = super().make_connection(host)
        conn.timeout = self.timeout
        return conn


class BullyNode:
    def __init__(self, node_id, log_file):
        self.id = node_id
        self.name = f"node{node_id}"
        self.log_file = log_file
        self.leader = None
        self.in_election = False
        self.lock = threading.Lock()
        self.missed = 0
        self.stop_event = threading.Event()

    def _proxy(self, target_id):
        return xmlrpc.client.ServerProxy(NODES[target_id], transport=TimeoutTransport(0.8), allow_none=True)

    def heartbeat(self, from_id):
        return "ALIVE"

    def get_leader(self):
        with self.lock:
            return self.leader

    def election(self, from_id):
        log_event(self.log_file, self.name, f"recv ELECTION from node{from_id} -> reply OK")
        threading.Thread(target=self.start_election, daemon=True).start()
        return "OK"

    def coordinator(self, new_leader_id):
        with self.lock:
            self.leader = new_leader_id
            self.missed = 0
            self.in_election = False
        log_event(self.log_file, self.name, f"recv COORDINATOR from node{new_leader_id} -> leader is node{new_leader_id}")
        return "ACK"

    def start_election(self):
        with self.lock:
            if self.in_election:
                return
            self.in_election = True
        log_event(self.log_file, self.name, f"starting ELECTION (current leader=node{self.leader})")
        got_ok = False
        for peer_id in range(self.id + 1, 5):
            try:
                log_event(self.log_file, self.name, f"send ELECTION to node{peer_id}")
                res = self._proxy(peer_id).election(self.id)
                if res == "OK":
                    got_ok = True
            except Exception:
                pass
        if not got_ok:
            with self.lock:
                self.leader = self.id
                self.in_election = False
            log_event(self.log_file, self.name, f"*** I am the LEADER ({self.name}) -> send COORDINATOR to all")
            for peer_id in range(5):
                if peer_id == self.id:
                    continue
                try:
                    log_event(self.log_file, self.name, f"send COORDINATOR to node{peer_id}")
                    self._proxy(peer_id).coordinator(self.id)
                except Exception:
                    pass
        else:
            with self.lock:
                self.in_election = False

    def heartbeat_loop(self):
        time.sleep(1.5)
        self.start_election()
        while not self.stop_event.is_set():
            time.sleep(1.0)
            with self.lock:
                ldr = self.leader
            if ldr is None or ldr == self.id:
                continue
            try:
                self._proxy(ldr).heartbeat(self.id)
                with self.lock:
                    self.missed = 0
            except Exception:
                with self.lock:
                    self.missed += 1
                    m = self.missed
                if m >= 3:
                    log_event(self.log_file, self.name, f"LEADER node{ldr} DETECTED AS FAILED")
                    with self.lock:
                        self.missed = 0
                    self.start_election()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--id", type=int, required=True)
    p.add_argument("--log", default="election_log.txt")
    args = p.parse_args()

    node = BullyNode(args.id, args.log)
    server = SimpleXMLRPCServer(("127.0.0.1", 9000 + args.id), logRequests=False, allow_none=True)
    server.register_instance(node)

    t = threading.Thread(target=node.heartbeat_loop, daemon=True)
    t.start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()