"""Experiment: Ray actor calls as the transport between nodes (AR-01, section 4.7).

Three actors send each other 200-byte frames with `peer.deliver.remote(...)`, which does not wait
for the receiver. The sender writes its monotonic time in the frame and the receiver subtracts it,
which is valid because all actors run on one machine and share CLOCK_MONOTONIC.

  Phase A  10 messages per second per pair for 40 s (the rate of heartbeats)
  Phase B  200 messages per second per pair for 15 s (a burst)
  Phase C  `kill -9` of one actor while the others keep sending to it

Run (Ray must be installed; the Ray temporary directory must be short, see prototype-results.md):

    RAY_TMPDIR=/tmp/rt python3 ray_transport_experiment.py

Throwaway measurement code. It is not part of the system.
"""
import os, sys, time, threading, queue, statistics as st, signal
import ray

@ray.remote(max_restarts=2)
class Node:
    def __init__(self, name):
        self.name = name; self.q = queue.Queue(); self.lat = []; self.sent_ms = []; self.peers = {}; self.rate = 10; self.run = True
        self.recv = 0; self.born = time.monotonic()
        threading.Thread(target=self._consume, daemon=True).start()
    def pid(self): return os.getpid()
    def born_at(self): return self.born
    def set_peers(self, peers): self.peers = peers
    def start(self, rate):
        self.rate = rate; self.run = True
        threading.Thread(target=self._send, daemon=True).start()
    def stop(self): self.run = False
    def deliver(self, src, frame):
        self.q.put((time.monotonic(), frame))
    def _consume(self):
        while True:
            t, frame = self.q.get()
            self.recv += 1
            sent = float(frame[:20].decode().strip())
            self.lat.append((t - sent) * 1000)
    def _send(self):
        interval = 1.0 / self.rate
        nxt = time.monotonic()
        pad = b"x" * 180
        while self.run:
            for p in self.peers.values():
                t0 = time.monotonic()
                p.deliver.remote(self.name, (f"{t0:<20.6f}").encode() + pad)
                self.sent_ms.append((time.monotonic() - t0) * 1000)
            nxt += interval
            d = nxt - time.monotonic()
            if d > 0: time.sleep(d)
    def stats(self, reset=True):
        out = (list(self.lat), list(self.sent_ms), self.recv)
        if reset: self.lat.clear(); self.sent_ms.clear(); self.recv = 0
        return out

def pct(a, p): a = sorted(a); return a[min(len(a)-1, int(len(a)*p))]
def show(label, stats):
    lat = [x for s in stats for x in s[0]]; snd = [x for s in stats for x in s[1]]
    print(f"{label}: msgs={len(lat)} one-way ms p50={pct(lat,.5):.2f} p99={pct(lat,.99):.2f} max={max(lat):.1f} over100ms={sum(1 for x in lat if x>100)} over200ms={sum(1 for x in lat if x>200)} | .remote() call ms p50={pct(snd,.5):.3f} p99={pct(snd,.99):.2f} max={max(snd):.1f}", flush=True)

if __name__ == "__main__":
    ray.init(num_cpus=4, include_dashboard=False, logging_level="ERROR")
    nodes = {f"n{i}": Node.remote(f"n{i}") for i in range(3)}
    for n, a in nodes.items():
        a.set_peers.remote({k: v for k, v in nodes.items() if k != n})
    ray.get([a.pid.remote() for a in nodes.values()])
    # Phase A: heartbeat-like rate, 10 msg/s per directed pair, 40 s
    ray.get([a.start.remote(10) for a in nodes.values()]); time.sleep(40)
    ray.get([a.stop.remote() for a in nodes.values()]); time.sleep(1)
    show("A 10 msg/s per pair, 40 s", ray.get([a.stats.remote() for a in nodes.values()]))
    # Phase B: 200 msg/s per pair, 15 s
    ray.get([a.start.remote(200) for a in nodes.values()]); time.sleep(15)
    ray.get([a.stop.remote() for a in nodes.values()]); time.sleep(1)
    show("B 200 msg/s per pair, 15 s", ray.get([a.stats.remote() for a in nodes.values()]))
    # Phase C: kill n2 with SIGKILL while n0 and n1 keep sending to it at 10 msg/s
    ray.get([a.start.remote(10) for a in nodes.values()]); time.sleep(3)
    pid = ray.get(nodes["n2"].pid.remote()); ray.get([a.stats.remote() for a in nodes.values()])
    t_kill = time.monotonic(); os.kill(pid, signal.SIGKILL)
    time.sleep(15)
    s0 = ray.get(nodes["n0"].stats.remote())
    print(f"C after kill -9 of n2: n0 .remote() call ms p50={pct(s0[1],.5):.3f} p99={pct(s0[1],.99):.2f} max={max(s0[1]):.1f} (calls kept returning at once: {len(s0[1])} calls in 15 s)", flush=True)
    for attempt in range(10):
        try:
            newpid = ray.get(nodes["n2"].pid.remote(), timeout=10); break
        except Exception as e:
            print("   n2 call failed:", type(e).__name__); time.sleep(1)
    print("   n2 new pid", newpid, "(old", pid, ")")
    time.sleep(5)
    s2 = ray.get(nodes["n2"].stats.remote())
    print(f"   restarted n2 received {s2[2]} messages from peers in the next ~5 s without being re-wired (peers' handles still valid)", flush=True)
    ray.shutdown()
