"""One node of the lab. The same program runs as node-a, node-b and node-c."""
import json
import os
import threading
import time
import urllib.request
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                                             # "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}        # {"node-b": "node-b:8000", ...}
RUN_ID = uuid.uuid4().hex      # new after every restart, because packet numbers start from 1 again
SEND_TIMEOUT = 1        # a cut connection hangs, so give up quickly and try again
RETRY_DELAY = 0.2
BATCH = 200

lock = threading.RLock()        # protects all data below: every event is one atomic step


# ---------- Channels: every packet reaches every peer exactly once and in the order it was sent ----------

class Channel:
    """Outgoing queue to one peer. A packet leaves the queue only after the peer has confirmed it."""

    def __init__(self, address):
        self.url = f"http://{address}/internal"
        self.queue = deque()
        self.next_seq = 1
        self.wake = threading.Condition(lock)

    def send(self, packet):
        """Only puts the packet in the queue, so it never blocks. Call it while holding the lock."""
        self.queue.append({"seq": self.next_seq, **packet})
        self.next_seq += 1
        self.wake.notify()

    def run(self):
        while True:
            with self.wake:
                while not self.queue:
                    self.wake.wait()
                batch = [self.queue[i] for i in range(min(BATCH, len(self.queue)))]
            try:
                data = json.dumps({"from": NODE_ID, "run": RUN_ID, "packets": batch}).encode()
                with urllib.request.urlopen(urllib.request.Request(self.url, data), timeout=SEND_TIMEOUT) as r:
                    r.read()
            except Exception:           # timeout, refused, broken answer: the batch is still in the queue
                time.sleep(RETRY_DELAY)
                continue
            with lock:
                for _ in batch:
                    self.queue.popleft()


channels = {peer: Channel(address) for peer, address in PEERS.items()}
last_seq = {peer: 0 for peer in PEERS}      # number of the last packet processed from each peer
last_run = {}                               # peer -> its RUN_ID when we last heard from it


def broadcast(packet):
    for channel in channels.values():
        channel.send(packet)


def receive(sender, run, packets):
    with lock:
        if last_run.get(sender) != run:     # the peer has restarted and counts from 1 again
            last_run[sender] = run
            last_seq[sender] = 0
        for p in packets:
            if p["seq"] <= last_seq[sender]:
                continue                    # duplicate: our confirmation was lost and the peer sent it again
            HANDLERS[p["type"]](sender, p)
            last_seq[sender] = p["seq"]


# ---------- Parts 1-3: chat ----------

lamport = 0
clock = {}          # vector clock of this node
log = []            # messages that are shown
shown = {}          # node -> how many of its messages are in the log
waiting = []        # messages that arrived before something they depend on


def show(message):
    log.append(message)
    shown[message["from"]] = shown.get(message["from"], 0) + 1


def say(text):
    global lamport
    with lock:
        lamport += 1
        clock[NODE_ID] = clock.get(NODE_ID, 0) + 1
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(clock)}
        broadcast({"type": "chat", "message": message, "seen": dict(shown)})
        show(message)
        return message


def on_chat(sender, packet):
    waiting.append(packet)
    while True:         # showing one message may unblock another one
        ready = next((p for p in waiting if all(shown.get(n, 0) >= k for n, k in p["seen"].items())), None)
        if ready is None:
            return
        waiting.remove(ready)
        deliver(ready["message"])


def deliver(message):
    """The receive event: both clocks move when the message is shown, not while it waits."""
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    for node, count in message["vc"].items():
        clock[node] = max(clock.get(node, 0), count)
    clock[NODE_ID] = clock.get(NODE_ID, 0) + 1
    show(message)


# ---------- Part 4: replicated store ----------

store = {}          # key -> versions that are not older than another one: [{"value": ..., "vc": {...}}]
writes = {}         # key -> last counter this node used for the key


def covers(x, y):
    """True if clock x is equal to y or after it."""
    return all(x.get(node, 0) >= count for node, count in y.items())


def add_version(key, version):
    versions = store.setdefault(key, [])
    if any(covers(v["vc"], version["vc"]) for v in versions):
        return                              # we already have this version or a newer one
    versions[:] = [v for v in versions if not covers(version["vc"], v["vc"])] + [version]


def put(key, value, context):
    with lock:
        writes[key] = max(writes.get(key, 0), context.get(NODE_ID, 0)) + 1
        version = {"value": value, "vc": {**context, NODE_ID: writes[key]}}
        add_version(key, version)
        broadcast({"type": "kv", "key": key, "version": version})
        return version


def on_kv(sender, packet):
    add_version(packet["key"], packet["version"])


# ---------- Part 6: bank and Chandy-Lamport snapshot ----------

balance = 1000
snapshots = {}      # id -> {"balance": ..., "in_flight": {peer: [amounts]}, "open": peers whose marker has not come}


def transfer(to, amount):
    global balance
    with lock:
        balance -= amount
        channels[to].send({"type": "money", "amount": amount})


def on_money(sender, packet):
    global balance
    balance += packet["amount"]
    for snapshot in snapshots.values():
        if sender in snapshot["open"]:      # sent before the sender's marker, arrived after we recorded our balance
            snapshot["in_flight"][sender].append(packet["amount"])


def record(snapshot_id):
    """Record the own balance and send a marker to everyone, in one atomic step."""
    with lock:
        snapshots[snapshot_id] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
        broadcast({"type": "marker", "id": snapshot_id})


def on_marker(sender, packet):
    if packet["id"] not in snapshots:
        record(packet["id"])
    snapshots[packet["id"]]["open"].discard(sender)     # everything sent before the marker has arrived


def snapshot_result(snapshot_id):
    with lock:
        s = snapshots.get(snapshot_id)
        return s and {"done": not s["open"], "balance": s["balance"],
                      "in_flight": {peer: list(amounts) for peer, amounts in s["in_flight"].items()}}


# ---------- HTTP ----------

HANDLERS = {"chat": on_chat, "kv": on_kv, "money": on_money, "marker": on_marker}


class Handler(BaseHTTPRequestHandler):
    timeout = 10        # do not keep a thread forever for a connection that was cut

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def key(self):
        return unquote(self.path.removeprefix("/kv/"))

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = list(log)
            return self.reply(200, {"messages": messages})
        if self.path.startswith("/kv/"):
            with lock:
                versions = list(store.get(self.key(), []))
            return self.reply(200, {"versions": versions})
        if self.path == "/balance":
            return self.reply(200, {"balance": balance})
        if self.path.startswith("/snapshot/"):
            result = snapshot_result(self.path.removeprefix("/snapshot/"))
            return self.reply(200, result) if result else self.reply(404, {"error": "unknown snapshot"})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        body = self.body()
        if self.path == "/internal":
            receive(body["from"], body["run"], body["packets"])
            return self.reply(200, {})
        if self.path == "/say":
            return self.reply(200, say(body["text"]))
        if self.path == "/transfer":
            to, amount = body.get("to"), body.get("amount")
            if to not in PEERS or type(amount) is not int or amount <= 0:
                return self.reply(400, {"error": "need another node and a positive amount"})
            transfer(to, amount)
            return self.reply(200, {})
        if self.path == "/snapshot":
            snapshot_id = uuid.uuid4().hex
            record(snapshot_id)
            return self.reply(200, {"id": snapshot_id})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        body = self.body()
        if self.path.startswith("/kv/"):
            return self.reply(200, put(self.key(), body["value"], body.get("context") or {}))
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128


if __name__ == "__main__":
    for channel in channels.values():
        threading.Thread(target=channel.run, daemon=True).start()
    Server(("0.0.0.0", 8000), Handler).serve_forever()
