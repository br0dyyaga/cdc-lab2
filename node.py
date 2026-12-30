"""One node: chat with logical clocks, replicated key-value store, Chandy-Lamport snapshot."""
import http.client
import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}    # {"node-b": "node-b:8000", ...}

lock = threading.Lock()                         # protects ALL state below; never held during network I/O


# ---------- Channels between nodes: reliable, FIFO, exactly once ----------
# One queue and one sender thread per peer. The sender repeats a message until the peer confirms it and
# only then takes the next one, so order is kept. The receiver recognises repeats by their number.

outbox = {p: queue.Queue() for p in PEERS}
last_sent = {p: 0 for p in PEERS}               # number of the last message queued for this peer
last_received = {p: 0 for p in PEERS}           # number of the last message processed from this peer


def send(peer, message):
    """Queue a message for one peer. Call with the lock held."""
    last_sent[peer] += 1
    outbox[peer].put(json.dumps({**message, "from": NODE_ID, "seq": last_sent[peer]}))


def broadcast(message):
    for peer in PEERS:
        send(peer, message)


def sender(peer):
    """Background thread: deliver the queue of one peer, message by message."""
    while True:
        data = outbox[peer].get()
        while not post(PEERS[peer], data):
            time.sleep(0.2)


def post(address, data):
    connection = http.client.HTTPConnection(address, timeout=1)     # a cut network hangs: give up after 1 s
    try:
        connection.request("POST", "/peer", data)
        return connection.getresponse().status == 200
    except (OSError, http.client.HTTPException):
        return False
    finally:
        connection.close()


def receive(message):
    """A message from another node arrived. Call with the lock held."""
    peer = message["from"]
    if message["seq"] <= last_received[peer]:
        return                                  # a repeat: the first copy arrived, but its answer was lost
    last_received[peer] = message["seq"]
    {"chat": receive_chat, "kv": receive_version,
     "money": receive_money, "marker": receive_marker}[message["type"]](message)


# ---------- Parts 1-3: chat ----------

lamport = 0
vector = {}                                     # counts all events (send, receive) of every node
log = []                                        # messages in the order this node shows them
shown = {}                                      # node -> how many of its messages are in the log
waiting = []                                    # messages that arrived before something they depend on


def show(message):
    log.append({k: message[k] for k in ("text", "from", "lamport", "vc")})
    shown[message["from"]] = shown.get(message["from"], 0) + 1


def say(text):
    global lamport
    lamport += 1
    vector[NODE_ID] = vector.get(NODE_ID, 0) + 1
    message = {"type": "chat", "text": text, "from": NODE_ID,
               "lamport": lamport, "vc": dict(vector), "seen": dict(shown)}     # seen: before this message
    show(message)
    broadcast(message)


def receive_chat(message):
    waiting.append(message)
    while True:                                 # every shown message can unblock others
        ready = next((m for m in waiting if can_show(m)), None)
        if ready is None:
            return
        waiting.remove(ready)
        receive_event(ready)
        show(ready)


def can_show(message):
    return all(shown.get(node, 0) >= count for node, count in message["seen"].items())


def receive_event(message):
    """Move both clocks. Happens when the message is shown, not when it starts to wait."""
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    for node, count in message["vc"].items():
        vector[node] = max(vector.get(node, 0), count)
    vector[NODE_ID] = vector.get(NODE_ID, 0) + 1


# ---------- Part 4: replicated store ----------

store = {}                                      # key -> versions that are concurrent with each other
writes = {}                                     # key -> last counter this node used for the key


def covers(x, y):
    """True if clock x is equal to y or after y."""
    return all(x.get(node, 0) >= count for node, count in y.items())


def add_version(key, new):
    versions = store.get(key, [])
    if any(covers(v["vc"], new["vc"]) for v in versions):
        return                                  # we already have this version or a later one
    store[key] = [v for v in versions if not covers(new["vc"], v["vc"])] + [new]


def put(key, value, context):
    writes[key] = max(writes.get(key, 0), context.get(NODE_ID, 0)) + 1
    version = {"value": value, "vc": {**context, NODE_ID: writes[key]}}
    add_version(key, version)
    broadcast({"type": "kv", "key": key, "version": version})


def receive_version(message):
    add_version(message["key"], message["version"])


# ---------- Part 6: money and Chandy-Lamport snapshot ----------

balance = 1000
snapshots = {}                                  # id -> balance, in_flight, open (channels still recorded)


def transfer(to, amount):
    global balance
    balance -= amount
    send(to, {"type": "money", "amount": amount})


def receive_money(message):
    global balance
    balance += message["amount"]
    for s in snapshots.values():
        if message["from"] in s["open"]:        # sent before the peer's marker, received after our record
            s["in_flight"][message["from"]].append(message["amount"])


def record(sid):
    """Record the own balance, start recording all incoming channels, send a marker on all outgoing ones."""
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
    broadcast({"type": "marker", "id": sid})


def receive_marker(message):
    if message["id"] not in snapshots:
        record(message["id"])
    snapshots[message["id"]]["open"].discard(message["from"])       # nothing older can follow: FIFO


# ---------- HTTP ----------

class Handler(BaseHTTPRequestHandler):
    timeout = 10                                # do not keep threads of dead connections forever

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        with lock:                              # copy under the lock, answer without it
            status, answer = self.read()
        self.reply(status, answer)

    def read(self):
        if self.path == "/health":
            return 200, {"node": NODE_ID}
        if self.path == "/log":
            return 200, {"messages": list(log)}
        if self.path.startswith("/kv/"):
            return 200, {"versions": store.get(unquote(self.path[4:]), [])}
        if self.path == "/balance":
            return 200, {"balance": balance}
        if self.path.startswith("/snapshot/"):
            s = snapshots.get(self.path[10:])
            if s:
                return 200, {"done": not s["open"], "balance": s["balance"],
                             "in_flight": {p: list(x) for p, x in s["in_flight"].items()}}
        return 404, {"error": "not found"}

    def do_POST(self):
        body = self.body()                      # read from the network before taking the lock
        answer = {"ok": True}
        with lock:
            if self.path == "/say":
                say(body["text"])
            elif self.path == "/peer":
                receive(body)
            elif self.path == "/transfer" and body["to"] in PEERS:
                transfer(body["to"], body["amount"])
            elif self.path == "/snapshot":
                answer = {"id": uuid.uuid4().hex}
                record(answer["id"])
            else:
                answer = None
        self.reply(200 if answer else 404, answer or {"error": "not found"})

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})
        body = self.body()
        with lock:
            put(unquote(self.path[4:]), body["value"], body.get("context") or {})
        self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for name in PEERS:
        threading.Thread(target=sender, args=(name,), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
