import json
import os
import time
import threading
import urllib.request
import queue
import uuid

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


NODE_ID = os.environ["NODE_ID"]
PEERS = [p for p in os.environ["PEERS"].split(",") if p]
PEER_NAMES = [peer.split(":")[0] for peer in PEERS]

lamport = 0
sequence = 0

messages = []
seen = set()
pending = []

vc = {
    "node-a": 0,
    "node-b": 0,
    "node-c": 0,
}

# PART 4: REPLICATED KEY-VALUE STORE

kv_store = {}

# PART 6: CHANDY-LAMPERT SNAPSHOTS

balance = 1000
transfers_seen = set()
snapshots = {}

lock = threading.Lock()


# ============================================================
# PART 3: CAUSAL ORDERING
# ============================================================

def count_messages():
    counts = {
        "node-a": 0,
        "node-b": 0,
        "node-c": 0,
    }

    for message in messages:
        counts[message["from"]] += 1

    return counts


def dependencies_ready(message):
    counts = count_messages()
    required = message.get("seen", {})

    for node in counts:
        if counts[node] < required.get(node, 0):
            return False

    return True


def process_pending():
    global lamport

    while True:
        ready_message = None

        for message in pending:
            if dependencies_ready(message):
                ready_message = message
                break

        if ready_message is None:
            return

        pending.remove(ready_message)

        lamport = max(
            lamport,
            ready_message["lamport"]
        ) + 1

        received_vc = ready_message["vc"]

        for node in vc:
            vc[node] = max(
                vc[node],
                received_vc.get(node, 0)
            )

        vc[NODE_ID] += 1

        messages.append({
            "text": ready_message["text"],
            "from": ready_message["from"],
            "lamport": ready_message["lamport"],
            "vc": dict(received_vc),
        })


# ============================================================
# COMMON HTTP SENDER
# ============================================================

def send_until_success(peer, path, message):
    url = f"http://{peer}{path}"

    while True:
        try:
            data = json.dumps(message).encode()

            request = urllib.request.Request(
                url,
                data=data,
                headers={"Content-Type": "application/json"},
                method="POST",
            )

            with urllib.request.urlopen(request, timeout=1) as response:
                if 200 <= response.status < 300:
                    return

        except Exception:
            time.sleep(0.5)


def broadcast(peer, message):
    send_until_success(peer, "/_message", message)


# ============================================================
# PART 4: VERSION VECTOR FUNCTIONS
# ============================================================

def is_after(clock_x, clock_y):
    nodes = set(clock_x) | set(clock_y)

    greater_or_equal = all(
        clock_x.get(node, 0) >= clock_y.get(node, 0)
        for node in nodes
    )

    strictly_greater = any(
        clock_x.get(node, 0) > clock_y.get(node, 0)
        for node in nodes
    )

    return greater_or_equal and strictly_greater


def merge_version(key, version):
    versions = kv_store.setdefault(key, [])
    new_clock = version["vc"]

    for old in versions:
        if old["vc"] == new_clock:
            return

    for old in versions:
        if is_after(old["vc"], new_clock):
            return

    versions[:] = [
        old for old in versions
        if not is_after(new_clock, old["vc"])
    ]

    versions.append(version)


def broadcast_version(peer, key, version):
    message = {
        "key": key,
        "version": version,
    }

    send_until_success(peer, "/_kv", message)


# ============================================================
# PART 6: ORDERED OUTGOING MESSAGE QUEUES
# ============================================================

outgoing_queues = {
    peer: queue.Queue()
    for peer in PEERS
}


def queue_message(peer, path, message):
    outgoing_queues[peer].put((path, message))


def queue_sender(peer):
    while True:
        path, message = outgoing_queues[peer].get()

        try:
            send_until_success(peer, path, message)
        finally:
            outgoing_queues[peer].task_done()


for peer in PEERS:
    threading.Thread(
        target=queue_sender,
        args=(peer,),
        daemon=True,
    ).start()


# ============================================================
# PART 6: SNAPSHOT FUNCTIONS
# ============================================================

def make_snapshot_state():
    return {
        "balance": balance,
        "in_flight": {
            peer_name: []
            for peer_name in PEER_NAMES
        },
        "recording": {
            peer_name: True
            for peer_name in PEER_NAMES
        },
        "done": False,
    }


def start_snapshot(snapshot_id):
    with lock:
        if snapshot_id in snapshots:
            return

        snapshots[snapshot_id] = make_snapshot_state()

        # Send a marker to every other node.
        for peer in PEERS:
            queue_message(
                peer,
                "/_marker",
                {
                    "id": snapshot_id,
                    "from": NODE_ID,
                },
            )


def receive_marker(snapshot_id, sender):
    with lock:
        if sender not in PEER_NAMES:
            return

        if snapshot_id not in snapshots:
            # First marker: record this node's local state.
            snapshots[snapshot_id] = make_snapshot_state()

            # The channel that delivered the first marker is empty.
            snapshots[snapshot_id]["recording"][sender] = False

            # Forward markers to all other nodes.
            for peer in PEERS:
                queue_message(
                    peer,
                    "/_marker",
                    {
                        "id": snapshot_id,
                        "from": NODE_ID,
                    },
                )

        else:
            # A marker closes the corresponding incoming channel.
            snapshots[snapshot_id]["recording"][sender] = False

        # Snapshot is complete when all incoming channels are closed.
        snapshots[snapshot_id]["done"] = not any(
            snapshots[snapshot_id]["recording"].values()
        )


# ============================================================
# PART 6: MONEY TRANSFERS
# ============================================================

def initiate_transfer(target, amount):
    global balance

    peer = None

    for candidate in PEERS:
        if candidate.split(":")[0] == target:
            peer = candidate
            break

    if peer is None:
        return False

    transfer_id = str(uuid.uuid4())

    message = {
        "id": transfer_id,
        "from": NODE_ID,
        "to": target,
        "amount": amount,
    }

    with lock:
        # Money leaves the sender immediately.
        balance -= amount

        # Queue the transfer in order.
        queue_message(
            peer,
            "/_transfer",
            message,
        )

    return True


def receive_transfer(message):
    global balance

    transfer_id = message["id"]
    sender = message["from"]
    amount = message["amount"]

    with lock:
        # Avoid adding the same transfer twice.
        if transfer_id in transfers_seen:
            return

        transfers_seen.add(transfer_id)

        # Record money in flight in every active snapshot.
        for snapshot in snapshots.values():
            if snapshot["recording"].get(sender, False):
                snapshot["in_flight"][sender].append(amount)

        # Money arrives at this node.
        balance += amount


# ============================================================
# HTTP SERVER
# ============================================================

class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()

        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length) or b"{}")

    # --------------------------------------------------------
    # GET REQUESTS
    # --------------------------------------------------------

    def do_GET(self):

        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        # PART 6: GET BALANCE
        if self.path == "/balance":
            with lock:
                current_balance = balance

            return self.reply(200, {
                "balance": current_balance
            })

        # PART 6: GET SNAPSHOT
        if self.path.startswith("/snapshot/"):
            snapshot_id = self.path[len("/snapshot/"):]

            with lock:
                snapshot = snapshots.get(snapshot_id)

                if snapshot is None:
                    return self.reply(404, {
                        "error": "snapshot not found"
                    })

                result = {
                    "done": snapshot["done"],
                    "balance": snapshot["balance"],
                    "in_flight": {
                        node: list(amounts)
                        for node, amounts in snapshot["in_flight"].items()
                    },
                }

            return self.reply(200, result)

        if self.path == "/log":
            with lock:
                result = list(messages)

            return self.reply(200, {"messages": result})

        # PART 4: GET KEY-VALUE
        if self.path.startswith("/kv/"):
            key = self.path[len("/kv/"):]

            if not key:
                return self.reply(400, {"error": "missing key"})

            with lock:
                versions = [
                    {
                        "value": version["value"],
                        "vc": dict(version["vc"]),
                    }
                    for version in kv_store.get(key, [])
                ]

            return self.reply(200, {"versions": versions})

        return self.reply(404, {"error": "not found"})

    # --------------------------------------------------------
    # PUT REQUESTS
    # --------------------------------------------------------

    def do_PUT(self):

        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})

        key = self.path[len("/kv/"):]

        if not key:
            return self.reply(400, {"error": "missing key"})

        data = self.body()
        value = data.get("value")
        context = data.get("context", {})

        if not isinstance(value, str):
            return self.reply(400, {"error": "value must be a string"})

        if not isinstance(context, dict):
            return self.reply(400, {"error": "context must be an object"})

        with lock:
            versions = kv_store.setdefault(key, [])

            highest = max(
                [version["vc"].get(NODE_ID, 0) for version in versions]
                + [context.get(NODE_ID, 0)]
            )

            new_clock = dict(context)
            new_clock[NODE_ID] = highest + 1

            version = {
                "value": value,
                "vc": new_clock,
            }

            merge_version(key, version)

        self.reply(200, {"ok": True})

        # Replicate in the background.
        for peer in PEERS:
            threading.Thread(
                target=broadcast_version,
                args=(peer, key, version),
                daemon=True,
            ).start()

        return

    # --------------------------------------------------------
    # POST REQUESTS
    # --------------------------------------------------------

    def do_POST(self):
        global lamport, sequence

        # PART 1, 2 AND 3: SEND CHAT MESSAGE
        if self.path == "/say":
            data = self.body()
            text = data.get("text")

            if not isinstance(text, str):
                return self.reply(
                    400, {"error": "text must be a string"}
                )

            with lock:
                lamport += 1
                vc[NODE_ID] += 1
                sequence += 1

                message = {
                    "id": f"{NODE_ID}:{sequence}",
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": dict(vc),
                    "seen": count_messages(),
                }

                seen.add(message["id"])

                messages.append({
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": dict(vc),
                })

                process_pending()

            self.reply(200, {"ok": True})

            for peer in PEERS:
                threading.Thread(
                    target=broadcast,
                    args=(peer, message),
                    daemon=True,
                ).start()

            return

        # RECEIVE CHAT MESSAGE
        if self.path == "/_message":
            message = self.body()
            message_id = message.get("id")

            if not message_id:
                return self.reply(
                    400, {"error": "missing message id"}
                )

            with lock:
                if message_id in seen:
                    return self.reply(200, {"duplicate": True})

                seen.add(message_id)
                pending.append(message)

                process_pending()

            return self.reply(200, {"ok": True})

        # PART 4: RECEIVE REPLICATED VERSION
        if self.path == "/_kv":
            data = self.body()
            key = data.get("key")
            version = data.get("version")

            if not isinstance(key, str) or not isinstance(version, dict):
                return self.reply(400, {"error": "invalid version"})

            if not isinstance(version.get("value"), str):
                return self.reply(400, {"error": "invalid value"})

            if not isinstance(version.get("vc"), dict):
                return self.reply(400, {"error": "invalid version clock"})

            with lock:
                merge_version(key, version)

            return self.reply(200, {"ok": True})

        # PART 6: START MONEY TRANSFER
        if self.path == "/transfer":
            data = self.body()
            target = data.get("to")
            amount = data.get("amount")

            if target not in PEER_NAMES:
                return self.reply(400, {"error": "invalid destination"})

            if type(amount) is not int or amount <= 0:
                return self.reply(400, {"error": "amount must be a positive integer"})

            if not initiate_transfer(target, amount):
                return self.reply(400, {"error": "transfer failed"})

            return self.reply(200, {"ok": True})

        # PART 6: RECEIVE MONEY TRANSFER
        if self.path == "/_transfer":
            message = self.body()

            if (
                not isinstance(message.get("id"), str)
                or message.get("from") not in PEER_NAMES
                or message.get("to") != NODE_ID
                or type(message.get("amount")) is not int
                or message["amount"] <= 0
            ):
                return self.reply(400, {"error": "invalid transfer"})

            receive_transfer(message)

            return self.reply(200, {"ok": True})

        # PART 6: START SNAPSHOT
        if self.path == "/snapshot":
            snapshot_id = str(uuid.uuid4())

            start_snapshot(snapshot_id)

            return self.reply(200, {
                "id": snapshot_id
            })

        # PART 6: RECEIVE SNAPSHOT MARKER
        if self.path == "/_marker":
            message = self.body()
            snapshot_id = message.get("id")
            sender = message.get("from")

            if (
                not isinstance(snapshot_id, str)
                or sender not in PEER_NAMES
            ):
                return self.reply(400, {"error": "invalid marker"})

            receive_marker(snapshot_id, sender)

            return self.reply(200, {"ok": True})

        return self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(
    ("0.0.0.0", 8000),
    Handler,
).serve_forever()
