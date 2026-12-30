
import json
import os
import time
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = [p for p in os.environ["PEERS"].split(",") if p]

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

# Part 4: Replicated key-value store
kv_store = {}
kv_sequence = {}

lock = threading.Lock()


# PART 3: CAUSAL ORDERING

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


# COMMON BACKGROUND HTTP SENDER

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


# PART 4: VERSION VECTOR FUNCTIONS

def is_after(clock_x, clock_y):
    """Return True if clock_x is causally after clock_y."""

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
    """Merge a version while preserving concurrent versions."""

    versions = kv_store.setdefault(key, [])

    new_clock = version["vc"]

    # Ignore an identical version.
    for old in versions:
        if old["vc"] == new_clock:
            return

    # If an existing version is newer, ignore this old version.
    for old in versions:
        if is_after(old["vc"], new_clock):
            return

    # Remove versions that the new version replaces.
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


# HTTP SERVER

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

    def do_GET(self):

        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)

            return self.reply(200, {"messages": result})

        # PART 4: GET /kv/key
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

    def do_PUT(self):
        global sequence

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

            # Find the highest counter already used by this node
            # for this key.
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

        # Answer the client before sending to other nodes.
        self.reply(200, {"ok": True})

        # Replicate in the background.
        for peer in PEERS:
            threading.Thread(
                target=broadcast_version,
                args=(peer, key, version),
                daemon=True,
            ).start()

        return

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

        return self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(
    ("0.0.0.0", 8000), Handler
).serve_forever()

