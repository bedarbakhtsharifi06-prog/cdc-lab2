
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

# Vector clock: one counter for each node
vc = {
    "node-a": 0,
    "node-b": 0,
    "node-c": 0,
}

lock = threading.Lock()


def broadcast(peer, message):
    """Keep trying until the other node receives the message."""
    url = f"http://{peer}/_message"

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

        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport, sequence

        if self.path == "/say":
            data = self.body()
            text = data.get("text")

            if not isinstance(text, str):
                return self.reply(
                    400, {"error": "text must be a string"}
                )

            with lock:
                # Sending event
                lamport += 1
                vc[NODE_ID] += 1
                sequence += 1

                message = {
                    "id": f"{NODE_ID}:{sequence}",
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": dict(vc),
                }

                seen.add(message["id"])

                messages.append({
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": dict(vc),
                })

            self.reply(200, {"ok": True})

            # Send to other nodes in the background
            for peer in PEERS:
                threading.Thread(
                    target=broadcast,
                    args=(peer, message),
                    daemon=True,
                ).start()

            return

        if self.path == "/_message":
            message = self.body()
            message_id = message.get("id")

            if not message_id:
                return self.reply(
                    400, {"error": "missing message id"}
                )

            with lock:
                # Ignore duplicate messages
                if message_id in seen:
                    return self.reply(200, {"duplicate": True})

                seen.add(message_id)

                # Update Lamport clock
                lamport = max(
                    lamport, message["lamport"]
                ) + 1

                # Update vector clock
                received_vc = message["vc"]

                for node in vc:
                    vc[node] = max(
                        vc[node],
                        received_vc.get(node, 0)
                    )

                # Receiving event
                vc[NODE_ID] += 1

                messages.append({
                    "text": message["text"],
                    "from": message["from"],
                    "lamport": message["lamport"],
                    "vc": dict(received_vc),
                })

            return self.reply(200, {"ok": True})

        return self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(
    ("0.0.0.0", 8000), Handler
).serve_forever()
