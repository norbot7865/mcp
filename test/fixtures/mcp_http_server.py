"""Loopback MCP server for the native HTTP transport tests.

Prints its port once listening. Routes:
  POST /mcp        streamable-HTTP: initialize (sets Mcp-Session-Id), notifications
                   (202), tools/list (JSON), tools/call: name "stream" answers with
                   an SSE body (progress notification, then the result), name
                   "fail" with a JSON-RPC error, name "hang" never answers.
  DELETE /mcp      records the session termination.
  POST /secure     like /mcp but 401 until an Authorization header is present.
  POST /listen     SSE subscription: acknowledgment, one notification, then it stays
                   open until the client disconnects.
  GET /sse         legacy SSE stream: `endpoint` event, then every response to a
                   POST /messages as a `message` event.
  POST /messages   legacy request endpoint: 202 now, answer on the stream.
  GET /state       JSON of what the server saw (headers of the last /mcp POST,
                   delete count, open streams).
"""
import http.server
import json
import queue
import sys
import threading

seen = {"last_headers": {}, "deletes": 0, "posts": 0, "streams": 0, "bodies": []}
stream_queues = []
lock = threading.Lock()


def rpc_result(id_, result):
    return {"jsonrpc": "2.0", "id": id_, "result": result}


def answer(msg):
    """The JSON-RPC response for MSG, or None for a notification."""
    method, id_ = msg.get("method"), msg.get("id")
    if id_ is None:
        return None
    if method == "initialize":
        return rpc_result(id_, {"protocolVersion": "2025-06-18",
                                "capabilities": {"tools": {}},
                                "serverInfo": {"name": "fixture", "version": "1"}})
    if method == "tools/list":
        return rpc_result(id_, {"tools": [{"name": "echo", "inputSchema": {"type": "object"}}]})
    if method == "tools/call":
        name = msg["params"].get("name")
        if name == "fail":
            return {"jsonrpc": "2.0", "id": id_, "error": {"code": -32000, "message": "tool failed"}}
        return rpc_result(id_, {"content": [{"type": "text", "text": "ok " + str(name)}]})
    return {"jsonrpc": "2.0", "id": id_, "error": {"code": -32601, "message": "no such method"}}


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n).decode("utf-8") if n else ""

    def reply(self, status, text="", ctype="application/json", extra=None):
        data = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def sse_headers(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True

    def event(self, name, data):
        self.wfile.write(("event: %s\ndata: %s\n\n" % (name, data)).encode("utf-8"))
        self.wfile.flush()

    def do_GET(self):
        if self.path == "/state":
            with lock:
                self.reply(200, json.dumps(seen))
        elif self.path == "/sse":
            q = queue.Queue()
            with lock:
                stream_queues.append(q)
                seen["streams"] += 1
            self.sse_headers()
            try:
                self.event("endpoint", "/messages")
                while True:
                    self.event("message", json.dumps(q.get()))
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                with lock:
                    if q in stream_queues:
                        stream_queues.remove(q)
        else:
            self.reply(404)

    def do_DELETE(self):
        with lock:
            seen["deletes"] += 1
        self.reply(200, "{}")

    def do_POST(self):
        raw = self.body()
        path = self.path
        if path == "/messages":
            msg = json.loads(raw)
            with lock:
                qs = list(stream_queues)
            reply = answer(msg)
            if reply is not None:
                for q in qs:
                    q.put(reply)
            self.reply(202, "", "application/json")
            return
        if path == "/secure" and not self.headers.get("Authorization"):
            self.reply(401, json.dumps({"error": {"code": -32001, "message": "unauthorized"}}),
                       extra={"WWW-Authenticate": "Bearer"})
            return
        if path == "/listen":
            self.sse_headers()
            sid = {"_meta": {"io.modelcontextprotocol/subscriptionId": 1}}
            try:
                self.event("message", json.dumps({"jsonrpc": "2.0", "method": "notifications/subscriptions/acknowledged",
                                                  "params": dict({"notifications": {"toolsListChanged": True}}, **sid)}))
                self.event("message", json.dumps({"jsonrpc": "2.0", "method": "notifications/tools/list_changed",
                                                  "params": sid}))
                while True:
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
                    threading.Event().wait(0.1)
            except (BrokenPipeError, ConnectionResetError):
                pass
            return
        if path not in ("/mcp", "/secure"):
            self.reply(404)
            return
        msg = json.loads(raw)
        with lock:
            seen["posts"] += 1
            seen["last_headers"] = {k.lower(): v for k, v in self.headers.items()}
            seen["bodies"].append(msg)
        extra = {"Mcp-Session-Id": "session-1"} if msg.get("method") == "initialize" else {}
        if msg.get("method") == "tools/call":
            name = msg["params"].get("name")
            if name == "hang":
                threading.Event().wait(30)
                return
            if name == "stream":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                self.event("message", json.dumps({"jsonrpc": "2.0", "method": "notifications/progress",
                                                  "params": {"progressToken": "t", "progress": 1}}))
                self.event("message", json.dumps({"jsonrpc": "2.0", "id": 9999, "result": {"stale": True}}))
                self.event("message", json.dumps(rpc_result(msg["id"], {"content": [{"type": "text", "text": "streamed"}]})))
                return
        reply = answer(msg)
        if reply is None:
            self.reply(202, "", "application/json")
        else:
            self.reply(200, json.dumps(reply), extra=extra)


class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, address):
        if not isinstance(sys.exc_info()[1], (BrokenPipeError, ConnectionResetError)):
            super().handle_error(request, address)


server = Server(("127.0.0.1", 0), Handler)
print(server.server_address[1], flush=True)
server.serve_forever()
