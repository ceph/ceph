#!/usr/bin/env python3

"""Small HTTP notification sink shared by SALAD live differentials."""

import json
import queue
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class NotificationHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        size = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(size))

        self.server.events.put(payload)
        self.send_response(200)
        self.end_headers()

    def log_message(self, message, *arguments):
        pass


@contextmanager
def notification_sink():
    server = ThreadingHTTPServer(("127.0.0.1", 0), NotificationHandler)
    server.events = queue.Queue()
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    try:
        yield server.events, f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        server_thread.join(timeout=5)


def canonical_notification(payload):
    record = payload["Records"][0]
    object_data = dict(record["s3"]["object"])
    object_data.pop("sequencer", None)

    for field in ("metadata", "tags"):
        if field in object_data:
            object_data[field] = sorted(
                object_data[field], key=lambda item: (item["key"], item["val"])
            )

    return {
        "event_name": record["eventName"],
        "region": record["awsRegion"],
        "configuration": record["s3"]["configurationId"],
        "bucket": record["s3"]["bucket"],
        "object": object_data
    }
