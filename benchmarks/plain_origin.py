#!/usr/bin/env python3
"""A plain web server for files, with the same slow link as `chorusdb serve`.

This is the comparison "what people do today": DuckDB or Polars reads
Parquet straight from one far web server with HTTP range requests.

The link is the one `chorusdb serve --origin-mbit R --origin-delay-ms D`
uses, so the two are slowed alike: everything the server sends shares one
line of R megabits a second, in pieces of at most 1 MiB that queue up in
the order they were asked for, and every piece lands D milliseconds late.

    python3 plain_origin.py <folder> --port 8000 --mbit 50 --delay-ms 100

`GET /` on the server's port + 1 answers with how many bytes it has sent.
Standard library only.
"""
import argparse, os, sys, threading, time
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PIECE = 1 << 20


class Link:
    def __init__(self, mbit, delay_ms):
        self.rate = mbit * 1_000_000 / 8          # bytes a second; 0: no limit
        self.delay = delay_ms / 1000.0
        self.free_at = time.monotonic()
        self.lock = threading.Lock()
        self.sent = 0
        self.requests = 0

    def wait_for(self, n):
        """Hold the caller until a piece of n bytes would have arrived."""
        with self.lock:
            self.sent += n
            start = max(self.free_at, time.monotonic())
            self.free_at = start + (n / self.rate if self.rate else 0.0)
            ready = self.free_at + self.delay
        pause = ready - time.monotonic()
        if pause > 0:
            time.sleep(pause)


class Files(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    root = "."
    link = None

    def log_message(self, *args):
        pass

    def do_HEAD(self):
        self.answer(body=False)

    def do_GET(self):
        self.answer(body=True)

    def answer(self, body):
        path = os.path.normpath(os.path.join(self.root, self.path.split("?")[0].lstrip("/")))
        if not path.startswith(self.root) or not os.path.isfile(path):
            self.link.wait_for(0)
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        info = os.stat(path)
        size = info.st_size
        # What any real web server or object store sends, and what a reader
        # needs to trust something it kept from an earlier request.
        tag = f'"{info.st_mtime_ns:x}-{size:x}"'
        changed = formatdate(info.st_mtime, usegmt=True)
        first, last, partial = 0, size - 1, False
        want = self.headers.get("Range")
        if want and want.startswith("bytes="):
            a, _, b = want[6:].partition("-")
            if a == "":                             # the last b bytes
                first = max(0, size - int(b))
            else:
                first = int(a)
                if b:
                    last = min(int(b), size - 1)
            partial = True
            if first > last or first >= size:
                self.link.wait_for(0)
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{size}")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
        length = last - first + 1
        with self.link.lock:
            self.link.requests += 1
        if not body:
            self.link.wait_for(0)
        self.send_response(206 if partial else 200)
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("ETag", tag)
        self.send_header("Last-Modified", changed)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(length))
        if partial:
            self.send_header("Content-Range", f"bytes {first}-{last}/{size}")
        if not body:
            self.end_headers()
            return
        with open(path, "rb") as f:
            f.seek(first)
            left = length
            head_sent = False
            while left > 0 or not head_sent:
                piece = f.read(min(PIECE, left))
                self.link.wait_for(len(piece))
                if not head_sent:
                    self.end_headers()
                    head_sent = True
                self.wfile.write(piece)
                left -= len(piece)


class Count(BaseHTTPRequestHandler):
    link = None

    def log_message(self, *args):
        pass

    def do_GET(self):
        text = f"bytes sent: {self.link.sent}\nrequests: {self.link.requests}\n".encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(text)))
        self.end_headers()
        self.wfile.write(text)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("folder")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--mbit", type=float, default=0, help="megabits a second in total; 0: no limit")
    ap.add_argument("--delay-ms", type=float, default=0)
    args = ap.parse_args()
    link = Link(args.mbit, args.delay_ms)
    Files.root, Files.link, Count.link = os.path.abspath(args.folder), link, link
    files = ThreadingHTTPServer(("127.0.0.1", args.port), Files)
    files.daemon_threads = True
    count = ThreadingHTTPServer(("127.0.0.1", args.port + 1), Count)
    threading.Thread(target=count.serve_forever, daemon=True).start()
    print("ready", flush=True)
    try:
        files.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    sys.exit(main())
