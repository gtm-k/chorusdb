#!/usr/bin/env python3
"""Read a private bucket through chorusdb nodes, on made-up data.

Starts a small private bucket on this machine, puts a swarm in front of
it, and checks that DuckDB gets the right answers through two nodes, that
each file's name survives the way there, and that a machine without the
right key is told what is wrong.

The bucket works out every signature again from Amazon's description of
"Signature Version 4", with Python's own `hmac` and `hashlib`. It shares no
code with chorusdb, so an agreement between the two means something.

    python3 check.py --chorusdb ../../target/release/chorusdb

Needs the `duckdb` Python package.
"""
import argparse, contextlib, datetime, hashlib, hmac, os, subprocess, sys, tempfile, threading, time, urllib.parse, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from xml.sax.saxutils import escape

import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "python"))
import chorusdb  # noqa: E402

REGION = "eu-west-1"
# As long as the ones some stores give out, which is longer than Amazon's.
SECRET = "0123456789abcdef" * 4


def signature(secret, day, region, text):
    key = b"AWS4" + secret.encode()
    for part in (day, region, "s3", "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    return hmac.new(key, text.encode(), hashlib.sha256).hexdigest()


def refusal(request, keys):
    """Why a private bucket would refuse `request`; None if it would not."""
    said = request.headers.get("Authorization", "")
    if not said.startswith("AWS4-HMAC-SHA256 "):
        return "AccessDenied"
    parts = dict(part.strip().split("=", 1) for part in said.split(" ", 1)[1].split(","))
    who, day, region, service, end = parts["Credential"].split("/")
    if who not in keys:
        return "InvalidAccessKeyId"
    if (region, service, end) != (REGION, "s3", "aws4_request"):
        return "AuthorizationHeaderMalformed"
    names = parts["SignedHeaders"].split(";")
    # These must be vouched for, or someone in between could change them.
    if names != sorted(names) or not {"host", "x-amz-date", "x-amz-content-sha256"} <= set(names):
        return "AccessDenied"
    if "Range" in request.headers and "range" not in names:
        return "AccessDenied"
    when = request.headers["x-amz-date"]
    then = datetime.datetime.strptime(when, "%Y%m%dT%H%M%SZ").replace(tzinfo=datetime.timezone.utc)
    if not when.startswith(day) or abs((datetime.datetime.now(datetime.timezone.utc) - then).total_seconds()) > 900:
        return "RequestTimeTooSkewed"
    path, _, query = request.path.partition("?")
    exactly = lambda text, keep="": urllib.parse.quote(urllib.parse.unquote(text), safe="-._~" + keep)
    pairs = sorted((exactly(n), exactly(v)) for n, _, v in (p.partition("=") for p in query.split("&") if p))
    asked = "\n".join(["GET", exactly(path, "/"), "&".join(f"{n}={v}" for n, v in pairs),
                       *(f"{name}:{request.headers[name].strip()}" for name in names), "",
                       ";".join(names), request.headers["x-amz-content-sha256"]])
    text = "\n".join(["AWS4-HMAC-SHA256", when, f"{day}/{region}/s3/aws4_request",
                      hashlib.sha256(asked.encode()).hexdigest()])
    if not hmac.compare_digest(signature(keys[who], day, region, text), parts["Signature"]):
        return "SignatureDoesNotMatch"
    return None


def private_bucket(folder, keys, refused):
    """A bucket named `lake` that holds `folder` and opens to `keys` only."""
    class Bucket(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def answer(self, code, body, **headers):
            self.send_response(code)
            for name, value in headers.items():
                self.send_header(name.replace("_", "-"), value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            why = refusal(self, keys)
            if why:
                refused.append(why)
                return self.answer(403, f"<Error><Code>{why}</Code></Error>".encode())
            path, _, query = self.path.partition("?")
            if path == "/lake/":
                return self.answer(200, self.names(dict(urllib.parse.parse_qsl(query))).encode())
            file = os.path.join(folder, urllib.parse.unquote(path)[len("/lake/"):])
            if not os.path.isfile(file):
                return self.answer(404, b"<Error><Code>NoSuchKey</Code></Error>")
            with open(file, "rb") as f:
                data = f.read()
            part = self.headers.get("Range")
            if not part:
                return self.answer(200, data)
            first, last = part.removeprefix("bytes=").split("-")
            first, last = int(first), min(int(last), len(data) - 1)
            self.answer(206, data[first:last + 1], Content_Range=f"bytes {first}-{last}/{len(data)}")

        def names(self, asked, most=3):
            """Which files there are, a few at a time."""
            found = sorted(os.path.relpath(os.path.join(at, name), folder)
                           for at, _, names in os.walk(folder) for name in names)
            found = [n for n in found if n.startswith(asked.get("prefix", "")) and n > asked.get("continuation-token", "")]
            page, more = found[:most], len(found) > most
            entries = "".join(f"<Contents><Key>{escape(n)}</Key><Size>{os.path.getsize(os.path.join(folder, n))}</Size>"
                              "</Contents>" for n in page)
            token = f"<NextContinuationToken>{escape(page[-1])}</NextContinuationToken>" if more else ""
            return (f"<ListBucketResult><KeyCount>{len(page)}</KeyCount><IsTruncated>{str(more).lower()}</IsTruncated>"
                    f"{token}{entries}</ListBucketResult>")

    server = ThreadingHTTPServer(("127.0.0.1", 0), Bucket)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_port}/lake"


@contextlib.contextmanager
def environment(env):
    """Run what is inside with `env` as this process's environment."""
    yours = dict(os.environ)
    os.environ.clear()
    os.environ.update(env)
    try:
        yield
    finally:
        os.environ.clear()
        os.environ.update(yours)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chorusdb", required=True, help="path to the chorusdb program")
    args = ap.parse_args()
    program = os.path.abspath(args.chorusdb)
    bad = []

    def check(what, got, want=True):
        print(f"  {'ok ' if got == want else 'WRONG'} {what}" + ("" if got == want else f": got {got!r}, wanted {want!r}"))
        if got != want:
            bad.append(what)

    with tempfile.TemporaryDirectory(prefix="chorusdb-private-") as tmp:
        lake, store = f"{tmp}/lake", f"{tmp}/store"
        os.makedirs(f"{lake}/sales")
        make = duckdb.connect()
        make.execute("CREATE TABLE orders AS SELECT i AS id, 2020 + i % 3 AS year, md5(i::VARCHAR) AS note FROM range(200000) t(i)")
        make.execute(f"COPY orders TO '{lake}/sales/orders' (FORMAT parquet, PARTITION_BY (year))")
        odd = {"a b+c.csv": b"1\n", "né~(x)!'*.csv": b"2\n", "q&r=s,t;u@w$.csv": b"3\n", "50%.csv": b"4\n"}
        for name, data in odd.items():
            with open(f"{lake}/sales/{name}", "wb") as f:
                f.write(data)
        with open(f"{lake}/payroll.csv", "w") as f:
            f.write("not for the swarm\n")
        want = make.execute("SELECT year, count(*), min(note) FROM orders GROUP BY 1 ORDER BY 1").fetchall()

        refused = []
        bucket = private_bucket(lake, {"the-key": SECRET}, refused)
        source = f"{bucket}/sales/"
        # This check brings its own key: yours, if you have one, is not used.
        clean = {name: value for name, value in os.environ.items() if not name.startswith("AWS_")}
        clean["HOME"] = tmp
        with_key = dict(clean, AWS_ACCESS_KEY_ID="the-key", AWS_SECRET_ACCESS_KEY=SECRET)

        def run(*command, env=with_key):
            done = subprocess.run([program, *command], env=env, capture_output=True, text=True, timeout=60)
            return done.returncode == 0, done.stdout + done.stderr

        running, nodes = [], []

        def start(*command, env=with_key):
            with environment(env):
                process, facts, _ = chorusdb._start([program, *command])
            running.append(process)
            return facts

        try:
            writer = run("keygen")[1].split("writer key: ")[1].split()[0]
            run("allow", writer, "--store", store)
            # The serving side has no key to the bucket, and needs none.
            facts = start("serve", "--store", store, "--listen", "127.0.0.1:0", "--source", source, "--sign-in",
                          "--region", REGION, env=clean)
            swarm = ["--join", facts["join"], "--key", facts["key"]]
            index = ["index", "--all", "--bucket", bucket, "--sign-in", *swarm]

            print("without the right key")
            for what, env, says in [
                ("no key", clean, "no key to sign in with"),
                ("a key the bucket does not know", dict(with_key, AWS_ACCESS_KEY_ID="other"), "InvalidAccessKeyId"),
                ("the wrong secret", dict(with_key, AWS_SECRET_ACCESS_KEY="guess"), "SignatureDoesNotMatch"),
            ]:
                ok, said = run(*index, env=env)
                check(f"{what}: refused, and says why", (ok, says in said), (False, True))
            ok, said = run(*index, "--region", "us-east-1")
            check("the wrong region: refused, and says what to do", (ok, "--region" in said), (False, True))
            refused.clear()

            print("with it")
            ok, said = run(*index)
            check("every file under the address is indexed", ok)
            check("and nothing beside it", "payroll" in said, False)
            with environment(with_key):
                nodes = [chorusdb.join(facts["join"], facts["key"], sign_in=True, program=program) for _ in range(2)]
            for number, node in enumerate(nodes, 1):
                con = node.duckdb()
                check(f"node {number}, DuckDB: the right answer", con.execute(
                    f"SELECT year, count(*), min(note) FROM read_parquet('{node.s3('orders/*/*.parquet')}', "
                    "hive_partitioning=true) GROUP BY 1 ORDER BY 1").fetchall(), want)
                read = {}
                for name in odd:
                    with urllib.request.urlopen(node.url(name), timeout=30) as answer:
                        read[name] = answer.read()
                check(f"node {number}: files with odd names", read, odd)
            check("the second node took blocks from the first, not from the bucket",
                  nodes[1].counters()["bytes fetched from other nodes"] > 0)
            check("the bucket refused none of these requests", refused, [])
            kept = b"".join(open(os.path.join(at, name), "rb").read() for at, _, names in os.walk(store) for name in names)
            check("the serving side has seen no key", SECRET.encode() in kept or b"the-key" in kept, False)
        finally:
            for node in nodes:
                node.close()
            for process in running:
                process.terminate()
            for process in running:
                process.wait()
    print("all checks passed" if not bad else f"{len(bad)} checks failed")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
