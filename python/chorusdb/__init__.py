"""ChorusDB from Python: join a swarm and ask, in two lines.

    import chorusdb

    swarm = chorusdb.join("data.example.org:7400", key="3b6a27bc...")
    swarm.duckdb().sql("SELECT count(*) FROM 's3://latest/sales/*.parquet'").show()

`join` starts a `chorusdb node` on this machine as a child process and
waits until it answers. The node fetches each block from the source that
has been answering soonest (usually another node that has it, otherwise
the origin), checks every block, and keeps what it fetched to serve to
the next reader. DuckDB or Polars does the asking.

This module is a convenience. It adds nothing that the `chorusdb` program
and plain DuckDB or Polars cannot do by hand (docs/USAGE.md, section 4).
It uses only the standard library; `duckdb` and `polars` are imported
when you first ask for them.
"""
import atexit
import http.client
import os
import re
import shutil
import stat
import subprocess
import urllib.error
import urllib.parse
import urllib.request

__all__ = ["join", "local", "attach", "Swarm", "ChorusError"]
__version__ = "0.1.0"


class ChorusError(RuntimeError):
    """The node could not be started or did not answer as expected."""


def _program(given):
    found = given or os.environ.get("CHORUSDB_BIN") or shutil.which("chorusdb")
    if not found:
        raise ChorusError("the `chorusdb` program was not found: put it on your PATH, set CHORUSDB_BIN, "
                          "or pass program='/path/to/chorusdb'")
    return found


def _start(args):
    """Start the program; return it with the `name: value` lines it printed before `ready`."""
    proc = subprocess.Popen(args, stdout=subprocess.PIPE, text=True)
    facts, lines = {}, []
    for line in proc.stdout:
        line = line.rstrip("\n")
        if line == "ready":
            return proc, facts, lines
        lines.append(line)
        name, sep, value = line.partition(": ")
        if sep:
            facts[name.strip()] = value.strip()
    proc.wait()
    raise ChorusError(f"`{' '.join(map(str, args))}` stopped before it was ready (exit code {proc.returncode})")


def _is(kind, path):
    """Whether there is something of this kind at `path`. Links are followed."""
    try:
        return kind(os.stat(path).st_mode)
    except (FileNotFoundError, NotADirectoryError):
        return False


def _check_file(path):
    """Refuse what `chorusdb hand` refuses: anything but a file, and whatever belongs to a ChorusDB store.

    The folder of `chorusdb serve` holds the key the swarm is signed with. A link may lead into it, so it is the
    folders the file really lies in that count. Nothing is opened here: to open a pipe is to wait for whoever writes
    into it. (The same rule in Rust: `outside_store` and `Near::file`.)
    """
    if not stat.S_ISREG(os.stat(path).st_mode):
        raise ChorusError(f"{path} is not a file")
    folder = os.path.dirname(os.path.realpath(path))
    while True:
        def has(name, kind):
            return _is(kind, os.path.join(folder, name))
        if (has(".chorusdb-store", lambda _: True)
                or has("key", stat.S_ISREG) and has("head", stat.S_ISREG) and has("blocks", stat.S_ISDIR)):
            raise ChorusError(f"{path} belongs to a ChorusDB store ({folder}) and is not handed to anyone")
        above = os.path.dirname(folder)
        if above == folder:
            return
        folder = above


class Swarm:
    """One node on this machine, and the handles for asking through it.

    Use it in a `with` block, or call `close()`, to stop a node this module
    started. A node that was already running (`attach`) is left running.
    """

    def __init__(self, http, process=None, version=None):
        self.http = http                  # "127.0.0.1:7979": where the node answers readers on this machine
        self._process = process
        self._version = version           # None: the current version, looked up for every question

    # -- addresses --------------------------------------------------------

    def url(self, path=""):
        """The http address of a file (or, ending in `/`, of a list of files)."""
        where = "latest" if self._version is None else f"v/{self._version}"
        return f"http://{self.http}/{where}/{urllib.parse.quote(path)}"

    def s3(self, pattern=""):
        """The `s3://` address of a file or a pattern such as `sales/*/*.parquet`."""
        return f"s3://latest/{pattern}" if self._version is None else f"s3://v/{self._version}/{pattern}"

    # -- what is there ----------------------------------------------------

    def version(self):
        """The version questions are answered from: the pinned one, or the newest the coordinator has signed."""
        if self._version is not None:
            return self._version
        try:
            text = self._get(f"http://{self.http}/version").strip()
        except ChorusError as error:
            # Older nodes expose the version only for nonempty catalogs.
            if not isinstance(error.__cause__, urllib.error.HTTPError) or error.__cause__.code != 404:
                raise
            listing = self._get(f"http://{self.http}/v/?list-type=2&delimiter=/")
            found = re.search(r"<Prefix>([0-9]+)/</Prefix>", listing)
            text = found.group(1) if found else ""
        if not re.fullmatch(r"[0-9]+", text):
            raise ChorusError("the node did not say which version is current")
        return int(text)

    def files(self):
        """Every file of the version, as (path, bytes) pairs."""
        rows = self._get(self.url()).splitlines()[1:]
        return [(path, int(size)) for size, path in (row.split("\t", 1) for row in rows if row)]

    def counters(self):
        """The node's own counts: bytes from the origin, bytes from other nodes, blocks that failed their check..."""
        text = self._get(f"http://{self.http}/")
        return {name.strip(): int(value) for name, value in re.findall(r"^(.*?): (\d+)$", text, re.M)}

    def pin(self, version=None):
        """The same node, fixed on one version (the current one unless given).

        Everything asked through the result comes from that one version,
        however many files it touches and whatever is published meanwhile.
        A version given by number must be one this node has read since it
        started: a node cannot look up an older one.
        """
        return Swarm(self.http, None, self.version() if version is None else int(version))

    # -- passing a file on --------------------------------------------------

    def hand(self, file, name=None):
        """Give a file on this machine to its node, for other nodes to read there, without publishing it.

        Returns an address, `/file/<hash>/<name>`. Send it to whoever is to read the file, on any machine
        with a node of this swarm; there, `handed(address)` is what DuckDB or Polars reads. The address
        names exactly this file as it is now. It is there while a node keeps it: to keep it for good,
        publish it (`chorusdb add`). Files of a ChorusDB store are refused.
        """
        path = os.path.expanduser(str(file))
        _check_file(path)
        name = name or os.path.basename(path)
        connection = http.client.HTTPConnection(self.http, timeout=120)
        try:
            with open(path, "rb") as body:
                size = os.fstat(body.fileno()).st_size
                # Asked first: a node that says no to a large file does not wait until all of it was sent.
                connection.request("GET", "/hand")
                answer = connection.getresponse()
                said = answer.read().decode().strip()
                if answer.status != 200:
                    raise ChorusError(f"the node at {self.http} did not take {path}: {said}")
                most = int(dict(line.split(": ", 1) for line in said.splitlines())["takes"])
                if size > most:
                    raise ChorusError(f"the node at {self.http} did not take {path}: it has {size} bytes, and the "
                                      f"node takes at most {most} at a time (half of its cache_mb)")
                connection.request("PUT", "/hand/" + urllib.parse.quote(name), body, {"Content-Length": str(size)})
                answer = connection.getresponse()
                said = answer.read().decode().strip()
        except (http.client.HTTPException, ConnectionError, TimeoutError) as why:
            raise ChorusError(f"the node at {self.http} did not take {path}: {why}") from why
        finally:
            connection.close()
        if answer.status != 201:
            raise ChorusError(f"the node at {self.http} did not take {path}: {said}")
        return said

    def handed(self, address):
        """The http address, on this machine's node, of a file somebody handed over (`hand` gave `address`)."""
        # Nothing but what a node puts into an address: it comes from somebody else, and often goes into a query.
        if not re.fullmatch(r"/file/[0-9a-f]{64}(/[A-Za-z0-9._~/%-]*)?", address):
            raise ChorusError(f"{address!r} is not the address of a file handed over (/file/<hash>/<name>)")
        return f"http://{self.http}{address}"

    # -- asking -----------------------------------------------------------

    def duckdb(self, connection=None):
        """A DuckDB connection that finds this swarm under `s3://latest/` and `s3://v/<version>/`."""
        import duckdb
        con = connection or duckdb.connect()
        con.execute("INSTALL httpfs; LOAD httpfs;")
        for bucket in ("latest", "v"):
            con.execute(f"CREATE OR REPLACE SECRET chorusdb_{bucket} (TYPE s3, KEY_ID '', SECRET '', "
                        f"ENDPOINT '{self.http}', URL_STYLE 'path', USE_SSL false, SCOPE 's3://{bucket}')")
        return con

    def polars_options(self):
        """The `storage_options` that make Polars find this swarm under `s3://`."""
        return {"aws_endpoint_url": f"http://{self.http}", "aws_allow_http": "true",
                "aws_skip_signature": "true", "aws_region": "us-east-1"}

    def scan_parquet(self, pattern, **more):
        """A Polars lazy frame over the files that match, for example `scan_parquet("sales/*/*.parquet")`."""
        import polars
        return polars.scan_parquet(self.s3(pattern), storage_options=self.polars_options(), **more)

    # -- lifetime ---------------------------------------------------------

    def close(self):
        """Stop the node, if this module started it. What it cached in a `cache` folder stays."""
        proc, self._process = self._process, None
        if proc and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __repr__(self):
        pinned = "the current version" if self._version is None else f"version {self._version}"
        return f"<chorusdb node at http://{self.http}/, {pinned}>"

    def _get(self, address):
        try:
            with urllib.request.urlopen(address, timeout=60) as answer:
                return answer.read().decode()
        except urllib.error.HTTPError as why:
            said = why.read().decode(errors="replace").strip()
            raise ChorusError(f"the node said no at {address}: {said or why}") from why
        except OSError as why:
            raise ChorusError(f"no answer from the node at {address}: {why}") from why


def _keep(proc, http):
    swarm = Swarm(http, proc)
    atexit.register(swarm.close)          # never leave a node behind when Python ends
    return swarm


def join(address, key, *, cache=None, cache_mb=None, http="127.0.0.1:0", sharing=True, sign_in=False,
         region=None, keep_reading=False, program=None):
    """Start a node on this machine that joins the swarm at `address`.

    address   HOST:PORT, the `join:` line that `chorusdb serve` prints
    key       the swarm's key, the `key:` line that `chorusdb serve` prints
    cache     a folder to keep fetched blocks in between runs (default: in memory, gone when the node stops)
    cache_mb  how much the node may keep
    http      where the node answers readers; port 0 picks a free one
    sign_in   for a swarm whose files stay in a private bucket: let the node read it with this
              machine's own key (from AWS_ACCESS_KEY_ID and its like, or ~/.aws/credentials)
    region    the region to sign in for, if the address and the swarm do not say it
    keep_reading  while the main system cannot be reached, go on answering for the latest version with the
              newest one this node knows (without it, `/latest/` says that the main system is out)
    """
    args = [_program(program), "node", "--join", address, "--key", key, "--http", http]
    if cache:
        # No shell stands between this and the program, so "~" is opened here.
        args += ["--cache", os.path.expanduser(str(cache))]
    if cache_mb:
        args += ["--cache-mb", str(cache_mb)]
    if not sharing:
        args += ["--no-sharing"]
    if sign_in:
        args += ["--sign-in"]
    if region:
        args += ["--region", region]
    if keep_reading:
        args += ["--keep-reading"]
    proc, facts, _ = _start(args)
    return _keep(proc, facts["http"])


def local(folder, *, nodes=2, port=None, program=None):
    """Everything in one program on this machine, to try it: an origin over `folder` and `nodes` nodes.

    Returns the first node. Nothing is kept when it stops.
    """
    args = [_program(program), "local", os.path.expanduser(str(folder)), "--nodes", str(nodes)]
    if port:
        args += ["--port", str(port)]
    proc, _, lines = _start(args)
    found = [m.group(1) for m in (re.match(r"node \d+ answers on http://(\S+)", line) for line in lines) if m]
    if not found:
        proc.terminate()
        raise ChorusError("`chorusdb local` did not say where its nodes answer")
    return _keep(proc, found[0])


def attach(http="127.0.0.1:7979"):
    """A node that is already running on this machine (started by hand, or by another process)."""
    swarm = Swarm(http)
    swarm.counters()                      # fail now, not at the first question, if nothing answers there
    return swarm
