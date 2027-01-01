#!/usr/bin/env python3
"""Break a swarm of real nodes in every way there is, and check every answer.

    python3 examples/alone/chaos.py --chorusdb target/release/chorusdb

One main system (`chorusdb serve`) and eight robots (`chorusdb node`), all
real programs on this machine, each robot with a reader that never stops
asking. Then:

1. the storm: programs are killed and frozen in the middle of what they are
   doing, links go dead, new versions are published and files handed over;
2. the main system is killed while everybody reads, and every robot is
   stopped and started again while it is out;
3. the robots are split into two groups that cannot reach each other, and
   brought together again;
4. the main system comes back with a newer version.

Whatever happens, an answer is either exactly the bytes that were published
under that name, or a clear no with a reason. No reader waits for ever, no
robot goes back to an older version, and only a robot started with
--keep-reading answers /latest/ without the main system, and says so.

Dead links and split groups need Linux and root (`sudo`): the whole test then
runs in a network of its own, and the firewall of the machine is not
touched. Without root those parts are left out. Needs the `duckdb` Python
package. `--storm 600` makes the storm last ten minutes, `--seed` repeats the
same choices (not the same run: these are real programs).
"""
import argparse, collections, ctypes, fcntl, hashlib, http.client, os, random, shutil, signal, socket, struct
import subprocess, sys, tempfile, threading, time, urllib.error, urllib.request

import duckdb

MIB = 1 << 20
HANG = 60            # an answer that takes longer than this never comes
MAIN = -1            # the main system, where links are concerned
GROUPS = 60002       # program number n runs in the group with this number + n
CLONE_NEWNET = 0x40000000


def network_of_our_own():
    """Move this program, and all it starts, into an empty network with nothing but a loopback."""
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.unshare(CLONE_NEWNET) != 0:
        return False
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        ask = struct.pack("16sH14x", b"lo", 0)
        flags = struct.unpack("16sH14x", fcntl.ioctl(s, 0x8913, ask))[1]   # SIOCGIFFLAGS
        fcntl.ioctl(s, 0x8914, struct.pack("16sH14x", b"lo", flags | 1))   # SIOCSIFFLAGS, up
    return subprocess.run(["iptables", "-w", "-S"], capture_output=True).returncode == 0


class Program:
    """A real chorusdb program that can be killed, frozen and started again."""

    def __init__(self, world, name, number):
        self.world, self.name, self.number = world, name, number
        self.process, self.facts, self.run = None, {}, 0
        self.log = open(f"{world.tmp}/{name}.log", "a")
        self.lock = threading.Lock()

    def start(self, args):
        group = {"group": GROUPS + self.number} if self.world.links else {}
        process = subprocess.Popen([self.world.binary, *args], stdout=subprocess.PIPE, stderr=self.log, text=True, **group)
        facts = {}
        for line in process.stdout:
            if line.strip() == "ready":
                self.process, self.facts, self.run = process, facts, self.run + 1
                threading.Thread(target=process.stdout.read, daemon=True).start()
                return True
            name, _, value = line.strip().partition(": ")
            facts.setdefault(name, value)
        process.wait()
        return False

    def runs(self):
        return self.process is not None

    def kill(self):
        with self.lock:
            if self.process:
                process, self.process = self.process, None
                process.send_signal(signal.SIGKILL)
                process.wait()

    def freeze(self, seconds):
        """The program is there, but does nothing at all for a while."""
        with self.lock:
            process = self.process
            if process is None:
                return
            process.send_signal(signal.SIGSTOP)
        time.sleep(seconds)
        with self.lock:
            if self.process is process:
                process.send_signal(signal.SIGCONT)


class Robot(Program):
    def __init__(self, world, number):
        super().__init__(world, f"robot{number}", number)
        self.keeps = number % 4 != 0    # one in four is started without --keep-reading
        self.newest = 0                 # the newest state it has answered with
        self.port = None
        self.cache = f"{world.tmp}/cache{number}"
        os.makedirs(self.cache)

    def up(self, moves=False):
        """Start it, as whatever looks after programs on a robot would: again and again until it runs.

        If it `moves`, the others find it at another address than before.
        """
        args = ["node", "--join", self.world.join, "--key", self.world.key, "--http", "127.0.0.1:0", "--cache", self.cache]
        args += ["--keep-reading"] if self.keeps else []
        while not self.start(args + (["--listen", f"127.0.0.1:{self.world.new_port()}"] if moves else [])):
            self.world.count("starts that had to be repeated")
            time.sleep(0.5)
        self.port = int(self.facts["listening for other nodes on"].rpartition(":")[2])
        self.world.set_links()

    def get(self, path):
        """Ask for `path`. Returns status, bytes, version if unconfirmed, seconds.

        Status 0: the robot was killed meanwhile. Status 1: the answer broke
        off, because a later block of the file could not be had.
        """
        run, began = self.run, time.monotonic()
        if not self.runs():
            return 0, b"", None, 0.0
        try:
            with urllib.request.urlopen(f"http://{self.facts['http']}{path}", timeout=HANG) as answer:
                got = answer.status, answer.read(), answer.headers["Chorusdb-Unconfirmed"]
        except urllib.error.HTTPError as answer:
            got = answer.code, answer.read(), None
        except http.client.IncompleteRead as error:
            got = 1, error.partial, None
            if self.run != run or not self.runs():
                got = 0, b"", None
        except Exception as error:
            took = time.monotonic() - began
            if self.run != run or not self.runs():
                return 0, b"", None, took
            self.world.wrong(f"{self.name}: no answer to {path} after {took:.1f} s: {error!r}")
            return 0, b"", None, took
        return *got, time.monotonic() - began

    def status(self, line):
        page = self.get("/")[1].decode()
        return next(int(l.rpartition(": ")[2]) for l in page.splitlines() if l.startswith(line + ": "))


class World:
    def __init__(self, args, tmp, links):
        self.binary, self.tmp, self.links = os.path.abspath(args.chorusdb), tmp, links
        self.random, self.counts, self.bad = random.Random(args.seed), collections.Counter(), []
        self.lock = threading.Lock()
        self.data, self.states, self.known, self.versions = f"{tmp}/data", 0, {}, {}
        self.contents = collections.defaultdict(list)   # file name -> what it held, state after state
        self.handed = {}                # address -> bytes
        self.dead, self.groups = set(), {}
        self.join, self.key = None, None
        for name in ("data", "store", "hand"):
            os.makedirs(f"{tmp}/{name}")
        self.maker = duckdb.connect()

    def new_port(self):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    def count(self, what, n=1):
        with self.lock:
            self.counts[what] += n

    def wrong(self, what):
        with self.lock:
            self.bad.append(what)
        print(f"  WRONG {what}", flush=True)

    def check(self, ok, what):
        if ok:
            print(f"  ok  {what}", flush=True)
        else:
            self.wrong(what)

    # ----------------------------------------------------------------- links

    def set_links(self):
        """Tell the firewall which programs cannot reach each other. (Each one runs in a group of its own.)"""
        if not self.links:
            return
        with self.lock:
            rules = ["*filter", ":INPUT ACCEPT [0:0]", ":FORWARD ACCEPT [0:0]", ":OUTPUT ACCEPT [0:0]"]
            everyone = [MAIN, *(r.number for r in self.robots)]
            doors = {MAIN: "7400:7401", **{r.number: str(r.port) for r in self.robots if r.port}}
            for a in everyone:
                for b in everyone:
                    apart = MAIN not in (a, b) and self.groups.get(a) != self.groups.get(b)
                    if a != b and b in doors and (apart or frozenset((a, b)) in self.dead):
                        rules.append(f"-A OUTPUT -p tcp --dport {doors[b]} -m owner --gid-owner {GROUPS + a} -j DROP")
            subprocess.run(["iptables-restore", "-w"], input="\n".join([*rules, "COMMIT", ""]), text=True, check=True)

    # ------------------------------------------------------------ publishing

    def new_state(self):
        """Change every file in the folder. Each file says which state it is from."""
        self.states += 1
        n = self.states
        files = {}
        for i in range(7):
            # The first block is new each time; the others stay as they were.
            size = [90, 0, MIB, MIB + 1, 3 * MIB, 6 * MIB - 7, 12 * MIB][i]
            head = f"file {i}, state {n}\n".encode()
            tail = random.Random(i).randbytes(size)
            files[f"part/{i}.bin"] = head + tail[len(head):]
        table = f"{self.tmp}/hand/table"
        self.maker.execute(f"COPY (SELECT {n} AS state, i AS x, hash(i) AS y FROM range(300000) t(i)) TO '{table}' (FORMAT parquet)")
        with open(table, "rb") as f:
            files["table.parquet"] = f.read()
        for path, data in files.items():
            self.known[path, hashlib.sha256(data).digest()] = n
            self.contents[os.path.basename(path)].append(data)
            os.makedirs(os.path.dirname(f"{self.data}/{path}"), exist_ok=True)
            with open(f"{self.data}/{path}", "wb") as f:
                f.write(data)
        return n

    def publish(self):
        """Publish a new state. The main system may well be killed in the middle of it."""
        state = self.new_state()
        done = subprocess.run([self.binary, "publish", self.data, "--join", self.join, "--key", self.key],
                              capture_output=True, text=True)
        self.count("versions published" if done.returncode == 0 else "publishing failed: main system out")
        return state if done.returncode == 0 else None

    def serve(self, *folder):
        while not self.main.start(["serve", *folder, "--store", f"{self.tmp}/store", "--open", "--listen", self.listen]):
            time.sleep(0.2)

    def hand_over(self, robot):
        """Hand a new file to `robot`. Returns its address there, or None if the robot is not there."""
        with self.lock:
            data = self.random.randbytes(self.random.choice([10, 200_000, 2 * MIB + 3]))
        path = f"{self.tmp}/hand/{hashlib.sha256(data).hexdigest()[:12]}.bin"
        with open(path, "wb") as f:
            f.write(data)
        if not robot.runs():
            return None
        done = subprocess.run([self.binary, "hand", path, "--node", robot.facts["http"]], capture_output=True, text=True)
        os.remove(path)
        if done.returncode:
            return None
        address = done.stdout.split()[-1]
        address = address[address.index("/file/"):]
        self.handed[address] = data
        self.count("files handed over")
        return address

    # --------------------------------------------------------------- reading

    def read(self, robot, path):
        """Read `path` at `robot` and check the answer. Returns what `Robot.get` does."""
        newest_before = robot.newest
        status, data, unconfirmed, took = answer = robot.get(path)
        what = f"{robot.name} {path}"
        if status == 0:
            self.count("answers cut short: the robot was killed")
            return answer
        if status == 1:
            self.count("answers broken off: a later block could not be had")
            whole = [self.handed[path]] if path.startswith("/file/") else self.contents[path.rpartition("/")[2]]
            if not any(one.startswith(data) for one in whole):
                self.wrong(f"{what}: the {len(data)} bytes before it broke off are wrong")
            return answer
        if status not in (200, 404, 503):
            self.wrong(f"{what}: status {status}: {data[:200]!r}")
        if status != 200:
            self.count({404: "not found", 503: "a clear no"}.get(status, "?"))
            if not data.strip():
                self.wrong(f"{what}: status {status} without a reason")
            if status == 404 and path.startswith("/latest/"):
                self.wrong(f"{what}: said not to exist: {data[:200]!r}")
            return answer
        self.count("right answers without the main system" if unconfirmed else "right answers")
        if path.startswith("/file/"):
            if data != self.handed[path]:
                self.wrong(f"{what}: not the bytes that were handed over")
            return answer
        kind, _, name = path[1:].partition("/")
        if kind == "v":
            kind, _, name = name.partition("/")
        state = self.known.get((name, hashlib.sha256(data).digest()))
        if state is None:
            self.wrong(f"{what}: {len(data)} bytes that were never published there")
        elif kind != "latest":
            if self.versions.setdefault(kind, state) != state:
                self.wrong(f"{what}: a version is not what it was: {state} and {self.versions[kind]}")
        else:
            if state < newest_before:
                self.wrong(f"{what}: state {state} after state {newest_before}")
            robot.newest = max(robot.newest, state)
            if unconfirmed and not robot.keeps:
                self.wrong(f"{what}: answered without --keep-reading")
            if unconfirmed and self.versions.setdefault(unconfirmed, state) != state:
                self.wrong(f"{what}: says version {unconfirmed}, but that is another one")
        return answer

    def reader(self, robot, choose, until):
        while not until.is_set():
            if not robot.runs():
                time.sleep(0.05)
                continue
            roll = choose.random()
            path = choose.choice(["table.parquet", *(f"part/{i}.bin" for i in range(7))])
            if roll < 0.6:
                self.read(robot, f"/latest/{path}")
            elif roll < 0.8:
                self.read(robot, f"/v/{choose.randint(1, max(1, len(self.versions)))}/{path}")
            elif self.handed:
                self.read(robot, choose.choice(list(self.handed)))
            time.sleep(choose.random() * 0.05)

    def everyone(self, does):
        """Have every robot do the same at the same moment. Returns what each gave back."""
        gave = {}
        threads = [threading.Thread(target=lambda r=r: gave.__setitem__(r.number, does(r))) for r in self.robots]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        return [gave.get(r.number) for r in self.robots]


def storm(world, seconds):
    """Everything goes wrong, all the time, while everybody reads."""
    choose, over, until = world.random, threading.Event(), time.monotonic() + seconds
    readers = [threading.Thread(target=world.reader, args=(r, random.Random(r.number), over)) for r in world.robots for _ in range(2)]
    for thread in readers:
        thread.start()
    others = []

    def aside(does, *args):
        others.append(threading.Thread(target=does, args=args))
        others[-1].start()

    def main_out(down):
        world.main.kill()
        world.count("main system killed")
        time.sleep(down)
        world.serve()
        main_busy.clear()

    def robot_out(robot, down, moves):
        robot.kill()
        world.count("robots killed")
        time.sleep(down)
        robot.up(moves=moves)
        busy.discard(robot)

    def frozen(program, down, after):
        world.count("programs frozen")
        program.freeze(down)
        after()

    def link_dead(pair, down):
        world.count("links gone dead")
        world.dead.add(pair)
        world.set_links()
        time.sleep(down)
        world.dead.discard(pair)
        world.set_links()

    busy, main_busy, publishing = set(), threading.Event(), threading.Lock()

    def publish():
        with publishing:
            world.publish()

    while time.monotonic() < until:
        roll, down = choose.random(), choose.random() * 6
        robot = choose.choice(world.robots)
        if roll < 0.30 and robot not in busy:
            busy.add(robot)
            aside(robot_out, robot, down / 3, choose.random() < 0.5)
        elif roll < 0.42 and robot not in busy:
            busy.add(robot)
            aside(frozen, robot, down, lambda r=robot: busy.discard(r))
        elif roll < 0.54 and not main_busy.is_set():
            main_busy.set()
            if choose.random() < 0.6:
                aside(main_out, down)
            else:
                aside(frozen, world.main, down, main_busy.clear)
        elif roll < 0.64 and world.links:
            other = choose.choice([MAIN, *(r.number for r in world.robots if r is not robot)])
            aside(link_dead, frozenset((robot.number, other)), down)
        elif roll < 0.78:
            aside(publish)
        elif roll < 0.90:
            aside(world.hand_over, robot)
        time.sleep(choose.random() * 0.4)
    for thread in others:
        thread.join()
    over.set()
    for thread in readers:
        thread.join()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chorusdb", required=True, help="path to the chorusdb program")
    ap.add_argument("--robots", type=int, default=8)
    ap.add_argument("--storm", type=float, default=20, help="how many seconds the storm lasts")
    ap.add_argument("--seed", type=int, default=random.randrange(1000))
    ap.add_argument("--keep", action="store_true", help="keep the folder with the logs")
    args = ap.parse_args()
    # What DuckDB needs to read over HTTP. It is fetched once, and cannot be
    # any more when this program is in a network of its own.
    duckdb.connect().execute("INSTALL httpfs")
    links = sys.platform == "linux" and os.geteuid() == 0 and bool(shutil.which("iptables-restore")) and network_of_our_own()
    tmp = tempfile.mkdtemp(prefix="chorusdb-chaos-")
    world = World(args, tmp, links)
    world.robots = [Robot(world, i) for i in range(args.robots)]
    world.main = Program(world, "main", MAIN)
    robots = world.robots
    if links:
        world.listen = "127.0.0.1:7400"
    else:
        world.listen = f"127.0.0.1:{world.new_port() // 2 * 2}"
    print(f"seed {args.seed}, {args.robots} robots" + ("" if links else "; without root: no dead links, no split groups"))

    def all_read(paths):
        """Everyone reads all of `paths`. Returns (robot, path, answer) for each."""
        got = world.everyone(lambda r: [(r, path, world.read(r, path)) for path in paths])
        return [one for some in got for one in some]

    def all_right(what, answers, within):
        failed = [f"{r.name} {path}: {a[0]} {a[1][:150]!r}" for r, path, a in answers if a[0] != 200]
        slowest = max(a[3] for _, _, a in answers)
        world.check(not failed and slowest <= within, f"{what} ({len(answers)} answers, the slowest after {slowest:.1f} s)"
                    + "".join(f"\n        {f}" for f in failed[:4]))

    def states(which):
        return {r.newest for r in which}

    every = ["/latest/table.parquet", *(f"/latest/part/{i}.bin" for i in range(7))]
    keepers = [r for r in robots if r.keeps]
    others = [r for r in robots if not r.keeps]
    question = "SELECT any_value(state), count(*), sum(x), sum(y::HUGEINT) FROM read_parquet('http://{}/latest/table.parquet')"
    try:
        world.new_state()
        world.serve(world.data)
        world.join, world.key = world.listen, world.main.facts["key"]
        world.everyone(lambda r: r.up())
        all_right("everybody reads everything", all_read(every), 20)

        print(f"\n1. The storm ({args.storm:.0f} seconds)")
        storm(world, args.storm)
        for what, n in sorted(world.counts.items()):
            print(f"      {n:>6}  {what}")
        world.check(not world.bad, "every answer was right, or a clear no")
        time.sleep(3)
        state = world.publish()
        time.sleep(1)
        # Each robot has read one file of the newest version, and handed one over.
        for r in robots:
            world.read(r, every[r.number % len(every)])
        world.check(states(robots) == {state}, "after it, everybody reads the newest version")
        handed = [a for a in (world.hand_over(r) for r in robots) if a]
        time.sleep(1.5)

        print("\n2. The main system is killed while everybody reads")
        over = threading.Event()
        readers = [threading.Thread(target=world.reader, args=(r, random.Random(r.number), over)) for r in robots]
        for thread in readers:
            thread.start()
        time.sleep(0.3)
        world.main.kill()
        began = time.monotonic()
        answers = world.everyone(lambda r: world.read(r, every[r.number % len(every)]))
        kept = [a for r, a in zip(robots, answers) if r.keeps]
        world.check(all(a[0] == 200 for a in kept), f"with --keep-reading, a robot's own copy goes on: after {max(a[3] for a in kept):.2f} s")
        refused = [a for r, a in zip(robots, answers) if not r.keeps]
        world.check(all(a[0] == 503 and b"can still be read" in a[1] for a in refused),
                    f"without it, /latest/ says so: after {max(a[3] for a in refused):.1f} s")
        time.sleep(3)
        over.set()
        for thread in readers:
            thread.join()
        by_number = robots[1].get("/version")[1].decode().strip()

        def everything_without_main(when):
            answers = world.everyone(lambda r: [(r, p, world.read(r, p)) for p in
                                                (every if r.keeps else [p.replace("/latest/", f"/v/{by_number}/") for p in every]) + handed])
            all_right(f"{when}, everybody reads what any of them has", [one for some in answers for one in some], 10)
            world.check(states(keepers) == {state}, f"{when}, they agree on the version")

        everything_without_main("without it")
        world.everyone(lambda r: r.kill())
        began = time.monotonic()
        # (One of them is somewhere else now. The others learn it from itself.)
        world.everyone(lambda r: r.up(moves=r is robots[3]))
        print(f"      every robot stopped and started again without the main system: {time.monotonic() - began:.1f} s")
        time.sleep(3)
        everything_without_main("after that")
        right = world.maker.execute(question.replace("http://{}/latest", world.data)).fetchall()
        got = world.everyone(lambda r: duckdb.connect().execute(question.format(r.facts["http"])).fetchall() if r.keeps else right)
        world.check(got == [right] * len(robots), "real DuckDB gets the right answer from every robot that keeps reading")
        new = world.hand_over(robots[0])
        answers = all_read([new])
        all_right("a file made now is handed over, and everybody reads it", answers, 10)
        status, said, _, took = world.read(robots[1], "/file/" + "0" * 64 + "/x")
        world.check(status == 503 and took < 5, f"what nobody has is said to be out of reach: after {took:.1f} s")

        if links:
            print("\n3. Two groups that cannot reach each other")
            world.groups = {r.number: r.number % 2 for r in robots}
            world.set_links()
            time.sleep(1)
            new = [world.hand_over(robots[0]), world.hand_over(robots[1])]
            mine = world.everyone(lambda r: world.read(r, new[r.number % 2]))
            world.check(all(a[0] == 200 for a in mine), f"each group goes on by itself: the slowest answer after {max(a[3] for a in mine):.1f} s")
            theirs = world.everyone(lambda r: world.read(r, new[1 - r.number % 2]))
            world.check(all(a[0] == 503 for a in theirs), f"what only the other group has is out of reach: after {max(a[3] for a in theirs):.1f} s at most")
            world.groups = {}
            world.set_links()
            began = time.monotonic()
            left = dict.fromkeys(robots)
            while left and time.monotonic() - began < 40:
                got = world.everyone(lambda r: r not in left or world.read(r, new[1 - r.number % 2])[0] == 200)
                left = {r: None for r, ok in zip(robots, got) if not ok}
                time.sleep(0.2)
            world.check(not left, f"together again, all of them read both: after {time.monotonic() - began:.1f} s")

        print("\n4. The main system comes back, with a newer version")
        world.new_state()
        state = world.states
        world.serve(world.data)
        began = time.monotonic()

        def until_newest(r):
            while time.monotonic() - began < 40:
                status, _, unconfirmed, _ = world.read(r, "/latest/part/0.bin")
                if status == 200 and not unconfirmed and r.newest == state:
                    return time.monotonic() - began
                time.sleep(0.1)
        after = world.everyone(until_newest)
        world.check(None not in after, f"everybody has the newest version, confirmed: after {max(a or 0 for a in after):.1f} s")
        all_right("everybody reads everything", all_read(every + handed + [new] if not links else every + handed + new), 20)
        print()
        failed = sum(r.status("blocks that failed their check") for r in robots)
        world.check(failed == 0, "no block failed its check")
    finally:
        for program in [*robots, world.main]:
            program.kill()
        if world.bad or args.keep:
            print(f"logs: {tmp}")
        else:
            shutil.rmtree(tmp)
    print("all checks passed" if not world.bad else f"{len(world.bad)} checks failed")
    sys.exit(1 if world.bad else 0)


if __name__ == "__main__":
    main()
