# Going on without the main system

What happens to a group of robots when the machine they get their data
from is gone? This example starts one main system (`chorusdb serve`) and
eight robots (`chorusdb node`), all real programs on this machine, and
breaks everything that can break while a reader on each robot never stops
asking. Every answer is checked.

```bash
sudo env "PATH=$PATH" python3 chaos.py --chorusdb ../../target/release/chorusdb
```

It has four parts:

1. **The storm.** For 20 seconds, programs are killed and frozen in the
   middle of what they are doing, links go dead without a word, new
   versions are published and files are handed over.
2. **The main system is killed while everybody reads.** The robots go on
   from each other. Then each of them is stopped and started again, still
   without the main system, one of them at a new address.
3. **Two groups.** The robots are split into two halves that cannot reach
   each other, and brought together again.
4. **The main system comes back,** with a newer version.

What must hold, whatever happens:

- an answer is exactly the bytes that were published under that name, or
  a clear no with a reason;
- no reader waits for ever;
- no robot goes back to an older version than it has answered with;
- without the main system, only robots started with `--keep-reading`
  answer `/latest/`, and they say that nobody has confirmed the version.

One robot in four runs without `--keep-reading`, to check both.

Dead links and split groups need Linux and root. The test then runs in a
network of its own; the machine's firewall is not touched. Without `sudo`
those parts are left out and the rest runs. It needs `pip install duckdb`.

| Option | |
|---|---|
| `--storm 600` | ten minutes of storm |
| `--robots 12` | more robots |
| `--seed 7` | the same choices again (not the same run: these are real programs) |
| `--keep` | keep the folder with the logs |

How long things take is in `docs/BENCHMARKS.md`, section 3.9. A second
test plays the network, the clock and the disks as well, so that it can
try thousands of storms and repeat any of them exactly:
`crates/node/tests/chaos.rs`. How to use all this is in `docs/USAGE.md`,
section 3, "When the main system cannot be reached".
