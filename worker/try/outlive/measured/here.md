# On one computer, 30 December 2026

What the README says of random histories, small worlds and two workers in one process was run here, with the source of build
`78e9ba5a`. None of it needs a server.

- A Mac with an Apple M5, 10 processors and 16 GiB, macOS 27.3. Other programs ran on it too, so the times are only a hint.
- The histories and the small worlds put the cluster's real rules, and those of both sides of a pair, through orders of events.
  There is no real disk, no network and no clock in them.
- Two workers in one process are two real worker programs with their storage servers, a control node and a pool. The monitor of the
  machine, the kernel module and the network are stand-ins, as in virtax's own tests, and the guest is a task that writes and
  flushes all the time. When the power of a worker goes, its programs end, its memory is gone, and what was not synced to its own
  disk is thrown away. Often a file that was being written is cut off in the middle too.
- virtax's worker is made for Linux. To run it on the Mac, what only Linux has was taken out of a copy; the tests are the same. On
  Linux they run on GitHub's machines [at every push](https://github.com/OoJae/virtax/actions/workflows/outlive.yml), with one seed.
  The commands here are those for Linux.

| What | Result | Took |
|---|---|---|
| Random histories of the cluster, 1,500 steps each:<br>`OUTLIVE_SEEDS=1000000 cargo test --release -p virtax-cluster --test outlive nothing_flushed -- --nocapture` | 1,000,000 histories. None lost a flushed write, and in none a machine ran twice | 440 s |
| A machine and its standby, every order of events, 17 larger worlds:<br>`STANDBY_WALK=deep cargo test --release -p virtax-cluster --test standby no_order -- --nocapture` | 183,322,305 worlds, 54,768,343 in the largest. Nothing wrong in any | 1,646 s |
| The same in 16 smaller ones, and with 22 rules broken one at a time:<br>`cargo test --release -p virtax-cluster --test standby -- --nocapture` | 9,320,633 worlds, and nothing wrong. Each broken rule is found | 26 s |
| Three machines at random, seeds 1 to 60, 12 rounds each:<br>`OUTLIVE_SEED=N OUTLIVE_ROUNDS=12 cargo test -p virtax-worker --bin virtax-worker lives_through_whatever` | 2,160 rounds with 1,361 power cuts and 210 take-overs by a standby. No flushed write lost, and nobody outside heard two copies | about 70 s a seed |
| Nobody protects the machine, and its worker loses its power, 5 times:<br>`cargo test -p virtax-worker --bin virtax-worker a_machine_that_is_not_protected -- --nocapture` | 451 to 508 flushed blocks were gone each time | 26 s each |
| A machine at level `restart`, three power cuts in a row, 5 times:<br>`cargo test -p virtax-worker --bin virtax-worker a_machine_is_taken_over_by_its_standby -- --nocapture` | It ran on the other worker 0.9 to 1.1 s after the cut (its guest needs no time to boot here), with every flushed block | 62 s each |

## Three machines at random

Each seed is three lives at the same time, and each life is 12 rounds:

- A machine at level `disk` that somebody recovers. Every round has one power cut, often in the middle of a live move, with a pool
  that is fast or slow, and now and then a program that was killed before.
- One at level `restart` and one at level `continue` that nobody helps. Every round has one to three faults that overlap: a power
  cut, a killed monitor or program, a worker that is cut off, no control node, a move, a stop, a sleep, a point taken of it. A
  visitor outside listens to all that the machine sends.

After each round the machine has to run and write again, the guest compares its disk with every block that was flushed, and what lies
in the pool is compared with what the cluster agreed about it.

**What they found.** With the build before, 3 of 40 seeds ended with a machine that stayed down for good. Nothing flushed was lost.
In all three its worker had lost its power just as the machine went to sleep, after its memory was taken and before the pool had
it. In one the worker said that it was asleep, and no wake could work. In the others it waited for what could not come any more, and
gave up. virtax 0.1.18 has the same code there. It is repaired in `78e9ba5a`: such a sleep is called off, and the machine starts from
its disks. In the lives counted above that happened 3 times, in those same three seeds.
