# On one computer, 1 and 2 January 2027

What the README says of random histories, small worlds and two workers in one process was run here. None of it needs a server. The
last three rows ran with the source of `407991b6`, which is the newest release's, `99c471a0`, and one more test. The histories and
the 16 smaller worlds ran with `51343fe8`, whose cluster rules are the same, and the larger ones with `b4240fdb`, where they
differ by the words of one refusal.

- A Mac with an Apple M5, 10 processors and 16 GiB, macOS 27.3. Other programs ran on it too, so the times are only a hint.
- The histories and the small worlds put the cluster's real rules, and those of both sides of a pair, through orders of events.
  There is no real disk, no network and no clock in them.
- Two workers in one process are two real worker programs with their storage servers, a control node and a pool. The monitor of the
  machine, the kernel module and the network are stand-ins, as in virtax's own tests, and the guest is a task that writes and
  flushes all the time. When the power of a worker goes, its programs end, its memory is gone, and what was not synced to its own
  disk is thrown away. Often a file that was being written is cut off in the middle too. Since 2 January (`407991b6`) the files
  that the worker itself keeps for its next start are treated like that as well: before, only those of its storage server were.
- virtax's worker is made for Linux. To run it on the Mac, what only Linux has was taken out of a copy; the tests are the same. On
  Linux they run on GitHub's machines [at every push](https://github.com/OoJae/virtax/actions/workflows/outlive.yml), with one seed.
  The commands here are those for Linux.

| What | Result | Took |
|---|---|---|
| Random histories of the cluster, 1,500 steps each:<br>`OUTLIVE_SEEDS=1000000 cargo test --release -p virtax-cluster --test outlive nothing_flushed -- --nocapture` | 1,000,000 histories. None lost a flushed write, and in none a machine ran twice | 457 s |
| A machine and its standby, every order of events, 17 larger worlds:<br>`STANDBY_WALK=deep cargo test --release -p virtax-cluster --test standby no_order -- --nocapture` | 222,376,001 worlds, 70,176,799 in the largest. Nothing wrong in any | 10,551 s |
| The same in 16 smaller ones, and with 22 rules broken one at a time:<br>`cargo test --release -p virtax-cluster --test standby -- --nocapture` | 10,873,220 worlds, and nothing wrong. Each broken rule is found | 44 s |
| Three machines at random, seeds 1 to 60, 12 rounds each:<br>`OUTLIVE_SEED=N OUTLIVE_ROUNDS=12 cargo test -p virtax-worker --bin virtax-worker lives_through_whatever` | 2,160 rounds with 1,355 power cuts and 211 take-overs by a standby. No flushed write lost, and nobody outside heard two copies | about 70 s a seed |
| Nobody protects the machine, and its worker loses its power, 5 times:<br>`cargo test -p virtax-worker --bin virtax-worker a_machine_that_is_not_protected -- --nocapture` | 260 to 512 flushed blocks were gone each time | 26 s each |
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

**What they found.** With `3f03dda2`, 3 of 40 seeds ended with a machine that stayed down for good. Nothing flushed was lost.
In all three its worker had lost its power just as the machine went to sleep, after its memory was taken and before the pool had
it. In one the worker said that it was asleep, and no wake could work. In the others it waited for what could not come any more, and
gave up. It is repaired in `78e9ba5a`: such a sleep is called off, and the machine starts from its disks. In the lives counted above
that happened 3 times.

**And on 1 January** such a life met a worse one, of our own, which the releases up to 0.1.19-outlive.3 have. A disk was opened
without one of its layers, so what had been flushed there was missing until the machine's next start. It took a worker whose
program and monitors were killed together, and a disk that was opened in the moment before the cluster had agreed what the storage
server reports. It is repaired in `69b34e4e`, and the lives counted above are from after that.

With `b4240fdb`, one life in sixty ended with a machine that had no standby any more. A power cut had come while a point of it was
being taken. Such a point is never ready, and level `continue` waits for each point of a machine. Nothing was lost. The answer to
`protect` now says that the point has to be removed, the lives remove it as it says, and it is [one of the limits](../limits.md).

**And on 2 January** the random lives of the storage server alone, which are much shorter, found one more of our own. All releases
before 0.1.19-outlive.5 have it. A storage server ended while the first block of a new place was on its way to the pool. The next
one did not see it there and took another place. Then the block landed after all, and a storage server that was started again
within that minute found two places for one piece of the disk, and did not open it. Nothing was lost. It came once in some 12,000
of these lives. It is repaired in `1239bf97`, and two rare things beside it in `4c646347`. After that 58,410 lives went through
without a fault:

```sh
VIRTAX_TEST_LIVES_SECONDS=60 VIRTAX_TEST_LIVES_SEED=1 \
  cargo test -p virtax-storage --test engine lives:: -- --nocapture
```

One more run of them did not end. That was the test's own doing: it waited for a write of a worker that it had cut off for good.

**The same night** one of the sixty seeds above failed with `4c646347`. Its third machine got no standby, as the other worker did not
take it: the connection between the two had broken, in four tries within 60 ms. Record and pool agreed. We do not know why it broke.
It did not come again in 209 more runs of that life's first round, nor in nine more of the whole seed with `407991b6`, and all sixty
seeds held then. The numbers above are from those.
