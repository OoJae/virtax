# What was run, and what it costs

[The README](../../../../README.md) has the numbers that matter most. This is all of it. The pages behind it: [three real
servers](metal.md), [two servers at boxd](boxd.md), [the tries on GitHub's runners](github.md), [what ran on one
computer](here.md), and [the raw logs](raw.md).

Not all of it ran with the newest release. The real servers, and the eight servers on one of boxd's machines, had that of 28
December, and the one computer the build that its page names. Only GitHub's runners repeat their part for each release.

An *answered write* is one that a client outside had the answer to: the program in the machine appends it to a file and syncs that
before it answers. A *power cut* is not the same everywhere:

- On the real servers: the hard "Stop Server" of the provider's console, by hand, or a reset (`echo b > /proc/sysrq-trigger`), which
  ends the server at once and leaves its disks their power.
- On GitHub's runners each server is a virtual machine, and that is ended. Its disk keeps what had been flushed, and of the rest what
  chance picks: nothing, a part, or all.
- In the rows before "A machine's frames" there is no server. The first two run the cluster's real rules alone. In the others two
  workers run in one process, with stand-ins for the machine's monitor, its guest, the kernel module and the network. The programs of
  one are ended, and what was not synced is thrown away. That was on one Mac, and parts of it run again on Linux [with each
  push](https://github.com/OoJae/virtax/actions/workflows/outlive.yml).

## What was run

| What | Result | The control, which has to fail |
|---|---|---|
| Random cluster histories, 1,500 steps each | [1,000,000](here.md) without a lost write or a disk that is open twice | Each of 10 broken rules is found |
| A machine and its standby, every order of events in 16 small worlds, and once in 17 larger ones | No answered write lost, no two copies that answer, memory and disks never of different instants, in up to [70.2 million worlds](here.md) | Each of 22 broken rules is found |
| Two workers in one process, and a program as the guest that writes and flushes all the time. One worker loses its power | No flushed block lost, with `recover` and when the power comes back | The same machine without protection: 260 to 512 flushed blocks lost in each of 5 runs |
| The same with moves, killed programs, torn files and a slow pool, at random | [60 of 60 seeds](here.md#three-machines-at-random) without a lost flush, twelve power cuts each | |
| The same two workers at level `restart`: nobody says a word after a power cut | The machine runs on the other worker 0.9 to 1.1 s after the power cut (the guest's own boot is not in it), with every flushed block | |
| A worker that is cut off but alive, one that alone loses the pool, both dead at once, stops, points, an extra disk | No flushed block lost. After the take-over the old worker answers no flush, and nothing its machine sends is heard | With flushes that do not wait for the yes: a flush answered after it, and flushed blocks lost. With frames that do not wait: the old machine is heard after the new one runs |
| The machine's monitor is killed, and again right after | It starts again on its worker with every flushed block, and keeps its standby | With that rule switched off: it stays stopped |
| A machine with a standby is put to sleep and woken, also when its standby dies meanwhile | It goes on with its memory, and nothing flushed is lost. If its own server loses its power before the pool has that memory, it starts from its disks | |
| Up to three such faults at a time, at random, and nobody helps | [1,440 rounds with 211 take-overs](here.md#three-machines-at-random) without a lost flush. Somebody outside listened, and never heard two copies | |
| A machine's frames through the vhost of a real kernel onto a tap: 50 rounds of straight, held, paused and turned back, on a runner of GitHub's with Linux 7.0 | Each frame arrives once and in order, and none before the standby's yes | |
| The lab without servers: a service on a disk that forgets what was not flushed, eleven power cuts | Nothing lost | All three bad services are caught, in ten, ten and two power cuts |
| **Three whole servers,** installed with virtax's own installer. Again and again one of them loses its power, is cut off or frozen, or its programs are killed, under a machine that answers a client outside, at the levels `disk` and `restart` | 73,477,469 writes answered in the 1,164 of 1,217 tries that came to the judge, with 17,502 power cuts and 1,730 other faults, **none lost**. (Two logs say `lost`, 4 times in all. One of these writes was answered, and nobody had an answer to the other three. [We think that the lab's judge was wrong in both](github.md#why-some-did-not-hold).) Not in these numbers are the 34 tries of `raised`, where the machine is protected only after its fourth power cut: each that held lost answers before that, as it has to, and none in the six cuts after | virtax 0.1.18 in the same lab, 21 tries with 210 power cuts: in each try at least nine of the ten took what had been answered in the last seconds. In this lab the next cut comes 11 to 13 s after the machine's first answer, so [that was nearly all of them](github.md#what-virtax-0118-loses-here), 166,040 of 167,314. (4 more tries ended before any cut.) Another control, which cannot be compared with that one: this fork with a machine that nobody protected, 45 tries with 450 power cuts. There eight clients wait 5 ms before their next write, and not four that wait 50 ms, the pool is slowed by 50 ms, and somebody recovers the machine from the pool each time. 7,230 of 12,130,101 were lost |
| **The same servers at level `continue`** | 49,961,331 writes answered in the 1,338 of 1,428 tries that came to the judge, with 9,506 power cuts and 18,672 other faults, **none lost**. In the 1,337 tries that held, the program inside never started again, and no client had to connect again. In most of them the judge asked the machine as it ran, so its memory may have answered for its disk. In the 135 that held [with the newest build](github.md#the-newest-build-alone) it was then started from its disks too, and judged once more: of 5,189,674 answers none was missing there. In 17 more tries the standby lost its power too, 340 times: then the memory is gone, the machine starts from its disks, and of 196,573 answers none was lost | The same with nothing held back: answers that a client had got were gone in each of 50 tries, 222,234 in all. And where a record was taken from the machine's disk and not from its memory, the second look found it missing in each of 17 tries |
| **A Postgres on them,** in some of the tries above, as it is, with six clients whose transactions all append to the same few lists and read them, through ten power cuts each, at `restart` and `continue` | 2,746,904 numbers were in transactions that Postgres said it had committed, and **none was gone**. [Elle](https://github.com/jepsen-io/elle) finds one order for all transactions in 109 of 110 tries. In the other one three of them contradict each other, 10 s before the next power cut and 50 s after the last: that [fits an open report about Postgres itself](github.md#one-contradiction-in-postgres) | virtax 0.1.18, 11 tries: 14,276 of 15,936 gone in the 9 that came to this judge, and in all 11 together 78,549 of the 162,051 writes of the machine beside it. And where Postgres is told to allow contradictions, Elle finds them in 56 of 59 tries. In the others there was [too little to find](github.md#why-some-did-not-hold) |
| **A cluster of virtax 0.1.18 becomes one of this fork,** or an older release of this fork becomes a newer one while a machine is protected, and then ten power cuts, in 98 of the tries above | 2,563,330 writes answered in the 94 that came to the judge, **none lost**, and no connection ended | |
| **Two real servers,** with the pool on a third one. One of them was gone 52 times, in turn: 26 power cuts by hand and 26 resets, under one to 16 machines at level `continue` | 700,751 writes answered, **none lost**. 421,145 of them were looked for again after the machine had started from that disk. The machines ran on the other server after 0.4 to 0.9 s in 33 of the 52, after 2.2 to 3.5 s in the three with 16 machines at once, and after 3.5 to 4.4 s in the 16 where the leading control node went down too. There clients waited for 3.6 to 7.0 s. At level `restart` 19 more resets, and 30,735 writes answered: none lost either. 16 of these were eight times both servers, within three seconds. The machines had one processor each, and the cluster had two workers. [All of it](metal.md), and [the raw logs](raw.md) | virtax 0.1.18 on the same servers, two resets: [every write that was answered in the seconds before them was lost](metal.md#against-virtax-0118), 136 of 136 in the last 1.7 s and 896 of 896 in the last 11.7 s. What was answered before and after that was there. Its documentation warns that a worker which loses its power can lose what it had not pushed. How much of this the pool had at that moment we did not measure. The machine was back after 88 s |
| **Two servers in boxd's cloud,** one of them reset again and again under one to 24 machines at level `continue` | With release 0.1.19-outlive.3, and two machines of two processors each: 741,626 writes answered in [141 resets in a row](boxd.md#release-0119-outlive3-141-resets-in-a-row), **none lost**, no machine started again and no connection ended. Both ran on the other server after 0.4 to 0.6 s in 96 of them, and after 1.9 to 3.5 s in the 45 where the leading control node went down too. There clients waited for 2.2 to 4.7 s. In a second series, [10 kernel panics and 9 resets](boxd.md#kernel-panics-and-a-busy-postgres): 127,654 writes and 114,558 numbers committed in Postgres, none lost. In neither was [an answer checked after a start from the disk alone](raw.md#release-0119-outlive3-at-boxd). With earlier builds 1,891,510 writes in 208 resets, none lost either. But twice a machine started again without its memory, which is fixed since, and twice it waited for 21 and 38.5 s and its clients for up to 61.8 s, for a fault of the lab's own network ([both](boxd.md#the-leading-control-node-goes-down-with-the-server)). And 69 times the next answer took 9 to 50 s, as the other server's disk [was nearly full](boxd.md#the-release-of-28-december). [All of it](boxd.md) | virtax 0.1.18 on the same two servers, five resets: [each took answered writes along](boxd.md#virtax-0118-on-the-same-two-servers), 5,932 of 13,235 in all |
| **The server that recovers the machine loses its power too,** and a third one gets it, at level `disk`: ten times, with eight servers on one of boxd's machines | 74,475 writes answered in 20 power cuts, [**none lost**](boxd.md#the-judges-script-from-nothing) | |
| **Sixty take-overs in a row at level `continue`,** `continue-often` in the lab: the monitor is killed each time, on servers that live, and the last time the power goes. All the while a program inside writes 64 MiB of memory and looks at every page of it | In the 3 tries with [the newest build](github.md#the-newest-build-alone) 29 million pages looked at, none from the wrong instant, in one process from the first to the last. Over all builds 51 of 66 tries held, and [the page says why the others did not](github.md#why-some-did-not-hold) | |

The four rows from "Three whole servers" on, and the last one, ran on GitHub's own runners, where each server is a virtual
machine. [These are the runs](https://github.com/OoJae/virtax/actions/workflows/outlive-servers.yml), and anybody can start them
in a fork of their own. [Every try of a proof is in these tables](github.md), with its log, but for three of which GitHub has none
and those of two branches that only measured something. The judge's script has [its own
runs](https://github.com/OoJae/virtax/actions/workflows/outlive-judge.yml). Where a try did not hold, the page says why. On the
way here 154 of 2,849 tries did not, 70 of them because we called them off. That is without the controls and without `calm-stock`,
which has nothing of this fork in it. Without them too, and with [the newest build](github.md#the-newest-build-alone), `99c471a0`,
which is the newest release too, 316 of 318 did, over 55 proofs, with 3,292 power cuts, 2,629 other faults and 14,622,721 answers.
The other two, both of `one-disk`, were [cut short at one moment as their run was cancelled](github.md#why-some-did-not-hold), and
we do not know by whom. Nothing had gone wrong in them until then. The controls lost answers in each of their 17 tries.

## What it costs

Times were measured on the real servers, with the release of 28 December (0.1.19-outlive.0). No later one ran there. Since
0.1.19-outlive.3 the storage server keeps the servers' processors out of deep sleep, which is virtax's own repair, and since
0.1.19-outlive.4 the frames that a machine sends wait as copies: what that does to these times we have not measured.

They are small servers from 2017, with one Intel processor of 4 cores, 32 GiB and SATA disks, and 0.5 ms from one to the other and
back. The pool was one disk of the third, over NVMe/TCP. Each number is the middle one of five rounds, in which the levels took
turns. Only reading at `continue`, with 4 and with 16 clients, has
[four](metal.md#how-long-an-answer-takes).

How long the answer to a small flushed write took, in milliseconds: in the middle, and what nine in ten stayed under. The machine
has one processor and 512 MiB, and each client waits 50 ms before its next write:

| Clients at once | no protection | `disk` | `restart` | `continue` |
|---|---|---|---|---|
| 1 | 1.9, 2.1 | 6.5, 7.2 | 8.1, 8.9 | 12.9, 14.2 |
| 4 | 2.2, 2.4 | 7.1, 8.7 | 8.7, 10.4 | 14.0, 18.0 |
| 16 | 2.3, 2.9 | 6.7, 9.2 | 8.3, 10.5 | 18.9, 20.8 |

And a busy database: Postgres 17 as it is, in a machine of the same size, with `pgbench` at scale 10 and clients that never pause.
Transactions a second, and how long one took:

| | no protection | `disk` | `restart` | `continue` |
|---|---|---|---|---|
| TPC-B-like, 1 client | 609, 1.6 ms | 315, 3.2 ms | 96, 10.5 ms | 19, 51.5 ms |
| TPC-B-like, 4 clients | 1,322, 3.0 ms | 1,034, 3.9 ms | 905, 4.4 ms | 52, 76 ms |
| TPC-B-like, 16 clients | 1,334, 12 ms | 1,157, 14 ms | 1,177, 14 ms | 94, 171 ms |
| only reading, 1 client | 3,843, 0.3 ms | 4,097, 0.2 ms | 848, 1.2 ms | 135, 7.4 ms |
| only reading, 4 clients | 9,853, 0.4 ms | 9,786, 0.4 ms | 8,930, 0.4 ms | 363, 11 ms |
| only reading, 16 clients | 9,893, 1.6 ms | 9,878, 1.6 ms | 9,243, 1.7 ms | 705, 23 ms |

So a database that has to be fast belongs at level `restart`, and there with many clients. A single one that never pauses lost 84
% of its speed, because each answer waits for a yes of the standby before the next question can come. Four lost 32 %, and 16 lost
12 %. At level `continue` a database whose clients never pause kept 3 to 7 % of its work. A machine that waits most of the time
loses less: an answer takes 13 ms and not 2.

Why it costs that much:

- At `continue` each question and its answer take a checkpoint of their own, 7.4 ms with one client. A TPC-B-like transaction is
  seven of them, which makes the 51.5 ms in the table.
- A tenth of the 7.4 ms goes to the pages that the machine touches after a checkpoint, as it pays anew for each: 2 µs, and about
  390 pages where it only reads. Most of the rest is the checkpoint itself, 3 ms until the standby has it, of which the machine
  stands still for the first 2, and that the machine then runs for at least as long as it stood still. With 4 and 16 clients it is
  11 and 23 ms. We think that this is mostly more pages, which are listed, copied and paid for anew, but the parts were measured
  with one client only.
- At `restart` one client lost far more than several did, probably because the servers' processors fell asleep while it waited. We
  did not measure that.
- A machine in which a program computes all the time waits longer still: its checkpoint begins after a tenth of a second, so an
  answer takes 100 ms or more, and [167 ms](boxd.md#a-machine-of-4-gib-that-is-never-at-rest) in one of 4 GiB at boxd.

One long transfer over one connection, 512 MB through `psql`, out of a machine with two processors and into it, in MB/s, the middle
of three rounds:

| | no protection | `disk` | `restart` | `continue` |
|---|---|---|---|---|
| out of the machine | 398 | 392 | 399 | 28 |
| into it | 119 | 119 | 111 | 34 |

That machine was brought to level `continue` while it ran. Linux lets a connection have only a little in the network device at
once, and with that release it lay there until the next checkpoint let it go. Since 0.1.19-outlive.4 the machine has a large frame
back as soon as it is copied. That should help, but we have not measured it on real servers. A machine from an image that is made
at this level is also told at its start to count that otherwise, and keeps on sending. That came after the night on the real
servers and was measured only on GitHub's slow runners. There such a machine sent 0.4 to 0.5 MiB/s, one that was brought to the
level 0.4, and one without protection 14 to 16.

Without protection it was as fast as virtax 0.1.18, as far as we could measure it. Both were installed in turns on the same
servers, three rounds with virtax 0.1.18 and six with this fork. With either an answer took 1.9, 2.0 and 2.2 ms with 1, 4 and 16
clients at once. TPC-B-like transactions came to 629, 1,379 and 1,292 a second, and to 635, 1,404 and 1,271 with virtax 0.1.18 ([all
of it](metal.md#against-virtax-0118)). At boxd, two levels deep, [ten rounds
each](boxd.md#without-protection-against-virtax-0118) say the same, and [each level cost
more](boxd.md#how-long-an-answer-takes).

On GitHub's runners each server is a virtual machine on a virtual machine, so what runs in it is three levels deep and slow. With
the newest build, in 370 power cuts at level `restart`, the standby had the machine started after 1.0 to 1.8 s. The rest is its
own boot: it answered again after 14 to 34 s in the middle of each proof, and after 39 s at worst. At level `continue` clients had
their next answer after 1.4 to 2.6 s in the middle of each proof with a fault, and after 3.5 s at worst. With eight machines at
once on such a runner it was 7 s, and 11 at worst.

It takes a runner with an Intel processor. On GitHub's AMD ones the same machine took from 90 s to most of an hour for what takes 5 s
on Intel. Under Microsoft's hypervisor machines crashed by themselves, and we do not know why. So nothing is tried on either.
