# Two servers at boxd, 27 December 2026

What the README says of 208 resets of a server in boxd's cloud was measured here, with [`servers`](../servers). Each part names the
build of this fork it ran with. The night after, the same was done on [three real servers](metal.md), and what each level costs is
in the README from there.

- Two machines of boxd's own cloud in Frankfurt: 16 processors (AMD EPYC), 32 GiB, Linux 6.18.0-boxd6, 0.2 to 0.6 ms from one to the
  other and back. They are virtual machines, so a machine of virtax in them is two levels deep. Others use the same hosts: for some
  hours of the afternoon a tenth to a quarter of the processors' time was gone, and 5 to 25 ms lay between the two servers.
- `w1` had a worker and a control node. Its power went: `echo b > /proc/sysrq-trigger`, with nothing synced before. It starts again
  by itself, and its programs run about two seconds later. The real ones took a minute and a half.
- `w2` had a worker, a control node, the pool and the client. The pool was a file, over NVMe/TCP, whose flush takes 0.25 ms. In a
  small virtual server beside it were the third control node and the ingress node, which every client came in through. So this is not
  a pool that survives the loss of `w2`, and only `w1` was ever reset.
- The machine under test: one processor, 512 MiB, a program that appends each write to a file, syncs it, and only then answers.

All of it together:

| Resets of `w1` at level `continue` | Build | Machines on it | Ran on `w2` after | Next answer after | Writes answered | Missing |
|---|---|---|---|---|---|---|
| 22 | `386f086f` (5), `5bb0f18c` (17) | 1, 2 or 8 | 0.4 to 0.9 s | 0.7 to 1.2 s | 514,571 | 0 |
| 64 in a row | `e95dda9e` | 2 | 0.4 to 1.4 s | 0.7 to 1.9 s | 328,499 | 0 |
| 2 | `e95dda9e` | 24 from one point | 0.8 to 2.5 s | up to 2.8 s | 258,141 | 0 |
| 6, with the leading control node | `e95dda9e` | 1 | 3.6 to 6.4 s | 4.0 to 7.9 s | 208,925 | 0 |
| 1, with the leading control node, and back in 2 s | `e95dda9e` | 1 | **it started again** | 23.4 s | 61,617 | 0 |
| 1, the same | `37f81c77` | 1 | **it started again** | 15.0 s | 136,197 | 0 |
| 12, the same | `8dfd7867` | 1 | 1.9 to 2.9 s; 38.5 and 21 s in two, [see below](#the-leading-control-node-goes-down-with-the-server) | 2.2 to 4.1 s; up to 61.8 s in those two | 103,141 | 0 |
| 5 | `37f81c77` | 1 of 4 GiB, never at rest | 0.4 to 0.9 s | 0.7 to 1.1 s | 52,456 | 0 |
| 69 in a row, 67 of them with the leading control node | `90713f0b` | 2 | 0.4 to 3.2 s | 9 to 50 s, [see below](#the-build-that-is-handed-in) | 68,609 | 0 |
| 26 in a row, every second one with it | `90713f0b` | 2 | 0.4 to 0.5 s, and 2.0 to 3.0 s with it | 0.7 to 0.8 s, and 2.2 to 3.9 s with it | 159,354 | 0 |
| **208** | | | | | **1,891,510** | **0** |

Clients stand still while a machine moves back to `w1` after a reset. Without that, a machine that never rests is moved slowly.

## The build that is handed in

`90713f0b`, installed anew on both servers. Two machines, the ledger with four clients, and an unchanged Postgres 17 with one `psql`
session and one open transaction. Before every second reset the control node on `w1` is the one that leads:

```text
reset  UTC       leads  first runs  both run  next answer
    1  21:30:37  other      0.5 s     0.5 s        0.7 s
    2  21:34:09  w1         2.4 s     2.5 s        3.9 s
    3  21:35:36  other      0.4 s     0.4 s        0.7 s
    4  21:37:02  w1         2.4 s     2.4 s        3.8 s
    5  21:38:50  other      0.4 s     0.5 s        0.7 s
    6  21:40:17  w1         2.4 s     2.5 s        3.9 s
    7  21:42:02  other      0.4 s     0.5 s        0.7 s
    8  21:43:29  w1         2.4 s     2.5 s        3.9 s
    9  21:44:58  other      0.4 s     0.5 s        0.7 s
   10  21:46:25  w1         1.9 s     2.0 s        2.2 s
   11  21:48:12  other      0.4 s     0.5 s        0.7 s
   12  21:50:01  w1         3.0 s     3.0 s        3.9 s
   13  21:51:50  other      0.4 s     0.5 s        0.7 s
   14  21:53:17  w1         1.9 s     2.0 s        2.2 s
   15  21:55:06  other      0.4 s     0.5 s        0.8 s
   16  21:56:55  w1         2.4 s     2.5 s        3.9 s
   17  21:58:43  other      0.4 s     0.5 s        0.7 s
   18  22:00:31  w1         1.9 s     2.0 s        3.9 s
   19  22:02:19  other      0.4 s     0.5 s        0.7 s
   20  22:04:09  w1         2.4 s     2.5 s        3.9 s
   21  22:05:57  other      0.4 s     0.5 s        0.7 s
   22  22:07:46  w1         2.4 s     2.5 s        3.9 s
   23  22:09:35  other      0.4 s     0.5 s        0.7 s
   24  22:11:25  w1         2.4 s     2.5 s        3.9 s
   25  22:13:14  other      0.4 s     0.5 s        0.7 s
   26  22:15:05  w1         2.4 s     2.4 s        3.9 s

answered=159358 unknown=0 ended=0 records=159363 runs=1 dumps=28 cuts=26    verdict: GOOD
one psql session, one connection, one transaction: 1844 rows by process 55, and committed. The longest answer took 3.6 s
```

(Four of the answers are from before the series.) In the series before that one, 69 resets, the machines ran on `w2` just as soon, and
nothing was missing there either. But the next answer came only after 9 to 50 s, and the longest one of the `psql` session took 37 s.
The logs of the day had left less than 20 GiB free on the disk of `w2`, and virtax lets the writes of a machine wait then, with this
fork or without it. For the 26 there was room again.

## 64 resets in a row

Two machines, the ledger with four clients, and an unchanged Postgres 17 with one `psql` session. After each reset both moved back
to `w1`, live, and were protected again. The first sixteen fell into the bad hours. In seconds after the reset:

```text
reset  UTC       first runs  all run  next answer   |reset  UTC       first runs  all run  next answer
    1  13:55:42       0.9 s    1.1 s       1.3 s   |   33  15:01:46       0.4 s    0.4 s       0.7 s
    2  14:05:46       0.8 s    1.4 s       1.8 s   |   34  15:02:57       0.4 s    0.4 s       0.8 s
    3  14:14:21       0.9 s    1.3 s       1.6 s   |   35  15:04:11       0.4 s    0.5 s       0.7 s
    4  14:16:11       0.7 s    0.9 s       1.4 s   |   36  15:05:21       0.4 s    0.5 s       0.7 s
    5  14:18:25       0.6 s    0.8 s       1.2 s   |   37  15:06:31       0.4 s    0.5 s       0.8 s
    6  14:20:15       0.6 s    0.7 s       1.1 s   |   38  15:08:05       0.4 s    0.5 s       0.7 s
    7  14:22:30       0.7 s    1.0 s       1.5 s   |   39  15:09:17       0.4 s    0.5 s       0.7 s
    8  14:24:13       0.5 s    0.7 s       0.9 s   |   40  15:10:29       0.4 s    0.5 s       0.7 s
    9  14:26:16       0.6 s    0.9 s       1.2 s   |   41  15:11:44       0.4 s    0.5 s       0.7 s
   10  14:28:18       0.6 s    1.0 s       1.4 s   |   42  15:13:09       0.4 s    0.5 s       0.7 s
   11  14:30:09       0.6 s    1.0 s       1.5 s   |   43  15:14:36       0.4 s    0.4 s       0.7 s
   12  14:32:05       0.7 s    0.9 s       1.3 s   |   44  15:15:48       0.4 s    0.5 s       0.7 s
   13  14:33:56       0.9 s    1.3 s       1.9 s   |   45  15:16:59       0.4 s    0.5 s       0.8 s
   14  14:35:51       0.7 s    1.1 s       1.5 s   |   46  15:18:26       0.4 s    0.5 s       0.7 s
   15  14:37:46       0.6 s    1.0 s       1.4 s   |   47  15:19:37       0.4 s    0.5 s       0.7 s
   16  14:39:58       0.7 s    1.1 s       1.5 s   |   48  15:21:11       0.4 s    0.5 s       0.7 s
   17  14:41:28       0.4 s    0.4 s       0.7 s   |   49  15:22:23       0.4 s    0.5 s       0.8 s
   18  14:42:37       0.4 s    0.4 s       0.8 s   |   50  15:23:34       0.4 s    0.5 s       0.7 s
   19  14:43:47       0.4 s    0.5 s       0.7 s   |   51  15:25:01       0.4 s    0.5 s       0.7 s
   20  14:44:57       0.4 s    0.4 s       0.7 s   |   52  15:26:13       0.4 s    0.5 s       0.7 s
   21  14:46:06       0.4 s    0.4 s       0.7 s   |   53  15:27:26       0.4 s    0.5 s       0.8 s
   22  14:47:19       0.4 s    0.4 s       0.7 s   |   54  15:28:39       0.4 s    0.5 s       0.7 s
   23  14:48:32       0.4 s    0.5 s       0.8 s   |   55  15:29:51       0.4 s    0.5 s       0.7 s
   24  14:49:45       0.4 s    0.4 s       0.7 s   |   56  15:31:05       0.4 s    0.5 s       0.7 s
   25  14:50:56       0.4 s    0.4 s       0.8 s   |   57  15:32:36       0.4 s    0.5 s       0.7 s
   26  14:52:28       0.4 s    0.5 s       0.7 s   |   58  15:33:49       0.4 s    0.5 s       0.8 s
   27  14:53:37       0.4 s    0.5 s       0.7 s   |   59  15:35:02       0.4 s    0.5 s       0.8 s
   28  14:55:09       0.4 s    0.5 s       0.7 s   |   60  15:36:18       0.4 s    0.5 s       0.7 s
   29  14:56:22       0.4 s    0.5 s       0.7 s   |   61  15:37:31       0.4 s    0.5 s       0.7 s
   30  14:57:33       0.4 s    0.5 s       0.7 s   |   62  15:38:44       0.4 s    0.5 s       0.7 s
   31  14:59:04       0.4 s    0.5 s       0.8 s   |   63  15:39:58       0.4 s    0.5 s       0.7 s
   32  15:00:36       0.4 s    0.5 s       0.8 s   |   64  15:41:13       0.4 s    0.5 s       0.7 s
```

The judge had to be given the logs of every client that ever wrote to that ledger, from the first one of the day:

```text
answered=579546 unknown=24 ended=0 records=579564 runs=10 dumps=98 cuts=84    verdict: GOOD
```

(`runs=10`: before this series the ledger's machine had been started anew nine times, at other levels. `unknown=24`: connections
of then that ended with it. 328,499 of the answers are of the series.)

The `psql` session kept one transaction open through all 64, with a new row every 1.5 s:

```text
one psql session, one connection, one transaction: 4253 rows by process 55, and committed.
An answer took 16 ms (median), the longest 1.3 s
```

## 24 machines from one point

The ledger's machine wrote 200 MiB of random bytes into its memory and was captured. 24 machines were started from that point on `w1`,
each with 512 MiB and one client, and protected at level `continue`. Before the reset each was cut about eight times a second.

|  | First reset | Second reset |
|---|---|---|
| First of them ran on `w2` after | 1.0 s | 0.8 s |
| All 24 ran after | 2.5 s | 2.5 s |
| Every client had its next answer after | 2.8 s | 2.7 s |
| Checksum of the 200 MiB, in each | the same as before | the same as before |
| Connections ended | 0 | 0 |

**What a standby pays for them:** the memory free on `w2` fell from 27.8 to 25.7 GB, which is 2.1 GB for 24 machines of 512 MiB, or 88 MB
each. All 24 together had cost `w1` 438 MB when they were started. After the test, with no machine left on `w2`, its worker and its
storage server still held 4.6 GB. That was no leak: glibc said that 345 MB of the storage server's 2.8 GB were in use, and the worker gave
back 1.4 of its 1.9 GB when it was told to. virtax 0.1.18 has the same allocator.

## The leading control node goes down with the server

`w1` has one of the three control nodes. When it is the one that leads, nothing can be agreed until the other two have elected
another, so the standby has to wait with its take-over. Six times that went well, with the programs on `w1` held back for 30 s after
its start, as if it were a real server:

```text
runs on w2 after     6.4   4.0   4.5   4.0   3.6   4.6 s
next answer after    7.9   7.7   7.9   7.6   4.0   7.9 s
```

What lies between the two is TCP, which sends again at longer and longer intervals.

Twice the machine did not go on. It started again from its disks on `w1`: no write was missing, but its memory was gone. Both times
`w1` was back after two seconds, and its control node was elected again at once. But `w2` could not reach that control node for
half a minute, so it could not take the machine over. That was a fault of this test: the link between the two servers was made anew
with each start of `w1`, and had another hardware address each time. Still, a machine should get over that. The worker on `w1`
gave its standby up instead, because it had heard nothing from it. Since `8dfd7867` a worker that is back asks the standbys of its
machines first, and leaves a machine for up to a minute to one that has its memory and is about to go on with it.

With that build twelve more such resets. The first two still had the link as it was: the machine waited, and then ran on `w2` after
38.5 and 21 s, with its memory and on the same connections. In the other ten the link kept its address, as a real network card does:

```text
runs on w2 after     1.9   2.5   1.9   2.5   2.0   2.5   2.5   2.4   2.9   2.5 s
next answer after    3.8   3.9   2.2   3.9   3.8   3.9   3.9   3.9   4.1   4.0 s

answered=103141 unknown=0 ended=0 records=103144 runs=1 dumps=1 cuts=12    verdict: GOOD
```

## A machine of 4 GiB that is never at rest

The ledger again, in a machine with 4 GiB, and beside it a program that writes 1 GiB of the machine's memory over and over, and looks at
every page of it: is it from the instant it should be from? Build `37f81c77`, five resets:

```text
runs on w2 after     0.9   0.5   0.4   0.4   0.4 s
next answer after    1.1   0.8   0.7   0.7   0.8 s

61,880,676 pages looked at, 937,586 written, 0 from the wrong instant, one process
answered=52456 ended=0 cuts=5    verdict: GOOD
```

It takes such a machine 14 s until it is protected, for 1.3 GB that have to go over first. An answer takes 167 ms in the middle, because
a machine that is never at rest is cut only ten times a second at most.

## How long an answer takes

`client write` for 6 s each, with 50 ms between an answer and the client's next write, build `e95dda9e`. Five rounds, in which the levels
took turns. Milliseconds:

```text
level     clients  middle nine in ten  least   (the middle in each round)
none            1     2.9         3.5    2.2   2.9 2.6 2.7 2.9 3.0
none            4     3.1         3.9    1.6   3.2 3.1 2.9 2.7 3.3
none           16     3.1         5.3    1.3   3.5 2.9 3.0 3.2 3.1
disk            1     7.7         8.7    6.3   7.3 7.7 8.1 6.3 8.3
disk            4     7.2         9.0    4.5   7.2 7.1 7.0 7.9 10.4
disk           16     8.0        11.6    4.4   7.9 8.5 8.0 8.0 9.8
restart         1     8.0         8.9    6.9   7.8 9.1 7.9 8.0 9.0
restart         4     9.3        10.9    6.7   8.9 9.3 9.5 9.0 10.3
restart        16     9.6        14.2    5.4   8.6 9.3 9.6 11.2 11.0
continue        1    20.7        24.1   16.3   21.0 19.2 20.7 19.3 21.4
continue        4    23.3        29.7   18.8   21.7 23.3 26.1 24.7 23.0
continue       16    37.8        48.7   25.1   35.4 39.9 39.6 33.7 37.8
```

And Postgres 17 with `pgbench` at scale 10, 6 s each, clients that never pause. Transactions a second, the middle of the five rounds:

```text
                    clients          none        disk     restart    continue
TPC-B-like                1           165         135          96           9
TPC-B-like                4           532         449         332          17
TPC-B-like               16           758         790         735          16
only reading              1         1,191       1,274         850          57
only reading              4         5,043       5,886       3,677         106
only reading             16         6,477       6,400       7,557         111
```

## One long transfer

64 MB over one connection, out of the machine (`COPY … TO STDOUT` with `psql`) and into it (`COPY … FROM STDIN` into an unlogged
table). A machine with two processors and 1 GiB, build `8dfd7867`. Five rounds, in which the levels took turns. MB/s, the middle one
first:

```text
level       out of the machine                  into it
none        79.6   86.5 75.6 73.7 85.2 79.6     28.8   40.3 31.3 26.4 26.2 28.8
disk        90.4   94.4 95.2 84.5 81.0 90.4     39.3   39.5 36.0 39.3 37.1 46.0
restart     76.6   76.6 73.8 80.5 71.5 78.9     30.7   28.5 33.6 28.4 30.7 37.3
continue     6.2    4.7  6.9  5.8  6.2  8.1      3.0    3.0  2.8  3.1  2.8  3.3
```

At `disk` and `restart` that is as without. At `continue` what is on its way waits for a cut in either direction, and the kernel
of the machine lets one connection have only so much on its way.

## Without protection, against virtax 0.1.18

The same ledger and the same Postgres, on `w1` and without protection. Five rounds with virtax 0.1.18, five with this fork, and the
same again. Each time all was taken off both servers and installed anew, on an empty pool. The fork was `e95dda9e` first and
`37f81c77` then. The middle of the ten rounds, and in brackets the least and the most:

```text
                                  clients             virtax 0.1.18                 this fork
an answer, ms                           1          2.7 (2.6 to 2.9)          2.7 (2.4 to 3.0)
an answer, ms                           4          3.0 (2.8 to 3.3)          2.8 (2.7 to 3.3)
an answer, ms                          16          3.0 (2.8 to 3.5)          3.1 (2.6 to 3.6)
TPC-B-like, a second                    1          178 (167 to 204)          180 (173 to 195)
TPC-B-like, a second                    4          601 (560 to 648)          630 (549 to 664)
TPC-B-like, a second                   16          875 (736 to 935)        833 (730 to 1,041)
only reading, a second                  1    1,195 (1,012 to 1,291)    1,147 (1,028 to 1,293)
only reading, a second                  4    5,595 (4,718 to 5,976)    5,680 (3,621 to 6,156)
only reading, a second                 16    6,080 (4,644 to 6,720)    5,814 (4,554 to 6,572)
writing and syncing 256 MiB, MB/s                    76 (68 to 102)             78 (67 to 86)
```

What differs is less than what lies between one round and the next. So a machine without protection is as fast as before, as far as
this can tell.


## Where the time of a cut goes

The worker says it once a minute. In the middle of 549 of them, counted from its beginning, with build `5bb0f18c`:

```text
it stands still, and its state is taken                1.4 ms
the kernel module has named the pages it wrote         2.8 ms
they are copied                                        3.1 ms
the machine runs again                                 3.6 ms
all of the cut, 52 KB, is on its way to the standby    4.2 ms
the pool has the disks up to the cut                   4.4 ms
the standby goes on from it if it has to               6.4 ms
```

## The first 22 resets

| Resets | Machines on `w1` | Machine running on `w2` after | Slowest client's next answer after |
|---|---|---|---|
| 5 (build `386f086f`) | the ledger, 4 clients | 0.4 s | 0.7 to 0.8 s |
| 7 | 8 from one point, 2 clients each (4 in one of the resets) | all of them after 0.7 to 0.9 s | 0.7 to 1.2 s |
| 10 | the ledger, 4 clients, and Postgres with one `psql` session | 0.4 to 0.5 s | 0.7 to 0.8 s |

What the judge said of the eight machines after the last of their resets, and of the ledger after its own:

```text
answered=156883 unknown=0 ended=0 records=156890 runs=1 dumps=19 cuts=11    verdict: GOOD
answered=157193 unknown=0 ended=0 records=157202 runs=1 dumps=7 cuts=11     verdict: GOOD
answered=157533 unknown=0 ended=0 records=157544 runs=1 dumps=7 cuts=11     verdict: GOOD
answered=157990 unknown=0 ended=0 records=157997 runs=1 dumps=7 cuts=11     verdict: GOOD
answered=158037 unknown=0 ended=0 records=158044 runs=1 dumps=7 cuts=11     verdict: GOOD
answered=158085 unknown=0 ended=0 records=158092 runs=1 dumps=7 cuts=11     verdict: GOOD
answered=158336 unknown=0 ended=0 records=158343 runs=1 dumps=7 cuts=11     verdict: GOOD
answered=157967 unknown=0 ended=0 records=157976 runs=1 dumps=7 cuts=11     verdict: GOOD
answered=151660 unknown=0 ended=0 records=151668 runs=4 dumps=12 cuts=15    verdict: GOOD
```

The eight were made from a point of the ledger's machine, so each of these counts has the ledger's first 106,083 answers and its
first five resets in it, and those of the measurements before. The sum of 514,571 has only the clients that were there during
resets, and each answer once. One reset of the eight has no mark in their logs and is not in `cuts`. The ledger's four runs are from
before it was protected again: it had been reset without protection in between.

## Resets at level `restart`

Five more, under the ledger alone with 4 clients. The standby waits for one second of silence, then it boots the machine from its
disks. That took it 1.2 s after each reset. The next answer came after 5.1 to 9.3 s: the rest is the machine's own boot, two
levels deep.

## A take-over that nobody had planned

`apt-get install` on `w2` made the system start its services anew, virtax's worker and storage server among them, while ten machines
at level `continue` ran there. `w1` had all ten within a second, and nothing was missing. For their standby that is a server that died.

## The judges' script, from nothing

[`judge --yes`](../judge) on a third machine of the same kind, by a user who may open `/dev/kvm` and nothing else. There was only this
source, Rust and the tools the script asks for, and the release `90713f0b` to download (`OUTLIVE_RELEASE`). Here the three servers are virtual machines on that one, and a power cut is the end of one of
them, whose disk goes back to what had been flushed. So the machine under test is three levels deep. All of it, with its downloads,
two installations and 40 power cuts, took 48 minutes:

| Proof | | Power cuts | Writes answered | Missing | Answers again after |
|---|---|---|---|---|---|
| `stock` | virtax 0.1.18, the power comes back | 10 | 8,594 | **8,486** | 20.2 to 21.4 s |
| `quick` | level `disk`: the power comes back, or `recover` | 10 | 24,187 | 0 | 10.4 to 22.1 s |
| `by-itself` | level `restart` | 10 | 38,634 | 0 | 7.2 to 9.3 s |
| `continue` | level `continue`: one program from the first to the last, no connection ended | 10 | 27,052 | 0 | 1.2 to 2.0 s |

Once more with `OUTLIVE_RELEASE=`, where the script builds the release from the source first, in a server of its own: 18 minutes for that,
68 minutes in all, and the same four verdicts, with 24,844, 38,205 and 26,461 answered writes at the three levels and none missing.
And once more from a short clone and with no setting at all, as the README has it, so with [the release as it is
published](https://github.com/OoJae/virtax/releases/tag/v0.1.19-outlive.0): 49 minutes and the same four verdicts, with 24,268, 38,479 and
26,732 answered writes at the three levels and none missing.

And on the same machine the proof that the lab in GitHub's runners has no room for: `lab prove twice`, step by step, with eight servers, three
of them workers with 4.5 GiB each. At level `disk` a worker loses its power, the machine is recovered on a second one, and that one loses
its power while it still recovers. Then the third gets it. Ten times, so twenty power cuts:

```text
back after           10.6 to 13.0 s
answered=74475 unknown=644 ended=644 records=74680 runs=11 dumps=12 cuts=20    verdict: GOOD
```
