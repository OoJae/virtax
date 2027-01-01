# Three real servers, 28 and 29 December 2026

What the README says of real servers was measured here, with [`servers`](../servers) and the [release of 28
December](https://github.com/OoJae/virtax/releases/tag/v0.1.19-outlive.0), build `90713f0b`. The day before, the same was done on
[two virtual ones at boxd](boxd.md). [The raw logs of the night](raw.md) are in one file, and [`recount`](../recount) counts the
52 power cuts again from them, in seconds.

- Three small bare-metal servers of Vultr in Amsterdam, rented for five hours: Supermicro, one Intel Xeon E3-1270 v6 (4 cores, 8
  threads, from 2017), 32 GiB, two Intel SATA SSDs, a 10 Gbit/s card (Intel, `ixgbe`), Ubuntu 24.04. So these are old and small.
- `w1` and `w2` had a worker and a control node each, on Linux 6.17.0-42, the kernel that virtax's module was tested on. A
  machine of virtax is one level deep here. Any of the two could go: each took over from the other.
- `p` had the pool, one of its SSDs over NVMe/TCP. In a small virtual server beside it were the third control node and the
  ingress node. The client was there too, in a network of its own, and every connection to a machine went over the wire. The
  pool itself was never cut off, and nothing here says what a pool does that loses its own power.
- The three spoke through a VXLAN tunnel over their public cards: 0.5 ms there and back, 6.6 to 7.7 Gbit/s. A small write to the
  pool took 0.14 ms over it and the flush after it 0.28 ms.
- The machines under test have one processor and 512 MiB. One is the ledger, a program that appends each write to a file, syncs
  it, and only then answers; four clients write to it. The other is an unchanged Postgres 17 with one `psql` session, which
  keeps one transaction open from before the first power cut until after the last.

**How the power went.** *By hand:* "Stop Server" on the provider's page, which switches the server off through its management
controller. That one presses the power button first and holds it down for some seconds. Ubuntu shuts down in good order at the
first press, so both servers were told to ignore the button, and from then on it was the hard cut that ended them. The first of
these cuts came before that and counts as none: the server's own journal has a shutdown in it, the only one of the night.
*Reset:* `echo b > /proc/sysrq-trigger`, with nothing synced before. In both cases the server was gone for a minute or more, as
real ones are. The time counts from its last answer to a ping, one every 5 ms.

All power cuts at level `continue`:

| What | By hand | Resets | Machines on that server | All of them ran on the other after | Next answer after | Writes answered | Missing |
|---|---|---|---|---|---|---|---|
| [The first series](#the-first-series) | 9 | 4 | 2 | 0.4 to 0.9 s | 0.5 to 0.9 s | 208,522 | 0 |
| [The first series](#the-first-series), the leading control node with it |  | 2 | 2 | 3.5 to 4.2 s | 3.6 to 6.9 s | in the row above | |
| [Ten in a row by hand](#ten-in-a-row-by-hand) | 10 |  | 2 | 0.4 to 0.9 s | 0.5 to 0.9 s | 126,892 | 0 |
| [The leading control node goes too](#the-leading-control-node-goes-down-with-the-server) | 4 |  | 2, and 1 in one of them | 4.0 to 4.4 s | 6.9 to 7.0 s | 85,731 | 0 |
| [16 machines from one point](#16-machines-from-one-point) | 3 |  | 16 | 2.2 to 3.5 s | 2.2 to 3.5 s | 90,559 | 0 |
| [20 resets in a row](#resets-in-a-row) |  | 10 | 2 | 0.5 to 0.8 s | 0.5 to 0.8 s | 189,047 | 0 |
| [20 resets in a row](#resets-in-a-row), the leading control node with it |  | 10 | 2 | 3.6 to 4.3 s | 3.6 to 7.0 s | in the row above | |
| **52** | **26** | **26** | | | | **700,751** | **0** |

In none of them did a program inside a machine start again, and no client had to connect again. Two workers stood by each other all
night, and each machine that was taken over had one processor. More of either was not tried here.

## The first series

```text
cut  UTC       how      server  leads        first runs  both run  next answer
  1  23:28:11  reset    w1      another           0.9 s     0.9 s        0.9 s
  2  23:31:25  reset    w2      that server       3.5 s     3.5 s        3.6 s
  3  23:33:52  reset    w1      another           0.5 s     0.5 s        0.5 s
  4  23:43:54  by hand  w2      another       shut down in good order   0.5 s
  5  23:47:40  by hand  w1      another           0.4 s     0.4 s        0.5 s
  6  23:50:45  by hand  w2      another           0.4 s     0.4 s        0.5 s
  7  23:53:42  by hand  w1      another           0.4 s     0.4 s        0.5 s
  8  23:56:40  by hand  w2      another           0.5 s     0.7 s        0.7 s
  9  23:59:49  by hand  w1      another           0.5 s     0.5 s        0.6 s
 10  00:02:42  by hand  w2      another           0.5 s     0.6 s        0.6 s
 11  00:05:33  by hand  w1      another           0.5 s     0.5 s        0.5 s
 12  00:08:26  by hand  w2      another           0.5 s     0.5 s        0.5 s
 13  00:11:27  by hand  w1      another           0.4 s     0.4 s        0.5 s
 14  00:14:02  reset    w2      another           0.5 s     0.8 s        0.8 s
 15  00:16:29  reset    w1      that server       4.1 s     4.2 s        6.9 s
 16  00:18:39  reset    w2      another           0.5 s     0.7 s        0.7 s

answered=260155 unknown=0 ended=0 records=260156 runs=1 dumps=18 cuts=16    verdict: GOOD
one psql session, one connection, one transaction: 2116 rows by process 55, and committed. An answer took 2 ms (median), the longest 3.5 s
```

(The judge counts the answers of the measurements before the series too, and the shutdown as a cut.)

What lies in such a take-over, by the standby's own journal: about 0.25 s of silence until it begins, 0.01 s until the cluster
has agreed, and 0.1 to 0.2 s until both machines run, 0.5 s once. If the leading control node is gone too, it is 3 to 3.6 s
until the other two have a new one and it agrees.

## Ten in a row by hand

```text
cut  UTC       how      server  leads        first runs  both run  next answer
  1  00:50:48  by hand  w1      another           0.8 s     0.9 s        0.9 s
  2  00:53:44  by hand  w2      another           0.5 s     0.6 s        0.6 s
  3  00:56:39  by hand  w1      another           0.5 s     0.6 s        0.6 s
  4  00:59:37  by hand  w2      another           0.5 s     0.6 s        0.7 s
  5  01:02:28  by hand  w1      another           0.5 s     0.6 s        0.6 s
  6  01:05:17  by hand  w2      another           0.4 s     0.4 s        0.5 s
  7  01:09:06  by hand  w1      another           0.4 s     0.4 s        0.5 s
  8  01:13:30  by hand  w2      another           0.4 s     0.6 s        0.6 s
  9  01:16:23  by hand  w1      another           0.5 s     0.5 s        0.5 s
 10  01:19:16  by hand  w2      another           0.5 s     0.6 s        0.6 s

answered=137923 unknown=0 ended=0 records=137924 runs=1 dumps=12 cuts=10    verdict: GOOD
one psql session, one connection, one transaction: 1280 rows by process 55, and committed. An answer took 2 ms (median), the longest 0.4 s
```

After each of them the machines had no standby for 111 to 119 s. About 25 s of that their server was left without power, and
most of the rest is its start. In that time a second loss would have cost them their memory and their connections, though no
answered write. They are also faster then, as nothing waits for a standby: `psql` had its answers in 1.5 ms, and in 8 ms while
there was one.

## The leading control node goes down with the server

The control node on the server that is about to go is the one that leads. Then nothing can be agreed until another one is
elected:

```text
cut  UTC       how      server  leads        first runs  both run  next answer
  1  01:55:21  by hand  w1      that server       4.4 s     4.4 s        7.0 s
  2  01:58:16  by hand  w2      that server       4.0 s     4.0 s        7.0 s
  3  02:01:18  by hand  w1      that server       4.0 s     4.1 s        7.0 s

answered=68029 unknown=0 ended=0 records=68030 runs=1 dumps=5 cuts=3    verdict: GOOD
one psql session, one connection, one transaction: 709 rows by process 55, and committed. An answer took 8 ms (median), the longest 6.9 s
```

What lies between the two is TCP, which sends again at longer and longer intervals.

One more such cut was made before these, under the ledger alone:

```text
cut  UTC       how      server  leads              runs  next answer
  1  01:24:13  by hand  w1      that server      4.0 s        6.9 s
```

The lab called that one BAD, and it was the lab that was wrong. It said that "the old copy ran" on the server that had come
back. What ran there was another machine, which a step before had left running without protection and which had to start again.
And it said that four writes had never been sent: the first four on that cluster, from before all measurements, whose log had
been overwritten. All 155,625 answers were there. Both faults are mended, and the three above were made after that, on a cluster
anew.

## 16 machines from one point

The ledger's machine wrote 200 MiB of random bytes into its memory and was captured. 16 machines were started from that point on
`w1`, each with 512 MiB and one client, and protected at level `continue`. Then the server under them lost its power, three
times, by hand:

```text
cut  UTC       how      server  leads        first runs   all run  next answer
  1  02:13:57  by hand  w1      another           0.9 s     2.2 s        2.2 s
  2  02:17:02  by hand  w2      another           1.1 s     3.5 s        3.5 s
  3  02:20:10  by hand  w1      another           1.1 s     3.5 s        3.5 s
```

90,559 answered writes, none missing, and each of the machines had the 200 MiB in its memory
afterwards as they were.

**What a standby pays for them:** 614 MiB of its memory for the first, in which the 200 MiB of the template are, and 16 MiB for
each one more. Another time that evening it was 632 and 11 MiB. All 16 together had cost their own server 757 MiB when they were
started.

## Resets in a row

20 resets by themselves, with the ledger and Postgres. Before every second one the control node on that server is the one that
leads:

```text
cut  UTC       how      server  leads        first runs  both run  next answer
  1  02:26:51  reset    w1      another           0.8 s     0.8 s        0.8 s
  2  02:29:16  reset    w2      that server       4.1 s     4.2 s        7.0 s
  3  02:31:27  reset    w1      another           0.5 s     0.7 s        0.7 s
  4  02:33:52  reset    w2      that server       3.5 s     3.6 s        3.6 s
  5  02:36:04  reset    w1      another           0.4 s     0.7 s        0.7 s
  6  02:40:04  reset    w2      that server       3.5 s     3.7 s        3.7 s
  7  02:42:15  reset    w1      another           0.5 s     0.7 s        0.7 s
  8  02:44:40  reset    w2      that server       3.5 s     3.6 s        3.6 s
  9  02:47:09  reset    w1      another           0.5 s     0.6 s        0.6 s
 10  02:49:18  reset    w2      that server       4.0 s     4.3 s        6.9 s
 11  02:51:46  reset    w1      another           0.5 s     0.5 s        0.5 s
 12  02:53:56  reset    w2      that server       4.0 s     4.3 s        7.0 s
 13  02:56:24  reset    w1      another           0.4 s     0.5 s        0.5 s
 14  02:58:33  reset    w2      that server       3.5 s     3.8 s        3.8 s
 15  03:01:01  reset    w1      another           0.4 s     0.6 s        0.6 s
 16  03:03:10  reset    w2      that server       3.5 s     3.6 s        3.6 s
 17  03:05:37  reset    w1      another           0.5 s     0.7 s        0.7 s
 18  03:07:47  reset    w2      that server       3.5 s     3.6 s        3.6 s
 19  03:10:16  reset    w1      another           0.5 s     0.7 s        0.7 s
 20  03:12:26  reset    w2      that server       4.1 s     4.1 s        6.9 s

answered=189051 unknown=0 ended=0 records=189056 runs=1 dumps=22 cuts=20    verdict: GOOD
one psql session, one connection, one transaction: 1904 rows by process 55, and committed. An answer took 2 ms (median), the longest 3.5 s
```

## Resets at level `restart`

Three, under the ledger alone. The standby waits for one second of silence, then it boots the machine from its disks. In the
second the leading control node went too:

```text
started on the other after   1.3   6.6   1.9 s
next answer after            10.4   16.2   5.5 s
```

26,874 answered writes, none missing.

## Both servers at once

At level `restart` both servers were reset within three seconds, so nobody is left who could take over. The machine starts again
from the pool once its server is back. Five times, and three times on a cluster anew:

```text
next answer after    98.1   97.3   94.5   97.4   96.8 s
                     93.7   93.7   90.6 s

answered=69541 unknown=12 ended=12 records=69545 runs=4 dumps=5 cuts=6    verdict: GOOD
```

3,861 answered writes in these sixteen resets, none missing. (After the first five the judge missed the log of the same four
writes as above, and said BAD.) Nearly all of the time is the servers' own start.

## How long an answer takes

`client write` for 6 s each, with 50 ms between an answer and the client's next write. Five rounds, in which the levels took
turns. Milliseconds:

```text
level     clients  middle nine in ten  least   (the middle in each round)
none            1     1.9         2.1    1.1   1.8 1.9 2.0 2.0 1.9
none            4     2.2         2.4    1.4   2.1 2.2 2.3 2.2 2.1
none           16     2.3         2.9    1.0   2.3 2.3 2.3 2.3 2.3
disk            1     6.5         7.2    4.2   6.4 6.5 6.5 7.4 6.6
disk            4     7.1         8.7    3.7   7.3 7.1 6.9 7.3 6.2
disk           16     6.7         9.2    2.6   6.6 7.1 7.1 6.4 6.7
restart         1     8.1         8.9    5.9   8.1 8.1 8.2 8.0 8.0
restart         4     8.7        10.4    4.5   9.2 8.4 8.6 8.7 8.7
restart        16     8.3        10.5    3.9   9.1 8.3 8.7 8.2 8.1
continue        1    12.9        14.2   10.6   12.9 12.8 13.1 12.8 13.1
continue        4    14.0        18.0   11.0   14.4 14.6 14.0 13.9 13.7
continue       16    18.9        20.8   12.1   18.6 18.1 19.3 18.9 19.0
```

And Postgres 17 with `pgbench` at scale 10, 6 s each, clients that never pause. Transactions a second, the middle of the five
rounds:

```text
                    clients        none        disk     restart    continue
TPC-B-like                1         609         315          96          19
TPC-B-like                4       1,322       1,034         905          52
TPC-B-like               16       1,334       1,157       1,177          94
only reading              1       3,843       4,097         848         135
only reading              4       9,853       9,786       8,930         363
only reading             16       9,893       9,878       9,243         705
```

And how long one of them took, in milliseconds:

```text
                    clients        none        disk     restart    continue
TPC-B-like                1         1.6         3.2        10.5        51.5
TPC-B-like                4         3.0         3.9         4.4        76.3
TPC-B-like               16        12.0        13.8        13.6       170.7
only reading              1         0.3         0.2         1.2         7.4
only reading              4         0.4         0.4         0.4        11.0
only reading             16         1.6         1.6         1.7        22.7
```

Two of the 180 measurements are left out: in the third round, reading at `continue` with 4 and with 16 clients. In front of them
the two servers [did not hear each other for a moment](#a-false-alarm), and for some seconds the machine ran without a standby,
and faster: 4,721 and 4,256 a second.

## One long transfer

512 MB over one connection, out of the machine (`COPY … TO STDOUT` with `psql`) and into it (`COPY … FROM STDIN` into an
unlogged table). A machine with two processors and 1 GiB. Three rounds, in which the levels took turns. MB/s, the middle one
first:

```text
level       out of the machine        into it
none         398   398 400 383       119   115 119 124
disk         392   392 388 404       119   98 119 128
restart      399   395 399 407       111   99 111 116
continue      28   28 20 29           34   34 34 34
```

## Against virtax 0.1.18

The same ledger and the same Postgres, on the same servers and without protection. Three rounds with this fork, three with
virtax 0.1.18, and three with this fork again, each time installed anew on an empty pool. The middle, and in brackets the least
and the most:

```text
                          clients           virtax 0.1.18                  this fork
an answer, ms                1           1.9 (1.8 to 1.9)           1.9 (1.9 to 1.9)
an answer, ms                4           2.0 (2.0 to 2.1)           2.0 (1.9 to 2.1)
an answer, ms               16           2.2 (2.2 to 2.3)           2.2 (2.2 to 2.3)
TPC-B-like, a second         1           635 (610 to 640)           629 (607 to 648)
TPC-B-like, a second         4     1,404 (1,264 to 1,404)     1,379 (1,313 to 1,427)
TPC-B-like, a second        16     1,271 (1,200 to 1,435)     1,292 (1,205 to 1,427)
only reading, a second       1     3,752 (3,184 to 3,844)     3,855 (3,503 to 3,991)
only reading, a second       4    9,950 (9,030 to 10,155)   10,041 (9,400 to 10,244)
only reading, a second      16   10,031 (9,033 to 10,136)   10,094 (9,830 to 10,259)
```

What differs is less than what lies between one round and the next.

Then `w1` was reset twice under virtax 0.1.18. It has nobody who takes over, so the machine was back when its server was, after
88.2 and 88.5 s. Of what it had answered, all of the last seconds was gone both times, and nothing else:

```text
answered in the measurements before, the newest 53 s before the first reset      9,646    0 missing
answered in the last 1.7 s before the first reset                                  136    136 missing
answered in the last 11.7 s before the second one, since the machine was back      896    896 missing
answered after that                                                                856    0 missing
```

A flush there returns once the worker's own storage server has the write, and [its
documentation](https://docs.virtax.dev/internals/storage) says: "A worker that loses power without warning can lose what it hadn't
pushed". How much of this the pool had at the moment of each reset we did not measure. As only the last seconds were gone, a share of
all answers says little. The judge gives one, and counts the measurements before too:

```text
answered=11534 unknown=8 ended=8 records=10504 runs=2 dumps=3 cuts=2    lost=1032
```

## Where the time of a checkpoint goes

After each checkpoint the machine pays anew for every page it touches. `perf kvm stat` on `w1`, 8 s of one client at level
`continue`:

```text
                      such faults   each takes    the same without protection
the ledger                 39,405       2.3 us      430 faults
TPC-B-like                346,865       1.9 us   19,555 faults
only reading              417,543       1.9 us    4,148 faults
```

Two levels deep, at boxd, one of them took 25 to 30 µs. The rest is what the checkpoint itself takes. The worker says it once a
minute, counted from the beginning of a checkpoint:

```text
it stands still, and its state is taken                0.7 ms
the kernel module has named the pages it wrote         1.4 ms
they are copied                                        1.6 ms
the machine runs again                                 1.8 ms
all of the checkpoint is on its way to the standby     2.2 ms
the pool has the disks up to the checkpoint            2.3 ms
the standby goes on from it if it has to               3.1 ms
```

Before the next one the machine runs for at least as long as it stood still. If its processors never rest, the next one begins after
a tenth of a second.

## A false alarm

Once in these hours, at 23:16:24 UTC, `w1` and `w2` did not hear each other for about 0.2 s, in the middle of a measurement.
`w1`, which had the machines, asked the cluster first to go on without its standby, and got it. `w2` then asked to take them
over, and was refused. The machines ran on where they were, and had a standby again after 5.3 s. That is what the rules are for:
nobody can tell a dead server from a silent one, so the cluster picks one, and nothing is lost whoever it is.
