# The raw logs of the night on real servers

What [metal.md](metal.md) says of 52 power cuts can be counted again, without us and without a server:

```sh
worker/try/outlive/recount            # Python 3 and nothing else. It fetches 25 MB, and counts in some seconds
worker/try/outlive/recount --plant    # takes one record out of what was on the disk: now exactly one write is missing
```

```text
level                                       cuts  answered  missing  processes  connections  next answer
                                                                        inside        ended  after
continue  the first series                    15   208,522        0          1            0  0.5 to 6.9 s
continue  ten in a row by hand                10   126,892        0          1            0  0.5 to 0.9 s
continue  the leading control node too, 1      1    17,706        0          1            0  6.9 to 6.9 s
continue  the leading control node too, 3      3    68,025        0          1            0  7.0 to 7.0 s
continue  16 machines from one point           3    90,559        0          1            0  1.1 to 3.5 s
continue  20 resets in a row                  20   189,047        0          1            0  0.5 to 7.0 s
restart   three resets                         3    26,874        0          4           12  5.5 to 16.2 s
restart   both servers at once, five times    10     2,349        0          6           20  94.5 to 101.3 s
restart   both servers at once, three times    6     1,512        0          4           12  90.6 to 96.9 s

virtax 0.1.18 on the same servers, with nothing protected:
  136 writes answered in the 1.7 s before reset 1, 136 missing; next answer after 88 s
  896 writes answered in the 11.7 s before reset 2, 896 missing; next answer after 89 s
  856 writes answered after that, 0 missing
by the servers' own journals 73 of these 73 cuts came without a word of a shutdown
1 more was a shutdown in good order, and is counted nowhere as a power cut
at level restart: 19 resets, 30,735 answered writes, 0 missing
in all: 52 power cuts, 700,751 answered writes, 0 missing
421,145 of these were looked for once more after the machine had started again from that disk, 0 missing
```

The last line is about what the disk has, and not the machine's memory. At level `continue` the machine never started again within a
series, so what it read back of its disk may have come from its own memory. But the machines of the first four series were started
again in later ones, at level `restart`. What the disk has of the earlier series in those was read from the disk itself. It ends with
1 if anything is missing anywhere, or a series is.

[`recount`](../recount) is some 300 lines and shares no code with [the judge](../src/judge.rs) that gave the verdicts that
night. The judge looks for more: writes that nobody sent, a write that is there twice, answers in the wrong order, two copies that
answer at once.

## What is in the file

`outlive-real-servers-2026-12-29.tar.xz`, 72 files, 25 MB packed and 222 MB unpacked. `SHA256SUMS` in it has the sum of each.

| Folder | What | In [metal.md](metal.md) |
|---|---|---|
| `1-first` | 15 power cuts, and one shutdown in good order that counts as none | [The first series](metal.md#the-first-series) |
| `2-by-hand` | Ten, all at the provider's console. `session.cast` is the `psql` session of all that time, for `asciinema play` | [Ten in a row by hand](metal.md#ten-in-a-row-by-hand) |
| `3-lead`, `4-lead` | One and three, each time with the leading control node | [The leading control node](metal.md#the-leading-control-node-goes-down-with-the-server) |
| `5-sixteen` | Three, under 16 machines, each with a client of its own | [16 machines](metal.md#16-machines-from-one-point) |
| `6-resets` | 20 | [Resets in a row](metal.md#resets-in-a-row) |
| `7-restart` | Three at level `restart` | [Level `restart`](metal.md#resets-at-level-restart) |
| `8-both`, `9-both` | Both servers within three seconds, five and three times, at level `restart` | [Both servers](metal.md#both-servers-at-once) |
| `10-virtax-0.1.18` | Two resets under virtax 0.1.18, without protection, as it has none | [Against virtax 0.1.18](metal.md#against-virtax-0118) |
| `servers` | How each start of the two servers ended, by its own journal | [below](#not-a-power-cut) |
| `stages` | What the lab's scripts said during each series | |

Each series has `client.log`, which a client on the third server wrote, and `disk`, which has every record that was on the
machine's disk after the series, read back over the network. In `5-sixteen` they have the number of the machine in their names.

Not in it: what was on the disk after each single cut (it is all in the last look too), the measurements of speed, the servers'
whole journals with everything virtax wrote there, and the settings of the lab with its addresses and keys. Of `stages` only the
lines about cuts and verdicts are kept, and in one line a command was cut out. Nothing in `client.log`, `disk`, `servers` and
`session.cast` was changed.

## How to read it

`client.log` has one line for each thing that happened. Times are microseconds since 1970.

```text
S TIME CLIENT NUMBER HASH                 a write is about to be sent
A TIME CLIENT NUMBER RUN PROCESS PLACE    its answer is here. Only this counts as an answer
X TIME CLIENT NUMBER WHY                  the connection ended, or there was no answer for too long
D TIME N, E TIME N NEXT                   the disk is read back for the Nth time, and that is done
M TIME cut SERVER NTH hand|mix            the server was last heard then, one ping each 5 ms. `hand` is by hand, `mix` a reset
M TIME protect|promise|watch|dead ...     other steps of the lab
```

`RUN` says how often the program inside has started on this disk, and `PROCESS` is a number it draws when it starts. If the
machine goes on, both stay. If it boots again, both change.

`disk` has one line for each record on the disk. The program writes a record, syncs it, and only then answers:

```text
R PLACE s|w RUN PROCESS CLIENT NUMBER HASH LINK both     `s` is a start of the program, `w` a write
```

So an answered write is missing if `disk` does not have it at the place that its answer named. That can be counted without
Python too (`recount` also wants the hash there that the write was sent with):

```sh
tar -xJf outlive-real-servers-2026-12-29.tar.xz && cd outlive-real-servers-2026-12-29/2-by-hand
export LC_ALL=C
awk '$1 == "A" {print $7, $5, $6, $3, $4}' client.log | sort > answered
awk '$1 == "R" {print $2, $4, $5, $6, $7}' disk | sort > there
wc -l < answered                      # 126892
comm -23 answered there | wc -l       # 0
```

In `10-virtax-0.1.18` the same lines give 1888 and 1032.

## NOT A POWER CUT

Eleven times `stages/05-reset.log` and `stages/06-hand.log` say `NOT A POWER CUT: w1 was shut down in good order`, or the same of
`w2`. One of the eleven is right, and ten are not:

- **Right is the one after cut 4.** The provider's "Stop Server" presses the power button first, and Ubuntu answered that with a
  shutdown. The cut counts as none, here and everywhere. From then on both servers ignored the button.
- **The other ten were the lab's mistake.** It searched the end of the server's journal for words of a shutdown, and took any
  program's. When root's last session on a server closes, the part of systemd that looked after that session says "Reached target
  shutdown.target". That is what it had found. For the later series the check read only what systemd's first process and the login
  service say. That is the check which [`servers`](../servers) has today.

`servers/w1.ends` and `w2.ends` were made afterwards with that check, from the journals of the two servers. They have a line
for each of their 76 starts: when it wrote its last line, and how many words of a shutdown there are. Three have some: the two
restarts into the right kernel while they were being installed, and cut 4. The other 73 stop in the middle, up to a minute before
the cut, because a journal is not written to the disk with every line. And 73 power cuts there were: 52 at level `continue`,
19 at `restart` and two under virtax 0.1.18. Each has one of its own, on its own server.

## What the lab called BAD

`stages/19-close.log` and `20-both.log` end with `verdict: BAD` and `ghost=4`: four writes on the disk that nobody was known to
have sent. They are the first four on that cluster. Their log had been overwritten by a step after them. And `18-lead.log` stops
at "the old copy ran". What ran was another machine. [metal.md](metal.md#the-leading-control-node-goes-down-with-the-server) has
both. In none of the three is an answered write missing.

## Release 0.1.19-outlive.3 at boxd

The [141 resets in a row](boxd.md#release-0119-outlive3-141-resets-in-a-row) of 1 January 2027 and what was run after them can be
counted the same way:

```sh
worker/try/outlive/recount --boxd            # fetches 38 MB, and counts in a quarter of a minute
worker/try/outlive/recount --boxd --plant    # takes one record out: now exactly one write is missing
```

```text
level                                       cuts  answered  missing  processes  connections  next answer
                                                                        inside        ended  after
continue  141 resets in a row                141   741,626        0          1            0  0.5 to 4.5 s
continue  ten kernel panics, nine resets      19   127,654        0          1            0  0.5 to 0.6 s

virtax 0.1.18 on the same servers, with nothing protected:
  2021 writes answered in the 26.7 s before reset 1, 2021 missing; next answer after 39 s
  896 writes answered in the 11.8 s before reset 2, 896 missing; next answer after 6 s
  1648 writes answered in the 21.8 s before reset 3, 1648 missing; next answer after 39 s
  3178 writes answered in the 41.8 s before reset 4, 1051 missing; next answer after 39 s
  4688 writes answered in the 61.8 s before reset 5, 316 missing; next answer after 39 s
  804 writes answered after that, 0 missing
Postgres, in the second series: 98,991 transactions, 114,558 numbers committed, 0 missing
in all: 160 resets and panics, 869,280 answered writes, 0 missing
0 of these were looked for once more after the machine had started again from that disk, 0 missing
```

So in these two series at boxd no answer was checked after a start from the disk alone. What was read back at the end may have come
from the machine's memory, and nothing here shows what the disk itself had. Since then the lab stops the machine at the end, starts
it from its disk, and judges a second time.

`outlive-boxd-2027-01-01.tar.xz` has 14 files, 221 MB unpacked: for each of the three runs the `client.log` and the `disk` as
above, the `psql` session of the four hours (`session.cast`), what the clients of the busy Postgres did (`histories.edn`, in
Jepsen's form, which Elle reads), and what the lab's scripts said (`stages`). Here nobody pinged the server. So a cut is the
instant at which it was told to end, which is the line `M TIME dead SERVER` after the `cut`. The lab itself counts from the line
`cut`, which it writes 0.2 s before that, so the times in [boxd.md](boxd.md) are that much longer. Not in it: what was on the disk
after each single reset, and the servers' journals.

In `stages/1-resets.log` the word `STOPPED` stands twice. [Both were mistakes of the
script](boxd.md#release-0119-outlive3-141-resets-in-a-row) that drove the series, and it went on with the same machines, clients and
transaction.

## And boxd's 208 resets before that?

Those of [27 December](boxd.md#27-december-208-resets) cannot be counted again. We have the logs of the clients there, but not
what was on the disks afterwards: the judge compared the two on that day, and the copies went with the machines. So those numbers
are the judge's word.
