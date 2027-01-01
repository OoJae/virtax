# What Outlive does not do

All the limits we know of, grouped by what you decide with them. [The README](../../../README.md#what-it-does-not-do) has the
ones that matter most.

The *standby* of a machine is the worker that takes it over. The machine and its standby are a *pair*. Each flush, and all that the
machine sends, waits for a *yes* of the standby. At level `continue` the standby also gets the machine's memory, in *checkpoints*.
Level `disk` has no standby.

## What you can still lose

- **At level `restart` the memory is lost.** The machine boots again. Processes and connections do not survive.
- **If both servers die, nobody takes over,** and memory is lost at every level. Answered writes are not. The machine starts from
  the pool once the server that had it last is back. If only the other one comes back, somebody has to say `vx machine recover`,
  with `--is-off` for the one that is still lost. If neither is back, a third worker can have it, and that takes a word about both
  (`--standby-is-off` too). The cluster knows nothing of racks and power feeds, so a machine and its standby may share one.
- **The pool has to survive.** What the pool had is as safe as the pool is, and there is one.
- **After a take-over there is no standby for a while:** until another worker has all of the machine's memory. With two servers that
  is the one that lost the machine, once it is back: about two minutes on real servers, most of it their start. A second power cut
  in that time costs the memory, and no answered write. With two workers most of an upgrade is such a time too, as each is emptied
  before it is changed. A standby that keeps being given up is passed over for up to a minute.
- **At level `continue` some things still end with the server:** connections the machine itself had opened to the outside (they
  carry that server's address), commands under way (`vx machine exec`), console sessions and tunnels, and connections that came in
  through the dead server's own address. Such a command is ended inside the machine too, 3 s after it was asked to end, unless it
  was started to be kept (`keep` in the SDKs). A connection that is just being made can be refused, if the machine's own queue for
  new ones is full and its kernel answers with SYN cookies.
- **A program that answers before it flushes** can still lose what it answered, at the levels `disk` and `restart`.
- **What a machine sends right before it is switched off or boots again** may be dropped.
- **A machine that crashes by itself is not taken over.** It boots again where it is or is stopped, as without protection.
- **A machine on its way to sleep has no standby,** until it is woken. If its server loses its power before the pool has all of that
  memory, the machine starts from its disks once that server is back.

## What it costs, and so which level

Measured on the small real servers from 2017, unless said otherwise.

- **At level `continue` every answer waits for a checkpoint,** and after each the machine pays anew for every page it touches. One
  client's answer took 13 ms and not 2, and with 16 clients at once 19. A Postgres whose clients never pause kept 3 to 7 % of its
  transactions, and one long transfer ran at 28 MB/s and not 400 ([all of it](measured/README.md#what-it-costs)).
- **A machine that never rests waits longer still.** If something in it computes all the time, its checkpoint begins only after a
  tenth of a second, or after up to a second where its checkpoints take long. So each answer takes 100 ms or more: [167 ms in the
  middle](measured/boxd.md#a-machine-of-4-gib-that-is-never-at-rest) with 4 GiB of memory at boxd.
- **At level `restart` too, all that the machine sends waits for a trip to the standby,** even to a machine on the same server. A
  chatty client feels that most: one Postgres client that never pauses did 96 transactions a second and not 609.
- **At every level a flush costs a trip to the pool and back,** and to sync a file takes more than one of them: about 5 ms more in
  all, with 0.5 ms for the way there and back.
- **At every level a disk writes no faster than the pool takes it.** Only 16 MiB of it may be on the way there, and then its writes
  wait too. Without protection that is 2 GiB.

## Which machines level `continue` takes

- **At most 4 GiB of memory,** counting what the machine may be grown to (`--most-memory`), and no net on a connected network.
  Otherwise `protect` says no, and so does `vx machine plug` of such a net later. The 4 GiB are a bound that we set and did not run
  into: what the machine writes between two checkpoints goes over while its answers wait.
- **None that changes its memory faster than the link carries it.** At first all of its memory is copied while it runs. If more is
  left after nine rounds than goes over in 2 s, it stays without a standby until a later try, and the log of its worker says so.
- **None that runs virtual machines.** What a processor keeps for a guest of the guest is not in a checkpoint. So a machine that
  runs virtual machines of its own has no standby for as long as it does, and `vx machine get` says so. One that only could run
  some is protected like any other. If such a machine is taken over on an Intel processor, it may be unable to start any until it
  has booted again.
- **What changes a machine ends its pair,** and it gets the next one by itself: a live move, a point, a stop, a sleep, a pause, a
  resize, a disk or a net that is plugged or unplugged, another level. Only a resize to more than any other worker has room for is
  refused. At level `restart` a point, a pause, a resize that the standby has room for and a new disk that is plugged leave the pair
  as it is.
- **A point that a power cut cuts short is never ready,** and while a point of a machine is not ready, level `continue` gives it no
  standby. The machine runs on alone, its flushes wait for the pool, and no answered write is lost. `vx machine get` says why it has
  none. Remove that point with `vx point remove`, and the machine gets its next standby by itself.
- **A machine without virtax's guest module keeps the time of its last checkpoint** after a take-over, and is behind by as long as
  nobody ran it, until NTP puts it right. Machines from an image have the module.

## When a machine waits

No answered write is lost in any of these.

- **A pool that is full, or that nobody reaches, makes protected machines wait.** Their flushes wait, and after 16 MiB their writes,
  and nobody takes them over for it. At level `restart` what they send still leaves. At level `continue` that waits as well, and the
  machine itself stands still for up to 10 s at a time, as each checkpoint waits for the flushes under way. After 40 s without a
  checkpoint its pair ends. Then it can send again, but it has no standby until the pool takes writes again, and if its server dies
  in that time, its memory is lost. At every level, a machine whose server dies while the pool is full goes on only once there is
  room, as its disks cannot be closed before.
- **A server that alone lost the pool** is given up after about 20 s: something written there has to wait for the pool for 10 s, and
  the standby has to find for 10 s more that it reaches the pool itself. A machine that only reads is not moved for that, nor one
  whose writes already waited for room on that server's own disk.
- **A long silence of the control nodes stops the writing.** A disk gets its room in the pool 64 MiB at a time, by an agreed change.
  While the control nodes cannot agree, a protected machine can write what is left of that, and up to 16 MiB more. Then it waits. At
  levels `restart` and `continue` the standby takes that for a server that lost the pool: after about 20 s it says yes no more, and
  nothing that the machine sends leaves. Once the control nodes agree again, either the standby gets the machine, which at level
  `restart` boots, or the pair ends.
- **A server that loses only the control nodes** keeps its machines, and they answer as long as the standby says yes. If the cluster
  ends the pair meanwhile, that server does not know, and nobody hears the machine until it does or somebody recovers the machine.
- **If the leading control node dies with the server,** another has to be elected first. At level `continue` the machine then ran
  on after 1.9 to 6.4 s, and clients had their next answer after 2 to 8 s, on real servers and at boxd. In one series at boxd it
  was 9 to 50 s, as [the disk of the standby's server was nearly full](measured/boxd.md#the-release-of-28-december). In four more
  resets at boxd, before our first release, the standby could not reach the new leading control node for a while: twice the
  machine started again without its memory, and twice it ran on only after 21 and 38.5 s ([what
  happened](measured/boxd.md#the-leading-control-node-goes-down-with-the-server)). So a control node on a server with a machine at
  level `restart` or `continue`, or with the standby of one, hands the lead to one on a server with neither, mostly within
  seconds. In 46 of 47 tries it had left before each of the 230 power cuts. In a cluster without such a server it stays as it is.
- **A live move is called off if a write may still be on a lost connection to the pool.** Such a write can reach the pool up to a
  minute after the connection broke, when the disk would be the other server's. For the same reason a move is called off in the first
  minute after the storage server of the machine's worker has started, unless the disk is newer than that. The machine runs on where
  it is, and the move ends with that reason. Ask for it again after a minute.
- **The time of a take-over grows with what there is to take over.** With 16 machines at once on the real servers it was 2.2 to 3.5
  s. More than 24 nobody has tried. Four disks are closed at a time. For each the last copy of its map is read from the pool, and
  the log since then: mostly 64 MiB or a little more, and more still if the disk was written in very many small pieces, or its
  storage server was killed or lost the pool in the minute before.
- **A server whose programs are stopped is taken for dead:** if its storage server and the worker's program are away together for
  longer than the standby waits (1 s, and 0.32 s at level `continue`), or the storage server alone for 30 s. At level `continue`
  also if the worker's program alone is away for 5 s, or is there and makes no checkpoint for 60 s.

## How far it was tried, and that there is no way back

- **It has run on real servers for one night,** on three small and old ones, as the release of 28 December. Later ones ran only on
  virtual servers, on GitHub's runners and at boxd.
- **Half of the 52 power cuts at level `continue` there were resets** (`echo b > /proc/sysrq-trigger`), and so were the 19 at level
  `restart`: the server is gone at once, and its disks keep their power. The other 26 were hard cuts at the provider's console. At
  boxd all were resets, but for ten kernel panics.
- **The pool's own power was cut only in the lab,** with machines at level `disk`.
- **Small shapes only.** On the real servers each machine that was taken over had one processor, and the cluster two workers. On
  GitHub's runners 34 tries had a machine with two processors (222 power cuts and 720 killed monitors; one of the tries came to no
  verdict), and 23 had a third worker, where the server that took over loses its power too, before the first is back (230 power
  cuts). None of their 2,854,140 answers was lost. At boxd two machines with two processors each went through 160 resets and
  kernel panics, with release 0.1.19-outlive.3, and lost none either. More processors or more workers than that nobody has tried.
- **There is no way back to virtax, and one way in.** A cluster of virtax 0.1.18 can become one of this fork
  ([how](../../../README.md#install-it-on-your-own-servers)). One of virtax 0.1.21 or later cannot, as it has gone on to rules of
  its own. With 0.1.19 and 0.1.20 nobody has tried it.
- **virtax's repairs since 0.1.18 are not all in it.** In it are [those that touch what is promised
  here](reading.md#virtaxs-own-repairs), and what a server keeps of its machines on its own disk and under `/run/virtax` can be
  read by root alone, as in virtax 0.1.28. An upgrade closes what an older release left open. virtax's [release
  notes](https://github.com/boxd-sh/virtax/releases) have the others, some of them about security.

## What the servers and the pool need

- **Memory for a standby:** all of the machine's at level `continue`. At level `restart` that much has to be free when the standby
  is chosen, and then it counts as given there. It is not set aside: unless configured otherwise, virtax lets a worker be given
  twice what it has. For a machine that may grow it is all that it may grow to. What changed since the last checkpoint lies in the
  memory of both servers besides, so several large machines that write all of their memory at once can bring a server to its limit.
- **Free room on each server's own disk:** 20 GiB or 2 % of it, whichever is more. With less, virtax lets the writes of its machines
  wait, with this fork or without it. A standby that had less took its machines over just as soon, but clients waited [9 to 50
  s](measured/boxd.md#the-release-of-28-december).
- **Processors that are alike enough, at level `continue`.** A standby whose processor lacks something that the machine was shown,
  or cannot run at the rate its clock was given, is given up, and the log says why. At level `restart` the machine boots anew, and
  any x86-64 server will do. There is no release for arm64, and none for Fedora or RHEL: ours has virtax's host module only as a
  `.deb`, so the servers need Ubuntu or Debian.
- **Room in the pool for each take-over.** It leaves a layer more on every disk that was written. So does each `recover`, each
  rehearsal and each return of a machine after its server's power cut. As with a point, that is some 128 MiB or more, and nothing
  merges them yet. Over 141 take-overs in a row at boxd a take-over became about 0.05 s slower: where another control node led, both
  machines ran after 0.51 s in the mean of the first 47 and after 0.56 s in that of the last 47.
- **A pool in a bucket was never tried.** By the code it works. But there the storage server cannot tell when the last late write of
  a dead one is over, so the places of that one stay taken until it leaves the cluster. Nor can a standby tell whether it reaches
  the bucket: if nobody does, it takes the machines over all the same after about 20 s, and at level `restart` they boot.

## What somebody has to say

- **Without a standby somebody has to say that the server is off,** so at level `disk` always: `vx machine recover ID --is-off
  WORKER`. Else the machine waits for that server. The word is refused while the server answers. But if it runs and answers nobody,
  the machine runs twice until the server hears of it. The disks stay whole even then.
- **`vx node leave NAME --is-off` is a word for good.** The server must never come back as it was, and nothing of it may be running:
  a minute later its places in the pool are used for other disks.
- **A disk without a machine on a lost server** cannot be recovered alone, and keeps that server from leaving the cluster until it
  is back or the disk is removed.
- **Machines that are not protected** can be recovered too. Then writes that were flushed may be missing, and `vx` says so.
- **At level `disk` a machine whose monitor crashes is stopped,** and nobody starts it again. At level `restart` its worker does,
  from its disks, and it keeps its standby. At level `continue` the standby goes on with it, or if that one does not answer for 3 s,
  the machine boots where it was.
- **A machine that is made from a protected one is not protected itself,** a fork as little as one from a point.

## What has to be trusted

- **The network between the servers,** as with virtax itself. The questions to the standby and its answers carry a mark made with
  the cluster's node key, so nobody without it can answer for the standby. But who can record packets there and send them again
  can make a dead server seem alive, and then nobody takes its machines over. What goes to the standby is not encrypted, the
  machine's memory included.
- **The pool's server, to drop what is late.** The places of a dead server in the pool are used again once it is back, has no write
  on the way and has had the same connections for 60 s, or 60 s after somebody has it leave with `--is-off`. By then the pool must
  have written or dropped what came over a connection that is gone.
