# Outlive

**A virtual machine outlives its server: with every write it was told is safe, and if you want, with its memory and its open
connections.** There are three levels. At the strongest, in the words of the field, a machine is checkpointed to a second server many
times a second, what it sends is held back until that server has the checkpoint that led to it, and when its own server is gone, it
fails over to that one. On real servers that took about half a second as a rule. Nothing is installed in the machine, and no program
in it is changed.
It costs time: an answer took 13 ms there and not 2 ([more](#what-it-costs)).

| If you have | |
|---|---|
| half a minute and Python 3 | [`worker/try/outlive/recount`](worker/try/outlive/recount) fetches the raw logs of 52 power cuts on real servers and counts them again: 700,751 answered writes, none missing. With `--boxd` it does the same for 160 resets and kernel panics with the newest release: 869,280, none missing. [What is in them](worker/try/outlive/measured/raw.md) |
| 3 minutes | [The film](https://youtu.be/38q-NJYZel4) |
| some minutes and Rust | `cargo test --release -p virtax-cluster --test standby` puts a machine and its standby through every order of events in small worlds, with the cluster's real rules. Then it breaks 22 of the rules, and has to find each. [More like it](#see-it-for-yourself) |
| 20 minutes to read | [Three files, 417 lines](#how-to-read-the-diff), hold the argument why a standby may be wrong and lose nothing. Five more are the rest of it |
| an hour and a Linux server with nested KVM | `worker/try/outlive/judge --yes` cuts the power of virtual servers forty times, first under virtax 0.1.18 and then under this fork. [What it needs](#see-it-for-yourself) |

This is a fork of [virtax](https://github.com/boxd-sh/virtax) v0.1.18, made for the virtax hackathon. virtax's own README begins
[further down](#virtax). virtax's own [comparison with
VMware](https://virtax.dev/blog/virtax-vs-vmware/#when-vmware-vsphere-is-the-better-fit) names two cases in which vSphere fits
better: when the machines of a host that failed have to start elsewhere, and when one has to survive the loss of its host without a
dropped connection. The levels `restart` and `continue` are for these two.

**What virtax 0.1.18 does.** A flush inside a machine returns once the worker's storage server has the write, and before the
shared pool has it. That makes a flush fast, and its documentation says what it costs: "A worker that loses power without warning
can lose what it hadn't pushed" ([virtax's docs](https://docs.virtax.dev/internals/storage)). As a rule those are the last
seconds. And the machines of a dead worker wait until that worker is back. (By its source both are still so in 0.1.29, the newest
one when this was written, on 31 December. Since 0.1.27 it notices when a disk's newest writes went with a server's power, and
marks the disk as lost.) Outlive changes both.

The three levels:

**Level `continue`: the machine goes on elsewhere as if nothing had been.**

```text
$ vx machine protect mch_4e2d81f6a09c4b37d512 --level continue --wait
The machine mch_4e2d81f6a09c4b37d512 is safe at level continue. worker-2 takes it over when its worker is lost.
```

When the server of `worker-1` loses its power, the machine runs on at `worker-2` from a moment ago: the same processes, the
same memory, the same disks. Whoever was connected to it stays connected, waits a little, and never sees it step back,
because no answer leaves the machine before `worker-2` has all that led to it. That costs time on every answer, so it is
for machines whose memory matters more than their speed, with at most 4 GiB of it.

Two real servers, with the pool on a third one, lost their power in turn, 52 times in one night, 26 of them by hand at the
provider's console, with up to 16 such machines on them at once. As a rule they ran on the other one after about half a second.
With 16 at once it was 2 to 4 s, and about 4 s where the leading control node went down too. None of 700,751 answered writes was
lost, no program started again and no connection ended ([all of it](worker/try/outlive/measured/metal.md), and [the raw
logs](worker/try/outlive/measured/raw.md)). The machines had one processor each, and the cluster had two workers. The newest
release went through [141 resets in a row](worker/try/outlive/measured/boxd.md#the-newest-release-141-resets-in-a-row) of one of
two virtual servers at boxd, in four hours, under two machines with two processors each. They ran on the other server after about
half a second, and after 2 to 4 s where the leading control node went down too. None of 741,626 answered writes was lost, and one
`psql` session kept one transaction open through all of it. virtax 0.1.18 lost 5,932 of 13,235 there, in five resets, as its
documentation warns. With earlier builds of this fork there were 208 resets before that, and none of 1,891,510 answered writes was
lost either. But in two of them the machine started again instead of going on, and in two more it waited first, for 21 and 38 s:
[why, and that it is fixed](worker/try/outlive/measured/boxd.md#the-leading-control-node-goes-down-with-the-server). Here is [what
was run](#what-was-run-and-what-was-not).

**Level `restart`: another worker takes the machine over by itself.**

```text
$ vx machine protect mch_4e2d81f6a09c4b37d512 --level restart --wait
The machine mch_4e2d81f6a09c4b37d512 is safe at level restart. worker-2 takes it over when its worker is lost.
```

After one second of silence `worker-2` boots the machine from its own disks. Whatever it had flushed is there: each
committed transaction of a database, each file that was synced. No disk is copied, and nothing of the machine runs on
`worker-2` before: it keeps room for it, and answers a short question before each flush is answered and before anything
the machine sends leaves its server.

**Level `disk`: the disks are as safe, and you say when the machine is to go on elsewhere.**

```text
$ vx machine protect mch_4e2d81f6a09c4b37d512 --level disk --wait

  … worker-1 loses its power, and you make sure that it is off …

$ vx machine recover mch_4e2d81f6a09c4b37d512 --on worker-2 --is-off worker-1 --wait
```

At every level, if the power of `worker-1` simply comes back and the machine is nowhere else, it starts there again
with the same promise. In that case too the disks are read from the pool, because the server's own log can be shorter.

### See that it would, before it has to

```text
$ vx machine rehearse mch_c51b35ee652081a2c8e5 --yes
The machine mch_c51b35ee652081a2c8e5 went on at w2, 0.39 s after its standby was told to. It was on w1.
It has its memory: its kernel has not booted since.
```

The standby takes the machine over now, with nobody's power gone. None of it is simulated: it is the take-over that a power cut
brings, by the same agreed change and from the last checkpoint. The only difference is that the standby does not wait for the
silence. If it does not get the machine, that one runs on where it is, and `vx` fails and says why. What the last line says is
read inside the machine, before and after: the number its kernel drew when it booted. In 120 [rehearsals on GitHub's
runners](worker/try/outlive/measured/github.md#the-newest-build-alone) the machine ran at its standby after 0.16 to 0.46 s, each
time with its memory. As after a power cut, what the machine had connected to by itself ends, and it has no standby until another
worker has a copy of it. Without `--yes` a terminal is told so and asked first.

A machine that has no standby says why, in `vx machine get` and while `protect --wait` waits:

```text
No standby, as: no other worker can take it over: worker-2 is full, worker-3 is drained
```

And the event of a take-over (`vx cluster events`) says who did it: its standby, a person, or its own worker.

### From virtax 0.1.18

A cluster of virtax 0.1.18 becomes one of this fork while its machines run. `virtax-install` takes its nodes one by one, with the
file that the cluster was installed from, as with any release of virtax. All is as before then, and nothing can be protected yet:
that takes a word, because nothing leads back from there.

```text
$ vx machine protect mch_4e2d81f6a09c4b37d512 --level continue --wait
error: this cluster is on virtax's own rules: once every node runs this build, `vx cluster raise --for-good` takes it to
Outlive's, which can do this

$ vx cluster raise --for-good
The cluster went from rules 9 to 1012. `vx machine protect` works from now on.
```

From one release of this fork to the next, protected machines stay protected. Either way took 50 to 61 s for six nodes on three
small virtual servers. No connection ended, and the longest wait for an answer was 4 to 6 s.

### New since the release of 28 December

[The newest release](https://github.com/OoJae/virtax/releases/tag/v0.1.19-outlive.3) has all of this. New in it, and not yet in
[the one before](https://github.com/OoJae/virtax/releases/tag/v0.1.19-outlive.2), are two more of virtax's own repairs, in its
author's name:

- What a network card or a disk signals while the machine has that signal masked is kept until it is not (#2419 and #2435). Linux
  masks one while it moves it to another processor. Before, a signal of just that moment was lost, and the card or the disk could
  stay silent. So this is for machines with two processors or more. In the tries here with two, which move theirs ten times a
  second all the while, it never showed.
- While a server has the pool open, its processors stay out of the idle states that take long to leave (#3026). Every answer of a
  protected machine waits for the processors of other servers to wake. [virtax's docs](https://docs.virtax.dev/internals/storage)
  say that a small read of the pool took 0.53 to 0.70 ms before and 0.11 to 0.26 ms after, and that an idle server draws 40 to 70
  W more for it. How much it gives here we have not measured: [the times below](#what-it-costs) are from before it.

New in [the one of 31 December](https://github.com/OoJae/virtax/releases/tag/v0.1.19-outlive.2) was this:

- [a rehearsal](#see-that-it-would-before-it-has-to): `vx machine rehearse` has the standby take the machine over while all is well
- a machine without a standby says why, and the event of a take-over says who did it
- in the SDKs, waiting until a machine is stopped does not end while it is between two servers

And what all three have, and [the one of 28 December](https://github.com/OoJae/virtax/releases/tag/v0.1.19-outlive.0) has not:

- the way up from virtax 0.1.18, just above
- the lead of the cluster keeps away from the servers of protected machines
- faster transfers out of a machine that is made at level `continue`, and metrics for all of this
- some repairs of our own, in the disk engine, the metrics and the ingress node
- a machine whose server loses its power while it is going to sleep starts again from its disks. Before, it could stay down for
  good, or be said to sleep though its memory was gone. That code is virtax's own
- five more of virtax's own repairs, made after 0.1.18, that touch what is promised here. Each is carried over in its author's
  name. A flush is answered only after every flush that was asked before it (#2245), and covers every write that was answered
  before it (#2945): without these two, two disks that are flushed at the same time could have an answer too early, and lose that
  write if the pool's own server lost its power in the same instant. No proof here ever met it, and the two have tests that fail
  without them. A read of the pool that fails is never taken for "nothing there" (#2069). A control node gives up on a state that
  stops arriving (#2061). And a machine that is held still finishes what its processors had begun (#2686), which matters more
  here, where it is held many times a second.

## How it works

**Why it is in the core.** A flush can be held only where it is answered, which is the storage server. What a machine sends can be
held only where it leaves, which is the machine's monitor. And who goes on has to be agreed where all else about the machine is
agreed, which is the cluster's Raft log. So it is no program beside virtax, and [the diff](#how-to-read-the-diff) is large.

**What is old and what is new.** Keeping a virtual machine alive through the loss of its host is an old idea:
[Remus](https://www.usenix.org/legacy/event/nsdi08/tech/full_papers/cully/cully.pdf) did it in 2008, memory included. New here is
what virtax makes possible. The disks are already in the pool, so a disk at one instant is one number in a shared log, and no block
is sent twice. Machines from one template share its memory on the standby too. And the cluster's agreed state decides who goes on,
and from which instant: no clock and no lease does.

1. **A flush waits for the pool.** On a protected machine it is answered once the pool has everything that was written
   to that disk before it, in every layer that is still open. Machines that are not protected flush as before.
2. **One agreed change moves the machine.** `Recover` goes through Raft like every other change. It names the disk
   layers the old worker was writing, and what was last heard of that worker. An operator's is refused if the worker has
   said anything since. If the old server still answers when asked directly, it is not even proposed.
3. **The new worker closes what the old one left open.** It reads the old worker's log from the pool up to its last whole
   batch, writes one map for it to fresh places, flushes, and reports. Only then may anybody open the disk.
4. **Late writes hit nothing.** A place in the pool that the old worker might still write to is fenced: it is used for
   nothing else until that worker says that no write of its own is on the way any more, and that no connection to the pool
   was lost or made for 60 s. A server that was only frozen or cut off can wake up at any time and harm nothing.
5. **A worker that comes back asks first.** It starts, opens and routes nothing until its own copy of the agreed state
   holds a report of this very run. If its machines live elsewhere by then, it ends its old copies and forgets their disks.

### How a standby may be wrong and lose nothing

Nobody can tell a dead server from one that is only cut off. So the standby is allowed to be wrong:

1. **Every flush needs a yes.** When the pool has the data, the storage server asks the standby whether it has taken the
   machine over, and answers the guest only after a yes to a question that was asked after that. One small datagram there
   and one back.
2. **The standby stops first.** Before it asks the cluster for the machine, it stops saying yes, for good. So whatever was
   answered was in the pool before that moment, and it reads the pool after it.
3. **What the machine sends needs a yes too.** Network frames, the output of commands and the console wait in the machine's
   monitor for a yes that was asked for once they were there. So a server that is cut off but alive runs its old copy of the
   machine on, and nobody hears it: from the moment its standby begins to take over, no answer of it leaves. The frames are
   still sent by the kernel's vhost, from where the guest put them: it works on a shadow of the machine's ring, which names
   only those that may leave.
4. **The cluster picks one.** Each pair of a machine and a standby has a number of its own, which is never given again. The
   standby's `Recover` and the worker's `StandDown` both name it, and the first one agreed wins. A program that starts again
   has forgotten its promise, so its yes does not count for a pair from before.
5. **Silence only starts a question.** The worker gives up a silent standby after 0.3 s, the standby takes over from a
   silent worker after 1 s. So if only the link between the two breaks, the machine stays where it is and gets another standby.
   No clock and no lease decides who goes on. At level `continue`, where being wrong costs no restart, it is 0.15 and 0.32 s.
6. **A worker that alone lost the pool** gives its machines away too, as soon as the standby has found for 10 s that it
   reaches the pool itself. If nobody reaches the pool, nothing moves.

The questions go over UDP, port 7403 of each worker, each marked with a key made of the cluster's node key.

### How a machine goes on with its memory

At level `continue` all of the above holds, and the standby is given more than questions:

1. **The machine is cut, again and again.** A cut is a checkpoint of all of it, and has nothing to do with power. The machine
   stands still for a moment, with all its processors and devices. What is taken is one instant of all of it: the state of its
   processors and devices, how far the log of each disk goes, and the pages of memory written since the last cut, which virtax's
   kernel module lists. Then it runs on. The disks themselves are not sent: the pool has them. And of a page that is written
   again and again only what is different is sent: the worker remembers what it sent last, for up to 16 MiB of each machine's
   memory. A cut that fails makes it forget all of that, and whole pages go again.

   The next cut begins once something waits to leave the machine, its processors have nothing left to do and its disks have done
   all they were asked for, so that one cut takes along all that was answered in one go. If they are never at rest, it begins a
   tenth of a second later, or more where each cut takes long. Before that the machine runs for as long as it stood still, or for
   a tenth of a second if that was longer. A machine that says nothing is cut once a second at first, and then less and less
   often, down to every four seconds.
2. **A cut counts once it is whole.** The standby keeps its pieces apart until it has every one, and the pool has the disks
   up to the same instant. Only then it lays them over the cut before, and says so.
3. **What the machine sends waits for its cut.** Frames, output and console leave once the standby has a cut that was begun
   after they were ready. So all that anybody outside was ever told is in the standby's last cut.
4. **Which cut is the last is agreed.** A standby that begins to take over takes no further cut, and its `Recover` names the
   place in each disk's log where its last one stands. Whoever closes the disks, closes them there: memory and disks are of
   the same instant, even if the standby dies in the middle and a third worker does it.
5. **Connections come along.** A worker's network programs know of each connection to a machine through which ingress node its
   answers have to go. A cut carries those that are new. When the machine goes on, both ends still speak of the same bytes, and
   what was lost on the way is sent again by TCP itself.
6. **If only the machine's monitor dies,** its worker hands the machine to the standby at once, without any silence before.
   And a server that is back before its standby could take over asks it first: as long as the standby has the machine's memory
   and says that it goes on with it, the machine is left to it, for up to a minute.
7. **Machines from one template share it there too.** The standby has a template's memory once, however many machines of it stand
   by, and of each machine only what it wrote itself. On GitHub's runners the first of eight machines, each of which held 100 MiB
   of its template, cost the standby 461 to 541 MiB, and each one more 3 to 7 MiB. On two servers at boxd 24 machines of 512 MiB,
   with 200 MiB of their template in the memory of each, cost it 2.1 GB in all. On a real server the first of 16 such machines
   cost 614 MiB, and each one more 16 MiB.
8. **If the memory is lost, the disks are not.** A standby whose own program has started again has no memory of the machine
   any more. Then it boots from its disks, as at level `restart`, and from the same instant: nothing it answered is missing.

A pair that has not made a cut for 2 s (40 s if it is the pool that does not answer) ends by agreement. The machine goes on
without a standby, says so in `vx machine get` and in its events, and gets the next one. So it is too with what changes a
machine's shape: a live move, a point, a stop, a resize. Only a resize to more than any other worker has room for is refused.

For a server that never comes back: `vx node leave worker-1 --is-off`.

## What it does not do

- **At level `restart` memory is lost.** The machine boots again. Processes and connections do not survive.
- **At level `continue` every answer waits for a cut,** and after each cut the machine pays anew for every page of memory it
  touches. One client's answer took 13 ms and not 2, and with 16 clients at once 19 ([below](#what-it-costs)). That is too
  slow for a busy database, and for long transfers: one ran at 28 MB/s and not 400. A machine that is made at this level sends
  faster than one that is brought to it ([below](#what-it-costs)).
- **Small shapes only.** On the real servers each machine that was taken over had one processor, and the cluster two workers. On
  GitHub's runners 30 tries had a machine with two processors (200 power cuts and 612 killed monitors; one of the tries came to no
  verdict), and 11 had a third worker, where the server that took over loses its power too, before the first is back (110 power
  cuts). None of their 2,294,110 answers was lost. At boxd two machines with two processors each went through 160 resets and
  kernel panics, with the newest release, and lost none either. More processors or more workers than that nobody has tried.
- **A late write of a dead server is waited for by time.** Nothing uses its places in the pool before 60 s without a connection
  from it. So the pool's server must have written or dropped by then what came over a connection that is gone.
- **At level `continue` some things still end with the server:** connections the machine itself had opened to the outside,
  commands under way (`vx machine exec`), console sessions and tunnels, and connections that came in through the dead server's own
  address. Such a command is ended inside the machine too, as it is whenever its caller goes away: it is asked to end, and killed
  3 s later. The connections that the machine had opened carry the address of the server they left by. Sent out by way of the
  standby they would end with that one instead, and so just as often. A connection that is only just being made can be refused, if
  the machine's own queue for new ones is full at that moment and its kernel answers with SYN cookies.
- **At level `continue` a machine may have at most 4 GiB of memory,** and no net on a connected network. Otherwise `protect` says no.
  The 4 GiB are a bound that we set, not one that we ran into: whatever the machine writes between two cuts is sent while its answers
  wait, and lies in the memory of both servers until the cut is whole.
- **After a take-over there is no standby for a while:** until another worker has all of the machine's memory. With two servers
  that can only be the one that lost the machine, once it is back: about two minutes after the power cut on real servers, most of
  which they need to start. A second power cut in that time costs the memory, and no answered write. A worker that was given up as
  a standby is passed over for 2 s, and each time it happens again for twice as long, up to a minute: after many losses in a row
  on two servers that comes on top.
- **A machine that crashes by itself crashes at its standby too:** that one has the same memory.
- **A machine on its way to sleep has no standby,** until it is woken. If its server loses its power before the pool has all of
  that memory, the machine starts from its disks.
- **It has run on real servers for one night,** on three small and old ones, as the release of 28 December. What came after that
  ran only on virtual servers, on GitHub's runners and at boxd. On the real ones a machine's frames left through a real network
  card, inside a tunnel. All the other whole servers it was tried on are virtual machines themselves, on GitHub's runners and in
  boxd's cloud. The power of the pool's own server was only ever cut in the lab.
- **Everything a protected machine sends takes a trip to its standby first.** A chatty client feels that most.
- **At level `disk` a machine whose monitor crashes is stopped,** as in virtax 0.1.18, and nobody starts it again. At level
  `restart` its worker does, from its disks, and it keeps its standby. At level `continue` the standby goes on with it.
- **At level `disk` somebody has to say that the server is off.** `recover` is refused while the server answers, but if it is
  running and answers nobody, and you say that it is off, the machine runs twice until that server hears of it. The disks
  stay whole even then.
- **If both servers die, nobody takes over,** and memory is lost at every level. The machine starts from the pool on the one
  that has it, once that one is back, or elsewhere after `vx machine recover` with a word about both.
- **A machine and its standby may share a rack.** The cluster knows nothing of racks, switches and power feeds, so it cannot keep the
  two apart, and what takes both servers is the case above.
- **A machine that is made from a protected one is not protected itself,** a fork as little as one from a point, until somebody says
  so for it too.
- **A pool in a bucket was never tried.** By the code, such a machine can be protected and its flushes wait for the bucket. But there
  the storage server cannot tell when the last late write of a dead one is over, so the room of what was recovered stays taken until
  that worker leaves the cluster.
- **x86-64.** The releases are for it, and nothing was tried on arm64.
- **A restart of the machine's worker and storage server together** looks like a dead server, if it takes longer than the
  standby waits.
- **If the leading control node is on the server that dies,** one has to be elected first. At level `continue` the machine then
  ran on after 1.9 to 6.4 s, and its clients had their next answer after 2 to 8 s, or after 9 to 50 s [where the other server's
  disk was nearly full](worker/try/outlive/measured/boxd.md#the-release-of-28-december). So a control node on such a server hands
  the lead to one on a server that no protected machine is on and none has its standby on, within seconds and by itself: in
  34 of 34 tries it had left before each of the 170 power cuts. In a cluster without such a server it stays as it is.
- **A program that answers before it flushes** can still lose what it answered.
- **Machines that are not protected** can be recovered too. Then writes that were flushed may be missing, and `vx` says so.
- **A long silence of the cluster stops the writing.** A disk gets its room in the pool 64 MiB at a time, by an agreed
  change. While the control nodes cannot agree, a protected machine can write at most that much more. Then its flushes wait,
  and nothing is lost. virtax alone lets the machine write on, up to 2 GiB that no other server has.
- **There is no way back to virtax, and one way in.** A cluster of virtax 0.1.18 can become one of this fork
  ([how](#from-virtax-0118)), and one of a later virtax cannot. Once machines can be protected in it, virtax's own builds cannot
  follow what is agreed there any more.
- **A flush costs a trip to the pool and back,** and to sync a file takes more than one of them: about 5 ms in all where it was
  measured, with 0.5 ms for the way there and back.

## See it for yourself

The night on real servers, counted again from its raw logs. This needs Python 3 and nothing else, not even a clone of this
repository, and fetches 25 MB:

```sh
curl -fsSLO https://raw.githubusercontent.com/OoJae/virtax/outlive/worker/try/outlive/recount
python3 recount            # in all: 52 power cuts, 700,751 answered writes, 0 missing
python3 recount --plant    # takes one record away, and has to miss exactly that one
```

Without a server, on Linux or macOS, in some four minutes after the first build. That needs Rust, on Linux the packages that
`./setup` installs (with `sudo`), and on a Mac Xcode's command line tools. It fills `target` with about 4.5 GB, and the lab keeps
its files in `~/outlive-lab` and `/tmp/outlive-lab-UID`:

```sh
# 5,000 random histories of power cuts, recoveries, late messages and wrong operators, against the cluster's real
# rules. Then ten of the rules are broken one at a time, and each must be found.
cargo test -p virtax-cluster --test outlive -- --nocapture

# A machine and its standby, with and without its memory, through every order in which messages, checkpoints and the
# standby's take-over can come, whether the old server is dead or only not heard, with the real rules of both sides. In
# sixteen small worlds: none has more than two writes, two disks and three checkpoints, and in three of them servers also
# lose their power. Then 22 rules are broken one at a time, and each must be found.
cargo test --release -p virtax-cluster --test standby -- --nocapture

# A service on a disk that forgets what was not flushed, eleven power cuts, and a judge outside: GOOD. Then two services
# that must be CAUGHT: one that answers before it flushes, and one on a disk that lies.
worker/try/outlive/lab build
worker/try/outlive/lab prove paper paper-early paper-lies
```

On Linux, two real worker programs with their storage servers, a control node and a pool in one process. The power cut
throws away what was not synced to the worker's disk:

```sh
cargo test -p virtax-worker --bin virtax-worker two_workers::recover
cargo test -p virtax-worker --bin virtax-worker two_workers::standby
cargo test -p virtax-worker --bin virtax-worker two_workers::asked
cargo test -p virtax-worker --bin virtax-worker two_workers::continues
```

With whole servers, as virtual machines on one Linux host with nested KVM, 12 GiB of free memory and 60 GiB of free disk:

```sh
sudo apt-get install -y python3 git ssh genisoimage qemu-system-x86 build-essential   # and cargo, from rustup.rs
git clone --depth 1 https://github.com/OoJae/virtax && cd virtax
worker/try/outlive/judge --yes
```

[`judge`](worker/try/outlive/judge) goes from nothing to four verdicts. It installs virtax 0.1.18 on one set of servers and this
fork on another, with virtax's own installer. Then it cuts the power of a server ten times in each, while a client on the host
writes down every answer it gets and looks for each of them afterwards. virtax 0.1.18 has to lose some, and this fork none: ten
times with `recover` or the power coming back, ten times with a standby and not a word from anybody, and ten times at level
`continue`, where the program must never have started again. Without `--yes` it only says what the host lacks and what it would
download. On a machine with 16 processors in boxd's cloud [all of it took 48
minutes](worker/try/outlive/measured/boxd.md#the-judges-script-from-nothing), with the release of 28 December. It fetches [the
release of this fork](https://github.com/OoJae/virtax/releases/tag/v0.1.19-outlive.3), the newest one. With `OUTLIVE_RELEASE=`
before it, the script builds one from this source instead, in a server of its own. There that took 18 minutes more, and it needs
the whole history: `git fetch --unshallow`.

Without a host of your own: fork this repository, allow its workflows under "Actions" in your fork, and start "Outlive, the judge's
script" there. It does the same from nothing on one of GitHub's free runners, in about an hour. It begins on ten of them, because
only some can carry three servers.
[Here is how it went](https://github.com/OoJae/virtax/actions/workflows/outlive-judge.yml) in this one.

[`lab`](worker/try/outlive/lab) beside it has the single steps, and in `PROOFS` the longer runs: frozen servers, broken links,
both servers of a machine dead at once, power cuts in the middle of a live move, late writes, a pool that loses its own power,
one `psql` session whose transaction stays open through ten power cuts, and the control of level `continue`.
[`servers`](worker/try/outlive/servers) does the same steps with two servers that are really there, also where somebody has to
take their power at a provider's console.

## What was run, and what was not

| What | Result | The control, which has to fail |
|---|---|---|
| Random cluster histories, 1,500 steps each | [1,000,000](worker/try/outlive/measured/here.md) without a lost write or a disk that is open twice | Each of 10 broken rules is found |
| A machine and its standby, every order of events in 16 small worlds, and once in 17 larger ones | No answered write lost, no two copies that answer, memory and disks never of different instants, in up to [54.8 million worlds](worker/try/outlive/measured/here.md) | Each of 22 broken rules is found |
| Two real workers, a guest that writes and flushes all the time, one of them loses its power | No flushed block lost, with `recover` and when the power comes back | The same machine without protection: 451 to 508 flushed blocks lost in each of 5 runs |
| The same with moves, killed programs, torn files and a slow pool, at random | [60 of 60 seeds](worker/try/outlive/measured/here.md#three-machines-at-random) without a lost flush, twelve power cuts each | |
| The same two workers at level `restart`: nobody says a word after a power cut | The machine runs on the other worker 0.9 to 1.1 s after the power cut (the guest's own boot is not in it), with every flushed block | |
| A worker that is cut off but alive, one that alone loses the pool, both dead at once, stops, points, an extra disk | No flushed block lost. After the take-over the old worker answers no flush, and nothing its machine sends is heard | With flushes that do not wait for the yes: a flush answered after it, and flushed blocks lost. With frames that do not wait: the old machine is heard after the new one runs |
| The machine's monitor is killed, and again right after | It starts again on its worker with every flushed block, and keeps its standby | With that rule switched off: it stays stopped |
| A machine with a standby is put to sleep and woken, also when its standby dies meanwhile | It goes on with its memory, and nothing flushed is lost. If its own server loses its power before the pool has that memory, it starts from its disks | |
| Up to three such faults at a time, at random, and nobody helps | [1,440 rounds with 210 take-overs](worker/try/outlive/measured/here.md#three-machines-at-random) without a lost flush. Somebody outside listened, and never heard two copies | |
| A machine's frames through the vhost of a real kernel onto a tap: 50 rounds of straight, held, paused and turned back, on Linux 7.0 | Each frame arrives once and in order, and none before the standby's yes | |
| The lab without servers, eleven power cuts, and ten for each control | Nothing lost | Both bad services caught |
| **Three whole servers,** installed with virtax's own installer. Again and again one of them loses its power, is cut off or frozen, or its programs are killed, under a machine that answers a client outside, at the levels `disk` and `restart` | 54,989,652 writes answered in 891 tries with 13,011 power cuts and 1,223 other faults, **none lost** ([two logs say that 4 were](worker/try/outlive/measured/github.md#why-some-did-not-hold), and we think that the lab's judge was wrong there) | virtax 0.1.18 in the same lab, 21 tries with 210 power cuts: each took what had been answered in the last seconds. In this lab the next cut comes 11 to 13 s after the machine's first answer, so [that was nearly all of them](worker/try/outlive/measured/github.md#what-virtax-0118-loses-here), 166,040 of 167,314. (4 more tries ended before any cut.) This fork with a machine that nobody protected, but that is recovered from the pool, 26 tries with 260 power cuts: 3,988 of 7,002,578 lost |
| **The same servers at level `continue`** | 33,105,595 writes answered in 946 tries with 6,109 power cuts and 13,430 other faults, **none lost**. In the 882 tries that held, the program inside never started again, and no client had to connect again | The same with nothing held back: answers that a client had got were gone in each of 31 tries, 122,635 in all |
| **A Postgres on them,** in some of the tries above, as it is, with six clients whose transactions all append to the same few lists and read them, through ten power cuts each, at `restart` and `continue` | 1,944,645 numbers were in transactions that Postgres said it had committed, and **none was gone**. [Elle](https://github.com/jepsen-io/elle) finds one order for all transactions in 77 of 78 tries. In the other one three of them contradict each other, 10 s before the next power cut and 50 s after the last: that [fits an open report about Postgres itself](worker/try/outlive/measured/github.md#one-contradiction-in-postgres) | virtax 0.1.18, 11 tries: 14,276 of 15,936 gone in the 9 that came to this judge, and 78,549 of the 162,051 writes of the machine beside it. And where Postgres is told to allow contradictions, Elle finds them in 39 of 42 tries. In the others there was [too little to find](worker/try/outlive/measured/github.md#why-some-did-not-hold) |
| **A cluster of virtax 0.1.18 becomes one of this fork,** or an older release of this fork becomes a newer one while a machine is protected, and then ten power cuts, in 58 of the tries above | 1,552,824 writes answered, **none lost**, and no connection ended | |
| **Two real servers,** with the pool on a third one. In turn they lost their power, 26 times by hand at the provider's console and 26 times by a reset with no warning, under one to 16 machines at level `continue` | 700,751 writes answered in 52 power cuts, **none lost**. The machines ran on the other server after 0.4 to 0.9 s, 16 of them after 2.2 to 3.5 s, and after 3.5 to 4.4 s where the leading control node went down too. At level `restart` 19 more resets, 16 of them of both servers at once: none lost either. The machines had one processor each, and the cluster had two workers. [All of it](worker/try/outlive/measured/metal.md), and [the raw logs](worker/try/outlive/measured/raw.md) | virtax 0.1.18 on the same servers, two resets: [every write that was answered in the seconds before them was lost](worker/try/outlive/measured/metal.md#against-virtax-0118), 136 of 136 in the last 1.7 s and 896 of 896 in the last 11.7 s, as its documentation warns. What was answered before and after that was there. The machine was back after 88 s |
| **Two servers in boxd's cloud,** one of them reset again and again with no warning, under one to 24 machines at level `continue` | With the newest release, and two machines of two processors each: 741,626 writes answered in [141 resets in a row](worker/try/outlive/measured/boxd.md#the-newest-release-141-resets-in-a-row), **none lost**, no machine started again and no connection ended. Both ran on the other server after 0.4 to 0.6 s, and after 1.9 to 3.5 s where the leading control node went down too. In a second series, [10 kernel panics and 9 resets](worker/try/outlive/measured/boxd.md#kernel-panics-and-a-busy-postgres): 127,654 writes and 114,558 numbers committed in Postgres, none lost. With earlier builds 1,891,510 in 208 resets, none lost either. But twice a machine started again, and twice it waited for 21 and 38 s ([fixed since](worker/try/outlive/measured/boxd.md#the-leading-control-node-goes-down-with-the-server)). [All of it](worker/try/outlive/measured/boxd.md) | virtax 0.1.18 on the same two servers, five resets: [each took answered writes along](worker/try/outlive/measured/boxd.md#virtax-0118-on-the-same-two-servers), 5,932 of 13,235 in all |
| **The server that recovers the machine loses its power too,** and a third one gets it, at level `disk`: ten times, with eight servers on one of boxd's machines | 74,475 writes answered in 20 power cuts, [**none lost**](worker/try/outlive/measured/boxd.md#the-judges-script-from-nothing) | |
| **Sixty take-overs in a row at level `continue`,** `continue-often` in the lab: the monitor is killed each time, on servers that live, and the last time the power goes. All the while a program inside writes 64 MiB of memory and looks at every page of it | In 3 tries 30 million pages looked at, none from the wrong instant, in one process from the first to the last | |

The four rows from "Three whole servers" on ran on GitHub's own runners, where each server is a virtual machine. Anybody can start
"Outlive on servers" in a fork of their own, and [these are the
runs](https://github.com/OoJae/virtax/actions/workflows/outlive-servers.yml) of this one. [Every try is in this
table](worker/try/outlive/measured/github.md), with its log, and what went wrong where one did not hold. On the way here 101 of
1,935 tries did not, 27 of them because we called them off. That is without the controls. Without them too, and with [the newest
build](worker/try/outlive/measured/github.md#the-newest-build-alone), `300e6cd5`, which is the newest release too, 344 of 346 did,
over 53 proofs, with 2,810 power cuts, 4,508 other faults and 14,798,676 answers. For the other two the lab got no image from
Docker Hub, before there was a machine: [the page says more](worker/try/outlive/measured/github.md#why-some-did-not-hold). Both
controls lost answers in each of their 16 tries.

### What it costs

Times were measured on the real servers: small ones from 2017, with one Intel processor of 4 cores, 32 GiB and SATA disks, and
0.5 ms from one to the other and back. The pool was one disk of the third, over NVMe/TCP. Each number is the middle one of five
rounds, in which the levels took turns.

How long an answer took, which is a small write that is flushed, in milliseconds: in the middle, and what nine in ten stayed
under. The machine has one processor and 512 MiB, and each client waits 50 ms before its next write:

| Clients at once | no protection | `disk` | `restart` | `continue` |
|---|---|---|---|---|
| 1 | 1.9, 2.1 | 6.5, 7.2 | 8.1, 8.9 | 12.9, 14.2 |
| 4 | 2.2, 2.4 | 7.1, 8.7 | 8.7, 10.4 | 14.0, 18.0 |
| 16 | 2.3, 2.9 | 6.7, 9.2 | 8.3, 10.5 | 18.9, 20.8 |

And a busy database: Postgres 17 as it is, in a machine of the same size, with `pgbench` at scale 10 and clients that never pause.
Transactions a second, and how long one took:

| | no protection | `disk` | `restart` | `continue` |
|---|---|---|---|---|
| TPC-B-like, 1 client | 609, 1.6 ms | 315, 3.2 ms | 96, 10 ms | 19, 51 ms |
| TPC-B-like, 4 clients | 1,322, 3.0 ms | 1,034, 3.9 ms | 905, 4.4 ms | 52, 76 ms |
| TPC-B-like, 16 clients | 1,334, 12 ms | 1,157, 14 ms | 1,177, 14 ms | 94, 171 ms |
| only reading, 1 client | 3,843, 0.3 ms | 4,097, 0.2 ms | 848, 1.2 ms | 135, 7.4 ms |
| only reading, 4 clients | 9,853, 0.4 ms | 9,786, 0.4 ms | 8,930, 0.4 ms | 363, 11 ms |
| only reading, 16 clients | 9,893, 1.6 ms | 9,878, 1.6 ms | 9,243, 1.7 ms | 705, 23 ms |

So a database that has to be fast belongs at level `restart`, and is better off there with many clients than with one. A single
client that never pauses lost 84 % of its speed there, because each answer waits for a word from the standby before the next
question can come. With four clients it was 32 %, and with 16 it was 12 %. At level `continue` one that is
never at rest does a tenth of its work or less, a single one a thirtieth. A machine that waits most of the time hardly feels it: an
answer takes 13 ms and not 2.

Why it costs that much:

- At `continue` each question and its answer take a cut of their own, 7.4 ms with one client. A TPC-B-like transaction is seven of
  them, and seven times 7.4 ms is the 51 ms in the table.
- A tenth of the 7.4 ms is that the machine pays anew for each page it touches after a cut: 2 µs each, and about 390 pages where it
  only reads. The rest is the cut itself, some 2 ms of standing still, and that the machine then runs for as long before the next.
  With 4 and 16 clients at once it is 11 and 23 ms and no longer 7.4, and what is added must be mostly those pages, which are listed
  and copied too. That is what the times say: the parts were measured with one client.
- At `restart` one client loses far more than several do, and probably because the servers' processors fall asleep while it waits.
  That we did not measure either.
- A machine that is never at rest, because a program in it computes all the time, waits longer still: its cut begins after a tenth
  of a second, so an answer takes 100 ms or more. The table has no row for that.

One long transfer over one connection, 512 MB through `psql`, out of a machine with two processors and into it, in MB/s, three
rounds:

| | no protection | `disk` | `restart` | `continue` |
|---|---|---|---|---|
| out of the machine | 398 | 392 | 399 | 28 |
| into it | 119 | 119 | 111 | 34 |

That machine was brought to level `continue` while it ran. Linux lets a connection have only a little in the network device at
once, and there it lies until the next cut lets it go. A machine from an image that is made at this level is told at its start to
count that otherwise, and keeps on sending meanwhile. That came after the night on the real servers and was measured only on GitHub's
slow runners. There such a machine sent 0.4 to 0.5 MiB/s, one that was brought to the level 0.1, and one without protection
16 to 17.

Without protection it is as fast as virtax 0.1.18, as far as that can be measured there. Both were installed in turns on the same
servers. An answer took 1.9, 2.0 and 2.2 ms with 1, 4 and 16 clients at once, with either of them. TPC-B-like transactions came to
629, 1,379 and 1,292 a second, and to 635, 1,404 and 1,271 with virtax 0.1.18 ([all of
it](worker/try/outlive/measured/metal.md#against-virtax-0118)). The same was measured at boxd, two levels deep and [with ten
rounds each](worker/try/outlive/measured/boxd.md#without-protection-against-virtax-0118): there too what differs is less than what
lies between one round and the next, and [each level cost more](worker/try/outlive/measured/boxd.md#how-long-an-answer-takes).

On GitHub's runners each server is a virtual machine on a virtual machine, so what runs in it is three levels deep and slow. With
the newest build, in 190 power cuts at level `restart`, the standby had the machine started after 1.1 to 1.8 s. The rest is its
own boot: it answered again after 14 to 33 s in the middle of each proof, and after 41 s at worst. At level `continue` clients had
their next answer after 1.4 to 2.1 s in the middle of each proof with a fault, and after 4.3 s at worst. With eight machines at
once on such a runner it was 6 s, and 8 at worst.

It takes a runner with an Intel processor. On GitHub's AMD ones the same machine is up to hundreds of times slower, and on those
under Microsoft's hypervisor machines crash by themselves, with virtax 0.1.18 as with this fork. So nothing is tried on either.

The rest ran on one Mac, where the machine's monitor and guest, the kernel module and the network are the tests' stand-ins, except
for the frames on a tap. Those, and most of the rest again, run on Linux with each push:
[Actions](https://github.com/OoJae/virtax/actions/workflows/outlive.yml).

## How to read the diff

Against virtax 0.1.18 it is 453 files with 79,955 new lines and 1,533 that went, in 259 commits, counted at the newest release,
commit `300e6cd54`. About half of the new lines are tests in files of their own. GitHub shows at most 300 files of a comparison,
so read it in a clone that has the history:

```sh
git clone https://github.com/OoJae/virtax && cd virtax    # in a clone made with --depth 1: git fetch --unshallow
base=0f4ed9dccf6d9d2bd8edb43688d1fee419f07a7d             # virtax v0.1.18
git diff --stat $base                                     # all of it, file by file
git diff $base -- worker/pair worker/asks                 # one part of it, as in the table
```

| Part | Files | New lines | Lines that went | What it is |
|---|---|---|---|---|
| `worker/pair` `worker/asks` | 18 | 3,160 | 0 | The rules between a worker and a standby, and the questions between them |
| `cluster` | 83 | 16,074 | 177 | What is agreed: who may write what, who goes on, and all orders of events as tests |
| `worker/bin` | 74 | 16,104 | 553 | The worker: cuts, standbys, taking over, coming back |
| `worker/storage` | 62 | 15,257 | 256 | The storage server: flushes that wait, disks closed at one place in their log |
| `worker/vmm` | 47 | 4,910 | 234 | The machine's monitor: one instant of it, and what it sends held back |
| `control` | 35 | 4,542 | 56 | The control node: who gets which standby, `recover`, the lead, the way up from 0.1.18 |
| `sdk` `cli` `console` | 54 | 4,275 | 124 | Both SDKs, `vx` and the web console |
| `worker/try/outlive` `.github` | 40 | 13,081 | 0 | The lab, the judge, the workflows and the pages with what was measured |
| all the rest | 37 | 1,838 | 108 | Networks and ingress, the installer, metrics, this page, and small things |

Eight files, in this order. The first three are 417 lines and hold the argument:

1. [`worker/pair/src/lib.rs`](worker/pair/src/lib.rs): the two promises between a worker and a standby, in words.
2. [`worker/pair/src/gate.rs`](worker/pair/src/gate.rs): the worker's side. Nothing leaves without a yes that was asked for after
   it was ready.
3. [`worker/pair/src/witness.rs`](worker/pair/src/witness.rs): the standby's side. Once it has begun to take over it never says
   yes again.
4. [`cluster/src/apply/recover.rs`](cluster/src/apply/recover.rs), 1,123 lines: what is agreed when a machine changes its server.
5. [`worker/bin/src/work/cuts.rs`](worker/bin/src/work/cuts.rs), 1,406 lines: the cuts on both workers, from the first to the
   take-over.
6. [`worker/vmm/src/orders.rs`](worker/vmm/src/orders.rs), there `cut`: one instant of a machine.
7. [`worker/storage/src/engine/lost.rs`](worker/storage/src/engine/lost.rs), 819 lines: how a dead server's disk is closed at one
   place.
8. [`cluster/tests/standby/walk.rs`](cluster/tests/standby/walk.rs), 1,530 lines: every order in which all of that can happen.

## Where to look

Level `continue` is mostly in these:

| Part | Where |
|---|---|
| The cuts, on both workers, from the first to the take-over | [`worker/bin/src/work/cuts.rs`](worker/bin/src/work/cuts.rs) |
| One instant of a machine in its monitor, and what waits for which cut | `cut` in [`worker/vmm/src/orders.rs`](worker/vmm/src/orders.rs), [`outlet.rs`](worker/vmm/src/outlet.rs) |
| Its connections | [`worker/bin/src/work/connected.rs`](worker/bin/src/work/connected.rs) |
| That no checkpoint of a disk goes past the standby's last cut, and that a lost disk is closed there | `checkpoints_to` in [`worker/storage/src/engine/layer.rs`](worker/storage/src/engine/layer.rs), [`lost.rs`](worker/storage/src/engine/lost.rs), and their [tests](worker/storage/tests/engine/cuts.rs) |
| Every order of cuts, yeses and power cuts | [`cluster/tests/standby/walk.rs`](cluster/tests/standby/walk.rs) |

And all the rest:

| Part | Where |
|---|---|
| The rules: who may write what, after what | [`cluster/src/apply/recover.rs`](cluster/src/apply/recover.rs), [`holder.rs`](cluster/src/apply/holder.rs), [`fences.rs`](cluster/src/state/fences.rs) |
| The messages, with what each one promises | [`recovery.proto`](cluster/proto/virtax/cluster/recovery.proto) |
| The random histories | [`cluster/tests/outlive`](cluster/tests/outlive) |
| Closing a lost disk | [`worker/storage/src/engine/lost.rs`](worker/storage/src/engine/lost.rs) |
| What the worker does, and in which order | [`worker/bin/src/work/lost.rs`](worker/bin/src/work/lost.rs) |
| Asking the old server, and the operator's word | [`control/bin/src/recover.rs`](control/bin/src/recover.rs) |
| The rules between a worker and a standby: the gate, the witness, silence | [`worker/pair`](worker/pair/src/lib.rs) |
| Every order of events, with those rules and the cluster's | [`cluster/tests/standby.rs`](cluster/tests/standby.rs) |
| Where a flush, and all that a machine sends, waits for the yes | [`worker/asks/src/gates.rs`](worker/asks/src/gates.rs) |
| How the monitor holds back what its machine sends | [`worker/vmm/src/outlet.rs`](worker/vmm/src/outlet.rs), and for frames [`apart.rs`](worker/vmm/src/vm/virtio/apart.rs) and [`held.rs`](worker/vmm/src/vm/virtio/held.rs) |
| What a worker does for its standbys, and as one | [`worker/bin/src/standby.rs`](worker/bin/src/standby.rs) |
| Who gets which standby | [`control/bin/src/protect.rs`](control/bin/src/protect.rs) |
| Which control node leads, so that a server's death does not take the lead along | [`control/bin/src/lead.rs`](control/bin/src/lead.rs), [`answering.rs`](cluster/src/raft/network/answering.rs) |
| From virtax's rules to these, for good | [`control/bin/src/cross.rs`](control/bin/src/cross.rs), [`cluster/src/rules.rs`](cluster/src/rules.rs) |
| Metrics: machines by level and whether it holds, how long cuts take and are waited for, what goes to the standbys | [`metrics.rs`](cluster/src/raft/metrics.rs), [`metered.rs`](worker/bin/src/metered.rs), and a row in the [overview dashboard](monitoring/dashboards/virtax-overview.json) |
| Both SDKs: `protect`, `recover`, and waiting for them | [`sdk/rust/src/machines.rs`](sdk/rust/src/machines.rs), [`sdk/typescript/src/machine.ts`](sdk/typescript/src/machine.ts), and an [example](sdk/typescript/examples/protect.ts) |
| The web console: protecting a machine, recovering one, and what became of it | [`protect.tsx`](console/spa/src/console/machines/protect.tsx), [`recover.tsx`](console/spa/src/console/machines/recover.tsx) |

The lab in `worker/try/outlive` and the crates [`worker/pair`](worker/pair) and [`worker/asks`](worker/asks) are Apache-2.0.
Everything else is under virtax's own [licences](#license). Like virtax, this fork sends virtax's usage reports.

<br>

<a name="virtax"></a>

![Virtax](.github/assets/virtax-logo-light.png#gh-light-mode-only)
![Virtax](.github/assets/virtax-logo-dark.png#gh-dark-mode-only)

<p align="center">
  Virtax is a source-available, fully integrated, and performance focused virtualization platform, built to be built on.<br>
  Fast microVMs, orchestration across nodes, storage and network management, all under a unified, easy to use API.
</p>

<p align="center">
  <b>Free for individuals, homelabs, non-profits and companies under 25 people and $10M revenue.</b><br>
  Build your product on it. Once it makes you significant money, you buy a license.
</p>

<p align="center">
  <a href="#install"><b>Install</b></a> ·
  <a href="#an-example">Example</a> ·
  <a href="https://docs.virtax.dev">Docs</a> ·
  <a href="#more-examples">SDK examples</a> ·
  <a href="#license">License</a> ·
  <a href="https://discord.gg/ka46ermEUB">Discord</a>
</p>

<br>

## Why

Virtualization workloads are changing. It is no longer about running a few dozen virtual machines with no idea what runs inside them. It is about running the same kind of machine at huge scale: hundreds of thousands of CI jobs, AI sandboxes or game servers. You control what runs inside, and you want to own the compute layer too, usually for a multi-tenant product.

Modern microVM hypervisors such as [Firecracker](https://github.com/firecracker-microvm/firecracker) fit these workloads well. What they lack is the infrastructure around them that traditional virtualization platforms such as [ESXi](https://www.vmware.com/products/cloud-infrastructure/vsphere) provide: orchestration, integrated storage and networking, live migration and backups.

That is why we built Virtax: a general-purpose virtualization platform for microVM workloads. It brings copy-on-write primitives for storage and memory, a clean network abstraction, and orchestration across bare-metal machines.

## What is Virtax?

Virtax is a virtualization platform, purpose-built for running thousands of machines at the same time, all started from a template: sandboxes, AI agents, CI jobs, or whatever you build on top. A template is a snapshot of a running machine, so every new machine starts already booted and set up. Compute, storage and network are one system behind one API. Virtax runs workloads in copy-on-write virtual machines, from microVMs that start straight from an OCI image to full virtual machines with [UEFI boot](https://github.com/cloud-hypervisor/edk2). It combines the speed and efficiency of microVMs with built-in orchestration: live migration, placement and detached storage.

## Overview

The main components of Virtax are a virtual machine monitor (VMM), written in Rust on the Linux Kernel Virtual Machine (KVM), and the platform around it: a control plane that places machines across your servers, storage for disks and memory on shared block storage, an S3 bucket or a Google zonal bucket, a network, and ingress. Virtax has a [zero-compromise](#zero-compromise) design. It does not trade performance for live migration, for placement on any server, or for storage that is detached from compute. Memory and disks are copy-on-write by default (memory through a kernel module of our own), and a machine's state lives in the shared storage, so no machine is tied to the server it runs on. This is what makes a clone of a running machine usable in a fraction of a second, lets a machine hibernate and wake on another server, and lets it move while it runs. Virtax is made to be built on. Everything is one API and four things you make with it: machines, disks, networks and points (snapshots of a running machine). The product, the tenant model and the billing on top are yours.

Virtax is built by [Boxd](https://boxd.sh), from the technology that runs its sandboxes. Its source is public; see [License](#license).

## Zero compromise

Workloads now range from a few long-lived servers to thousands of short-lived machines that start in bursts and run in parallel. **Zero compromise means everything a modern workload needs, in one system**: the virtualization of a modern hypervisor and the orchestration of a full platform.

- **Full virtualization platforms ([ESXi](https://www.vmware.com/products/cloud-infrastructure/vsphere), [Proxmox](https://www.proxmox.com/en/products/proxmox-virtual-environment/overview), [OpenStack](https://www.openstack.org/)).** ESXi became the standard because it is a whole platform: install it on a server and you get virtual machines through an API, with storage and network included. But these platforms were built for a company's long-lived servers. A new VM takes seconds, and a running VM cannot be forked with its memory onto another server.
- **Modern hypervisors ([Firecracker](https://github.com/firecracker-microvm/firecracker), [Cloud Hypervisor](https://github.com/cloud-hypervisor/cloud-hypervisor)).** They made the VM itself fast: it starts in a fraction of a second and can be snapshotted with its memory. But each is one process that runs one VM on one host. Placement, shared storage, the network between hosts and everything else a cluster needs is yours to build.
- **Virtax.** Both in one system: our own modern hypervisor, inside a full platform. Memory and disks are copy-on-write, a machine live-migrates and can be placed on any server, storage is detached from compute, and none of that is paid for in performance. It is optimized for overprovisioning.

## Performance

Measured on build `e446862e` in December 2026, on two workers with AMD EPYC processors, by the test suite in `worker/try/nightly`: a machine made from an OCI image runs its first command 0.69 s after the call, and one started from a point 0.09 s after. Hibernating takes 0.16 s and waking 0.09 s. A live move holds the machine still for 31 ms at the median and 55 ms at p99, over 390 moves under load. An fsync from inside a machine returns in 0.08 ms. [Performance](https://docs.virtax.dev/internals/performance) says how each figure is measured, on what, and what it means.

## The four primitives

Everything on Virtax is made from four components, we like to call the virtax primitives. Understand them and you understand the whole system.

![The four primitives of Virtax: machine, disk, network and point](.github/assets/primitives-light.png#gh-light-mode-only)
![The four primitives of Virtax: machine, disk, network and point](.github/assets/primitives-dark.png#gh-dark-mode-only)

| Primitive | What it is | What you do with it |
|---|---|---|
| **Machine** | A KVM virtual machine on our own VMM in Rust. It starts from an OCI image like a container, or boots its own operating system through UEFI. Its disks live in shared storage, so it is not tied to the server it runs on. | create, start, stop, pause, resume, hibernate, wake, move, resize, plug and unplug devices, capture |
| **Disk** | Block storage that exists on its own and outlives its machine. It is copy-on-write: a copy takes no time and no space until something writes to it. | create (empty, from an OCI image or from a URL), copy, grow, pin to every server, remove |
| **Network** | A private network for a set of machines: they reach each other, and nothing on another network reaches them. eBPF programs on every server enforce it, with no bridges and no VLAN per network. | create, remove; a machine joins through a net, with its own address and egress rules |
| **Point** | A machine at one instant: memory, processors, devices and disks. Taking one copies nothing, because memory is copy-on-write too, through our own kernel module. Machines started from it share its memory, so a clone is usable in 0.27 s. | capture from a machine; start new machines from it on any server; pin it to every server so they start without reading the pool |

Together: capture a machine to snapshot it, start machines from the point to fork it, keep the point as a template, and start from an older point to roll back.

## Install

Install `vx`, the command line, on Linux or macOS:

```sh
curl -fsSL https://storage.googleapis.com/virtax-releases/install-vx.sh | sh
```

To run Virtax on your own servers, `virtax-install` sets up the whole cluster over SSH from one file that describes it. [Install a cluster](https://docs.virtax.dev/setup/install) walks through it, from what the servers need to the first `vx node list`.

## The parts

![How the parts of Virtax fit together: control nodes, workers with their machines, ingress, and the shared storage pool](.github/assets/parts-light.png#gh-light-mode-only)
![How the parts of Virtax fit together: control nodes, workers with their machines, ingress, and the shared storage pool](.github/assets/parts-dark.png#gh-dark-mode-only)

**Control nodes** hold the cluster's state and serve the API. They agree on every change before anything acts on it. With three of them the cluster keeps working while one is down, and with five while two are.

**Workers** run the machines. Each worker has a virtual machine monitor per machine, a storage server that serves the machines' disks from the pool, and a network that gives every machine its addresses.

**Ingress nodes** are where the outside reaches the cluster. They hold the public addresses, and they send what arrives to the right machine: public ports, SSH gateways, and hosts reached by a name in DNS, with certificates the cluster gets and renews.

**The console** is a web page served beside every control node. You sign in with your organization's identity provider and see and change everything the API offers.

**`vx`** is the command line. Every command maps to one operation of the API.

**`virtax-install`** sets up a cluster on your servers over SSH from one file that describes it, and upgrades it one node at a time.

**The SDKs** are a TypeScript library, the npm package `virtax`, and a Rust crate, the crate `virtax` on crates.io, for programs that make and manage machines.

## An example

Install `vx`, and sign in once. `vx login` shows a code, and you approve it in the console:

```text
$ curl -fsSL https://storage.googleapis.com/virtax-releases/install-vx.sh | sh
$ vx login --api https://api.example.com
```

Make a network, and a disk from an image. The command answers at once, and the disk is ready when the image has been fetched and turned into a block device:

```text
$ vx network create --name web
  ID: net_7c1e5a90b2d44f0e8a31
Name: web

$ vx disk from-image docker.io/library/busybox:1.37 --name web-boot
   ID: dsk_0b9f37c2e15a4d6b9e70
 Name: web-boot
 Size: 0 B
State: making

$ vx disk wait dsk_0b9f37c2e15a4d6b9e70
The disk dsk_0b9f37c2e15a4d6b9e70 is ready.
```

Start a machine from the disk, with two processors, 2 GiB of memory and a net on the network. The words after `--` are the command it runs, in place of the image's:

```text
$ vx machine create dsk_0b9f37c2e15a4d6b9e70 --name web-1 --cpus 2 --memory 2G \
    --net eth0=net_7c1e5a90b2d44f0e8a31 -- httpd -f -p 8080
        ID: mch_4e2d81f6a09c4b37d512
      Name: web-1
      Kind: oci
     Phase: stopped → running
    Worker: worker-2
Processors: 2 of at most 2
    Memory: 2 GiB of at most 2 GiB
   Devices: boot  block  dsk_0b9f37c2e15a4d6b9e70
            eth0  net  net_7c1e5a90b2d44f0e8a31  10.64.0.2  out: everything
   Command: httpd -f -p 8080
 Variables: PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
```

The answer comes as soon as the cluster has placed the machine. A moment later its worker has booted it and the command runs, and `vx machine get` shows `Phase: running`. Init gives the machine its name as its host name:

```text
$ vx machine exec mch_4e2d81f6a09c4b37d512 -- hostname
web-1
```

Take a point of it while it runs. The machine is held still for an instant and runs on. The point is ready once its memory and disks are in the pool:

```text
$ vx machine capture mch_4e2d81f6a09c4b37d512 --name web-1-ready
        ID: pnt_a83c0e6d27f14b59c6e2
      Name: web-1-ready
   Machine: mch_4e2d81f6a09c4b37d512
     Ready: no
      Kind: oci
Processors: 2
    Memory: 2 GiB
     Disks: boot  dsk_5d10fa7c93e24c08b1a6

$ vx point wait pnt_a83c0e6d27f14b59c6e2
The point pnt_a83c0e6d27f14b59c6e2 is ready.
```

A machine started from the point needs a boot disk of its own, a copy of the point's. It carries on where `web-1` was, with `httpd` already running, on whichever worker has room:

```text
$ vx disk copy dsk_5d10fa7c93e24c08b1a6 --name web-2-boot
       ID: dsk_e7b2c4198a3f4d60b5c9
     Name: web-2-boot
     Size: 10 GiB
    State: ready
    Image: docker.io/library/busybox:1.37
  Command: sh
Variables: PATH

$ vx machine create dsk_e7b2c4198a3f4d60b5c9 --point pnt_a83c0e6d27f14b59c6e2 --name web-2 \
    --net eth0=net_7c1e5a90b2d44f0e8a31
```

`web-2` gets an address of its own on the network. [Points](https://docs.virtax.dev/concepts/points) says what else a machine from a point keeps and what changes.

## More examples

The SDKs come with short programs for the things people build most:

- [Fork a running machine](sdk/typescript/examples/fork.ts) ([Rust](sdk/rust/examples/fork.rs))
- [A template for every new machine](sdk/typescript/examples/template.ts)
- [Roll back to an earlier point](sdk/typescript/examples/rollback.ts)
- [Hibernate and wake](sdk/typescript/examples/hibernate.ts) ([Rust](sdk/rust/examples/hibernate.rs))
- [Resize, plug in a disk, move to another worker](sdk/typescript/examples/operate.ts) ([Rust](sdk/rust/examples/operate.rs))
- [Reach a machine from the outside](sdk/typescript/examples/ingress.ts) ([Rust](sdk/rust/examples/ingress.rs))
- [A fresh machine with a network and a data disk](sdk/typescript/examples/fresh-machine.ts) ([Rust](sdk/rust/examples/fresh_machine.rs))

## The programs

| Program | Where it runs | Directory |
|---|---|---|
| `virtax-control` | every control node | `control/` |
| `virtax-console` | beside every control node | `console/` |
| `virtax-worker` | every worker, with `virtax-storage` and one `virtax-vmm` per machine | `worker/` |
| `virtax-ingress` | every ingress node | `ingress/` |
| `virtax-init` | inside every oci machine, on virtax's own kernel | `guest/` |
| `vx` | your computer | `cli/` |
| `virtax-install` | your computer | `installer/` |
| `virtax` on npm | your programs | `sdk/typescript/` |
| `virtax` on crates.io | your Rust programs | `sdk/rust/` |

Every node runs Linux on x86-64 or arm64, and one cluster can have workers of both: a Debian-based distribution such as Ubuntu 24.04 or later or Debian 13, Fedora 43 or later, or RHEL 10 and its rebuilds on a newer kernel than their own 6.12. Workers need KVM and a kernel of 6.17 or later, which DKMS builds virtax's host module for. Every node, and the computer `vx` and `virtax-install` run on, needs the GNU C library 2.34 or later (Ubuntu 22.04, Debian 12 and later); `up` refuses a node with an older one. On 2.34 to 2.38, `virtax-worker`, `virtax-ingress` and `vx` print "weak version \`GLIBC_2.39' not found" when they start: it is harmless, and names a function they use only where the library has it. [Install a cluster](https://docs.virtax.dev/setup/install) says how to set up a cluster from a release. To build everything from this repository on Ubuntu 24.04, run `./setup` once to install what the build needs, then `./check`, which builds every program and runs its tests.

## Documentation

The documentation at [docs.virtax.dev](https://docs.virtax.dev) explains each part in more detail:

- [Overview](https://docs.virtax.dev)
- [Machines](https://docs.virtax.dev/concepts/machines)
- [Disks](https://docs.virtax.dev/concepts/disks)
- [Networks](https://docs.virtax.dev/concepts/networks)
- [Points, hibernation and moving](https://docs.virtax.dev/concepts/points)
- [Reaching machines from the outside](https://docs.virtax.dev/concepts/reaching-machines)
- [Running a cluster](https://docs.virtax.dev/setup/workers)
- [vx](https://docs.virtax.dev/reference/vx) and the [TypeScript SDK](https://docs.virtax.dev/reference/typescript-sdk)
- [Install a cluster](https://docs.virtax.dev/setup/install)
- [Monitoring](https://docs.virtax.dev/setup/monitoring)
- [How it works inside](https://docs.virtax.dev/internals/cluster-state)

## What we are working on next

**Making Virtax easier to self-host**

- Installer support for cloud providers, starting with GCP and AWS
- More storage integrations: our own simple distributed block storage with RDMA support (source coming soon)
- IPv6 for machines
- More host distributions: Secure Boot, and kernels built with clang

**Making Virtax easier to extend**

- Simpler configuration for custom Linux kernels and inits on OCI machines
- More examples of how the SDK and the host and guest services work
- More integration points: eBPF programs, plugins for placement, custom API endpoints, metering, and many other places
- Virtax Apps: install them in a cluster and let your team use higher abstractions on top of the same compute layer, such as managed databases, managed Kubernetes and AI sandboxes

**Making Virtax safer**

- Hardening: a sandbox around each machine's VMM and an identity for every node
- RBAC and identity management

**Making Virtax run on more hardware**

- GPU virtualization with live migration support

**Making Virtax faster**

- Performance work is always ongoing: faster wakes and moves, and larger clusters

**Making Virtax available to everyone**

- Windows support for the `vx` CLI
- A Python SDK

## Community

Questions, ideas, or something you built on Virtax: join us in #virtax on the [boxd Discord](https://discord.gg/ka46ermEUB). Bugs and feature requests go to [GitHub issues](https://github.com/boxd-sh/virtax/issues).

## License

**Build on Virtax.** Use it for anything: at home, for research, at a non-profit, or as the base of your own product. It is free until you make significant money with it, meaning your company has 25 or more people or $10M or more in revenue. Then you buy a commercial license, and that pays for the work on Virtax.

**Your code is yours.** What you build against the SDKs, CLI and API is yours, under any license you choose. The SDKs, CLI and API themselves are open source (Apache-2.0).

### Can I...

<table>
  <tr><td>run it at home, in a homelab or for research?</td><td>Yes</td></tr>
  <tr><td>run it at a non-profit, school or government institution?</td><td>Yes</td></tr>
  <tr><td>run it in production at a company under 25 people and $10M revenue?</td><td>Yes</td></tr>
  <tr><td>build and sell my own product on top of it?</td><td>Yes. Your code is yours.</td></tr>
  <tr><td>try it out at a larger company?</td><td>Yes, for 30 days, not in production</td></tr>
  <tr><td>run it at a larger company, also for internal use?</td><td>With a <a href="https://virtax.dev/register">commercial license</a></td></tr>
  <tr><td>fork it and change it?</td><td>Yes. The fork keeps this license.</td></tr>
</table>

People and revenue count for your whole group of companies together, and people include employees and contractors.

### Our commitments

- Your cluster runs without a license key, and never stops for lack of one.
- Once a release is out, its license stays, as long as you keep to its terms. A license change only applies to later releases.
- License changes are announced at least 6 months in advance.
- If your company grows past 25 people or $10M revenue, you have 6 months to get a commercial license.
- If Boxd publishes no new release, or sells no commercial license, for 9 months in a row, the core of the last release also becomes Apache-2.0. The kernel modules and eBPF programs stay GPL-2.0-only.

### The licenses in detail

- **SDKs, CLI and APIs:** [Apache-2.0](LICENSES/Apache-2.0.txt), open source.
- **Virtax core:** source-available under the [PolyForm Noncommercial License 1.0.0](https://polyformproject.org/licenses/noncommercial/1.0.0), with the [Virtax Small Company Exception](LICENSES/LicenseRef-Virtax-Small-Company-Exception.md).
- **Kernel modules and eBPF programs:** [GPL-2.0-only](LICENSES/GPL-2.0-only.txt).

This is a summary. The license texts in [LICENSES](LICENSES/) are what apply, and [LICENSE](LICENSE) says which part of the repository is under which.

