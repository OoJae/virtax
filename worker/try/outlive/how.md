# How Outlive works

[The README](../../../README.md#how-it-works) has the short form, [how to read the diff](reading.md) says where each part is in
the source, and [the limits](limits.md) what it does not do.

**Why it is in the core.** A flush can be held only where it is answered, in the storage server. All that a machine sends leaves
by devices of its monitor, so it is held there. And who goes on has to be agreed where all else about the machine is, in the
cluster's Raft log.

**What is old and what is new.** Keeping a virtual machine alive through the loss of its host is an old idea:
[Remus](https://www.usenix.org/legacy/event/nsdi08/tech/full_papers/cully/cully.pdf) did it in 2008, memory included. What virtax
makes simple: the disks are already in the pool, so a disk at one instant is one place in that disk's log there, and no block of
it goes to the standby. And the cluster's agreed state decides who goes on, and from which instant: no clock and no lease does.

## The disks: every level

1. **A flush waits for the pool.** On a protected machine it is answered once the pool has everything written to that disk before
   it, in every layer that is still open. Machines without protection flush as before.
2. **One agreed change moves the machine.** `Recover` goes through Raft like every other change. An operator's names the newest
   layer of each disk that the old worker had, and what was last heard of that worker. It is refused if the worker has said
   anything since, and not even proposed if the old server still answers when asked directly. A standby's names its pair instead
   (below).
3. **The new worker closes what the old one left open.** It reads the log of each open layer from the pool up to its last whole
   batch, or, where a standby goes on with the memory, up to its last checkpoint. It writes one map for it to fresh places,
   flushes, and reports. Only then may anybody open the disk.
4. **Late writes hit nothing.** A place in the pool that the old worker might still write to is fenced. It is used for nothing
   else until that worker says that no write of its own is on the way, and that no connection to the pool was lost or made for
   60 s, or until somebody takes it out of the cluster for good (`vx node leave NAME --is-off`). So a server that was frozen or
   cut off can wake up and harm no disk, unless somebody took it out. At level `disk` its old copy of the machine answers until it
   hears of the recovery, and what it answers is lost: so there [somebody has to say](limits.md#what-somebody-has-to-say) that the
   server is off.
5. **A worker that comes back asks first.** It starts, opens and routes nothing until its own copy of the agreed state holds a
   report of this very run. If its machines live elsewhere by then, it ends its old copies and forgets their disks.

## A standby that may be wrong: levels `restart` and `continue`

Nobody can tell a dead server from one that is only cut off. So the standby is allowed to be wrong:

1. **Every flush needs a yes.** When the pool has the data, the storage server asks the standby whether the answer may go, and
   answers the guest only after a yes to a question that was asked after that. One small datagram there and one back.
2. **The standby stops first.** It says yes until it begins to take the machine over, and never after that. Only then does it ask
   the cluster for the machine, and read the pool. So whatever was answered was in the pool before it looked there.
3. **What the machine sends needs a yes too.** Network frames, the output of commands and the console wait in the monitor for a
   yes that was asked for once they were there. So a server that is cut off but alive runs its old copy of the machine on, and
   nobody hears it: once the standby has begun to take over, no new yes comes. What had its yes before may still leave late, and
   harms nothing: each write that was answered by then is in the pool that the standby reads. A frame waits as a copy, outside the
   machine's memory, so what leaves is what the machine had sent, whatever it wrote there since.
4. **The cluster picks one.** Each pair of a machine and a standby has a number of its own, which is never given again. The
   standby's `Recover` and the worker's `StandDown` both name it, and the first one agreed wins. A program that starts again has
   forgotten its promise, so its yes does not count for a pair from before.
5. **Silence only starts a question.** The worker gives up a silent standby after 0.3 s, the standby takes over from a silent
   worker after 1 s. So if only the link between the two breaks, the machine stays where it is and gets another standby, or with
   two workers the same one again once the link is back. At level `continue`, where being wrong costs no restart, it is 0.15 and
   0.32 s.
6. **A worker that alone lost the pool** gives its machines away too, once something written there has waited for it too long and
   the standby has found that it reaches the pool itself. So does one whose storage server is gone while its other programs live.
   If nobody reaches the pool, or it is full, nothing moves for that.

Questions and answers go over UDP, port 7403 of each worker. Each carries a mark (HMAC-SHA256) made with a key that comes from the
cluster's node key.

## A machine that goes on with its memory: level `continue`

At level `continue` flushes wait for a yes as above. For what the machine sends, the standby's word that it has a checkpoint takes
the place of the yes.

1. **The machine is checkpointed, again and again.** A checkpoint, which the code calls a cut, is one instant of all of it. The
   machine stands still for a moment while these are taken: the state of its processors and devices, how far the log of each disk
   goes, and the pages of memory written since the last checkpoint, which virtax's kernel module lists. Then it runs on. Of a page
   that is written again and again only what is different goes: the worker remembers what it sent last, up to 16 MiB for each
   machine. If the standby does not say that it has a checkpoint, the worker forgets all of that, and whole pages go again.

   The next one begins once something waits to leave the machine, its processors have nothing left to do and its disks have done
   all they were asked for, so that one checkpoint takes along all that was answered in one go. For a disk alone it waits about
   5 ms and no longer. If they are never at rest, it begins a tenth of a second later, or 40 times as long as the machine stood
   still for the last one if that is more, and a second at most. A machine that sends nothing is checkpointed once a second at
   first, then less often, down to every four seconds.
2. **A checkpoint counts once it is whole.** The standby keeps its pieces apart until it has every one, and the pool has the disks
   up to the same instant. Then it says so, and lays them over the one before. Whoever starts the machine there waits for that.
3. **What the machine sends waits for its checkpoint.** Frames, output and console leave once the standby has one that was begun
   after they were ready. So all that anybody outside was ever told is in the standby's last checkpoint.
4. **Which one is the last is agreed.** A standby that begins to take over takes no further checkpoint, and its `Recover` names
   the place in each disk's log where its last one stands. The disks are closed there, so they are of the same instant as the
   memory. If the standby dies in the middle and an operator gives the machine to a third worker, that one closes them at the same
   place and boots from them.
5. **Connections that came in come along.** A worker's network programs know of each connection to a machine through which ingress
   node its answers have to go. A checkpoint carries those that are new. When the machine goes on, both ends still speak of the
   same bytes, and TCP itself sends again what was lost on the way. Those that the machine had opened to the outside
   [end with the server](limits.md#what-you-can-still-lose).
6. **If only the machine's monitor dies,** its worker asks the standby at once to go on with the machine, and again for 3 s if no
   answer comes. A server that is back from a power cut before its standby took over asks as well. It leaves the machine to that
   one for up to a minute while it says that it goes on with it, and for 15 s from its last word if it is silent. If the standby
   does not go on with it, the pair ends, and the machine starts from its disks where it was.
7. **Machines from one template share it there too.** The standby has a template's memory once, however many machines of it stand
   by, and of each machine only what it wrote itself. On GitHub's runners the first of eight machines, each of which held 100 MiB
   of its template, cost the standby 481 to 536 MiB, and each one more 1 to 6 MiB. On a real server the first of 16, each with 200
   MiB of its template, cost 614 MiB, and each one more 16 MiB.
8. **If the memory is lost, the disks are not.** A standby that could not lay a checkpoint, or whose program starts again just
   after the machine was given to it, has no memory of it. It can only boot it from its disks, as at level `restart`, and no write
   is missing that was flushed before the machine answered for it. If its program starts again before a take-over, the pair ends.

## When a pair ends

At level `continue` a pair that has made no checkpoint for 2 s ends by agreement, or after 40 s if the machine's disks wait for
the pool or for room in it. The machine goes on without a standby, says so in `vx machine get` and in its events, and gets the
next one. So it is too with [what changes a machine](limits.md#which-machines-level-continue-takes), such as a live move, a point
or a resize. At level `restart` a point, a pause and a resize that the standby has room for leave the pair as it is.

A machine that no other worker can stand by for says why, first as `vx machine get` has it, then as `protect --wait` does while it
waits:

```text
No standby, as: no other worker can take it over: worker-2 is full, worker-3 is drained
Waiting for: a standby: no other worker can take it over: worker-2 is full, worker-3 is drained
```

If one could, and is only passed over for a while, it says `no standby yet`, and the log of its worker has the reason.

## The times

| What | `restart` | `continue` | Where |
|---|---|---|---|
| The standby asks for the machine after so much silence of its worker | 1 s | 0.32 s | [`silence.rs`](../../pair/src/silence.rs) |
| The worker asks for the end of a standby that is silent | 0.3 s | 0.15 s | [`silence.rs`](../../pair/src/silence.rs) |
| Something written waits for the pool, and then the standby looks whether it reaches the pool itself | 10 s, and 10 s | 10 s, and 10 s | [`silence.rs`](../../pair/src/silence.rs) |
| The storage server says nothing though the worker lives, and then the same look | 20 s, and 10 s | 20 s, and 10 s | [`standby.rs`](../../bin/src/standby.rs) |
| The worker's program is gone, and its storage server lives |  | 5 s | [`silence.rs`](../../pair/src/silence.rs) |
| The program is there and makes no checkpoint |  | 60 s | [`standby.rs`](../../bin/src/standby.rs) |
| No checkpoint succeeds, and the worker gives the standby up |  | 2 s, 40 s where the disks wait for the pool | [`cuts.rs`](../../bin/src/work/cuts.rs) |
| A standby that was given up is passed over, twice as long each time | 2 s to 1 min | 2 s to 1 min | [`protect.rs`](../../../control/bin/src/protect.rs) |
| A lost server that is back has had the same connections to the pool. Then it says that no write of it is on the way, and its places are used again | 60 s | 60 s | [`lost.rs`](../../bin/src/work/lost.rs) |

None of them decides who goes on. They only say when a question is put, and the last but one to whom. More rests on the last one:
by then the pool has to have written or dropped what came over a connection that is gone
([limits](limits.md#what-has-to-be-trusted)).
