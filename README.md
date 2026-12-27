# Outlive

**A machine outlives its server: with every write it was told is safe, and if you want, with its memory and its open
connections.** This is a fork of [virtax](https://github.com/boxd-sh/virtax) v0.1.18, made for the virtax hackathon.
virtax's own README begins [further down](#virtax).

In virtax 0.1.18 a flush inside a machine returns before the data is in the shared pool, and the machines of a dead
worker wait until that worker is back. (By its source both are still so in 0.1.23, the newest one on 27 December 2026.)
Outlive changes both. It works for any machine as it is: nothing is installed or changed inside it. There are three levels.

**Level `continue`: the machine goes on elsewhere as if nothing had been.**

```text
$ vx machine protect mch_4e2d81f6a09c4b37d512 --level continue --wait
The machine mch_4e2d81f6a09c4b37d512 is safe at level continue. worker-2 takes it over when its worker is lost.
```

When the server of `worker-1` loses its power, the machine runs on at `worker-2` from a moment ago: the same processes, the
same memory, the same disks. Whoever was connected to it stays connected, waits a little, and never sees it step back,
because no answer leaves the machine before `worker-2` has all that led to it. That costs time on every answer, so it is
for machines whose memory matters more than their speed, with at most 4 GiB of it.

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

## How it works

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
   still sent by the kernel's vhost, from where the guest put them. It is given a list of its own, which names only those
   that may leave.
4. **The cluster picks one.** The standby's `Recover` and the worker's `StandDown` name the same number, and the first one
   agreed wins. No number is given twice, and a program that starts again has forgotten its promise and does not count.
5. **Silence only starts a question.** The worker gives up a silent standby after 0.3 s, the standby takes over from a
   silent worker after 1 s. So if only the link between the two breaks, the machine stays where it is and gets another standby.
   No clock and no lease decides anything. At level `continue`, where being wrong costs no restart, it is 0.15 and 0.32 s.
6. **A worker that alone lost the pool** gives its machines away too, as soon as the standby has found for 10 s that it
   reaches the pool itself. If nobody reaches the pool, nothing moves.

The questions go over UDP, port 7403 of each worker, each marked with a key made of the cluster's node key.

### How a machine goes on with its memory

At level `continue` all of the above holds, and the standby is given more than questions:

1. **The machine is cut, again and again.** It stands still for a moment, with all its processors and devices. What is taken
   is one instant of all of it: the state of its processors and devices, how far the log of each disk goes, and the pages of
   memory written since the last cut, which virtax's kernel module lists. Then it runs on. The next cut begins once
   something waits to leave the machine, its processors have nothing left to do and its disks have done all they were asked
   for, so that one cut takes along all that was answered in one go. If they are never at rest, it begins a tenth of a second
   later, or more where each cut takes long. It never begins before the machine has run for four times as long as it stood
   still. A machine that says nothing is cut once a second at first, and then less and less often, down to every four
   seconds. The disks themselves are not sent: the pool has them. And of a page that is written again and again only what is
   different is sent: the worker remembers what it sent last, for up to 16 MiB of each machine's memory. A cut that fails
   makes it forget all of that, and whole pages go again.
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
7. **If the memory is lost, the disks are not.** A standby whose own program has started again has no memory of the machine
   any more. Then it boots from its disks, as at level `restart`, and from the same instant: nothing it answered is missing.

A pair that cannot make cuts any more ends by agreement, and the machine goes on without a standby until it has a new one. So
it is with all that changes a machine's shape too: a resize, a live move, a point, a stop. None of it is refused.

For a server that never comes back: `vx node leave worker-1 --is-off`.

## What it does not do

- **At level `restart` memory is lost.** The machine boots again. Processes and connections do not survive.
- **At level `continue` every answer waits for a cut,** and after each cut the machine pays anew for every page of memory it
  touches. In the lab, where that is most expensive, an answer took 78 ms and not 7, and half a second with 16 clients at
  once ([below](#what-was-run-and-what-was-not)). That is too slow for a busy database. How much it is on real servers is not
  measured yet.
- **At level `continue` some things still end with the server:** connections the machine itself had opened to the outside,
  commands under way (`vx machine exec`), console sessions and tunnels, and connections that came in through the dead server's
  own address. The machine may have at most 4 GiB of memory and no net on a connected network. Otherwise `protect` says no.
- **After a take-over there is no standby for a while:** some seconds until a third worker has all of the machine's memory. The
  worker that lost the machine can be its standby again only about a minute after it is back, because of its late writes. A
  second power cut in that time costs the memory, and no answered write.
- **A machine that crashes by itself crashes at its standby too:** that one has the same memory.
- **It has not run on bare metal yet.** The whole servers it was tried on are virtual machines, with a real Linux in each
  machine on them. No frame of a protected machine has left through a real network card.
- **Everything a protected machine sends takes a trip to its standby first.** A chatty client feels that most. How much it is
  on real servers is not measured yet.
- **At level `disk` a machine whose monitor crashes is stopped,** as in virtax 0.1.18, and nobody starts it again. At level
  `restart` its worker does, from its disks, and it keeps its standby. At level `continue` the standby goes on with it.
- **At level `disk` somebody has to say that the server is off.** `recover` is refused while the server answers, but if it is
  running and answers nobody, and you say that it is off, the machine runs twice until that server hears of it. The disks
  stay whole even then.
- **If both servers die, nobody takes over,** and memory is lost at every level. The machine starts from the pool on the one
  that has it, once that one is back, or elsewhere after `vx machine recover` with a word about both.
- **A restart of the machine's worker and storage server together** looks like a dead server, if it takes longer than the
  standby waits.
- **If the leading control node is on the server that dies,** the other control nodes elect a new one first. That takes some
  seconds more.
- **A program that answers before it flushes** can still lose what it answered.
- **Machines that are not protected** can be recovered too. Then writes that were flushed may be missing, and `vx` says so.
- **A long silence of the cluster stops the writing.** A disk gets its room in the pool 64 MiB at a time, by an agreed
  change. While the control nodes cannot agree, a protected machine can write at most that much more. Then its flushes wait,
  and nothing is lost. virtax alone lets the machine write on, up to 2 GiB that no other server has.
- **Only new clusters.** A cluster of virtax 0.1.18 cannot be upgraded to this fork yet.
- **A flush costs a trip to the pool and back.** How much that is on real servers is not measured yet.

## See it for yourself

Without a server, on Linux or macOS, in about two minutes:

```sh
# 5,000 random histories of power cuts, recoveries, late messages and wrong operators, against the cluster's real
# rules. Then ten of the rules are broken one at a time, and each must be found.
cargo test -p virtax-cluster --test outlive

# A machine and its standby, with and without its memory, through every order in which servers, messages, cuts of the
# machine and power cuts can come within sixteen bounds, with the real rules of both sides. Then 22 rules are broken one
# at a time, and each must be found.
cargo test --release -p virtax-cluster --test standby

# A service on a disk that forgets what was not flushed, ten power cuts, and a judge outside. Then two services that
# must be caught: one that answers before it flushes, and one on a disk that lies.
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

With whole servers, as virtual machines on one Linux host with nested KVM and 12 GiB of free memory:
[`worker/try/outlive/judge`](worker/try/outlive/judge) goes from nothing to four verdicts. It installs virtax 0.1.18 on one
set of servers and this fork on another, with virtax's own installer. Then it cuts the power of a server ten times in each,
while a client on the host writes down every answer it gets and looks for each of them afterwards. virtax 0.1.18 has to lose
some, and this fork none: ten times with `recover` or the power coming back, ten times with a standby and not a word from
anybody, and ten times at level `continue`, where the program must never have started again. Without `--yes` it only says what
the host lacks and what it would download.
[`lab`](worker/try/outlive/lab) beside it has the single steps, and in `PROOFS` the longer runs: frozen servers, cut links,
both servers of a machine dead at once, cuts in the middle of a live move, late writes, a pool that loses its own power, one
`psql` session whose transaction stays open through ten power cuts, and the control of level `continue`.

## What was run, and what was not

| What | Result | The control, which has to fail |
|---|---|---|
| Random cluster histories, 1,500 steps each | 100,000 without a lost write or a disk that is open twice, and 30,000 more with level `continue` | Each of 10 broken rules is found |
| A machine and its standby, every order of events within 16 bounds, and once within 17 wider ones | No answered write lost, no two copies that answer, memory and disks never of different instants, in up to 54.6 million worlds | Each of 22 broken rules is found |
| Two real workers, a guest that writes and flushes all the time, one of them loses its power | No flushed block lost, with `recover` and when the power comes back | The same machine without protection: 500 flushed blocks lost in one run |
| The same with moves, killed programs, torn files and a slow pool, at random | 52 of 52 seeds without a lost flush, twelve power cuts each | |
| The same two workers at level `restart`: nobody says a word after a power cut | The standby decides after 0.8 to 1 s and starts the machine 0.1 s later (the guest's own boot is not in it), with every flushed block | |
| A worker that is cut off but alive, one that alone loses the pool, both dead at once, stops, points, an extra disk | No flushed block lost. After the take-over the old worker answers no flush, and nothing its machine sends is heard | With the gate at the flushes switched off: a flush answered after it, and flushed blocks lost. With the one in the monitor switched off: the old machine is heard after the new one runs |
| The machine's monitor is killed, and again right after | It starts again on its worker with every flushed block, and keeps its standby | With that rule switched off: it stays stopped |
| A machine with a standby is put to sleep and woken, also when its standby dies meanwhile | It goes on with its memory, and nothing flushed is lost | |
| Up to three such faults at a time, at random, and nobody helps | 530 rounds with 91 take-overs without a lost flush. In the last 270 somebody outside listened too, and never heard two copies | |
| A machine's frames through the vhost of a real kernel onto a tap: 50 rounds of straight, held, paused and turned back, on Linux 7.0 | Each frame arrives once and in order, and none before the standby's yes | |
| The lab without servers, ten cuts each | Nothing lost | Both bad services caught |
| **Three whole servers,** installed with virtax's own installer. Again and again one of them loses its power, is cut off or frozen, or its programs are killed, under a machine that answers a client outside | 1,542,866 writes answered in 53 runs with 262 power cuts, **none lost**. In 31 of the runs the standby took over every time, and nobody said a word | virtax 0.1.18 in the same lab, 7 runs with 70 power cuts: 54,728 writes answered, **54,246 of them lost** |
| **The same servers at level `continue`** | 572,505 writes answered in 12 runs with 75 power cuts, **none lost**. The program inside never started again, and no client had to connect again | The same with nothing held back: answers that a client had got were gone in each of 3 runs, in 19 of 30 power cuts |
| **Sixty take-overs in a row at level `continue`,** while a program inside keeps writing 64 MiB of memory and looks at every page of it | 10.7 million pages looked at, none from the wrong instant, in one process from the first to the last | |

The last three rows ran on GitHub's own runners, where each server is a virtual machine and anybody can start it again:
[Outlive on servers](https://github.com/OoJae/virtax/actions/workflows/outlive-servers.yml). They count the runs that passed.
Not all did on the way here: on earlier builds of level `continue` some machines started again and did not go on, or a proof did
not get to its end. But no answered write was missing in any run that got as far as its judge. `worker/try/outlive/results RUN...`
reads all of that from the runs' public logs.

A machine three levels deep is slow, so its times are no measure of virtax. They are these. In the 20 newest power cuts at
level `restart` the standby had the machine started after 1.1 to 1.4 s, and it answered again after 13 to 19 s: the rest is its own
boot. At level `continue` it was 0.9 to 2.1 s, and with the first builds up to 5.2 s. An answer, which is a small write that is
flushed, took so many milliseconds in the middle, with each client waiting 50 ms before its next one:

| Clients at once | no protection | `disk` | `restart` | `continue` |
|---|---|---|---|---|
| 1 | 6.5 | 8.0 | 9.2 | 78 |
| 4 | 7.7 | 9.8 | 10.1 | 113 |
| 16 | 14.4 | 16.1 | 19.1 | 549 |

It takes a runner with an Intel processor. On GitHub's AMD ones the same machine is up to hundreds of times slower, with
virtax 0.1.18 as with this fork, so nothing is tried there.

The rest ran on one Mac, where the machine's guest, the kernel module and the network are the tests' stand-ins, except for the
frames on a tap. Those, and most of the rest again, run on Linux with each push:
[Actions](https://github.com/OoJae/virtax/actions/workflows/outlive.yml).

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
| Both SDKs: `protect`, `recover`, and waiting for them | [`sdk/rust/src/machines.rs`](sdk/rust/src/machines.rs), [`sdk/typescript/src/machine.ts`](sdk/typescript/src/machine.ts), and an [example](sdk/typescript/examples/protect.ts) |
| The web console: protecting a machine, recovering one, and what became of it | [`protect.tsx`](console/spa/src/console/machines/protect.tsx), [`recover.tsx`](console/spa/src/console/machines/recover.tsx) |

Keeping a virtual machine alive through the loss of its host is an old idea; [Remus](https://www.usenix.org/legacy/event/nsdi08/tech/full_papers/cully/cully.pdf)
did it in 2008, memory included. What is new here is what virtax makes possible. The disks are already in the pool, so a cut of
a disk is one number in a shared log and no block is sent twice. And the cluster's agreed state decides who goes on, and from
which instant.

The lab in `worker/try/outlive` is Apache-2.0. Everything else is under virtax's own [licences](#license). Like virtax,
this fork sends virtax's usage reports.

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

