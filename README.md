# Outlive

**A virtual machine outlives its server: with every write it was told is safe, and if you want, with its memory and the connections
that its clients have open to it.** Two servers for the machines and a third with the pool are enough. Nothing is installed in the
machine that virtax does not put there already, and no program in it is changed.

This is a fork of [virtax](https://github.com/boxd-sh/virtax) v0.1.18, made for the virtax hackathon. virtax's own README begins
[further down](#virtax). In virtax 0.1.18 a flush inside a machine returns before the shared pool has the data, and the machines of
a dead worker wait until that worker is back. [Its docs](https://docs.virtax.dev/internals/storage) say so openly. And virtax's own
[comparison with VMware](https://virtax.dev/blog/virtax-vs-vmware/#when-vmware-vsphere-is-the-better-fit) names two cases in which
vSphere fits better: when the machines of a failed host have to start elsewhere, and when one has to survive the loss of its host
without a dropped connection. Outlive's levels `restart` and `continue` are for these two. At both, another worker is the machine's
*standby* and takes it over by itself.

Measured in one night on three small real servers from 2017, with our first release (0.1.19-outlive.0, of 28 December) and machines
of one processor and 512 MiB. Later releases have run on virtual servers only.

| | virtax 0.1.18 | level `restart` | level `continue` |
|---|---|---|---|
| The server is gone | The machine waits for it | The standby boots it from its disks in the pool, after one second of silence | The standby runs it on from a moment ago: same processes, same memory, and the connections that clients had opened to it |
| Answered writes that were lost | All of the last seconds: 1,032, in two resets | None of 30,735, in 11 losses: three of one server, eight of both at once | None of 700,751, in 52 losses of its server: 26 power cuts by hand, 26 resets |
| A client has its next answer after | 88 s, once its server is back | 5.5, 10.4 and 16.2 s in the three of one server, most of it the machine's own boot. 16.2 where the leading control node died too | 0.5 to 0.9 s in 33 of the 52, 2.2 to 3.5 s in the 3 with 16 machines at once, 3.6 to 7.0 s in the 16 where the leading control node died too |
| An answer that waits for a flush takes | 1.9 ms | 8.1 ms | 12.9 ms |
| Postgres, one client that never pauses | 635 transactions a second | 96 | 19 |
| Postgres, 16 such clients | 1,271 | 1,177 | 94 |

The two levels ran Postgres in other rounds than virtax 0.1.18. In those a machine without protection did 609 and 1,334. So
`restart` cost one client 84 % and 16 clients 12 %, and `continue` left them 3 % and 7 %. `restart` is for databases with several
clients, `continue` for machines whose memory and connections matter more than their speed. Most of the 700,751 writes were never
in danger: what counts are those of the last moments before each loss.

A third level, `disk`, keeps the disks as safe, and you say when the machine is to boot elsewhere. Machines without protection were
as fast as with virtax 0.1.18, as far as we could measure it. [Everything that was run, and what it
costs](worker/try/outlive/measured/README.md).

| If you have | |
|---|---|
| half a minute and Python 3 | [Count the raw logs of that night again](#see-it-for-yourself) |
| 3 minutes | [The film](https://youtu.be/mKZbfljqVzA) |
| some minutes and Rust | [Every order of events in small worlds](#see-it-for-yourself), then 22 broken rules to find |
| 20 minutes to read | [Three files, 418 lines](worker/try/outlive/reading.md), hold the argument why a standby may be wrong about a server and no answered write is lost |
| an hour and a Linux server with nested KVM | [Forty power cuts](#see-it-for-yourself), ten under virtax 0.1.18 and thirty under this fork |

**What was made for the hackathon.** Everything since virtax v0.1.18 was written from 22 December 2026 on, and nothing of it
existed before. One person built it, with Claude Code. Only 21 commits are not ours: later repairs of virtax's, in their author's
name ([the list](worker/try/outlive/reading.md#virtaxs-own-repairs)).

## How it looks

```text
$ vx machine protect mch_4e2d81f6a09c4b37d512 --level continue --wait
The machine mch_4e2d81f6a09c4b37d512 is safe at level continue. worker-2 takes it over when its worker is lost.
```

When the server of `worker-1` loses its power now, the machine runs on at `worker-2`, and nobody types a command. Clients that came
in through an ingress node stay connected and never see it step back, because no answer leaves it before `worker-2` has all that
led to it. `vx machine create --protect LEVEL` protects from the first start, and the API, both SDKs ([an
example](sdk/typescript/examples/protect.ts)) and the web console can protect a machine too.

At level `continue` you can try it before it has to work:

```text
$ vx machine rehearse mch_c51b35ee652081a2c8e5 --yes
The machine mch_c51b35ee652081a2c8e5 went on at w2, 0.39 s after its standby was told to. It was on w1. It has its memory: its kernel has not booted since.
```

This is the take-over that a power cut brings, without the silence before it, and it has the same price. `vx` names that first if
you leave out `--yes`: connections that the machine had opened end, it has no standby until another worker has all of its memory,
and each disk it has written to takes some 128 MiB or more of the pool, which nothing merges yet. If the standby does not get the
machine, it runs on where it is, and `vx` says why.

At level `disk` nobody takes the machine over until you say so:

```text
$ vx machine recover mch_4e2d81f6a09c4b37d512 --on worker-2 --is-off worker-1 --wait
```

`--is-off` is your word that this server is off: if it is not, the machine runs twice until the server hears of it. Or you wait
until `worker-1` is back, and the machine starts there, with every answered write.

## How it works

Keeping a machine alive through the loss of its host is an old idea:
[Remus](https://www.usenix.org/legacy/event/nsdi08/tech/full_papers/cully/cully.pdf) did it in 2008. What virtax makes simple: the
disks are in the pool already, so a disk at one instant is one place in that disk's log there, and no block of it goes to the
standby. And who goes on is agreed where all else about the machine is, in the cluster's Raft log.

It had to go into the core: a flush can be held only where it is answered, in the storage server, and all that a machine sends
leaves by devices of its monitor.

1. **A flush waits for the pool.** On a protected machine it is answered once the pool has everything written to that disk before
   it.
2. **Nothing leaves without a yes of the standby,** at the levels `restart` and `continue`. Flushes, network frames, the output of
   commands and the console wait for a yes that was asked for after they were ready. Before the standby asks the cluster for the
   machine it stops saying yes, for good. So it may be wrong about a server that is only cut off: that one runs its old copy on,
   and nothing new of it gets out. What had its yes before may still arrive late, but every write answered by then is in the pool.
3. **At level `continue` what the machine sends waits until the standby has a whole checkpoint of it.** One is taken again and
   again: once something waits to leave the machine and it rests, or a tenth of a second or more later if it does not. A checkpoint
   has the state of the processors and devices, how far the log of each disk goes, and the pages written since the last one, which
   virtax's kernel module lists.
4. **One agreed change moves the machine,** and the first one wins. When a standby asks for it, it names the worker and the standby
   as a pair, by a number that is never given again. At level `continue` it also names the place in each disk's log at which the
   disk is closed, so that disks and memory are of one instant. No clock and no lease decides who goes on: silence only starts the
   question, after 1 s, or 0.32 s at level `continue`.
5. **Late writes hit nothing.** A place in the pool that the old server might still write to is used for nothing else until that
   server says that none of its writes is on the way any more. So one that was frozen or cut off can wake up at any time, unless
   somebody took it out of the cluster for good.

[All of it, in order](worker/try/outlive/how.md).

## Install it on your own servers

You need what virtax needs: x86-64 servers with Ubuntu or Debian that `ssh` reaches and where `sudo` asks for no password, on the
workers KVM and Linux 6.17 or newer, and an NVMe/TCP pool. (Our release has virtax's host module only as a `.deb`, so no Fedora or
RHEL.) Two servers get a worker and a control node each. The third gets the third control node, so that two are left to agree when
one server is gone, and the ingress node, which `virtax-install` refuses beside a worker. That server can have the pool too. Two
nodes on one server need an address each (`at` in the file below), so give every server a second one first: the installer does not.
Connections from outside go through the ingress node, so they need it as well.

`virtax-install` fetches a release from a web server, in folders of a certain order. So put the files of [our newest
release](https://github.com/OoJae/virtax/releases/tag/v0.1.19-outlive.5) into that, on a Linux machine that your servers reach:

```sh
version=0.1.19-outlive.5
mkdir -p srv/releases/$version && cd srv/releases/$version
for file in manifest.json SHA256SUMS virtax-guest-x86_64.tar.gz virtax-host-dkms_0.1.18_all.deb \
    virtax-install-linux-x86_64 virtax-server-linux-x86_64.tar.gz vx-linux-x86_64.tar.gz; do
  curl -fLO https://github.com/OoJae/virtax/releases/download/v$version/$file
done
sha256sum -c SHA256SUMS
cd ../../..
install -m 755 srv/releases/$version/virtax-install-linux-x86_64 virtax-install
tar -xzf srv/releases/$version/vx-linux-x86_64.tar.gz vx
python3 -m http.server 8099 --directory srv &          # only while it installs
```

Then as in [virtax's docs](https://docs.virtax.dev): `./virtax-install init --example cluster` writes a `cluster.toml` for several
servers, to fill in. Two lines of it are ours:

```toml
[release]
url = "http://ADDRESS-OF-THIS-MACHINE:8099"
version = "0.1.19-outlive.5"
```

`./virtax-install up cluster.toml` does the rest, and `vx machine protect` works from then on. As with virtax, the cluster sends a
usage report to boxd every hour, at `telemetry.boxd.sh`: its id and release, its licence with the holder's name if it has one, how
many nodes and machines of what size it has, and a few more counts. `usage_reports = false` stops that only with a licence that
allows it.

**A cluster of virtax 0.1.18** becomes one of this fork while its machines run. Put the same two lines into the file it was
installed from, leave `.virtax-state` beside it, and say `up` with the `virtax-install` from above, not the old one. Nothing can be
protected until you say one word more, as nothing leads back from there:

```text
$ vx cluster raise --for-good
The cluster went from rules 9 to 1012. `vx machine protect` works from now on.
```

From one release of this fork to the next, protected machines stay protected, and their disks are safe all the while. But each
worker is emptied before it is changed, and until another one can stand by again nobody takes the machine over. With two workers
that is most of the upgrade. Either way took 49 to 59 s for six nodes on three small virtual servers. No connection ended, and the
longest wait for an answer was 3 to 7 s.

## What it does not do

The main ones. [All of them](worker/try/outlive/limits.md).

- **The pool has to survive.** While nobody reaches it, or it is full, protected machines wait, and at level `continue` the standby
  is given up after 40 s of that.
- **At level `continue` every answer waits for a checkpoint,** 13 ms and not 2, and 100 ms or more if the machine never rests. A
  busy Postgres kept 3 to 7 % of its work, and one long transfer ran at 28 MB/s and not 400.
- **At level `continue` a machine has at most 4 GiB of memory,** counting what it may be grown to, and no net on a connected
  network. One that changes its memory faster than the link between the servers carries it gets no standby.
- **Connections that the machine itself had opened end with the server.** So do those that came in through that server's own
  address, commands under way, console sessions and tunnels.
- **After a take-over there is no standby** until another worker has all of the machine's memory. With two servers that is until
  the lost one is back, about two minutes on the real ones. A second loss in that time costs the memory, and no answered write. A
  machine without a standby says why in `vx machine get`.
- **If both servers die, nobody takes over.** The machine starts from the pool once the server that had it last is back, with every
  answered write and without its memory. If only the other one is back, somebody has to say `vx machine recover`.
- **The network between the servers has to be trusted,** as with virtax itself.
- **Small shapes only.** Machines that were taken over had one processor on the real servers, and up to two on virtual ones. More
  than three workers nobody has tried.
- **Some of virtax's repairs since 0.1.18 are missing, and some of those are about security.** virtax's [release
  notes](https://github.com/boxd-sh/virtax/releases) have them.
- **The way in is from virtax 0.1.18, and there is none back to virtax.** From 0.1.19 and 0.1.20 nobody has tried it, and from
  0.1.21 on there is none.

## See it for yourself

The night on real servers, counted again from its [raw logs](worker/try/outlive/measured/raw.md), with Python 3 alone and no clone
of this repository. It fetches 25 MB, and 38 MB more with `--boxd`. Of the 700,751 writes, 421,145 were read again after the machine
had started from that disk. At boxd the machine was only asked as it ran, so its memory may have answered for its disk:

```sh
curl -fsSLO https://raw.githubusercontent.com/OoJae/virtax/outlive/worker/try/outlive/recount
python3 recount            # in all: 52 power cuts, 700,751 answered writes, 0 missing
python3 recount --plant    # takes one record away, and has to miss exactly that one
python3 recount --boxd     # at boxd, with 0.1.19-outlive.3: 160 resets and panics, 869,280 answered writes, 0 missing
```

Without a server, on Linux or macOS, in some four minutes after the first build. That needs Rust, on Linux the packages that
`./setup` installs (with `sudo`), and on a Mac Xcode's command line tools. It fills `target` with about 4.5 GB, and keeps files in
`~/outlive-lab` and `/tmp/outlive-lab-UID`:

```sh
# 5,000 random histories of power cuts, recoveries, late messages and wrong operators, against the cluster's real
# rules. Then ten of the rules are broken one at a time, and each must be found.
cargo test -p virtax-cluster --test outlive -- --nocapture

# A machine and its standby, with the real rules of both sides, through every order of messages, checkpoints and the
# take-over. In sixteen small worlds: none has more than two writes, two disks and three checkpoints, and three have
# power cuts. Then 22 rules are broken one at a time, and each must be found.
cargo test --release -p virtax-cluster --test standby -- --nocapture

# A service on a disk that forgets what was not flushed, eleven power cuts, and a judge outside: GOOD. Then services that
# must be CAUGHT: one that answers before it flushes, one on a disk that lies, and one whose disk lost a record.
worker/try/outlive/lab build
worker/try/outlive/lab prove paper paper-early paper-lies paper-forgets
```

With whole servers, as virtual machines on one Linux host with nested KVM, 12 GiB of free memory and 60 GiB of free disk:

```sh
sudo apt-get update && sudo apt-get install -y python3 git ssh genisoimage qemu-system-x86 build-essential
# and cargo, from rustup.rs
sudo chmod 666 /dev/kvm                       # until the next boot, if your user may not open it
git clone --depth 1 https://github.com/OoJae/virtax && cd virtax
worker/try/outlive/judge --yes
```

[`judge`](worker/try/outlive/judge) installs virtax 0.1.18 on one set of servers and this fork on another, each with the
`virtax-install` of its release. Then it cuts the power of a server again and again, and a client on the host looks for every
answer it got. virtax 0.1.18 gets ten cuts and has to lose some. This fork gets thirty, ten at each level, and has to lose none,
and at `continue` the program must never have started again. Without `--yes` it only says what the host lacks and what it would
download. With the release of 28 December [all of it took 48
minutes](worker/try/outlive/measured/boxd.md#the-judges-script-from-nothing) on a machine with 16 processors in boxd's cloud.

Without a host of your own: fork this repository, allow its workflows under "Actions" in your fork, and start "Outlive, the judge's
script" there. It does the same on GitHub's free runners, in about an hour. It begins on ten, because only some can carry three
servers. [Here is how it went](https://github.com/OoJae/virtax/actions/workflows/outlive-judge.yml) in this one.

[`lab`](worker/try/outlive/lab) has the single steps, and in `PROOFS` the longer runs: frozen servers, broken links, both servers
dead at once, power cuts within a live move, and a pool that loses its own power. [`servers`](worker/try/outlive/servers) does the
same with servers that are really there.

## Where the code is

Against virtax 0.1.18 it is 500 files with 90,419 new lines and 1,987 that went, in 365 commits, counted at commit `407991b63`.
About 6,600 of the new lines are virtax's own later repairs (21 commits). About half of all new lines are tests in files of their
own. [How to read it, with the list of all parts](worker/try/outlive/reading.md).

The lab in `worker/try/outlive` and the crates [`worker/pair`](worker/pair) and [`worker/asks`](worker/asks) are Apache-2.0.
Everything else is under virtax's own [licences](#license).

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

