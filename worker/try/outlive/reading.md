# How to read the diff

Against virtax 0.1.18 it is 500 files with 90,419 new lines and 1,987 that went, in 365 commits, counted at commit `407991b63`.
That includes [virtax's own later repairs](#virtaxs-own-repairs), 21 commits with about 6,600 new lines. About half of the new
lines are tests in files of their own. GitHub shows at most 300 files of a comparison, so read it in a clone that has the history:

```sh
git clone --branch outlive https://github.com/OoJae/virtax && cd virtax    # in a clone made with --depth 1: git fetch --unshallow
base=0f4ed9dccf6d9d2bd8edb43688d1fee419f07a7d    # virtax v0.1.18
git diff --stat $base                            # all of it, file by file. These pages came after the count
git diff $base -- worker/pair worker/asks        # one part of it, as in the table
```

| Part | Files | New lines | Lines that went | What it is |
|---|---|---|---|---|
| `worker/pair` `worker/asks` | 18 | 3,162 | 0 | The rules between a worker and a standby, and how a yes is asked for |
| `cluster` | 85 | 16,179 | 184 | What is agreed: who may write what and who goes on. As tests, every order of events in small worlds |
| `worker/bin` | 91 | 18,998 | 774 | The worker: checkpoints, standbys, taking over, coming back |
| `worker/storage` | 69 | 18,820 | 403 | The storage server: flushes that wait, and closing a lost worker's disks |
| `worker/vmm` | 53 | 6,788 | 318 | The machine's monitor: its part of a checkpoint, and holding back what the machine sends |
| `control` | 35 | 4,880 | 56 | The control node: who gets which standby, `recover`, the lead, the way up from 0.1.18 |
| `sdk` `cli` `console` | 55 | 4,812 | 134 | Both SDKs, `vx` and the web console |
| `worker/try/outlive` `.github` | 44 | 14,510 | 0 | The lab, the judge, the workflows, and all pages but the README |
| all the rest | 50 | 2,270 | 118 | Networks and ingress, the installer, metrics, the README, and small things |

## Eight files, in this order

The first three are 418 lines. They hold the argument why a standby may be wrong about a server and no answered write is lost. (At
level `restart` such a mistake costs a boot of the machine.) The code calls a checkpoint of a machine a *cut*. What it calls a
checkpoint is the storage server's: a map of a disk's log.

1. [`worker/pair/src/lib.rs`](../../pair/src/lib.rs): the two promises between a worker and a standby, in words. A *yes* of the
   standby says that it has not begun to take over.
2. [`worker/pair/src/gate.rs`](../../pair/src/gate.rs): the worker's side. From the standby's first yes on, whatever is ready
   waits for a yes that was asked for later. At level `continue` only flushes do, and what the machine sends waits for a
   checkpoint.
3. [`worker/pair/src/witness.rs`](../../pair/src/witness.rs): the standby's side. Each standby of a machine has a number. Once it
   has begun to take over, it never says yes under that number again.
4. [`cluster/src/apply/recover.rs`](../../../cluster/src/apply/recover.rs), 1,123 lines: what is agreed when another worker gets
   what a lost one had.
5. [`worker/bin/src/work/cuts.rs`](../../bin/src/work/cuts.rs), 1,510 lines: a machine's checkpoints, on its worker and on the
   standby.
6. [`worker/vmm/src/orders.rs`](../../vmm/src/orders.rs), there `cut`: the monitor's part of a checkpoint.
7. [`worker/storage/src/engine/lost.rs`](../../storage/src/engine/lost.rs), 791 lines: how a lost worker's disk is closed, at its
   end in the pool or where the standby's last checkpoint has it.
8. [`cluster/tests/standby/walk.rs`](../../../cluster/tests/standby/walk.rs), 1,532 lines: every order in which a worker, its
   standby, a third worker and an operator can act in small worlds. The rules of files 1 to 4 are the real ones there. The guest,
   the pool and the checkpoints are a small model.

## Where to look for the rest

| Part | Where |
|---|---|
| Who stands by, when it may take over, and what ends that | [`cluster/src/apply/standby.rs`](../../../cluster/src/apply/standby.rs) |
| Whose a disk is, and where a lost worker may still write | [`holder.rs`](../../../cluster/src/apply/holder.rs), [`fences.rs`](../../../cluster/src/state/fences.rs) |
| The messages, with what each one promises | [`recovery.proto`](../../../cluster/proto/virtax/cluster/recovery.proto) |
| What a worker does for its standbys, and as one | [`worker/bin/src/standby.rs`](../../bin/src/standby.rs) |
| What it does with a lost worker's disks, and with its own once it is back | [`worker/bin/src/work/lost.rs`](../../bin/src/work/lost.rs) |
| Where a flush, and at level `restart` all that a machine sends, waits for the yes | [`worker/asks/src/gates.rs`](../../asks/src/gates.rs) |
| How the monitor holds back what its machine sends | [`outlet.rs`](../../vmm/src/outlet.rs), and for frames [`apart.rs`](../../vmm/src/vm/virtio/apart.rs) and [`held.rs`](../../vmm/src/vm/virtio/held.rs) |
| The connections of a machine at level `continue` | [`connected.rs`](../../bin/src/work/connected.rs) |
| That no map of a disk's log goes past the standby's last checkpoint | `checkpoints_to` in [`layer.rs`](../../storage/src/engine/layer.rs), and its [tests](../../storage/tests/engine/cuts.rs) |
| Asking the old worker, and the operator's word | [`control/bin/src/recover.rs`](../../../control/bin/src/recover.rs) |
| Who gets which standby | [`protect.rs`](../../../control/bin/src/protect.rs) |
| A take-over as a rehearsal | [`rehearse.rs`](../../../control/bin/src/rehearse.rs) |
| Moving the lead, where it can be, to a server whose death no protected machine feels | [`lead.rs`](../../../control/bin/src/lead.rs). It asks [`answering.rs`](../../../cluster/src/raft/network/answering.rs), most of which is virtax's repair `ffd45f7e0` |
| From virtax's rules to these, for good | [`cross.rs`](../../../control/bin/src/cross.rs), [`rules.rs`](../../../cluster/src/rules.rs) |
| The bounds of file 8's small worlds, and the broken rules it has to find | [`cluster/tests/standby.rs`](../../../cluster/tests/standby.rs) |
| The random histories, and what each is checked for | [`cluster/tests/outlive.rs`](../../../cluster/tests/outlive.rs) |
| Metrics: machines by level, how long checkpoints take, what goes to the standbys | [`metrics.rs`](../../../cluster/src/raft/metrics.rs), [`metered.rs`](../../bin/src/metered.rs), and a row in the [overview dashboard](../../../monitoring/dashboards/virtax-overview.json) |
| Both SDKs: `protect`, `recover`, `rehearse` | [`machines.rs`](../../../sdk/rust/src/machines.rs), [`machine.ts`](../../../sdk/typescript/src/machine.ts), and an [example](../../../sdk/typescript/examples/protect.ts) |
| The web console: `protect`, `recover`, and what became of a machine | [`protect.tsx`](../../../console/spa/src/console/machines/protect.tsx), [`recover.tsx`](../../../console/spa/src/console/machines/recover.tsx), [`overview.tsx`](../../../console/spa/src/console/machines/overview.tsx) |

## virtax's own repairs

Everything since virtax v0.1.18 was written from 22 December 2026 on, for the hackathon. Only these 24 repairs are not ours. One
of virtax's authors made them after 0.1.18, and they keep the author's name: `git log --author=Laurentiu $base..` shows them.
Three of them (`7b20b7e18`, `214cb813b`, `ab42fef65`) make what a server keeps readable by root alone. The others touch what is
promised here. Two (`f17bdae12`, `b4240fdbf`) are from [virtax 0.1.30](https://github.com/boxd-sh/virtax/releases/tag/v0.1.30) of
1 January: before, a live move could lose a disk's newest writes, in virtax since 0.1.16 and so in this fork up to
0.1.19-outlive.3. The last three are about the files that a worker reads at its start: before, a power cut in the last moment of a
live move could leave one of them unreadable, and that worker did not start again. So it was in this fork up to 0.1.19-outlive.4.

- `0b1e81689` A call between nodes finds out within seconds that the other is gone, and fails unavailable
- `059903e14` A call between workers is watched whether or not a handle of its channel is left
- `39c1ab0b2` A command whose worker goes mid-stream ends unavailable, and the pings' doc says what they watch
- `ffd45f7e0` The leader never waits for ever on a node, and says when one stops following
  ([#1914](https://github.com/boxd-sh/virtax/issues/1914))
- `cf220dc7e` A flush answers only once every flush asked before it is answered
- `10fc21b85` A flush of a pool volume covers every write answered before it, whichever queue answered it
  ([#2945](https://github.com/boxd-sh/virtax/issues/2945))
- `55840efed` A node gives up a state sent in pieces once no next piece comes for twenty seconds
  ([#2061](https://github.com/boxd-sh/virtax/issues/2061))
- `db1065c05` A read of the pool that fails is a failure, never an answer that nothing is there
- `3f03dda2e` A machine held still finishes every access its processors had begun
- `6f2cd326e` A storage server with a target's pool open keeps the host's processors out of deep idle
- `3b1fbc202` An interrupt raised while its vector is masked is held pending and raised once at the unmask
- `06dbec3e2` A device registers a vector's irqfd only at its first unmask, and a machine checks irqfds once
- `4a2ead182` Every read waiting on a piece the pool failed to give is told the failure
- `9ef575c4a` A device its driver resets has nothing owed of a link that broke before
  ([#2326](https://github.com/boxd-sh/virtax/issues/2326))
- `f2aa1d7c8` A machine's state is carried on whatever its processors were doing, and a refusal names the part
  ([#2442](https://github.com/boxd-sh/virtax/issues/2442))
- `f49554fcc` Cleaning reads what is still read of a disk's log wherever it lies, whatever its writes' size
- `7b20b7e18` The storage server makes what it keeps on the host private to root, and closes what an older build left
- `214cb813b` Virtax's units make their files root's alone, and install-node.sh closes what a node keeps
- `ab42fef65` The worker's put-away file, kept files and vmm logs are read and written by root alone
- `f17bdae12` A place this worker gives back is never granted again until the give-back is agreed
- `b4240fdbf` A take-over and a resume give back only places the record holds here for the layer
- `3b671e870` A worker's own files are as last made safe after a power loss; unreadable ones stop it
- `98f9850e7` Unreadable delete and left-over records stop a worker
- `99c471a0a` A file removed inside a held-still window stays until the window ends, as one written there

Eleven are the original changes line for line. Thirteen had to be fitted to this tree, so a mistake in them is ours: `db1065c05`,
which also changes our `lost.rs`, and the twelve whose message says "carried over" and names virtax's change. (`99c471a0a` says so
too, but is unchanged.)

They are not all that virtax repaired since. Its [release notes](https://github.com/boxd-sh/virtax/releases) have the others, some
about security.
