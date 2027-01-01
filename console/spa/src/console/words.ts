import type { Level, Placed, Recovery } from "@/api/types/cluster";
import type { Pinned } from "@/api/types/model";

export type Described = { name?: string; labels?: Record<string, string>; tags?: string[] };

export function shortened(id: string): string {
  return id.length > 14 ? `${id.slice(0, 8)}…${id.slice(-4)}` : id;
}

export function called(thing: Described, id: string): string {
  return thing.name ? thing.name : shortened(id);
}

type Seen = { labels: Record<string, string[]>; tags: string[] };

const seenOf = new WeakMap<readonly Described[], Seen>();

export function seen(things: Described[]): Seen {
  const known = seenOf.get(things);
  if (known !== undefined) return known;
  const found = seenIn(things);
  seenOf.set(things, found);
  return found;
}

function seenIn(things: Described[]): Seen {
  const labels: Record<string, Set<string>> = {};
  const tags = new Set<string>();
  for (const thing of things) {
    for (const [key, value] of Object.entries(thing.labels ?? {})) (labels[key] ??= new Set()).add(value);
    for (const tag of thing.tags ?? []) tags.add(tag);
  }
  return {
    labels: Object.fromEntries(Object.keys(labels).sort().map((key) => [key, [...labels[key]].sort()])),
    tags: [...tags].sort(),
  };
}

export function counted(count: number, one: string, many: string): string {
  return `${count} ${count === 1 ? one : many}`;
}

export function pinnedOn(pinned: Pinned | undefined): string {
  if (!pinned) return "No";
  if (pinned.workers === 0) return "No worker of its architecture yet";
  const where = pinned.on.length === pinned.workers && !pinned.to ? "On every worker" : `On ${pinned.on.length} of ${pinned.workers} workers`;
  return pinned.waiting ? `${where}: ${pinned.waiting}` : where;
}

/** What each level keeps when the server of a machine is lost, and what it costs. */
export const levels: Record<Level, string> = {
  disk: "Its disks. Somebody recovers it on another worker. Every flush waits for the pool.",
  restart: "Its disks, and it starts again on another worker by itself. Every answer waits for a short question to that worker.",
  continue: "All of it: another worker goes on with it, memory and connections included. Every answer waits until that worker has what led to it.",
};

export function protectedAs(machine: Pick<Placed, "protection" | "standby" | "noStandby">): string {
  const { protection, standby, noStandby } = machine;
  if (!protection) return "Not protected: writes that a program was told are safe can be lost with its worker's server";
  if (!protection.safe) return `Level ${protection.level}, not safe yet: the pool still lacks something that was written before`;
  if (protection.level === "disk") return "Level disk: every flush is in the pool";
  if (!standby) return `Level ${protection.level}: its disks are safe, and it has no standby${noStandby ? `, as ${noStandby}` : " yet"}`;
  return standby.stands ? `Level ${protection.level}: ${standby.worker} takes it over when its worker is lost` : `Level ${protection.level}: its disks are safe, and ${standby.worker} is getting ready to take it over`;
}

export function stillToRecover(recovery: Recovery | undefined): string | undefined {
  if (!recovery) return undefined;
  const disks = recovery.disks?.length ?? 0;
  const closing = disks > 0 ? `${recovery.on ?? "A worker"} closes ${counted(disks, "disk", "disks")}` : undefined;
  const from = recovery.from ?? [];
  const waiting = from.length > 0 ? `${from.join(" and ")} may still write to what it had of its disks: nothing of that is used again before it says that it does not` : undefined;
  return [closing, waiting].filter((part) => part !== undefined).join(". ") || undefined;
}
