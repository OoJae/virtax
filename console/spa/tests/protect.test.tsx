import { afterEach, beforeAll, describe, expect, test } from "bun:test";
import type { Api } from "../src/api/api";
import type { Member, Placed } from "../src/api/types/cluster";
import type { Event } from "../src/api/types/control";
import type { Action } from "../src/ui/action";

type Kit = {
  React: typeof import("react");
  act: typeof import("react").act;
  createRoot: typeof import("react-dom/client").createRoot;
  Overview: typeof import("../src/console/machines/overview").Overview;
  Protect: typeof import("../src/console/machines/protect").Protect;
  Recover: typeof import("../src/console/machines/recover").Recover;
  EventWords: typeof import("../src/console/cluster/event").EventWords;
  stress: typeof import("../src/console/cluster/event").stress;
  machineActions: typeof import("../src/console/machines/actions").machineActions;
  nodeActions: typeof import("../src/console/cluster/node-actions").nodeActions;
  words: typeof import("../src/console/words");
  places: typeof import("../src/console/places");
  fakeApi: typeof import("../src/api/fake").fakeApi;
  api: Api;
};

let kit: Kit;

beforeAll(async () => {
  const React = await import("react");
  kit = {
    React,
    act: React.act,
    createRoot: (await import("react-dom/client")).createRoot,
    Overview: (await import("../src/console/machines/overview")).Overview,
    Protect: (await import("../src/console/machines/protect")).Protect,
    Recover: (await import("../src/console/machines/recover")).Recover,
    EventWords: (await import("../src/console/cluster/event")).EventWords,
    stress: (await import("../src/console/cluster/event")).stress,
    machineActions: (await import("../src/console/machines/actions")).machineActions,
    nodeActions: (await import("../src/console/cluster/node-actions")).nodeActions,
    words: await import("../src/console/words"),
    places: await import("../src/console/places"),
    fakeApi: (await import("../src/api/fake")).fakeApi,
    api: (await import("../src/console/console")).api,
  };
});

const kept: Partial<Record<keyof Api, unknown>> = {};

function answering(area: keyof Api, calls: Record<string, (request: never) => Promise<unknown>>): void {
  kept[area] ??= { ...(kit.api[area] as object) };
  Object.assign(kit.api[area] as object, calls);
}

afterEach(() => {
  for (const [area, calls] of Object.entries(kept)) Object.assign(kit.api[area as keyof Api] as object, calls);
  document.body.innerHTML = "";
});

async function shown(element: import("react").ReactElement): Promise<{ done: () => Promise<void> }> {
  const { act, createRoot } = kit;
  const page = document.createElement("div");
  document.body.appendChild(page);
  const root = createRoot(page);
  await act(async () => root.render(element));
  await act(async () => new Promise((later) => setTimeout(later, 20)));
  return { done: async () => act(async () => root.unmount()) };
}

function field(name: string): string | undefined {
  const line = [...document.querySelectorAll("dt")].find((each) => each.textContent === name);
  return line?.nextElementSibling?.textContent ?? undefined;
}

function action(actions: (Action | "line")[], label: string): Action | undefined {
  return actions.find((each): each is Action => each !== "line" && each.label === label);
}

async function click(what: Element | undefined | null): Promise<void> {
  if (!(what instanceof HTMLElement)) throw new Error("nothing to click");
  await kit.act(async () => what.click());
  await kit.act(async () => new Promise((later) => setTimeout(later, 20)));
}

const button = (label: string) => [...document.querySelectorAll("button")].find((each) => each.textContent === label);
const labelled = (label: string) => document.getElementById([...document.querySelectorAll("label")].find((each) => each.textContent === label)?.htmlFor ?? "");

const machine = { id: "mch_a", name: "db", shape: { cpus: 1, memory: 1024 ** 3, kind: "oci", devices: [] }, on: "wrk-0", phase: "running", wanted: "running", made: "2026-12-27T09:00:00Z" } as unknown as Placed;
const safe = { ...machine, protection: { level: "continue", safe: true }, standby: { worker: "wrk-1", stands: true } } as Placed;

describe("how a machine is protected, in words", () => {
  test("says what holds now, and never more", () => {
    const { protectedAs } = kit.words;
    expect(protectedAs(machine)).toStartWith("Not protected");
    expect(protectedAs({ protection: { level: "disk", safe: false } })).toBe("Level disk, not safe yet: the pool still lacks something that was written before");
    expect(protectedAs({ protection: { level: "disk", safe: true } })).toBe("Level disk: every flush is in the pool");
    expect(protectedAs({ protection: { level: "restart", safe: true } })).toBe("Level restart: its disks are safe, and it has no standby yet");
    expect(protectedAs({ protection: { level: "continue", safe: true }, noStandby: "wrk-0 is the only worker, and a standby is always another one" })).toBe(
      "Level continue: its disks are safe, and it has no standby, as wrk-0 is the only worker, and a standby is always another one",
    );
    expect(protectedAs({ protection: { level: "continue", safe: true }, standby: { worker: "wrk-1", stands: false } })).toBe("Level continue: its disks are safe, and wrk-1 is getting ready to take it over");
    expect(protectedAs(safe)).toBe("Level continue: wrk-1 takes it over when its worker is lost");
  });

  test("says what is left to do after a recovery, and nothing once all is done", () => {
    const { stillToRecover } = kit.words;
    expect(stillToRecover(undefined)).toBeUndefined();
    expect(stillToRecover({})).toBeUndefined();
    expect(stillToRecover({ on: "wrk-1", disks: ["dsk_a", "dsk_b"] })).toBe("wrk-1 closes 2 disks");
    expect(stillToRecover({ from: ["wrk-0"] })).toBe("wrk-0 may still write to what it had of its disks: nothing of that is used again before it says that it does not");
  });

  test("the overview shows both", async () => {
    let view = await shown(kit.React.createElement(kit.Overview, { machine: safe }));
    expect(field("Protection")).toBe("Level continue: wrk-1 takes it over when its worker is lost");
    expect(field("Still to do")).toBeUndefined();
    await view.done();
    view = await shown(kit.React.createElement(kit.Overview, { machine: { ...machine, recovery: { on: "wrk-1", disks: ["dsk_a"] } } }));
    expect(field("Still to do")).toBe("wrk-1 closes 1 disk");
    await view.done();
  });

  test("the overview says why a machine that is to have a standby has none", async () => {
    const without = { ...safe, standby: undefined, noStandby: "no other worker can take it over: wrk-1 is full" };
    const view = await shown(kit.React.createElement(kit.Overview, { machine: without }));
    expect(field("Protection")).toBe("Level continue: its disks are safe, and it has no standby, as no other worker can take it over: wrk-1 is full");
    await view.done();
  });
});

describe("the forms", () => {
  test("each has a place of its own to come back to", () => {
    for (const doing of ["protect", "recover"] as const) {
      expect(kit.places.parse("/machines/mch_a/overview", `?doing=${doing}`)).toMatchObject({ at: "machines", open: "mch_a", doing });
    }
  });

  test("protect asks for the level the machine has, or restart, and closes once it is taken", async () => {
    const asked: unknown[] = [];
    let closed = 0;
    answering("machine", { protect: async (request: never) => (asked.push(request), machine) });
    for (const it of [machine, safe]) {
      const form = await shown(kit.React.createElement(kit.Protect, { machine: it, back: () => closed++ }));
      await click(button("Protect machine"));
      await form.done();
    }
    expect(asked).toEqual([
      { machine: "mch_a", level: "restart" },
      { machine: "mch_a", level: "continue" },
    ]);
    expect(closed).toBe(2);
  });

  test("a level that cannot be had says why, and stays open", async () => {
    let closed = 0;
    answering("machine", { protect: async () => ({ failure: "conflict", reason: "the machine cannot have a standby now", machine: "mch_a", why: "it has more than 4 GiB of memory" }) });
    const form = await shown(kit.React.createElement(kit.Protect, { machine, back: () => closed++ }));
    await click(button("Protect machine"));
    expect(document.body.textContent).toContain("cannot have a standby now");
    expect(closed).toBe(0);
    await form.done();
  });

  test("recover gives no word nobody gave, and one for each server that is switched to off", async () => {
    const asked: unknown[] = [];
    answering("cluster", { nodes: async () => ({ controls: [], members: [] }) });
    answering("machine", { recover: async (request: never) => (asked.push(request), { failure: "conflict", reason: "the worker is silent, and nobody has said that its server is off", machine: "mch_a", worker: "wrk-0", writesMayBeMissing: false, heard: false }) });
    const form = await shown(kit.React.createElement(kit.Recover, { machine: safe, back: () => {} }));
    expect(document.body.textContent).not.toContain("Its last writes may be missing");
    await click(button("Recover machine"));
    await click(labelled("The server of wrk-0 is off"));
    await click(button("Recover machine"));
    await click(labelled("The server of wrk-1 is off too"));
    await click(button("Recover machine"));
    expect(JSON.parse(JSON.stringify(asked))).toEqual([{ machine: "mch_a" }, { machine: "mch_a", off: "wrk-0" }, { machine: "mch_a", off: "wrk-0", standbyOff: "wrk-1" }]);
    await form.done();
  });

  test("recover warns when the machine is not protected, and asks nothing about a standby it has not", async () => {
    answering("cluster", { nodes: async () => ({ controls: [], members: [] }) });
    const form = await shown(kit.React.createElement(kit.Recover, { machine, back: () => {} }));
    expect(document.body.textContent).toContain("Its last writes may be missing");
    expect(document.body.textContent).not.toContain("is off too");
    await form.done();
  });
});

describe("the menus", () => {
  test("a machine is protected, or no longer after a question", () => {
    expect(action(kit.machineActions(machine), "Protect")).toBeDefined();
    expect(action(kit.machineActions(machine), "Protect no longer")).toBeUndefined();
    expect(action(kit.machineActions(safe), "Change protection")).toBeDefined();
    expect(action(kit.machineActions(safe), "Protect no longer")!.asks?.says).toContain("its last writes can be too");
    expect(action(kit.machineActions({ ...machine, on: undefined }), "Recover from a lost server")!.off).toBe("It is on no worker");
  });

  test("only a dead worker leaves on somebody's word", async () => {
    const asked: unknown[] = [];
    answering("cluster", { leave: async (request: never) => (asked.push(request), { left: "wrk-0" }) });
    const worker = { kind: "worker", name: "wrk-0", at: "10.0.1.10", membership: "serving", placement: "included", health: "alive" } as Member;
    const label = "Leave: its server never comes back";
    expect(action(kit.nodeActions(worker), label)).toBeUndefined();
    const leave = action(kit.nodeActions({ ...worker, health: "dead" } as Member), label)!;
    expect(leave.asks?.typed).toBe("wrk-0");
    await leave.does();
    expect(asked).toEqual([{ node: "wrk-0", isOff: true }]);
  });
});

describe("the events", () => {
  const said = async (event: object): Promise<string> => {
    const line = await shown(kit.React.createElement(kit.EventWords, { event: { at: 1, time: "2026-12-27T09:00:00Z", ...event } as Event }));
    const words = document.body.textContent ?? "";
    await line.done();
    document.body.innerHTML = "";
    return words.replace(/ ,/g, ",").replace(/ :/g, ":");
  };

  test("tell of a protection, a loss and a return", async () => {
    expect(await said({ what: "machine-protection", machine: "mch_a", level: "continue", safe: true, standby: "wrk-1" })).toBe("machine mch_a is protected at level continue, taken over by node wrk-1 when its worker is lost");
    expect(await said({ what: "machine-protection", machine: "mch_a", level: "disk", safe: false })).toBe("machine mch_a is protected at level disk, and not safe yet");
    expect(await said({ what: "machine-protection", machine: "mch_a", safe: false })).toBe("machine mch_a is not protected any more");
    expect(await said({ what: "machine-recovering", machine: "mch_a", from: "wrk-0", on: "wrk-1", writesMayBeMissing: true })).toBe("Lost node wrk-0 under machine mch_a, which goes on at node wrk-1: writes it was told are safe may be missing");
    expect(await said({ what: "machine-recovered", machine: "mch_a", on: "wrk-1" })).toBe("machine mch_a is recovered: its disks are closed");
    expect(await said({ what: "node-writes-no-more", node: "wrk-0" })).toBe("node wrk-0 writes no more to what it had of machines that were taken from it");
  });

  test("a loss stands out, most of all where writes may be missing", () => {
    const loss = { at: 1, time: "", what: "machine-recovering", machine: "mch_a", from: "wrk-0", writesMayBeMissing: false } as const;
    expect(kit.stress(loss)).toBe("warning");
    expect(kit.stress({ ...loss, writesMayBeMissing: true })).toBe("bad");
  });
});

describe("the fake control plane", () => {
  test("protects, and recovers only from a silent worker and with every word it needs", async () => {
    const fake = kit.fakeApi(() => "rows");
    const listed = await fake.machine.list({});
    if ("failure" in listed) throw new Error("no machines");
    const web = listed.machines.find((each) => each.name === "web-1")!;
    expect(await fake.machine.protect({ machine: web.id, level: "restart" })).toMatchObject({ protection: { level: "restart", safe: true }, standby: { stands: true } });
    expect(await fake.machine.recover({ machine: web.id, off: web.on })).toMatchObject({ failure: "conflict", worker: web.on, how: "takes connections" });
    const plain = await fake.machine.unprotect({ machine: web.id });
    expect("protection" in plain || "standby" in plain).toBe(false);
  });
});
