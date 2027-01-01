import { afterEach, beforeEach, expect, test } from "bun:test";
import { connect, VirtaxError, type Client, type ClusterEvent, type Failure, type OciMachine } from "virtax";
import { control, type Control } from "../src/testing/control.js";
import { Failed } from "../src/testing/fake.js";
import { afterALoss, keepsRunning } from "../examples/protect.js";

let cluster: Control;
let client: Client;

function happen(event: Record<string, unknown>): void {
  const { state } = cluster;
  const full = { at: state["events"].length + 1, time: { seconds: 1_798_761_600, nanos: 0 }, ...event };
  state["events"].push(full);
  for (const listener of state["listeners"]) listener(full);
}

beforeEach(async () => {
  cluster = await control();
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
});

afterEach(async () => {
  await client.close();
  await cluster.close();
});

async function aMachine(protect?: "disk" | "restart" | "continue"): Promise<OciMachine> {
  return client.machine.create({ from: await client.image.oci("docker.io/library/alpine:3"), ...(protect !== undefined ? { protect } : {}) });
}

async function failure(promise: Promise<unknown>): Promise<Failure> {
  const error = await promise.then(
    () => undefined,
    (caught: unknown) => caught,
  );
  expect(error).toBeInstanceOf(VirtaxError);
  return (error as VirtaxError).failure;
}

/** Runs `run` with what an example prints kept from the test's own output, and answers what it printed. */
async function printed(run: () => Promise<unknown>): Promise<string[]> {
  const { log } = console;
  const lines: string[] = [];
  console.log = (line: string) => void lines.push(line);
  await run().finally(() => (console.log = log));
  return lines;
}

test("a machine is protected at each level, and no longer", async () => {
  const machine = await aMachine();
  expect(machine.protection).toBeUndefined();
  const disk = await client.machine.protect(machine, "disk");
  expect(disk.protection).toEqual({ level: "disk", safe: true });
  expect(disk.standby).toBeUndefined();
  for (const level of ["restart", "continue"] as const) {
    const stands = await client.machine.protect(machine.id, level);
    expect(stands.protection).toEqual({ level, safe: true });
    expect(stands.standby).toEqual({ worker: "worker-2", ready: true });
  }
  const plain = await client.machine.unprotect(machine);
  expect("protection" in plain || "standby" in plain || "recovery" in plain).toBe(false);
});

test("a machine is protected from its first write on", async () => {
  const machine = await aMachine("restart");
  expect(machine).toMatchObject({ kind: "oci", protection: { level: "restart", safe: true }, standby: { worker: "worker-2" } });
  expect((await client.machine.get(machine)).protection).toEqual({ level: "restart", safe: true });
});

test("the wait for a level ends once the disks are safe and the standby is ready, and not before", async () => {
  await client.close();
  await cluster.close();
  // What each read of the machine says, one after the other: its disks are not in the pool yet, its standby is not ready yet, it is.
  const says = [
    { protection: { level: "LEVEL_CONTINUE", safe: false } },
    { protection: { level: "LEVEL_CONTINUE", safe: true } },
    { protection: { level: "LEVEL_CONTINUE", safe: true }, standby: { node: "worker-2", stands: false } },
    { protection: { level: "LEVEL_CONTINUE", safe: true }, standby: { node: "worker-2", stands: true } },
  ];
  let read = 0;
  const machine = (more: object) => ({ id: "mch_p1", on: "worker-1", phase: "PHASE_RUNNING", wanted: "PHASE_RUNNING", shape: { kind: "KIND_OCI", cpus: 1, memory: 2 ** 30, devices: [] }, ...more });
  cluster = await control({
    handlers: {
      "Machine.Protect": () => machine(says[0]!),
      "Machine.Get": () => {
        const now = says[Math.min(read, says.length - 1)]!;
        read += 1;
        setImmediate(() => happen({ machine_protection: { machine: "mch_p1", level: "LEVEL_CONTINUE", safe: true } }));
        return machine(now);
      },
    },
  });
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  const arrival = await client.machine.protect("mch_p1", "continue", { wait: true, signal: AbortSignal.timeout(60_000) });
  expect(arrival).toMatchObject({ arrived: { standby: { worker: "worker-2", ready: true } } });
  expect(read).toBe(says.length);
});

test("the wait for a level is overtaken only by a machine that was seen protected, not by a read from before it was", async () => {
  const machine = (more: object) => ({ id: "mch_p1", on: "worker-1", phase: "PHASE_RUNNING", wanted: "PHASE_RUNNING", shape: { kind: "KIND_OCI", cpus: 1, memory: 2 ** 30, devices: [] }, ...more });
  const unsafe = { protection: { level: "LEVEL_DISK", safe: false } };
  const safe = { protection: { level: "LEVEL_DISK", safe: true } };
  // What each read says, one after the other. A control node that is behind still shows the machine as it was before.
  const lives: [object[], string][] = [
    [[{}, {}, unsafe, safe], "arrived"],
    [[{}, unsafe, {}], "overtaken"],
  ];
  for (const [says, ends] of lives) {
    await client.close();
    await cluster.close();
    let read = 0;
    cluster = await control({
      handlers: {
        "Machine.Protect": () => machine(unsafe),
        "Machine.Get": () => {
          const now = says[Math.min(read, says.length - 1)]!;
          read += 1;
          setImmediate(() => happen({ machine_protection: { machine: "mch_p1", level: "LEVEL_DISK", safe: true } }));
          return machine(now);
        },
      },
    });
    client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
    const arrival = await client.machine.protect("mch_p1", "disk", { wait: true, signal: AbortSignal.timeout(60_000) });
    expect(Object.keys(arrival)).toEqual([ends]);
    expect(read).toBe(says.length);
  }
});

test("the wait for a level ends at the one that was asked for, not at the one the machine had before", async () => {
  const machine = (more: object) => ({ id: "mch_p1", on: "worker-1", phase: "PHASE_RUNNING", wanted: "PHASE_RUNNING", shape: { kind: "KIND_OCI", cpus: 1, memory: 2 ** 30, devices: [] }, ...more });
  const before = { protection: { level: "LEVEL_DISK", safe: true } };
  const agreed = { protection: { level: "LEVEL_CONTINUE", safe: true } };
  const ready = { ...agreed, standby: { node: "worker-2", stands: true } };
  // What each read says and the level the event after it names, one after the other. No read of the last one ever shows the level asked for, and the
  // first event of it is from before it was asked for.
  const lives: [[object, string][], string][] = [
    [[[before, "LEVEL_CONTINUE"], [agreed, "LEVEL_CONTINUE"], [ready, "LEVEL_CONTINUE"]], "arrived"],
    [[[before, "LEVEL_CONTINUE"], [before, "LEVEL_CONTINUE"], [ready, "LEVEL_CONTINUE"]], "arrived"],
    [[[agreed, "LEVEL_CONTINUE"], [before, "LEVEL_DISK"]], "overtaken"],
    [[[{}, "LEVEL_NONE"], [{}, "LEVEL_CONTINUE"], [{}, "LEVEL_NONE"], [{}, "LEVEL_NONE"]], "overtaken"],
  ];
  for (const [says, ends] of lives) {
    await client.close();
    await cluster.close();
    let read = 0;
    cluster = await control({
      handlers: {
        "Machine.Protect": () => machine(agreed),
        "Machine.Get": () => {
          const [now, level] = says[Math.min(read, says.length - 1)]!;
          read += 1;
          setImmediate(() => happen({ machine_protection: { machine: "mch_p1", level, safe: level !== "LEVEL_NONE" } }));
          return machine(now);
        },
      },
    });
    client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
    const arrival = await client.machine.protect("mch_p1", "continue", { wait: true, signal: AbortSignal.timeout(60_000) });
    expect(Object.keys(arrival)).toEqual([ends]);
    expect(read).toBe(says.length);
  }
});

test("a lost machine is recovered only with the word that its server is off", async () => {
  const machine = await aMachine();
  const refused = await failure(client.machine.recover(machine));
  expect(refused).toMatchObject({ class: "conflict", code: "not-said-off", machine: machine.id, worker: "worker-1", on: "worker-2", writesMayBeMissing: true });
  expect("proposed" in refused).toBe(false);
  const { machine: now, ...how } = await client.machine.recover(machine, { off: "worker-1" });
  expect(how).toEqual({ from: "worker-1", on: "worker-2", writesMayBeMissing: true });
  expect(now.on).toBe("worker-2");
});

test("a worker whose server is lost leaves without being drained, with the word that it is off", async () => {
  const machine = await aMachine();
  expect((await failure(client.node.leave("worker-1", { isOff: true }))).code).toBe("node-not-drained");
  await client.machine.recover(machine, { off: "worker-1" });
  for (const unsaid of [undefined, {}, { isOff: false }]) expect((await failure(client.node.leave("worker-1", unsaid))).code).toBe("node-not-drained");
  await client.node.leave("worker-1", { isOff: true });
  expect((await client.node.list()).map((node) => node.name)).not.toContain("worker-1");
});

test("a server that answers, and all else that keeps a machine from being recovered, is told in the cluster's own fields", async () => {
  await client.close();
  await cluster.close();
  const refusals: [Failed, object][] = [
    [new Failed("conflict", "it still answers", { worker: "worker-1", at: "10.0.0.11:7402", how: "takes connections" }, "virtax.control.cluster.StillAnswers"), { code: "still-answers", worker: "worker-1", how: "takes connections" }],
    [new Failed("conflict", "it cannot be recovered", { what: "mch_p1", why: "it is on no worker" }, "virtax.cluster.NotRecovered"), { code: "not-recovered", why: "it is on no worker" }],
    [new Failed("conflict", "it cannot have a standby", { machine: "mch_p1", why: "it has more than 4 GiB of memory" }, "virtax.cluster.NoStandby"), { code: "no-standby", why: "it has more than 4 GiB of memory" }],
  ];
  const left = [...refusals];
  cluster = await control({
    handlers: {
      "Machine.Recover": () => {
        throw left.shift()![0];
      },
    },
  });
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  for (const [, fields] of refusals) {
    const said = await failure(client.machine.recover("mch_p1"));
    expect(said).toMatchObject({ class: "conflict", ...fields });
    expect("proposed" in said).toBe(false);
  }
});

test("what is still to be done after a recovery is on the machine", async () => {
  await client.close();
  await cluster.close();
  cluster = await control({
    handlers: {
      "Machine.Get": () => ({ id: "mch_p1", on: "worker-2", shape: { kind: "KIND_EFI", devices: [] }, recovery: { from: ["worker-1"], on: "worker-2", disks: ["dsk_p1"] } }),
    },
  });
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  expect((await client.machine.get("mch_p1")).recovery).toEqual({ from: ["worker-1"], on: "worker-2", disks: ["dsk_p1"] });
});

test("the events tell of a protection and of a recovery", async () => {
  const machine = await aMachine();
  await client.machine.protect(machine, "restart");
  await client.machine.unprotect(machine);
  await client.machine.recover(machine, { off: "worker-1" });
  happen({ node_writes_no_more: { node: "worker-1" } });
  const seen: Record<string, unknown>[] = [];
  const wanted = ["machine-protection", "machine-recovering", "machine-recovered", "node-writes-no-more"];
  for await (const event of client.events.watch({ after: 0, signal: AbortSignal.timeout(60_000) })) {
    if (!wanted.includes(event.what)) continue;
    const { at: _at, time: _time, ...rest } = event as ClusterEvent & Record<string, unknown>;
    seen.push(rest);
    if (event.what === "node-writes-no-more") break;
  }
  expect(seen).toEqual([
    { what: "machine-protection", machine: machine.id, level: "restart", safe: true, standby: "worker-2" },
    { what: "machine-protection", machine: machine.id, safe: false },
    { what: "machine-recovering", machine: machine.id, from: "worker-1", on: "worker-2", writesMayBeMissing: true, by: "person" },
    { what: "machine-recovered", machine: machine.id, on: "worker-2" },
    { what: "node-writes-no-more", node: "worker-1" },
  ]);
});

test("the example: protected with its memory, and recovered with a word", async () => {
  const machine = await aMachine();
  expect(await printed(() => keepsRunning(client, machine))).toEqual(["worker-2 goes on with it when worker-1 is lost"]);
  expect(await printed(() => afterALoss(client, machine, async (worker) => worker === "worker-1"))).toEqual([]);
  expect((await client.machine.get(machine)).on).toBe("worker-2");
  expect((await failure(afterALoss(client, machine, async () => false))).code).toBe("not-said-off");
});

test("a take-over is rehearsed, and what boot it is after it says whether the memory is kept", async () => {
  const machine = await aMachine("continue");
  const { machine: now, ...how } = await client.machine.rehearse(machine);
  expect(how).toEqual({ from: "worker-1", on: "worker-2", wentOn: true, afterMs: 400 });
  expect(now.on).toBe("worker-2");
  // The machine of this control has no /proc of its own, so its boot is written where a real one says it.
  const boots = async (id: string) => client.machine.fs.write(machine, "/proc/sys/kernel/random/boot_id", id);
  await boots("one\n");
  expect((await client.machine.rehearse(machine)).keptMemory).toBe(true);
  await client.machine.protect(machine, "restart");
  const refused = await failure(client.machine.rehearse(machine));
  expect(refused).toMatchObject({ class: "conflict", code: "not-recovered", why: "nothing takes it over by itself: only level continue is rehearsed" });
});

test("why a machine has no standby is on the machine", async () => {
  await client.close();
  await cluster.close();
  const why = "no other worker can take it over: worker-2 is full";
  cluster = await control({
    handlers: {
      "Machine.Get": () => ({ id: "mch_p1", on: "worker-1", shape: { kind: "KIND_EFI", devices: [] }, protection: { level: "LEVEL_CONTINUE", safe: true }, no_standby: why }),
    },
  });
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  expect((await client.machine.get("mch_p1")).noStandby).toBe(why);
});
