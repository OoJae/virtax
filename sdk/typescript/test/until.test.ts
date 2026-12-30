import { afterEach, expect, test } from "bun:test";
import { connect, failed, GiB, type Client, type OciMachine } from "virtax";
import { control, type Control } from "../src/testing/control.js";

let cluster: Control;
let client: Client;

afterEach(async () => {
  await client.close();
  await cluster.close();
});

function happen(event: Record<string, unknown>): void {
  const { state } = cluster;
  const full = { at: state["events"].length + 1, time: { seconds: 1_798_761_600, nanos: 0 }, ...event };
  state["events"].push(full);
  for (const listener of state["listeners"]) listener(full);
}

async function running(): Promise<OciMachine> {
  cluster = await control();
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  const network = await client.network.create({});
  return client.machine.create({ cpus: 1, memory: GiB(1), from: await client.image.oci("docker.io/library/alpine:3"), devices: [client.machine.device.net({ network })] });
}

const settled = <T>(promise: Promise<T>) => Promise.race([promise.then(() => "ended", () => "ended"), new Promise((later) => setTimeout(() => later("waiting"), 200))]);

test("until waits for the phase however the machine is wanted, and asks nothing of it", async () => {
  const machine = await running();
  const stopped = client.machine.until(machine, "stopped");
  expect(await settled(stopped)).toBe("waiting");
  const asked = cluster.server.calls.map((call) => call.method).filter((method) => method !== "Machine.Get" && method !== "Cluster.Events");
  await client.machine.stop(machine);
  const now = await stopped;
  expect(now.phase).toBe("stopped");
  expect(asked.filter((method) => method === "Machine.Stop")).toEqual([]);
});

test("a machine removed while it is waited for ends the wait with no-such-machine", async () => {
  const machine = await running();
  await client.machine.stop(machine, { wait: true });
  const back = client.machine.until(machine, "running");
  expect(await settled(back)).toBe("waiting");
  await client.machine.remove(machine);
  const error = await back.catch((caught: unknown) => caught);
  expect(failed(error, "missing")).toBe(true);
  expect((error as { failure: { code: string } }).failure.code).toBe("no-such-machine");
});

test("a machine between the worker it was lost with and the one that goes on with it has not stopped", async () => {
  const shape = { kind: "KIND_EFI", devices: [] };
  const recovery = { from: ["worker-1"], on: "worker-2", disks: ["dsk_1"] };
  // What each read says, one after the other: its worker is lost, its disks are closed, it runs at the other one, and it stops.
  const says = [
    { on: "worker-1", phase: "PHASE_RUNNING", wanted: "PHASE_RUNNING" },
    { on: "worker-2", phase: "PHASE_STOPPED", wanted: "PHASE_RUNNING", recovery },
    { on: "worker-2", phase: "PHASE_STOPPED", wanted: "PHASE_RUNNING" },
    { on: "worker-2", phase: "PHASE_RUNNING", wanted: "PHASE_RUNNING" },
    { phase: "PHASE_STOPPED", wanted: "PHASE_STOPPED" },
  ];
  let read = 0;
  cluster = await control({
    handlers: {
      "Machine.Get": () => {
        const now = says[Math.min(read, says.length - 1)]!;
        read += 1;
        setImmediate(() => happen({ machine_phase: { machine: "mch_1", from: "PHASE_RUNNING", to: "PHASE_STOPPED" } }));
        return { id: "mch_1", shape, ...now };
      },
    },
  });
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  const stopped = await client.machine.until("mch_1", "stopped", { signal: AbortSignal.timeout(60_000) });
  expect(stopped.wanted).toBe("stopped");
  expect(read).toBeGreaterThanOrEqual(says.length);
});
