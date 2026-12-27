import { failed, type Client, type Machine, type NodeName } from "virtax";

/** Its memory and its open connections outlive its server too. Every answer waits for that, so a busy database is better off at "restart". */
export async function keepsRunning(client: Client, machine: Machine): Promise<Machine> {
  const protection = await client.machine.protect(machine, "continue", { wait: true, signal: AbortSignal.timeout(300_000) });
  if (!("arrived" in protection)) throw new Error("somebody protects it no longer");
  console.log(`${protection.arrived.standby?.worker} goes on with it when ${protection.arrived.on} is lost`);
  return protection.arrived;
}

/** At level "disk" somebody has to say that the server is off, and only somebody who has made sure can. */
export async function afterALoss(client: Client, machine: Machine, isOff: (worker: NodeName) => Promise<boolean>): Promise<Machine> {
  try {
    return (await client.machine.recover(machine)).machine;
  } catch (error) {
    if (!failed(error, "conflict") || error.failure.code !== "not-said-off") throw error;
    const { worker, writesMayBeMissing } = error.failure;
    if (writesMayBeMissing) console.log("it was not protected: its last writes may be gone");
    if (!(await isOff(worker))) throw error;
    return (await client.machine.recover(machine, { off: worker })).machine;
  }
}
