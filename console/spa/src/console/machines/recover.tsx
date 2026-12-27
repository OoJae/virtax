import { useState } from "react";
import type { NodeName, Placed } from "@/api/types/cluster";
import { failed, type Failure } from "@/kit/failure";
import { Callout } from "@/ui/callout";
import { Form } from "@/ui/form";
import { tell } from "@/ui/notice";
import { SelectField } from "@/ui/select-field";
import { Sheet } from "@/ui/sheet";
import { SwitchField } from "@/ui/switch-field";
import { api } from "../console";
import { called } from "../words";
import { useWorkers } from "./draft";

/** The two words a recovery needs, that of the machine's worker and that of a standby that could take it over, are given by hand: nobody but the person can know that a server is off. */
export function Recover({ machine, back }: { machine: Placed; back: () => void }) {
  const name = called(machine, machine.id);
  const worker = machine.on ?? "its worker";
  const standby = machine.standby?.stands ? machine.standby.worker : undefined;
  const [on, setOn] = useState<NodeName | undefined>();
  const [off, setOff] = useState(false);
  const [standbyOff, setStandbyOff] = useState(false);
  const [failure, setFailure] = useState<Failure | undefined>();
  const workers = useWorkers().filter((each) => each !== machine.on && each !== standby);
  return (
    <Sheet title={`Recover ${name}`} breadth="narrow" close={back}>
      <Form
        submit="Recover machine"
        does={async () => {
          const answer = await api.machine.recover({ machine: machine.id, on, ...(off ? { off: machine.on } : {}), ...(standbyOff ? { standbyOff: standby } : {}) });
          if (failed(answer)) return setFailure(answer);
          tell({ tone: "done", says: answer.on ? `${name} goes on at ${answer.on}` : `Recovered ${name}` });
          back();
        }}
        cancel={back}
        failure={failure}
      >
        <p className="text-body text-text">{`For a server that is lost. The machine goes on elsewhere, from its disks as the pool has them. What it had in memory is gone.${standby ? ` It has a standby, ${standby}, that takes it over by itself: this is for when both are lost.` : ""}`}</p>
        {!machine.protection?.safe && (
          <Callout tone="warning" title="Its last writes may be missing">
            It is not protected, or not safe yet, so writes it was told are safe may have been on that server alone.
          </Callout>
        )}
        <SwitchField label={`The server of ${worker} is off`} on={off} set={setOff} says="You have made sure of it. If it is only cut off, the machine runs twice until that server hears of it." />
        {standby && <SwitchField label={`The server of ${standby} is off too`} on={standbyOff} set={setStandbyOff} says="The same word about its standby." />}
        <SelectField<NodeName>
          label="Goes on at"
          shape="menu"
          none="The worker the cluster picks"
          options={workers.map((each) => ({ value: each, label: each }))}
          chosen={on}
          choose={setOn}
        />
      </Form>
    </Sheet>
  );
}
