import { useState } from "react";
import type { Level, Placed } from "@/api/types/cluster";
import { failed, type Failure } from "@/kit/failure";
import { Form } from "@/ui/form";
import { tell } from "@/ui/notice";
import { SelectField } from "@/ui/select-field";
import { Sheet } from "@/ui/sheet";
import { api } from "../console";
import { called, levels } from "../words";

export function Protect({ machine, back }: { machine: Placed; back: () => void }) {
  const name = called(machine, machine.id);
  const [level, setLevel] = useState<Level>(machine.protection?.level ?? "restart");
  const [failure, setFailure] = useState<Failure | undefined>();
  return (
    <Sheet title={`Protect ${name}`} breadth="narrow" close={back}>
      <Form
        submit="Protect machine"
        does={async () => {
          const answer = await api.machine.protect({ machine: machine.id, level });
          if (failed(answer)) return setFailure(answer);
          tell({ tone: "done", says: `Protecting ${name} at level ${level}` });
          back();
        }}
        cancel={back}
        failure={failure}
      >
        <SelectField<Level>
          label="What outlives its server"
          shape="cards"
          options={(Object.keys(levels) as Level[]).map((value) => ({ value, label: value, says: levels[value] }))}
          chosen={level}
          choose={(chosen) => chosen && setLevel(chosen)}
        />
      </Form>
    </Sheet>
  );
}
