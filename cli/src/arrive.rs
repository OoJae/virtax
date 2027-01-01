use serde_json::json;
use virtax::{CalledOff, Client, Doing, Level, Machine, NodeName, Phase};
use virtax_client::api::cluster::{self as cluster_api, event::What, machine_called_off};
use virtax_machine::proto as model;

use crate::failure::{Class, Failure};
use crate::json::Json;
use crate::out::{Out, Status, View};

type Cluster = cluster_api::cluster_client::ClusterClient<virtax_client::Link>;

/// What a wait ends at: a phase, a move that has landed, a level that holds, or a machine that is as it is wanted after
/// it was recovered.
#[derive(Clone)]
pub enum Until {
    Phase(Phase),
    /// A move, as its answer said it: from the worker the machine was on, to
    /// the one it was going to (`None` when the answer did not say).
    Moved {
        from: Option<NodeName>,
        to: Option<NodeName>,
    },
    /// The machine is protected at this level, and safe at it.
    Safe(Level),
    Recovered {
        from: NodeName,
        /// The call-off the recovery's answer showed: one of before it.
        standing: Option<CalledOff>,
        /// The answer had no disk left to close: the recovery was over before, and no event tells of it any more.
        over: bool,
    },
}

/// The cluster's events, followed from before the operation is asked for so that none is missed: about one machine,
/// or about every machine until the one asked for is known (a machine being made has no id before it is made).
pub struct Following {
    client: Client,
    cluster: Cluster,
    machine: String,
    events: Box<tonic::Streaming<cluster_api::Event>>,
    last: Option<u64>,
}

/// How long the operation waits for its stream of events to have started; it is asked for only once the stream has.
/// Control fixes where a stream begins when it starts it, so everything from then on is in it, the call-off of what
/// is asked included; asked for before, what is done before the stream starts would be told to no one, and a read
/// cannot tell a call-off from the one before it. A stream that does not start in time fails the wait, nothing asked.
const STARTED_WITHIN: std::time::Duration = std::time::Duration::from_secs(10);

/// How long a wait goes without an event before it reads the machine again all the same, as in the TypeScript SDK. The
/// events may come from one control node and the reads go to another: one that is a moment behind still shows the
/// machine as it was before the event, and no other event may follow.
const READ_AGAIN_AFTER: std::time::Duration = std::time::Duration::from_secs(3);

pub async fn follow(client: &Client, machine: &str) -> Result<Following, Failure> {
    let cluster = client.services().cluster.clone();
    Ok(Following {
        client: client.clone(),
        events: start(&cluster, Some(machine)).await?,
        cluster,
        machine: machine.to_owned(),
        last: None,
    })
}

/// Every machine's events, for a wait whose machine is known only once it is asked for.
pub async fn follow_all(client: &Client) -> Result<Following, Failure> {
    let cluster = client.services().cluster.clone();
    Ok(Following {
        client: client.clone(),
        events: start(&cluster, None).await?,
        cluster,
        machine: String::new(),
        last: None,
    })
}

async fn start(
    cluster: &Cluster,
    machine: Option<&str>,
) -> Result<Box<tonic::Streaming<cluster_api::Event>>, Failure> {
    let mut cluster = cluster.clone();
    let request = cluster_api::EventsRequest {
        after: None,
        follow: Some(true),
        machine: machine.map(str::to_owned),
        node: None,
    };
    match tokio::time::timeout(STARTED_WITHIN, cluster.events(request)).await {
        Ok(opened) => Ok(Box::new(opened?.into_inner())),
        Err(_) => Err(Failure::unavailable(
            "the cluster's events did not start within 10 s, so nothing was asked; ask again, or ask without waiting",
        )),
    }
}

async fn open(
    cluster: &mut Cluster,
    machine: Option<&str>,
    after: Option<u64>,
) -> Result<tonic::Streaming<cluster_api::Event>, Failure> {
    let request = cluster_api::EventsRequest {
        after,
        follow: Some(true),
        machine: machine.map(str::to_owned),
        node: None,
    };
    Ok(cluster.events(request).await?.into_inner())
}

/// A machine once it is where it was asked to be.
pub struct Arrived(pub Machine);

impl Arrived {
    pub fn json(&self) -> Json {
        let mut answer = json!({ "machine": self.0.id.as_str(), "phase": self.0.phase.as_str() });
        if let Some(on) = &self.0.on {
            answer["on"] = on.as_str().into();
        }
        Json::from(answer)
    }

    pub fn phase_view(&self) -> View {
        View::Text(format!("The machine {} is {}.", self.0.id, self.0.phase))
    }

    pub fn on_view(&self) -> View {
        View::Text(format!(
            "The machine {} is on {}.",
            self.0.id,
            self.0.on.as_ref().map_or("no worker", |on| on.as_str())
        ))
    }
}

impl Until {
    fn called_off_by(&self) -> Option<Doing> {
        match self {
            Self::Moved { .. } => Some(Doing::Move),
            Self::Phase(Phase::Hibernated) => Some(Doing::Hibernation),
            Self::Phase(Phase::Running) => Some(Doing::Start),
            Self::Phase(_) | Self::Safe(_) | Self::Recovered { .. } => None,
        }
    }
}

fn arrived(machine: &Machine, until: &Until) -> bool {
    match until {
        Until::Phase(wanted) => machine.phase == *wanted,
        Until::Moved { .. } => {
            machine.moving.is_none()
                && machine.arriving.is_none()
                && matches!(machine.phase, Phase::Running | Phase::Paused)
        }
        Until::Safe(_) | Until::Recovered { .. } => false,
    }
}

/// Whether no disk of the machine is still to be closed after a recovery.
fn closed(machine: &Machine) -> bool {
    let recovery = machine.recovery.as_ref();
    recovery.is_none_or(|recovery| recovery.disks.is_empty())
}

/// Whether the machine is protected at this level, whether or not it is safe yet.
fn is_at(machine: &Machine, level: Level) -> bool {
    machine.protection.is_some_and(|now| now.level == level)
}

/// The one predicate of a waited protection: `Ok` once the level asked for holds, and a failure when the machine was
/// seen at it and is no longer. A read at another or at none before that is one from before it was asked for.
fn safe(machine: &Machine, level: Level, seen: Seen) -> Option<Result<(), Failure>> {
    if is_at(machine, level) {
        return machine.is_protected().then_some(Ok(()));
    }
    seen.current.then(|| {
        let why = match machine.protection {
            Some(_) => "the machine is protected at another level now",
            None => "the machine is protected no longer",
        };
        Err(Failure::new(Class::Conflict, why).detail("machine", machine.id.as_str()))
    })
}

/// The level an event names; none for no protection.
fn named(protection: &cluster_api::MachineProtection) -> Option<Level> {
    match protection.level() {
        model::Level::None => None,
        model::Level::Disk => Some(Level::Disk),
        model::Level::Restart => Some(Level::Restart),
        model::Level::Continue => Some(Level::Continue),
    }
}

/// The one predicate of a waited recovery from `from`, the same as the SDK's, judged on each read in this order: nothing
/// before a read is known to be at or past the recovery (`Seen`), or while the machine is still on `from`, where a
/// control node that is behind shows it, running; a call-off of its start, other than the one that stood when it was
/// recovered (one of a hibernation is the recovery's own doing); and `Ok` once all its disks are closed and it is in the
/// phase it is wanted in.
fn recovered(
    machine: &Machine,
    from: &NodeName,
    standing: Option<&CalledOff>,
    seen: Seen,
) -> Option<Result<(), Failure>> {
    if !seen.current || machine.on.as_ref() == Some(from) {
        return None;
    }
    if let Some(off) = &machine.called_off
        && off.doing == Doing::Start
        && Some(off) != standing
    {
        let id = machine.id.as_str();
        return Some(Err(called_off_as(id, off.doing, off.why.clone())));
    }
    (closed(machine) && machine.phase == machine.wanted).then_some(Ok(()))
}

/// What the next event says of the machine.
enum Next {
    About,
    /// It moved to this worker: put there at the switch of a move.
    Moved(String),
    /// What was asked of it was called off.
    CalledOff(Failure),
    /// It is being recovered, or its disks are closed.
    Recovered,
    /// It is protected at this level from then on, or still; none when it is protected no longer.
    Protected(Option<Level>),
}

/// Whether a read shows the move to `to` landed: the machine on `to` and no longer arriving there, so that the move
/// can no longer be undone, whether or not a later move takes it on from there; or already arriving elsewhere from
/// `to`, which it can only be once it had landed there.
fn landed(machine: &Machine, to: &NodeName) -> bool {
    let there = machine.on.as_ref() == Some(to) && machine.arriving.is_none();
    there || machine.arriving.as_ref() == Some(to)
}

/// The one predicate of a waited move from `from` to `to`, the same as the SDKs', judged on each read in this order:
/// landed (`Ok`), whatever is asked of the machine afterwards; a call-off the cluster recorded, counted only while the
/// machine is not on `to` and only once a read is known to be at or past this move (`Seen`), before which it may be
/// the move's before it; undone, on `from` with nothing under way, nothing arriving and no call-off, as a bring-back
/// leaves it on a cluster below rules 9, which records none, and only once the switch was seen (a read with it on `to`,
/// or the event that it moved to `to`), since a read from a node behind the move's agreement shows the
/// very same record from before the move; on a third worker with nothing under way and nothing arriving (`Ok`): moved
/// on, or placed again, before a read saw it land, and the wait says where it is now, with no error; otherwise
/// `None`, read again. The SDKs end a wait as overtaken when the machine is meanwhile wanted other than running or
/// paused; vx has no such ending and reads on. Known and left so: a move that lands and a second that lands it back
/// on `from` before any read saw the first reads as undone, since the switch was seen.
fn moved(
    machine: &Machine,
    from: Option<&NodeName>,
    to: &NodeName,
    seen: Seen,
) -> Option<Result<(), Failure>> {
    if landed(machine, to) {
        return Some(Ok(()));
    }
    if let Some(off) = &machine.called_off
        && off.doing == Doing::Move
        && machine.on.as_ref() != Some(to)
        && seen.current
    {
        return Some(Err(called_off_as(
            machine.id.as_str(),
            off.doing,
            off.why.clone(),
        )));
    }
    if machine.moving.is_some() || machine.arriving.is_some() {
        return None;
    }
    match machine.on.as_ref() {
        Some(on) if Some(on) == from => seen.switched.then(|| Err(undone(machine.id.as_str(), on))),
        Some(on) if on != to => Some(Ok(())),
        _ => None,
    }
}

/// What a wait has seen so far of what was asked: of a move first of all.
#[derive(Clone, Copy, Default)]
struct Seen {
    /// Its switch: a read with the machine on `to`, or the event that it
    /// moved there. A record merely arriving from elsewhere may be an earlier
    /// move's, far behind. For a protection, the event that named the level
    /// asked for.
    switched: bool,
    /// A read at or past the move's agreement: one with the machine moving to
    /// `to`, or the switch, or a call-off's event since the events were
    /// followed. Before that a read may still show the call-off of the move
    /// before it, which this move cleared only once it was applied. For a
    /// protection, a read with the machine at the level asked for, or an event
    /// after the one that named it that took it away; for a recovery, a read
    /// with disks still to close, or the event that it began or ended.
    current: bool,
}

impl Seen {
    fn read(&mut self, machine: &Machine, to: &NodeName) {
        let switched = machine.on.as_ref() == Some(to);
        self.switched |= switched;
        self.current |= switched || machine.moving.as_ref() == Some(to);
    }
}

/// The call-off of a move undone by a bring-back that no call-off records,
/// in the wait's own words: see `moved`.
fn undone(machine: &str, from: &NodeName) -> Failure {
    called_off_as(
        machine,
        Doing::Move,
        format!("the move was undone: the machine is on {from} again"),
    )
}

fn called_off(machine: &str, off: &cluster_api::MachineCalledOff) -> Failure {
    let doing = match off.doing() {
        machine_called_off::Doing::Move => Doing::Move,
        machine_called_off::Doing::Hibernation => Doing::Hibernation,
        machine_called_off::Doing::Start => Doing::Start,
    };
    called_off_as(machine, doing, off.why.clone())
}

fn called_off_as(machine: &str, doing: Doing, why: String) -> Failure {
    Failure::new(Class::Conflict, "the operation was called off")
        .detail("machine", machine)
        .detail("doing", doing.as_str())
        .detail("why", why)
}

fn about(what: &What, machine: &str) -> bool {
    match what {
        What::MachineCreated(one) => one.machine == machine,
        What::MachineRemoved(one) => one.machine == machine,
        What::MachinePhase(one) => one.machine == machine,
        What::MachineMoved(one) => one.machine == machine,
        What::MachineCalledOff(one) => one.machine == machine,
        What::MachineProtection(one) => one.machine == machine,
        What::Changed(one) => one.id == machine,
        _ => false,
    }
}

impl Following {
    /// Narrows a following of every machine to the one that was made.
    pub fn of(mut self, machine: &str) -> Self {
        machine.clone_into(&mut self.machine);
        self
    }

    /// Waits until the machine is there, saying what is being done and, whenever it changes, what the machine waits
    /// for. The machine is read once at the start, again whenever an event about it arrives, and every few seconds
    /// without one; a lost stream is followed again from the last event seen.
    ///
    /// A move is over only by a read that shows it landed: the machine on the worker it was going to and no longer
    /// arriving there, or arriving elsewhere from there. The event that it moved there is
    /// said at the switch, while the worker it came from can still bring it back, so it only has the machine read
    /// again: a move brought back ends in its call-off, never as landed. A drain or another move that takes it on
    /// from there does not undo a move that landed, and its own call-off is not this move's.
    pub async fn until(mut self, out: Out, doing: &str, until: Until) -> Result<Arrived, Failure> {
        out.status(Status::Doing, doing);
        let mut said: Option<String> = None;
        let mut seen = Seen::default();
        loop {
            let mut machine = self.client.machines().get(self.machine.as_str()).await?;
            if let Until::Moved { from, to: Some(to) } = &until {
                seen.read(&machine, to);
                match moved(&machine, from.as_ref(), to, seen) {
                    Some(Ok(())) => {
                        if landed(&machine, to) {
                            machine.on = Some(to.clone());
                        }
                        return Ok(Arrived(machine));
                    }
                    Some(Err(failure)) => return Err(failure),
                    None => {}
                }
            } else if let Until::Safe(level) = &until {
                seen.current |= is_at(&machine, *level);
                if let Some(over) = safe(&machine, *level, seen) {
                    return over.map(|()| Arrived(machine));
                }
            } else if let Until::Recovered {
                from,
                standing,
                over,
            } = &until
            {
                seen.current |= *over || !closed(&machine);
                if let Some(over) = recovered(&machine, from, standing.as_ref(), seen) {
                    return over.map(|()| Arrived(machine));
                }
            } else {
                if let Some(off) = &machine.called_off
                    && until.called_off_by() == Some(off.doing)
                {
                    return Err(called_off_as(&self.machine, off.doing, off.why.clone()));
                }
                if arrived(&machine, &until) {
                    return Ok(Arrived(machine));
                }
            }
            let waiting = match (&until, &machine.no_standby) {
                (Until::Safe(_), Some(why)) => Some(format!("a standby: {why}")),
                _ => machine.waiting.clone(),
            };
            if waiting.is_some() && waiting != said {
                said.clone_from(&waiting);
                if let Some(waiting) = &said {
                    out.status(Status::Doing, &format!("Waiting for: {waiting}"));
                }
            }
            match (self.next().await?, &until) {
                (Next::Moved(moved), Until::Moved { to: Some(to), .. }) if moved == to.as_str() => {
                    seen.switched = true;
                    seen.current = true;
                }
                (Next::CalledOff(off), Until::Phase(_)) => return Err(off),
                (Next::CalledOff(_), Until::Moved { .. }) | (Next::Recovered, _) => {
                    seen.current = true;
                }
                (Next::Protected(at), Until::Safe(level)) if at == Some(*level) => {
                    seen.switched = true;
                }
                // Only an event after the one that named the level takes it away: an older one is from before it was
                // asked for, and so may the next read be.
                (Next::Protected(_), Until::Safe(_)) => seen.current |= seen.switched,
                _ => {}
            }
        }
    }

    /// Waits for the next event about the machine: that it moved, and where to; that what was asked of it was called
    /// off; or anything else about it.
    async fn next(&mut self) -> Result<Next, Failure> {
        let events = &mut self.events;
        loop {
            let event = match tokio::time::timeout(READ_AGAIN_AFTER, events.message()).await {
                Ok(Ok(Some(event))) => event,
                Err(_) => return Ok(Next::About),
                Ok(Ok(None) | Err(_)) => {
                    *self.events = open(&mut self.cluster, Some(&self.machine), self.last).await?;
                    return Ok(Next::About);
                }
            };
            self.last = Some(event.at);
            match &event.what {
                Some(What::MachineCalledOff(off)) if off.machine == self.machine => {
                    return Ok(Next::CalledOff(called_off(&self.machine, off)));
                }
                Some(What::MachineMoved(moved)) if moved.machine == self.machine => {
                    return Ok(Next::Moved(moved.to.clone()));
                }
                Some(What::MachineRecovering(one)) if one.machine == self.machine => {
                    return Ok(Next::Recovered);
                }
                Some(What::MachineRecovered(one)) if one.machine == self.machine => {
                    return Ok(Next::Recovered);
                }
                Some(What::MachineProtection(one)) if one.machine == self.machine => {
                    return Ok(Next::Protected(named(one)));
                }
                Some(what) if about(what, &self.machine) => return Ok(Next::About),
                _ => {}
            }
        }
    }
}
