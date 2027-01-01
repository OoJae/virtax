//! Waiting until a machine is where it was asked to be, and following a machine as it changes.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::sync::mpsc;
use tonic::Streaming;
use virtax_client::api::cluster::{self as cluster_api, event::What};
use virtax_machine::proto as model;

use crate::client::Client;
use crate::ids::{MachineId, NodeName};
use crate::machine::{CalledOff, Doing, Level, Machine, Phase};
use crate::machines::Recovered;
use crate::{Error, Missing};

/// How a wait on a machine ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Arrival {
    /// The machine got there: it is as it is now.
    Arrived(Machine),
    /// What was asked was called off: the machine is where it was, and the cluster says why.
    CalledOff {
        /// The machine as it is now.
        machine: Machine,
        /// What was called off.
        doing: Doing,
        /// Why, in the cluster's own words.
        why: String,
    },
    /// Someone asked for something else of the machine meanwhile: it is now wanted otherwise, and the wait ended
    /// there. For a move, also a machine found on a third worker with nothing under way: it was moved on from where
    /// it went, or placed again, before a read saw it land.
    Overtaken(Machine),
}

impl Arrival {
    /// The machine as the wait left it, however it ended.
    #[must_use]
    pub fn machine(&self) -> &Machine {
        match self {
            Self::Arrived(machine) | Self::CalledOff { machine, .. } | Self::Overtaken(machine) => {
                machine
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum Until {
    Phase(Phase),
    /// A move as its answer said it: from the worker the machine was on, to the one it was going to; either `None`
    /// only when the answer did not say.
    Moved {
        from: Option<NodeName>,
        to: Option<NodeName>,
    },
    /// The machine is protected at this level, and it holds.
    Safe(Level),
    /// The machine is as it is wanted elsewhere than on `from`, all its disks closed.
    Recovered {
        from: NodeName,
        /// The call-off the recovery's answer showed: one of before it.
        standing: Option<CalledOff>,
    },
}

/// A call that waits until the machine is where it was asked to be: `.await` it for the [`Arrival`].
///
/// It follows the cluster's events from before the call is made, so that nothing is missed: the call is made only once
/// the events have started, and when they have not within 10 s the wait fails with
/// [`Transport::Broken`](crate::Transport::Broken) in its own words, having asked for nothing. It reads the machine
/// once the call is made, again whenever an event speaks of it, and every few seconds without one. It has no time limit of its own: put one around
/// it with [`tokio::time::timeout`]. Dropping it gives up the wait only, never what was asked: that was asked before
/// the wait began.
///
/// ```no_run
/// # async fn example(client: virtax::Client, id: virtax::MachineId) -> Result<(), Box<dyn std::error::Error>> {
/// use std::time::Duration;
/// use virtax::Arrival;
///
/// match tokio::time::timeout(Duration::from_secs(120), client.machine(&id).wake().wait()).await?? {
///     Arrival::Arrived(machine) => println!("running on {:?}", machine.on),
///     Arrival::CalledOff { why, .. } => println!("not woken: {why}"),
///     Arrival::Overtaken(machine) => println!("now wanted {}", machine.wanted),
/// }
/// # Ok(())
/// # }
/// ```
#[must_use = "nothing is asked until this is awaited"]
pub struct Arriving(Pin<Box<dyn Future<Output = Result<Arrival, Error>> + Send>>);

impl fmt::Debug for Arriving {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Arriving")
    }
}

impl Future for Arriving {
    type Output = Result<Arrival, Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}

impl Arriving {
    pub(crate) fn refused(refused: Error) -> Self {
        Self(Box::pin(std::future::ready(Err(refused))))
    }

    pub(crate) fn new(
        client: Client,
        machine: Option<MachineId>,
        until: Until,
        asked: Option<Doing>,
        ask: impl Future<Output = Result<MachineId, Error>> + Send + 'static,
    ) -> Self {
        Self(Box::pin(arrive(client, machine, until, asked, ask)))
    }

    /// A move, waited for until the machine is on the worker the move's answer says it is going to.
    pub(crate) fn moving(
        client: Client,
        machine: MachineId,
        ask: impl Future<Output = Result<(Option<NodeName>, Option<NodeName>), Error>> + Send + 'static,
    ) -> Self {
        Self(Box::pin(async move {
            let mut events = Following::start(&client, Some(machine.clone())).await?;
            let (from, to) = ask.await?;
            settle(
                &client,
                &mut events,
                &machine,
                &Until::Moved { from, to },
                Some(Doing::Move),
                Seen::default(),
            )
            .await
        }))
    }

    /// A recovery, waited for until the machine is as it is wanted on the worker it was given to.
    pub(crate) fn recovering(
        client: Client,
        machine: MachineId,
        ask: impl Future<Output = Result<Recovered, Error>> + Send + 'static,
    ) -> Self {
        Self(Box::pin(async move {
            let mut events = Following::start(&client, Some(machine.clone())).await?;
            let answer = ask.await?;
            // One that was done before has no event any more.
            let seen = Seen {
                current: closed(&answer.machine),
                ..Seen::default()
            };
            let until = Until::Recovered {
                from: answer.from,
                standing: answer.machine.called_off,
            };
            settle(&client, &mut events, &machine, &until, None, seen).await
        }))
    }
}

async fn arrive(
    client: Client,
    machine: Option<MachineId>,
    until: Until,
    asked: Option<Doing>,
    ask: impl Future<Output = Result<MachineId, Error>> + Send,
) -> Result<Arrival, Error> {
    let mut events = Following::start(&client, machine).await?;
    let machine = ask.await?;
    events.of(machine.clone());
    let seen = Seen::default();
    settle(&client, &mut events, &machine, &until, asked, seen).await
}

async fn settle(
    client: &Client,
    events: &mut Following,
    machine: &MachineId,
    until: &Until,
    asked: Option<Doing>,
    mut seen: Seen,
) -> Result<Arrival, Error> {
    loop {
        let now = client.machines().get(machine).await?;
        match until {
            Until::Moved { to: Some(to), .. } => seen.read(&now, to),
            Until::Safe(level) => seen.current |= is_at(&now, *level),
            Until::Recovered { .. } => seen.current |= !closed(&now),
            Until::Phase(_) | Until::Moved { to: None, .. } => {}
        }
        if let Some(arrival) = judged(now, until, asked, seen) {
            return Ok(arrival);
        }
        match (events.next(client).await?, until) {
            (Next::Moved(moved), Until::Moved { to: Some(to), .. }) if moved == to.as_str() => {
                seen.switched = true;
                seen.current = true;
            }
            (Next::CalledOff, Until::Moved { .. }) | (Next::Recovered, _) => seen.current = true,
            (Next::Protected(at), Until::Safe(level)) if at == level.wire() => seen.switched = true,
            // Only an event after the one that named the level takes it away: an older one is from before it was asked
            // for, and so may the next read be.
            (Next::Protected(_), Until::Safe(_)) => seen.current |= seen.switched,
            _ => {}
        }
    }
}

/// What a wait has seen so far of what was asked: of a move first of all.
#[derive(Clone, Copy, Default)]
struct Seen {
    /// Its switch: a read with the machine on `to`, or the event that it moved there. A record merely arriving from
    /// elsewhere may be an earlier move's, far behind. For a protection, the event that named the level asked for.
    switched: bool,
    /// A read at or past the move's agreement: one with the machine moving to `to`, or the switch, or a call-off's
    /// event since the events were followed. Before that a read may still show the call-off of the move before it, which
    /// this move cleared only once it was applied. For a protection, a read with the machine at the level asked for, or
    /// an event after the one that named it that took it away; for a recovery, a read with disks still to close, or the
    /// event that it began or ended.
    current: bool,
}

impl Seen {
    fn read(&mut self, now: &Machine, to: &NodeName) {
        let switched = now.on.as_ref() == Some(to);
        self.switched |= switched;
        self.current |= switched || now.moving.as_ref() == Some(to);
    }
}

/// Whether a read shows the move to `to` landed, whatever is asked of the machine afterwards: on `to` and no longer
/// arriving there, so the move can no longer be undone; or arriving elsewhere from `to`, which it can only be once it
/// had landed there.
fn landed(now: &Machine, to: &NodeName) -> bool {
    (now.on.as_ref() == Some(to) && now.arriving.is_none()) || now.arriving.as_ref() == Some(to)
}

/// Whether no disk of the machine is still to be closed after a recovery.
fn closed(now: &Machine) -> bool {
    let recovery = now.recovery.as_ref();
    recovery.is_none_or(|recovery| recovery.disks.is_empty())
}

/// Whether `now` is stopped only on its way to the worker that goes on with it: its own was lost, and it is wanted as it
/// was. It has something to recover then, or had so in a read since which it was never seen in another phase (`was`): a
/// worker that still lives gives its disks up before the other one says that the machine runs.
pub(crate) fn is_between_workers(now: &Machine, was: bool) -> bool {
    now.phase == Phase::Stopped && now.wanted != Phase::Stopped && (was || now.recovery.is_some())
}

/// Whether the machine is protected at this level, whether or not that holds yet.
fn is_at(now: &Machine, level: Level) -> bool {
    now.protection.is_some_and(|now| now.level == level)
}

/// The one predicate of a waited protection: arrived once the level asked for holds, and overtaken when the machine was
/// seen at it and is no longer. A read at another or at none before that is one from before it was asked for.
fn protected(now: Machine, level: Level, seen: Seen) -> Option<Arrival> {
    if is_at(&now, level) {
        return now.is_protected().then_some(Arrival::Arrived(now));
    }
    seen.current.then_some(Arrival::Overtaken(now))
}

/// The one predicate of a waited recovery from `from`, the same as vx's, judged on each read in this order:
/// - nothing before a read is known to be at or past the recovery (see [`Seen`]), or while the machine is still on
///   `from`: a control node that is behind shows it there, running;
/// - a call-off of its start, other than the one that stood when it was recovered. One of a hibernation is the
///   recovery's own doing;
/// - arrived: all its disks are closed, and it is in the phase it is wanted in.
fn recovered(
    now: Machine,
    from: &NodeName,
    standing: Option<&CalledOff>,
    seen: Seen,
) -> Option<Arrival> {
    if !seen.current || now.on.as_ref() == Some(from) {
        return None;
    }
    if let Some(off) = &now.called_off
        && off.doing == Doing::Start
        && Some(off) != standing
    {
        let why = off.why.clone();
        return Some(Arrival::CalledOff {
            machine: now,
            doing: Doing::Start,
            why,
        });
    }
    (closed(&now) && now.phase == now.wanted).then_some(Arrival::Arrived(now))
}

fn judged(now: Machine, until: &Until, asked: Option<Doing>, seen: Seen) -> Option<Arrival> {
    match until {
        Until::Moved { from, to: Some(to) } => return moved(now, from.as_ref(), to, seen),
        Until::Safe(level) => return protected(now, *level, seen),
        Until::Recovered { from, standing } => {
            return recovered(now, from, standing.as_ref(), seen);
        }
        Until::Phase(_) | Until::Moved { to: None, .. } => {}
    }
    if let Some(off) = &now.called_off
        && Some(off.doing) == asked
    {
        let (doing, why) = (off.doing, off.why.clone());
        return Some(Arrival::CalledOff {
            machine: now,
            doing,
            why,
        });
    }
    match until {
        Until::Phase(phase) if now.wanted != *phase => Some(Arrival::Overtaken(now)),
        Until::Phase(phase) if now.phase == *phase => Some(Arrival::Arrived(now)),
        Until::Phase(_) => None,
        Until::Moved { .. } if !matches!(now.wanted, Phase::Running | Phase::Paused) => {
            Some(Arrival::Overtaken(now))
        }
        Until::Moved { .. }
            if now.moving.is_none()
                && now.arriving.is_none()
                && matches!(now.phase, Phase::Running | Phase::Paused) =>
        {
            Some(Arrival::Arrived(now))
        }
        Until::Moved { .. } | Until::Safe(_) | Until::Recovered { .. } => None,
    }
}

/// The one predicate of a waited move from `from` to `to`, the same as vx's and the TypeScript SDK's, judged on each
/// read in this order:
/// - landed, whatever is asked of the machine afterwards: on `to` and no longer arriving there, or arriving elsewhere
///   from `to`, which it can only be once it had landed there;
/// - a call-off the cluster recorded, counted only while the machine is not on `to` (while it arrives there nothing is
///   decided, and one that stands with it landed is a later operation's), and only once a read is known to be at or
///   past this move (see [`Seen`]): before, it may be the move's before it;
/// - overtaken: someone has meanwhile asked for it to be other than running or paused;
/// - undone: on `from` with nothing under way, nothing arriving and no call-off, as a bring-back leaves it on a cluster
///   below rules 9, which records none. Only once the switch was seen (a read with it on `to`, or the event that it
///   moved to `to`): a read from a node whose state is behind the move's agreement shows the very same record
///   from before the move, and reads again. Known and left so: a move that lands and a second that lands it back on
///   `from` before any read saw the first reads as undone, since the switch was seen;
/// - on a third worker with nothing under way and nothing arriving: moved on from `to`, or placed again, before a read
///   saw it land; the wait ends as overtaken, not as a failure;
/// - otherwise, read again.
fn moved(now: Machine, from: Option<&NodeName>, to: &NodeName, seen: Seen) -> Option<Arrival> {
    if landed(&now, to) {
        return Some(Arrival::Arrived(now));
    }
    if let Some(off) = &now.called_off
        && off.doing == Doing::Move
        && now.on.as_ref() != Some(to)
        && seen.current
    {
        let why = off.why.clone();
        return Some(Arrival::CalledOff {
            machine: now,
            doing: Doing::Move,
            why,
        });
    }
    if !matches!(now.wanted, Phase::Running | Phase::Paused) {
        return Some(Arrival::Overtaken(now));
    }
    if now.moving.is_some() || now.arriving.is_some() {
        return None;
    }
    match now.on.clone() {
        Some(on) if Some(&on) == from => seen.switched.then(|| Arrival::CalledOff {
            machine: now,
            doing: Doing::Move,
            why: format!("the move was undone: the machine is on {on} again"),
        }),
        Some(on) if on != *to => Some(Arrival::Overtaken(now)),
        _ => None,
    }
}

/// How long a wait waits for its stream of events to have started before it gives up, having asked for nothing (its
/// words, [`NotStarted`], say 10 s). The operation is asked for only once the stream has started: control fixes where
/// a stream begins when it starts it, so everything that happens from then on is in it, the call-off of what is asked
/// included. Asked for before, what is done before the stream starts would be told to no one, and a read cannot tell a
/// call-off from the one before it.
const STARTED_WITHIN: Duration = Duration::from_secs(10);

/// The words of a wait whose stream of events did not start: nothing was asked.
/// How long a wait goes without an event before it reads the machine again all the same, as in the TypeScript SDK. The
/// events may come from one control node and the reads go to another: one that is a moment behind still shows the
/// machine as it was before the event, and no other event may follow.
const READ_AGAIN_AFTER: Duration = Duration::from_secs(3);

#[derive(Debug)]
struct NotStarted;

impl std::fmt::Display for NotStarted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the cluster's events did not start within 10 s, so nothing was asked; ask again, or ask without waiting")
    }
}

impl std::error::Error for NotStarted {}

/// The cluster's events about one machine, or about every machine until the one asked for is known: a machine being
/// made has no id before it is made.
struct Following {
    machine: Option<MachineId>,
    events: Box<Streaming<cluster_api::Event>>,
    last: Option<u64>,
}

enum Next {
    About,
    /// The machine moved to this worker: put there at the switch of a move.
    Moved(String),
    /// What was asked of the machine was called off.
    CalledOff,
    /// The machine is being recovered, or its disks are closed.
    Recovered,
    /// The machine is protected at this level from then on, or still.
    Protected(model::Level),
    Removed,
}

impl Following {
    async fn start(client: &Client, machine: Option<MachineId>) -> Result<Self, Error> {
        let mut cluster = client.services.cluster.clone();
        let request = cluster_api::EventsRequest {
            after: None,
            follow: Some(true),
            machine: machine.clone().map(String::from),
            node: None,
        };
        let events = match tokio::time::timeout(STARTED_WITHIN, cluster.events(request)).await {
            Ok(opened) => opened?.into_inner(),
            Err(_) => {
                return Err(Error::Transport(crate::Transport::Broken {
                    source: Box::new(NotStarted),
                }));
            }
        };
        Ok(Self {
            machine,
            events: Box::new(events),
            last: None,
        })
    }

    fn of(&mut self, machine: MachineId) {
        self.machine = Some(machine);
    }

    async fn reopen(&mut self, client: &Client) -> Result<(), Error> {
        let request = cluster_api::EventsRequest {
            after: self.last,
            follow: Some(true),
            machine: self.machine.clone().map(String::from),
            node: None,
        };
        let opened = client.services.cluster.clone().events(request).await?;
        *self.events = opened.into_inner();
        Ok(())
    }

    /// Waits for the next event about the machine. A stream that had to be followed again counts as one, and so does a
    /// while without any: the machine is read again after it, so nothing done in between is missed.
    async fn next(&mut self, client: &Client) -> Result<Next, Error> {
        let events = &mut self.events;
        loop {
            let event = match tokio::time::timeout(READ_AGAIN_AFTER, events.message()).await {
                Ok(Ok(Some(event))) => event,
                Err(_) => return Ok(Next::About),
                Ok(Ok(None) | Err(_)) => {
                    self.reopen(client).await?;
                    return Ok(Next::About);
                }
            };
            self.last = Some(event.at);
            let Some(machine) = &self.machine else {
                continue;
            };
            match &event.what {
                Some(What::MachineRemoved(removed)) if removed.machine == machine.as_str() => {
                    return Ok(Next::Removed);
                }
                Some(What::Changed(changed)) if changed.id == machine.as_str() && changed.gone => {
                    return Ok(Next::Removed);
                }
                Some(What::MachineMoved(moved)) if moved.machine == machine.as_str() => {
                    return Ok(Next::Moved(moved.to.clone()));
                }
                Some(What::MachineCalledOff(off)) if off.machine == machine.as_str() => {
                    return Ok(Next::CalledOff);
                }
                Some(What::MachineRecovering(one)) if one.machine == machine.as_str() => {
                    return Ok(Next::Recovered);
                }
                Some(What::MachineRecovered(one)) if one.machine == machine.as_str() => {
                    return Ok(Next::Recovered);
                }
                Some(What::MachineProtection(one)) if one.machine == machine.as_str() => {
                    return Ok(Next::Protected(one.level()));
                }
                Some(what) if about(what, machine) => return Ok(Next::About),
                _ => {}
            }
        }
    }
}

fn about(what: &What, machine: &MachineId) -> bool {
    let id = machine.as_str();
    match what {
        What::MachineCreated(one) => one.machine == id,
        What::MachinePhase(one) => one.machine == id,
        What::MachineMoved(one) => one.machine == id,
        What::MachineCalledOff(one) => one.machine == id,
        What::MachineProtection(one) => one.machine == id,
        What::MachineRecovering(one) => one.machine == id,
        What::MachineRecovered(one) => one.machine == id,
        What::Changed(one) => one.id == id,
        _ => false,
    }
}

/// A machine as it changes: [`MachineHandle::watch`](crate::MachineHandle::watch). Read it with
/// [`next`](Self::next), or as a [`Stream`](https://docs.rs/futures-core/latest/futures_core/stream/trait.Stream.html).
#[derive(Debug)]
#[must_use = "a watch does nothing unless it is read"]
pub struct Watch {
    changes: mpsc::Receiver<Result<Machine, Error>>,
}

impl Watch {
    pub(crate) fn start(client: Client, machine: MachineId) -> Self {
        let (tell, changes) = mpsc::channel(8);
        tokio::spawn(async move {
            let mut events = match Following::start(&client, Some(machine.clone())).await {
                Ok(events) => events,
                Err(failed) => {
                    let _ = tell.send(Err(failed)).await;
                    return;
                }
            };
            let mut given: Option<Machine> = None;
            loop {
                let read = match client.machines().get(&machine).await {
                    Err(Error::Missing(Missing::NoSuchMachine { .. })) => return,
                    read => read,
                };
                match read {
                    Ok(now) if given.as_ref() == Some(&now) => {}
                    Ok(now) => {
                        given = Some(now.clone());
                        if tell.send(Ok(now)).await.is_err() {
                            return;
                        }
                    }
                    Err(failed) => {
                        let _ = tell.send(Err(failed)).await;
                        return;
                    }
                }
                match events.next(&client).await {
                    Ok(
                        Next::About
                        | Next::Moved(_)
                        | Next::CalledOff
                        | Next::Recovered
                        | Next::Protected(_),
                    ) => {}
                    Ok(Next::Removed) => return,
                    Err(failed) => {
                        let _ = tell.send(Err(failed)).await;
                        return;
                    }
                }
            }
        });
        Self { changes }
    }

    /// The machine as it is the next time something of it changes; none once it has been removed. An event that
    /// changes nothing of the machine gives nothing. A failure ends the watch after it is given.
    pub async fn next(&mut self) -> Option<Result<Machine, Error>> {
        self.changes.recv().await
    }
}

impl tokio_stream::Stream for Watch {
    type Item = Result<Machine, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.changes.poll_recv(cx)
    }
}
