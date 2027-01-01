use std::net::Ipv4Addr;
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::thread::JoinHandle;

use vhost::net::VhostNet;
use vhost::vhost_kern::net::Net as Vhost;
use vhost::{VhostBackend, VhostUserMemoryRegionInfo, VringConfigData};
use virtio_queue::QueueT;
use vm_memory::{Bytes, GuestMemoryBackend, GuestMemoryMmap, GuestMemoryRegion};
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use super::held::{Held, Spare};
use super::ring::{self, Stop};
use super::tap::{self, Queues};
use super::{
    Activation, Active, Backend, Ending, Position, Positions, RING_EVENT_IDX, RING_INDIRECT_DESC,
    VERSION_1,
};
use crate::outlet::Outlet;

const QUEUE_SIZE: u16 = 256;
const CSUM: u64 = 1 << 0;
const GUEST_CSUM: u64 = 1 << 1;
const MTU: u64 = 1 << 3;
const MAC: u64 = 1 << 5;
const GUEST_TSO4: u64 = 1 << 7;
const GUEST_TSO6: u64 = 1 << 8;
const GUEST_ECN: u64 = 1 << 9;
const HOST_TSO4: u64 = 1 << 11;
const HOST_TSO6: u64 = 1 << 12;
const HOST_ECN: u64 = 1 << 13;
const MRG_RXBUF: u64 = 1 << 15;
const CTRL_VQ: u64 = 1 << 17;
const MQ: u64 = 1 << 22;
const VRINGS: u64 = VERSION_1 | RING_EVENT_IDX | RING_INDIRECT_DESC | MRG_RXBUF;

pub type Mac = [u8; 6];

pub fn mac(address: Ipv4Addr) -> Mac {
    let [a, b, c, d] = address.octets();
    [0x02, 0x00, a, b, c, d]
}

struct Control {
    index: usize,
    stop: Stop,
    thread: JoinHandle<Active>,
}

impl Control {
    fn start(memory: &Arc<GuestMemoryMmap>, index: usize, active: Active) -> anyhow::Result<Self> {
        let stop = Stop::new()?;
        let (watching, memory) = (stop.clone(), Arc::clone(memory));
        let thread = std::thread::Builder::new()
            .name("virtax-net-control".into())
            .spawn(move || serve_control(&memory, active, &watching))?;
        Ok(Self {
            index,
            stop,
            thread,
        })
    }

    fn ends(self) -> anyhow::Result<Active> {
        self.stop.set();
        let ended = self.thread.join();
        ended.map_err(|_| anyhow::anyhow!("the net's control thread panicked"))
    }
}

struct Pair {
    first: usize,
    vhost: Device,
    /// The queue of the tap that both of its queues are on.
    tap: usize,
    /// The machine's kick of the queue it receives into.
    receives: EventFd,
    /// What the machine sends by, as it set it up.
    transmit: Active,
    /// How that leaves by an outlet that is used. Without one the pair's vhost
    /// sends it, straight from the machine's ring.
    held: Option<Held>,
}

/// The two queues of a pair, as vhost numbers them.
const RECEIVE: usize = 0;
const TRANSMIT: usize = 1;

pub(super) type Device = Vhost<Arc<GuestMemoryMmap>>;

/// A vhost of this vmm, for rings with addresses in `memory`.
pub(super) fn made(memory: &Arc<GuestMemoryMmap>) -> anyhow::Result<Device> {
    let vhost = Vhost::new(memory.clone())?;
    vhost.set_owner()?;
    Ok(vhost)
}

/// Shows `vhost` the memory that its rings and frames are in.
pub(super) fn shows(vhost: &Device, memory: &GuestMemoryMmap) -> anyhow::Result<()> {
    let regions: Vec<_> = memory
        .iter()
        .map(|region| VhostUserMemoryRegionInfo {
            guest_phys_addr: region.start_addr().0,
            memory_size: region.len(),
            userspace_addr: region.as_ptr().addr() as u64,
            mmap_offset: 0,
            mmap_handle: -1,
        })
        .collect();
    vhost.set_mem_table(&regions)?;
    Ok(())
}

/// Has `vhost` serve its queue `index` straight from the machine's ring, on
/// `tap`.
fn serves(
    vhost: &Device,
    index: usize,
    active: &Active,
    tap: &std::fs::File,
) -> anyhow::Result<()> {
    let queue = &active.queue;
    vhost.set_vring_num(index, queue.size())?;
    vhost.set_vring_addr(
        index,
        &VringConfigData {
            queue_max_size: queue.max_size(),
            queue_size: queue.size(),
            flags: 0,
            desc_table_addr: queue.desc_table(),
            used_ring_addr: queue.used_ring(),
            avail_ring_addr: queue.avail_ring(),
            log_addr: None,
        },
    )?;
    vhost.set_vring_base(index, queue.next_avail())?;
    if let Some(event) = active.interrupt.event() {
        vhost.set_vring_call(index, event)?;
    }
    vhost.set_vring_kick(index, &active.kick)?;
    vhost.set_backend(index, Some(tap))?;
    active.kick.write(1)?;
    Ok(())
}

/// Has `vhost` serve its queue `index` no more: where it stopped.
fn stops(vhost: &Device, index: usize) -> anyhow::Result<Position> {
    vhost.set_backend(index, None)?;
    Ok(Position::settled(u16::try_from(
        vhost.get_vring_base(index)?,
    )?))
}

pub struct Net {
    mac: Mac,
    largest: u16,
    tap: String,
    taps: Queues,
    pairs: Vec<Pair>,
    idle: Vec<Device>,
    outlet: Arc<Outlet>,
    /// For frames that wait at the outlet.
    spare: Vec<Spare>,
    /// The memory and the features the device was started with.
    started: Option<(Arc<GuestMemoryMmap>, u64)>,
    control: Option<Control>,
    /// The control queue while the machine is cut.
    control_cut: Option<(usize, Active)>,
}

impl Net {
    pub fn new(
        mac: Mac,
        largest: u16,
        tap: &str,
        pairs: usize,
        outlet: Arc<Outlet>,
    ) -> std::io::Result<Self> {
        Ok(Self {
            mac,
            largest,
            tap: tap.to_owned(),
            taps: Queues::open(tap, pairs.max(1))?,
            pairs: Vec::new(),
            idle: Vec::new(),
            outlet,
            spare: Vec::new(),
            started: None,
            control: None,
            control_cut: None,
        })
    }

    fn pairs(&self) -> u16 {
        u16::try_from(self.taps.0.len()).unwrap_or(1)
    }

    fn start_pair(
        &mut self,
        memory: &Arc<GuestMemoryMmap>,
        features: u64,
        pair: usize,
        [receive, transmit]: [Active; 2],
    ) -> anyhow::Result<Pair> {
        let vhost = match self.idle.pop() {
            Some(vhost) => vhost,
            None => made(memory)?,
        };
        vhost.set_features(features & VRINGS)?;
        shows(&vhost, memory)?;
        let tap = &self.taps.0[pair];
        serves(&vhost, RECEIVE, &receive, tap)?;
        let held = match self.outlet.is_used() {
            false => {
                serves(&vhost, TRANSMIT, &transmit, tap)?;
                None
            }
            true => {
                let spare = self.spare.pop();
                let features = features & VRINGS;
                let outlet = &self.outlet;
                let held = Held::start(&transmit, memory, features, tap, spare, outlet)?;
                Some(held)
            }
        };
        Ok(Pair {
            first: pair * 2,
            vhost,
            tap: pair,
            receives: receive.kick,
            transmit,
            held,
        })
    }
}

impl Net {
    /// Starts what the driver set up. What it started before it failed is there
    /// for [`Backend::reset`].
    fn starts(&mut self, activation: Activation) -> anyhow::Result<()> {
        let features = activation.features;
        let mut offload = 0;
        for (feature, flag) in [
            (GUEST_CSUM, tap::OFFLOAD_CSUM),
            (GUEST_TSO4, tap::OFFLOAD_TSO4),
            (GUEST_TSO6, tap::OFFLOAD_TSO6),
            (GUEST_ECN, tap::OFFLOAD_TSO_ECN),
        ] {
            if features & feature != 0 {
                offload |= flag;
            }
        }
        if offload & tap::OFFLOAD_CSUM == 0 {
            offload = 0;
        }
        self.taps.offload(offload)?;
        let memory = Arc::new(activation.memory);
        let pairs = usize::from(self.pairs());
        let mut queues = activation.queues.into_iter();
        for pair in 0..pairs {
            let (Some(Some(receive)), Some(Some(transmit))) = (queues.next(), queues.next()) else {
                continue;
            };
            let pair = self.start_pair(&memory, features, pair, [receive, transmit])?;
            self.pairs.push(pair);
        }
        self.started = Some((Arc::clone(&memory), features));
        if let Some(Some(control)) = queues.next() {
            self.control = Some(Control::start(&memory, pairs * 2, control)?);
        }
        Ok(())
    }

    /// Has each queue stand still where it is, with all that serves it kept.
    fn stands(&mut self) -> anyhow::Result<Positions> {
        let mut positions = vec![None; usize::from(Backend::queues(self))];
        for pair in &self.pairs {
            let receive = stops(&pair.vhost, RECEIVE)?;
            let transmit = match &pair.held {
                Some(held) => held.cut()?,
                None => stops(&pair.vhost, TRANSMIT)?,
            };
            for (index, position) in [receive, transmit].into_iter().enumerate() {
                if let Some(at) = positions.get_mut(pair.first + index) {
                    *at = Some(position);
                }
            }
        }
        if let Some(control) = self.control.take() {
            let index = control.index;
            let active = control.ends()?;
            if let Some(position) = positions.get_mut(index) {
                *position = Some(Position::of(&active.queue));
            }
            self.control_cut = Some((index, active));
        }
        Ok(positions)
    }
}

impl Pair {
    /// Has what the machine sends leave by `outlet`, if that is used, or
    /// straight, from where it is. A pair that cannot be changed goes on as it
    /// was.
    fn turns(
        &mut self,
        (memory, features): &(Arc<GuestMemoryMmap>, u64),
        tap: &std::fs::File,
        spares: &mut Vec<Spare>,
        outlet: &Arc<Outlet>,
    ) -> anyhow::Result<()> {
        let position = match self.held.take() {
            Some(held) => {
                let (position, spare) = held.stop()?;
                spares.push(spare);
                position
            }
            None => stops(&self.vhost, TRANSMIT)?,
        };
        self.transmit.queue.set_next_avail(position.next_avail);
        self.transmit.queue.set_next_used(position.next_used);
        let mut goes = |by_outlet: bool| -> anyhow::Result<Option<Held>> {
            if !by_outlet {
                serves(&self.vhost, TRANSMIT, &self.transmit, tap)?;
                return Ok(None);
            }
            // The machine's kick wakes the pair's own vhost no more.
            let nobody = EventFd::new(EFD_NONBLOCK)?;
            self.vhost.set_vring_kick(TRANSMIT, &nobody)?;
            let (spare, features) = (spares.pop(), features & VRINGS);
            Held::start(&self.transmit, memory, features, tap, spare, outlet).map(Some)
        };
        let is_used = outlet.is_used();
        match goes(is_used) {
            Ok(held) => {
                self.held = held;
                Ok(())
            }
            Err(error) => {
                self.held = goes(!is_used)?;
                Err(error)
            }
        }
    }
}

impl Backend for Net {
    fn id(&self) -> u16 {
        1
    }

    fn class(&self) -> u32 {
        0x02_00_00
    }

    fn features(&self) -> u64 {
        let multi = if self.pairs() > 1 { MQ } else { 0 };
        VRINGS
            | CSUM
            | GUEST_CSUM
            | MAC
            | MTU
            | GUEST_TSO4
            | GUEST_TSO6
            | GUEST_ECN
            | HOST_TSO4
            | HOST_TSO6
            | HOST_ECN
            | CTRL_VQ
            | multi
    }

    fn queues(&self) -> u16 {
        self.pairs() * 2 + 1
    }

    fn queue_size(&self) -> u16 {
        QUEUE_SIZE
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        let mut config = [0u8; 12];
        config[0..6].copy_from_slice(&self.mac);
        config[8..10].copy_from_slice(&self.pairs().to_le_bytes());
        config[10..12].copy_from_slice(&self.largest.to_le_bytes());
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = usize::try_from(offset)
                .ok()
                .and_then(|offset| config.get(offset + index))
                .copied()
                .unwrap_or(0);
        }
    }

    fn adopt(&mut self, saved: &[u8]) -> bool {
        match saved.get(..6).and_then(|bytes| Mac::try_from(bytes).ok()) {
            Some(was) if was != self.mac => {
                self.mac = was;
                true
            }
            _ => false,
        }
    }

    fn activate(&mut self, activation: Activation) -> anyhow::Result<()> {
        self.reset().end();
        let started = self.starts(activation);
        if started.is_err() {
            // What did start would serve the machine's rings beside whoever is
            // given them next.
            self.reset().end();
        }
        started
    }

    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        let mut positions = vec![None; usize::from(self.queues())];
        for mut pair in std::mem::take(&mut self.pairs) {
            let held = pair.held.take();
            let stopped = || -> anyhow::Result<[Position; 2]> {
                let receive = stops(&pair.vhost, RECEIVE)?;
                let transmit = match held {
                    None => stops(&pair.vhost, TRANSMIT)?,
                    Some(held) => {
                        let (position, spare) = held.stop()?;
                        self.spare.push(spare);
                        position
                    }
                };
                Ok([receive, transmit])
            };
            let stopped = stopped();
            self.idle.push(pair.vhost);
            for (index, position) in stopped?.into_iter().enumerate() {
                if let Some(at) = positions.get_mut(pair.first + index) {
                    *at = Some(position);
                }
            }
        }
        let cut = self.control_cut.take();
        let control = match self.control.take() {
            Some(control) => Some((control.index, control.ends()?)),
            None => cut,
        };
        if let Some((index, active)) = control
            && let Some(position) = positions.get_mut(index)
        {
            *position = Some(Position::of(&active.queue));
        }
        Ok(positions)
    }

    fn cut(&mut self) -> Option<anyhow::Result<Positions>> {
        Some(self.stands())
    }

    fn goes_on(&mut self) -> anyhow::Result<()> {
        for pair in &self.pairs {
            let tap = &self.taps.0[pair.tap];
            pair.vhost.set_backend(RECEIVE, Some(tap))?;
            // For the room the machine made while nobody looked.
            pair.receives.write(1)?;
            match &pair.held {
                Some(held) => held.goes_on()?,
                None => {
                    pair.vhost.set_backend(TRANSMIT, Some(tap))?;
                    pair.transmit.kick.write(1)?;
                }
            }
        }
        if let (Some((index, active)), Some((memory, _))) = (self.control_cut.take(), &self.started)
        {
            self.control = Some(Control::start(memory, index, active)?);
        }
        Ok(())
    }

    fn outlet_turned(&mut self) -> anyhow::Result<()> {
        let Some(started) = &self.started else {
            return Ok(());
        };
        for pair in &mut self.pairs {
            if pair.held.is_some() != self.outlet.is_used() {
                let tap = &self.taps.0[pair.tap];
                pair.turns(started, tap, &mut self.spare, &self.outlet)?;
            }
        }
        Ok(())
    }

    fn reset(&mut self) -> Ending {
        let mut ending = Ending::default();
        for mut pair in std::mem::take(&mut self.pairs) {
            for index in [RECEIVE, TRANSMIT] {
                let _ = pair.vhost.set_backend(index, None);
            }
            if let Some(held) = pair.held.take() {
                held.reset(&mut ending);
            }
            self.idle.push(pair.vhost);
        }
        if let Some(control) = self.control.take() {
            control.stop.set();
            ending.join(control.thread);
        }
        self.control_cut = None;
        ending
    }
}

impl Drop for Net {
    fn drop(&mut self) {
        self.reset().end();
        let unread = self.taps.unread();
        let dropped =
            std::fs::read_to_string(format!("/sys/class/net/{}/statistics/tx_dropped", self.tap))
                .ok()
                .and_then(|text| text.trim().parse::<u64>().ok());
        tracing::info!(tap = %self.tap, unread, ?dropped, "the frames left unread on the tap as the vmm lets it go, and those it dropped");
    }
}

fn serve_control(memory: &GuestMemoryMmap, mut active: Active, stop: &Stop) -> Active {
    let _ = active.kick.write(1);
    loop {
        let mut polled = [
            libc::pollfd {
                fd: active.kick.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stop.fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: polled is a valid array of two pollfd that outlives the call.
        if unsafe { libc::poll(polled.as_mut_ptr(), 2, -1) } < 0 {
            continue;
        }
        if polled[1].revents != 0 {
            return active;
        }
        let _ = active.kick.read();
        let queue = &mut active.queue;
        let mut answered = false;
        if !ring::reachable(queue, memory) {
            continue;
        }
        let mut pass = ring::Pass::new(stop);
        while let Some(chain) = pass.next(queue, memory) {
            let head = chain.head_index();
            let Some(descriptors) = ring::parts(chain, queue.size()) else {
                ring::wrong(
                    queue,
                    "a request links more parts than the queue has places",
                );
                break;
            };
            let Some(ack) = descriptors
                .iter()
                .rev()
                .find(|descriptor| descriptor.is_write_only())
            else {
                continue;
            };
            let _ = memory.write_obj(0u8, ack.addr());
            if queue.add_used(memory, head, 1).is_err() {
                return active;
            }
            answered = true;
        }
        if answered && queue.needs_notification(memory).unwrap_or(true) {
            active.interrupt.trigger();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_hardware_address_is_made_from_the_address() {
        assert_eq!(
            mac(Ipv4Addr::new(10, 1, 2, 3)),
            [0x02, 0x00, 0x0a, 0x01, 0x02, 0x03]
        );
    }
}
