use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use kvm_bindings::KvmIrqRouting;
use kvm_ioctls::VmFd;
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use super::arch;
use super::bus::{lock, read_le, write_le};
use crate::proto::saved;

pub const PINS: u32 = arch::PINS;
const ENTRY: u64 = 16;
const VECTOR_MASKED: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Msi {
    address_lo: u32,
    address_hi: u32,
    data: u32,
    device: u32,
}

pub struct Routes {
    vm: Arc<VmFd>,
    messages: arch::Messages,
    next: AtomicU32,
    held: Held,
    msi: Mutex<BTreeMap<u32, Msi>>,
}

impl Routes {
    /// The routes of a machine whose interrupt controller routes its message
    /// interrupts as `messages` says.
    pub fn new(vm: Arc<VmFd>, messages: arch::Messages) -> io::Result<Self> {
        let routes = Self {
            vm,
            messages,
            next: AtomicU32::new(PINS),
            held: Held::new(messages.most()),
            msi: Mutex::new(BTreeMap::new()),
        };
        routes.commit(&BTreeMap::new())?;
        // Whether KVM takes an irqfd of this machine at all, asked once here:
        // a vector's own irqfd is registered only once it is deliverable (see
        // Msix::sync), and a machine whose KVM takes none is refused now, as
        // its first device was.
        let probe = EventFd::new(EFD_NONBLOCK)?;
        routes
            .vm
            .register_irqfd(&probe, PINS)
            .map_err(io::Error::from)?;
        routes
            .vm
            .unregister_irqfd(&probe, PINS)
            .map_err(io::Error::from)?;
        Ok(routes)
    }

    pub fn vm(&self) -> &VmFd {
        &self.vm
    }

    fn allocate(&self) -> u32 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    fn hold(&self, count: u32) -> io::Result<()> {
        self.held.hold(count)
    }

    fn give_back(&self, count: u32) {
        self.held.give_back(count);
    }

    fn commit(&self, msi: &BTreeMap<u32, Msi>) -> io::Result<()> {
        let pins = (0..PINS).map(arch::pin_route);
        let messages = msi.iter().filter_map(|(gsi, route)| {
            self.messages.route(
                *gsi,
                route.address_lo,
                route.address_hi,
                route.data,
                route.device,
            )
        });
        let entries: Vec<_> = pins.chain(messages).collect();
        let routing = KvmIrqRouting::from_entries(&entries)
            .map_err(|error| io::Error::other(format!("{error:?}")))?;
        self.vm.set_gsi_routing(&routing).map_err(io::Error::from)
    }

    fn update(&self, changes: impl IntoIterator<Item = (u32, Option<Msi>)>) {
        let mut msi = lock(&self.msi);
        let mut changed = false;
        for (gsi, route) in changes {
            let before = match route {
                Some(route) => msi.insert(gsi, route),
                None => msi.remove(&gsi),
            };
            changed |= before != route;
        }
        if changed && let Err(error) = self.commit(&msi) {
            tracing::warn!(%error, "cannot route interrupts");
        }
    }
}

/// The message interrupts a machine's devices hold now, where its interrupt
/// controller bounds them: a device takes room for its vectors when it is
/// made and gives it back when it goes, so a machine that plugs and unplugs
/// devices is bounded by those it has, never by those it had.
struct Held {
    most: Option<u32>,
    live: AtomicU32,
}

impl Held {
    fn new(most: Option<u32>) -> Self {
        Self {
            most,
            live: AtomicU32::new(0),
        }
    }

    /// Room for `count` more: refused in words past the most.
    fn hold(&self, count: u32) -> io::Result<()> {
        let Some(most) = self.most else {
            return Ok(());
        };
        self.live
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |live| {
                live.checked_add(count).filter(|held| *held <= most)
            })
            .map(|_| ())
            .map_err(|_| {
                io::Error::other(format!(
                    "the machine's devices ask for more than the {most} message interrupts its interrupt controller gives them"
                ))
            })
    }

    fn give_back(&self, count: u32) {
        if self.most.is_some() {
            self.live.fetch_sub(count, Ordering::Relaxed);
        }
    }
}

struct Vector {
    gsi: u32,
    event: EventFd,
}

#[derive(Clone, Copy, Default)]
struct Entry {
    msi: Option<Msi>,
    address_lo: u32,
    address_hi: u32,
    data: u32,
    control: u32,
}

impl Entry {
    fn message(&self, device: u32) -> Msi {
        Msi {
            address_lo: self.address_lo,
            address_hi: self.address_hi,
            data: self.data,
            device,
        }
    }
}

struct State {
    enabled: bool,
    masked: bool,
    entries: Vec<Entry>,
    pending: Vec<bool>,
    /// Whether each vector's irqfd is registered: only while the vector is
    /// deliverable. Otherwise what vhost or the storage server raises on its
    /// eventfd stays counted there, for the vector to take up as pending.
    wired: Vec<bool>,
}

pub struct Msix {
    routes: Arc<Routes>,
    /// The device the messages are sent as (arm64's ITS translates by it):
    /// its slot's, set again when a restore puts it in another slot.
    device: AtomicU32,
    vectors: Vec<Vector>,
    state: Mutex<State>,
}

impl Msix {
    /// Sends the messages as `device` from now on: before a restore sets the
    /// routes, for a device put back in another slot than it was made in.
    pub fn set_device(&self, device: u32) {
        self.device.store(device, Ordering::Relaxed);
    }

    pub fn new(routes: Arc<Routes>, count: u16, device: u32) -> io::Result<Self> {
        routes.hold(u32::from(count))?;
        let vectors = (0..count)
            .map(|_| {
                Ok(Vector {
                    gsi: routes.allocate(),
                    event: EventFd::new(EFD_NONBLOCK)?,
                })
            })
            .collect::<io::Result<Vec<_>>>()
            .inspect_err(|_| routes.give_back(u32::from(count)))?;
        let count = usize::from(count);
        Ok(Self {
            routes,
            device: AtomicU32::new(device),
            vectors,
            state: Mutex::new(State {
                enabled: false,
                masked: false,
                entries: vec![
                    Entry {
                        control: VECTOR_MASKED,
                        ..Entry::default()
                    };
                    count
                ],
                pending: vec![false; count],
                // Every vector starts masked: none is registered until it is
                // deliverable, which costs a start or a wake no deassign.
                wired: vec![false; count],
            }),
        })
    }

    pub fn count(&self) -> u16 {
        u16::try_from(self.vectors.len()).unwrap_or(u16::MAX)
    }

    pub fn table_size(&self) -> u64 {
        self.vectors.len() as u64 * ENTRY
    }

    pub fn event(&self, vector: u16) -> Option<&EventFd> {
        self.vectors
            .get(usize::from(vector))
            .map(|vector| &vector.event)
    }

    pub fn trigger(&self, vector: u16) {
        let index = usize::from(vector);
        let mut state = lock(&self.state);
        let Some(entry) = state.entries.get(index).copied() else {
            return;
        };
        if deliverable(&state, &entry) {
            self.signal(index);
        } else {
            state.pending[index] = true;
        }
    }

    fn signal(&self, index: usize) {
        if let Err(error) = self.vectors[index].event.write(1) {
            tracing::warn!(%error, "cannot raise an interrupt");
        }
    }

    pub fn set_control(&self, enabled: bool, masked: bool) {
        let mut state = lock(&self.state);
        state.enabled = enabled;
        state.masked = masked;
        self.sync(&mut state);
    }

    pub fn read_table(&self, offset: u64, data: &mut [u8]) {
        let state = lock(&self.state);
        let Some(entry) = usize::try_from(offset / ENTRY)
            .ok()
            .and_then(|index| state.entries.get(index))
        else {
            data.fill(0);
            return;
        };
        let words = [
            entry.address_lo,
            entry.address_hi,
            entry.data,
            entry.control,
        ];
        let mut bytes = [0u8; 16];
        for (chunk, word) in bytes.as_chunks_mut::<4>().0.iter_mut().zip(words) {
            chunk.copy_from_slice(&word.to_le_bytes());
        }
        let start = usize::try_from(offset % ENTRY).unwrap_or(0);
        let end = (start + data.len()).min(16);
        data[..end - start].copy_from_slice(&bytes[start..end]);
    }

    pub fn write_table(&self, offset: u64, data: &[u8]) {
        let mut state = lock(&self.state);
        let Some(index) = usize::try_from(offset / ENTRY)
            .ok()
            .filter(|index| *index < state.entries.len())
        else {
            return;
        };
        let entry = &mut state.entries[index];
        let mut words = [
            entry.address_lo,
            entry.address_hi,
            entry.data,
            entry.control,
        ];
        let start = offset % ENTRY;
        let value = read_le(data);
        match (start, data.len()) {
            (0 | 8, 8) => {
                let word = usize::try_from(start / 4).unwrap_or(0);
                words[word] = value as u32;
                words[word + 1] = (value >> 32) as u32;
            }
            (0 | 4 | 8 | 12, 4) => {
                words[usize::try_from(start / 4).unwrap_or(0)] = value as u32;
            }
            _ => return,
        }
        [
            entry.address_lo,
            entry.address_hi,
            entry.data,
            entry.control,
        ] = words;
        self.sync(&mut state);
    }

    pub fn read_pending(&self, offset: u64, data: &mut [u8]) {
        let mut state = lock(&self.state);
        self.take_up_raised(&mut state);
        let mut bits = 0u64;
        for (bit, pending) in state
            .pending
            .iter()
            .enumerate()
            .skip(usize::try_from(offset * 8).unwrap_or(usize::MAX))
            .take(64)
        {
            if *pending {
                bits |= 1 << (bit % 64);
            }
        }
        write_le(data, bits);
    }

    /// Routes each vector as it now is. A vector that cannot be delivered
    /// has its irqfd taken away before its route, so that what is raised on
    /// its eventfd meanwhile stays there, as the MSI-X rules hold it pending;
    /// one that can be delivered again gets its route back, then takes up
    /// what waits on its eventfd as pending, then its irqfd, and whatever is
    /// pending is raised once.
    fn sync(&self, state: &mut State) {
        let mut changes = Vec::new();
        for index in 0..state.entries.len() {
            let entry = state.entries[index];
            let route = deliverable(state, &entry)
                .then(|| entry.message(self.device.load(Ordering::Relaxed)));
            if route.is_none() && state.wired[index] {
                self.unwire(state, index);
            }
            if route != entry.msi {
                state.entries[index].msi = route;
                changes.push((self.vectors[index].gsi, route));
            }
        }
        #[cfg(test)]
        raised_tests::between();
        self.routes.update(changes);
        for index in 0..state.entries.len() {
            if !deliverable(state, &state.entries[index]) || state.wired[index] {
                continue;
            }
            if raised(&self.vectors[index].event) {
                state.pending[index] = true;
            }
            let vector = &self.vectors[index];
            match self.routes.vm().register_irqfd(&vector.event, vector.gsi) {
                Ok(()) => state.wired[index] = true,
                Err(error) => {
                    tracing::warn!(%error, vector = index, "cannot listen for a device's interrupts")
                }
            }
        }
        for index in 0..state.entries.len() {
            if state.pending[index] && deliverable(state, &state.entries[index]) {
                state.pending[index] = false;
                self.signal(index);
            }
        }
    }

    fn unwire(&self, state: &mut State, index: usize) {
        let vector = &self.vectors[index];
        match self.routes.vm().unregister_irqfd(&vector.event, vector.gsi) {
            Ok(()) => state.wired[index] = false,
            Err(error) => {
                tracing::warn!(%error, vector = index, "cannot stop listening for a device's interrupts")
            }
        }
    }

    /// What was raised on the eventfd of each vector that cannot be
    /// delivered now, taken up as pending: what the PBA shows, and what a
    /// saved state keeps.
    fn take_up_raised(&self, state: &mut State) {
        for index in 0..state.entries.len() {
            if !state.wired[index] && raised(&self.vectors[index].event) {
                state.pending[index] = true;
            }
        }
    }
}

impl Msix {
    pub fn save(&self) -> saved::Msix {
        let mut state = lock(&self.state);
        self.take_up_raised(&mut state);
        saved::Msix {
            enabled: state.enabled,
            masked: state.masked,
            vectors: state
                .entries
                .iter()
                .zip(&state.pending)
                .map(|(entry, pending)| saved::Vector {
                    address_lo: entry.address_lo,
                    address_hi: entry.address_hi,
                    data: entry.data,
                    control: entry.control,
                    pending: *pending,
                })
                .collect(),
        }
    }

    pub fn restore(&self, saved: &saved::Msix) -> anyhow::Result<()> {
        let mut guard = lock(&self.state);
        let state = &mut *guard;
        anyhow::ensure!(
            saved.vectors.len() == state.entries.len(),
            "the state has {} interrupt vectors for a device that has {}",
            saved.vectors.len(),
            state.entries.len()
        );
        state.enabled = saved.enabled;
        state.masked = saved.masked;
        for ((entry, pending), vector) in state
            .entries
            .iter_mut()
            .zip(state.pending.iter_mut())
            .zip(&saved.vectors)
        {
            *entry = Entry {
                msi: entry.msi,
                address_lo: vector.address_lo,
                address_hi: vector.address_hi,
                data: vector.data,
                control: vector.control,
            };
            *pending = vector.pending;
        }
        self.sync(state);
        Ok(())
    }
}

/// Whether something was raised on `event` since it was last read: read, so
/// that it is counted once.
fn raised(event: &EventFd) -> bool {
    matches!(event.read(), Ok(count) if count > 0)
}

fn deliverable(state: &State, entry: &Entry) -> bool {
    state.enabled
        && !state.masked
        && entry.control & VECTOR_MASKED == 0
        && (entry.address_lo != 0 || entry.address_hi != 0)
}

impl Drop for Msix {
    fn drop(&mut self) {
        let wired = std::mem::take(&mut lock(&self.state).wired);
        for (vector, _) in self.vectors.iter().zip(wired).filter(|(_, wired)| *wired) {
            let _ = self.routes.vm().unregister_irqfd(&vector.event, vector.gsi);
        }
        self.routes
            .update(self.vectors.iter().map(|vector| (vector.gsi, None)));
        self.routes
            .give_back(u32::try_from(self.vectors.len()).unwrap_or(u32::MAX));
    }
}

#[cfg(test)]
mod held_tests {
    use super::Held;

    #[test]
    fn a_bound_counts_the_vectors_held_now_not_those_ever_held() {
        let held = Held::new(Some(10));
        for _ in 0..100 {
            held.hold(6).unwrap();
            held.give_back(6);
        }
        held.hold(6).unwrap();
        held.hold(4).unwrap();
        let refused = held.hold(1).unwrap_err().to_string();
        assert!(
            refused.contains("more than the 10 message interrupts"),
            "{refused}"
        );
        held.give_back(4);
        held.hold(4).unwrap();
    }

    #[test]
    fn no_bound_refuses_nothing() {
        let held = Held::new(None);
        for _ in 0..10 {
            held.hold(u32::MAX).unwrap();
        }
    }
}

#[cfg(test)]
mod raised_tests {
    use std::cell::RefCell;
    use std::sync::Arc;

    use super::{Msix, Routes, lock};

    thread_local! {
        /// What a test does between a vector's irqfd taken away and its
        /// route taken away, on the thread that syncs.
        static BETWEEN: RefCell<Option<Box<dyn Fn()>>> = const { RefCell::new(None) };
    }

    pub(super) fn between() {
        BETWEEN.with(|between| {
            if let Some(between) = between.borrow().as_ref() {
                between();
            }
        });
    }

    fn routes() -> Arc<Routes> {
        let vm = crate::vm::arch::machine_for_tests();
        Arc::new(Routes::new(Arc::new(vm), Default::default()).expect("routes"))
    }

    /// A device made registers no irqfd: what is raised on a vector's
    /// eventfd before its first unmask stays there, pending, and is raised
    /// once the vector is unmasked.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn a_device_made_registers_no_irqfd_until_a_vector_is_unmasked() {
        let msix = Msix::new(routes(), 2, 0).expect("msix");
        assert!(
            lock(&msix.state).wired.iter().all(|wired| !wired),
            "no vector of a device just made is registered"
        );
        msix.event(1).expect("a vector").write(1).expect("raised");
        let mut bits = [0u8; 8];
        msix.read_pending(0, &mut bits);
        assert_eq!(u64::from_le_bytes(bits), 1 << 1, "it waits, pending");
        route_first(&msix);
        assert_eq!(
            lock(&msix.state).wired,
            vec![true, false],
            "only the vector unmasked is registered"
        );
    }

    /// Routes a device's first vector, as its driver does.
    fn route_first(msix: &Msix) {
        msix.set_control(true, false);
        msix.write_table(0, &0xfee0_0000u32.to_le_bytes());
        msix.write_table(8, &0x30u32.to_le_bytes());
        msix.write_table(12, &0u32.to_le_bytes());
    }

    /// A processor of the machine, its APIC enabled, which says whether the
    /// first vector's interrupt (0x30) has arrived and forgets it.
    #[cfg(target_arch = "x86_64")]
    struct Seen(kvm_ioctls::VcpuFd);

    #[cfg(target_arch = "x86_64")]
    impl Seen {
        /// The byte of the APIC's interrupt request register that holds
        /// vectors 0x30 to 0x37.
        const ASKED: usize = 0x212;

        fn new(routes: &Routes) -> Self {
            let vcpu = routes.vm().create_vcpu(0).expect("a processor");
            let mut lapic = vcpu.get_lapic().expect("its APIC");
            // The spurious vector 0xff, and the APIC enabled.
            (lapic.regs[0xf0], lapic.regs[0xf1]) = (-1, 1);
            vcpu.set_lapic(&lapic).expect("its APIC is set");
            Self(vcpu)
        }

        fn arrived(&self) -> bool {
            self.0.get_lapic().expect("its APIC").regs[Self::ASKED] & 1 != 0
        }

        /// Waits up to a second for the interrupt, and forgets it.
        fn came(&self) -> bool {
            let until = std::time::Instant::now() + std::time::Duration::from_secs(1);
            while !self.arrived() {
                if std::time::Instant::now() > until {
                    return false;
                }
                std::thread::yield_now();
            }
            self.forget();
            true
        }

        /// Whether nothing arrives in a while.
        fn none(&self) -> bool {
            std::thread::sleep(std::time::Duration::from_millis(50));
            !self.arrived()
        }

        fn forget(&self) {
            let mut lapic = self.0.get_lapic().expect("its APIC");
            lapic.regs[Self::ASKED] = 0;
            self.0.set_lapic(&lapic).expect("its APIC is set");
        }
    }

    #[cfg(target_arch = "x86_64")]
    fn mask_first(msix: &Msix, masked: bool) {
        msix.write_table(12, &u32::from(masked).to_le_bytes());
    }

    /// What vhost or the storage server raises on a vector's eventfd while
    /// the machine has the vector masked is held pending, shown so, and
    /// raised once when it is unmasked.
    #[test]
    #[ignore = "needs /dev/kvm"]
    #[cfg(target_arch = "x86_64")]
    fn an_interrupt_raised_on_its_eventfd_while_masked_comes_once_unmasked() {
        let routes = routes();
        let seen = Seen::new(&routes);
        let msix = Msix::new(routes.clone(), 1, 0).expect("msix");
        route_first(&msix);
        mask_first(&msix, true);
        msix.event(0).expect("a vector").write(1).expect("raised");
        assert!(seen.none(), "nothing arrives while it is masked");
        let mut bits = [0u8; 8];
        msix.read_pending(0, &mut bits);
        assert_eq!(u64::from_le_bytes(bits), 1, "it is shown pending");
        mask_first(&msix, false);
        assert!(seen.came(), "it comes once the vector is unmasked");
        assert!(seen.none(), "and only once");
        msix.read_pending(0, &mut bits);
        assert_eq!(u64::from_le_bytes(bits), 0, "and is no longer pending");
    }

    /// A vector masked and unmasked, by itself or with its whole function,
    /// with nothing raised meanwhile, raises nothing; one never masked is
    /// raised as it always was.
    #[test]
    #[ignore = "needs /dev/kvm"]
    #[cfg(target_arch = "x86_64")]
    fn a_vector_masked_and_unmasked_with_nothing_raised_raises_nothing() {
        let routes = routes();
        let seen = Seen::new(&routes);
        let msix = Msix::new(routes.clone(), 1, 0).expect("msix");
        route_first(&msix);
        msix.event(0).expect("a vector").write(1).expect("raised");
        assert!(seen.came(), "a vector never masked is raised at once");
        mask_first(&msix, true);
        mask_first(&msix, false);
        assert!(seen.none(), "its own mask gives nothing spurious");
        msix.set_control(true, true);
        msix.set_control(true, false);
        assert!(seen.none(), "nor does its function's");
        msix.event(0).expect("a vector").write(1).expect("raised");
        assert!(seen.came(), "and it is raised as before");
    }

    /// A vector masked and unmasked again and again, as a guest does when
    /// it moves the vector to another processor, while the host raises it
    /// from its own thread: every raise arrives, wherever it falls.
    #[test]
    #[ignore = "needs /dev/kvm"]
    #[cfg(target_arch = "x86_64")]
    fn raises_racing_the_vector_s_masking_are_never_lost() {
        let routes = routes();
        let seen = Seen::new(&routes);
        let msix = Arc::new(Msix::new(routes.clone(), 1, 0).expect("msix"));
        route_first(&msix);
        for round in 0..500u32 {
            let raising = {
                let msix = msix.clone();
                std::thread::spawn(move || {
                    for _ in 0..round % 7 {
                        std::thread::yield_now();
                    }
                    msix.event(0).expect("a vector").write(1).expect("raised");
                })
            };
            mask_first(&msix, true);
            if round % 2 == 0 {
                raising.join().expect("raised");
                mask_first(&msix, false);
            } else {
                mask_first(&msix, false);
                raising.join().expect("raised");
            }
            assert!(seen.came(), "the raise of round {round} arrives");
        }
    }

    /// A raise held pending on a masked vector's eventfd is in the state
    /// taken of it, and arrives once the restored vector is unmasked.
    #[test]
    #[ignore = "needs /dev/kvm"]
    #[cfg(target_arch = "x86_64")]
    fn a_raise_held_while_masked_is_saved_and_comes_after_a_restore() {
        let routes = routes();
        let seen = Seen::new(&routes);
        let msix = Msix::new(routes.clone(), 1, 0).expect("msix");
        route_first(&msix);
        mask_first(&msix, true);
        msix.event(0).expect("a vector").write(1).expect("raised");
        let saved = msix.save();
        assert!(saved.vectors[0].pending, "it is saved pending");
        drop(msix);
        let restored = Msix::new(routes.clone(), 1, 0).expect("msix");
        restored.restore(&saved).expect("restored");
        assert!(seen.none(), "still masked, nothing arrives");
        mask_first(&restored, false);
        assert!(seen.came(), "unmasked, it arrives");
    }

    /// What is raised while the whole function is masked, or while MSI-X is
    /// off, is held as for a masked vector, and comes once it is deliverable
    /// again.
    #[test]
    #[ignore = "needs /dev/kvm"]
    #[cfg(target_arch = "x86_64")]
    fn a_raise_while_the_function_is_masked_or_msix_is_off_comes_after() {
        let routes = routes();
        let seen = Seen::new(&routes);
        let msix = Msix::new(routes.clone(), 1, 0).expect("msix");
        route_first(&msix);
        msix.set_control(true, true);
        msix.event(0).expect("a vector").write(1).expect("raised");
        assert!(seen.none(), "nothing arrives while the function is masked");
        msix.set_control(true, false);
        assert!(seen.came(), "it comes once the function is unmasked");
        msix.set_control(false, false);
        msix.event(0).expect("a vector").write(1).expect("raised");
        assert!(seen.none(), "nothing arrives while MSI-X is off");
        msix.set_control(true, false);
        assert!(seen.came(), "it comes once MSI-X is on again");
        assert!(seen.none(), "and only once");
    }

    /// A raise that falls between a vector's irqfd taken away and its route
    /// taken away, as it is masked, is held and comes at the unmask.
    #[test]
    #[ignore = "needs /dev/kvm"]
    #[cfg(target_arch = "x86_64")]
    fn a_raise_between_the_irqfd_taken_away_and_the_route_is_not_lost() {
        let routes = routes();
        let seen = Seen::new(&routes);
        let msix = Arc::new(Msix::new(routes.clone(), 1, 0).expect("msix"));
        route_first(&msix);
        let raising = msix.clone();
        BETWEEN.with(|between| {
            *between.borrow_mut() = Some(Box::new(move || {
                raising
                    .event(0)
                    .expect("a vector")
                    .write(1)
                    .expect("raised");
            }));
        });
        mask_first(&msix, true);
        BETWEEN.with(|between| *between.borrow_mut() = None);
        assert!(seen.none(), "nothing arrives while it is masked");
        mask_first(&msix, false);
        assert!(seen.came(), "it comes at the unmask");
    }

    /// On any architecture: what is raised on a masked vector's eventfd is
    /// left there by KVM and shown pending, and taken up once it is
    /// unmasked. (The tests above see it arrive in an x86-64 APIC.)
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn a_raise_while_masked_is_held_pending_and_taken_up_at_the_unmask() {
        let msix = Msix::new(routes(), 1, 0).expect("msix");
        route_first(&msix);
        mask_first_anywhere(&msix, true);
        msix.event(0).expect("a vector").write(1).expect("raised");
        std::thread::sleep(std::time::Duration::from_millis(20));
        let mut bits = [0u8; 8];
        msix.read_pending(0, &mut bits);
        assert_eq!(u64::from_le_bytes(bits), 1, "it is held pending");
        mask_first_anywhere(&msix, false);
        msix.read_pending(0, &mut bits);
        assert_eq!(u64::from_le_bytes(bits), 0, "it is taken up at the unmask");
        assert!(
            !lock(&msix.state).pending[0],
            "and raised, not left pending"
        );
    }

    fn mask_first_anywhere(msix: &Msix, masked: bool) {
        msix.write_table(12, &u32::from(masked).to_le_bytes());
    }
}
