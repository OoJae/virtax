//! The frames a machine sends, on a real tap and by the host's own vhost, while
//! its outlet is used, shut, open, and used no more: each arrives once and in
//! order, and none before the machine's standby said yes.

use std::net::{SocketAddr, UdpSocket};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use virtax_asks::{StandsBy, Word};
use virtax_pair::{Key, Message};
use virtio_queue::{Queue, QueueT};
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use super::net::Net;
use super::{Activated, Activation, Active, Backend, Interrupt, Position, VERSION_1};
use crate::outlet::Outlet;

const TAP: &str = "vxheld0";
/// Both tests make that tap.
static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());
/// A number for frames of nobody but this test.
const KIND: u16 = 0x88b5;
const SIZE: u16 = 256;
/// Where the rings of each of the two queues begin.
const RINGS: [u64; 2] = [0x1_0000, 0x2_0000];
const AVAILABLE: u64 = 0x2000;
const USED: u64 = 0x4000;
const BUFFERS: u64 = 0x10_0000;
/// vhost's own header before each frame.
const HEADER: usize = 12;
const LONG: usize = 60;
/// One of many that a machine sends at once.
const LARGE: usize = 0x4000;
const SOON: Duration = Duration::from_secs(5);
/// Far longer than a frame takes that may leave.
const WHILE: Duration = Duration::from_millis(100);

struct Tap;

impl Tap {
    fn new() -> Self {
        let _ = ip(&["link", "del", TAP]);
        assert!(ip(&[
            "tuntap",
            "add",
            "dev",
            TAP,
            "mode",
            "tap",
            "multi_queue"
        ]));
        assert!(ip(&["link", "set", TAP, "up"]));
        Self
    }
}

impl Drop for Tap {
    fn drop(&mut self) {
        ip(&["link", "del", TAP]);
    }
}

fn ip(arguments: &[&str]) -> bool {
    let ran = Command::new("ip").args(arguments).status();
    ran.is_ok_and(|status| status.success())
}

/// Hears what arrives on the tap.
struct Ear(OwnedFd);

impl Ear {
    fn new() -> Self {
        let kind = i32::from(KIND.to_be());
        // SAFETY: socket takes three numbers and returns a new descriptor.
        let fd = unsafe { libc::socket(libc::AF_PACKET, libc::SOCK_RAW, kind) };
        assert!(fd >= 0, "a socket: {}", std::io::Error::last_os_error());
        // SAFETY: the descriptor was just created and nothing else owns it.
        let socket = unsafe { OwnedFd::from_raw_fd(fd) };
        let index = std::fs::read_to_string(format!("/sys/class/net/{TAP}/ifindex"));
        // SAFETY: a sockaddr_ll of zeros is a valid one.
        let mut at: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
        at.sll_family = libc::AF_PACKET as u16;
        at.sll_protocol = KIND.to_be();
        at.sll_ifindex = index.expect("the tap").trim().parse().expect("a number");
        // SAFETY: at is a valid address of the length given and outlives the call.
        let bound = unsafe {
            libc::bind(
                socket.as_raw_fd(),
                (&raw const at).cast(),
                size_of_val(&at) as libc::socklen_t,
            )
        };
        assert_eq!(bound, 0, "{}", std::io::Error::last_os_error());
        Self(socket)
    }

    /// The number of the next frame, if one arrives `within` that time.
    fn next(&self, within: Duration) -> Option<u64> {
        self.next_of(LONG, within)
    }

    /// The same with one of `long` bytes.
    fn next_of(&self, long: usize, within: Duration) -> Option<u64> {
        let mut polled = libc::pollfd {
            fd: self.0.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let within = i32::try_from(within.as_millis()).expect("short");
        // SAFETY: polled is a valid pollfd that outlives the call.
        if unsafe { libc::poll(&raw mut polled, 1, within) } < 1 {
            return None;
        }
        let mut frame = [0u8; 2048];
        // SAFETY: frame is writable for the length given and outlives the call.
        let got = unsafe {
            libc::recv(
                self.0.as_raw_fd(),
                frame.as_mut_ptr().cast(),
                frame.len(),
                libc::MSG_TRUNC,
            )
        };
        assert_eq!(usize::try_from(got), Ok(long), "a whole frame");
        assert_eq!(frame[12..14], KIND.to_be_bytes());
        Some(u64::from_le_bytes(
            frame[14..22].try_into().expect("eight bytes"),
        ))
    }
}

/// The machine's driver: it sends numbered frames, and takes back what was
/// sent.
struct Driver {
    memory: GuestMemoryMmap,
    kick: EventFd,
    sent: u16,
    number: u64,
}

impl Driver {
    fn queue(ring: u64, at: Option<Position>) -> Queue {
        let mut queue = Queue::new(SIZE).expect("a size");
        queue.set_desc_table_address(Some(ring as u32), Some(0));
        queue.set_avail_ring_address(Some((ring + AVAILABLE) as u32), Some(0));
        queue.set_used_ring_address(Some((ring + USED) as u32), Some(0));
        if let Some(at) = at {
            queue.set_next_avail(at.next_avail);
            queue.set_next_used(at.next_used);
        }
        queue.set_ready(true);
        queue
    }

    /// All that the queues and frames of these tests are in.
    fn memory_as_it_is(&self) -> Vec<u8> {
        let mut bytes = vec![0; 0x60_0000];
        let read = self.memory.read_slice(&mut bytes, GuestAddress(0));
        read.expect("read");
        bytes
    }

    fn used(&self) -> u16 {
        let at = GuestAddress(RINGS[1] + USED + 2);
        self.memory.load(at, Ordering::Acquire).expect("read")
    }

    fn sends(&mut self, many: u16) {
        self.sends_of(LONG, many);
    }

    /// The same with frames of `long` bytes, at most [`LARGE`].
    fn sends_of(&mut self, long: usize, many: u16) {
        for _ in 0..many {
            let slot = u64::from(self.sent % SIZE);
            let buffer = BUFFERS + slot * 0x5000;
            let mut bytes = [0u8; HEADER + LONG];
            bytes[HEADER..HEADER + 6].fill(0xff);
            bytes[HEADER + 6] = 2;
            bytes[HEADER + 12..HEADER + 14].copy_from_slice(&KIND.to_be_bytes());
            bytes[HEADER + 14..HEADER + 22].copy_from_slice(&self.number.to_le_bytes());
            let write = |bytes: &[u8], at: u64| {
                self.memory
                    .write_slice(bytes, GuestAddress(at))
                    .expect("room");
            };
            write(&bytes, buffer);
            let mut descriptor = [0u8; 16];
            descriptor[..8].copy_from_slice(&buffer.to_le_bytes());
            descriptor[8..12].copy_from_slice(&((HEADER + long) as u32).to_le_bytes());
            write(&descriptor, RINGS[1] + slot * 16);
            let entry = RINGS[1] + AVAILABLE + 4 + slot * 2;
            write(&(slot as u16).to_le_bytes(), entry);
            self.sent = self.sent.wrapping_add(1);
            self.number += 1;
        }
        let index = GuestAddress(RINGS[1] + AVAILABLE + 2);
        self.memory
            .store(self.sent, index, Ordering::Release)
            .expect("written");
        self.kick.write(1).expect("kicked");
    }

    fn until_all_is_back(&self, step: &str) {
        let since = Instant::now();
        while self.used() != self.sent {
            let waiting = self.sent.wrapping_sub(self.used());
            assert!(since.elapsed() < SOON, "{step}: {waiting} never came back");
            std::thread::sleep(Duration::from_micros(200));
        }
    }
}

/// The machine's standby, which says yes while it is told to.
struct Standby {
    at: SocketAddr,
    says_yes: Arc<AtomicBool>,
    is_over: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Standby {
    fn new() -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").expect("a socket");
        let limit = Some(Duration::from_millis(20));
        socket.set_read_timeout(limit).expect("a limit");
        let at = socket.local_addr().expect("its address");
        let (says_yes, is_over) = (Arc::new(AtomicBool::new(true)), Arc::default());
        let (says, over) = (Arc::clone(&says_yes), Arc::<AtomicBool>::clone(&is_over));
        let thread = std::thread::spawn(move || {
            let mut bytes = [0; 1024];
            while !over.load(Ordering::SeqCst) {
                let Ok((long, from)) = socket.recv_from(&mut bytes) else {
                    continue;
                };
                let Some(Message::Asks {
                    machine,
                    asker,
                    question,
                    ..
                }) = Key::default().opens(&bytes[..long])
                else {
                    continue;
                };
                let yes = Message::Yes {
                    machine,
                    asker,
                    question,
                };
                if says.load(Ordering::SeqCst) {
                    let bytes = Key::default().seals(&yes).expect("short");
                    socket.send_to(&bytes, from).expect("sent");
                }
            }
        });
        Self {
            at,
            says_yes,
            is_over,
            thread: Some(thread),
        }
    }

    fn word(&self, generation: u64, agreed_to: u64) -> Word {
        Word {
            machine: String::from("m"),
            generation,
            standby: Some(StandsBy {
                run: 7,
                at: self.at,
                counts: true,
                goes_on: false,
                key: Key::default(),
            }),
            agreed_to,
        }
    }
}

impl Drop for Standby {
    fn drop(&mut self) {
        self.is_over.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// What the machine set up: its memory, and how its queues kick and are told.
struct Machine {
    memory: GuestMemoryMmap,
    kicks: [EventFd; 2],
    msix: Arc<crate::vm::interrupts::Msix>,
}

impl Machine {
    fn new() -> (Self, Driver) {
        let vm = crate::vm::arch::machine_for_tests();
        let routes = crate::vm::interrupts::Routes::new(Arc::new(vm), Default::default());
        let routes = Arc::new(routes.expect("routes"));
        let msix = Arc::new(crate::vm::interrupts::Msix::new(routes, 4, 0).expect("MSI-X"));
        let memory = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x80_0000)]);
        let memory = memory.expect("memory");
        let kicks = [(); 2].map(|()| EventFd::new(EFD_NONBLOCK).expect("an eventfd"));
        let driver = Driver {
            memory: memory.clone(),
            kick: kicks[1].try_clone().expect("a copy"),
            sent: 0,
            number: 0,
        };
        let machine = Self {
            memory,
            kicks,
            msix,
        };
        (machine, driver)
    }

    fn activation(&self, activated: Activated, at: [Option<Position>; 2]) -> Activation {
        Activation {
            activated,
            memory: self.memory.clone(),
            features: VERSION_1,
            queues: (0..3)
                .map(|index| {
                    (index < 2).then(|| Active {
                        queue: Driver::queue(RINGS[index], at[index]),
                        kick: self.kicks[index].try_clone().expect("a copy"),
                        interrupt: Interrupt {
                            msix: self.msix.clone(),
                            vector: 0,
                        },
                    })
                })
                .collect(),
        }
    }
}

#[test]
#[ignore = "sends frames by the host's vhost on a tap it makes: needs root, /dev/kvm, /dev/vhost-net and ip"]
fn frames_leave_once_and_in_order_and_none_before_its_yes() {
    let _alone = crate::vm::bus::lock(&ONE_AT_A_TIME);
    let (_tap, standby, outlet) = (Tap::new(), Standby::new(), Outlet::new());
    let ear = Ear::new();
    let (machine, mut driver) = Machine::new();
    let activation = |activated, at| machine.activation(activated, at);
    let mut net = Net::new([2, 0, 0, 0, 0, 1], 1500, TAP, 1, outlet.clone()).expect("the tap");
    net.activate(activation(Activated::ByDriver, [None; 2]))
        .expect("activated");

    let mut heard = 0;
    let mut agreed_to = 0;
    let mut hears = |ear: &Ear, many: u64, step: &str| {
        for _ in 0..many {
            assert_eq!(ear.next(SOON), Some(heard), "{step}");
            heard += 1;
        }
    };
    for round in 0..50u64 {
        let many = 1 + (round * 37 % u64::from(SIZE - 1));
        let few = u16::try_from(many).expect("few");
        let step = |what: &str| format!("round {round}, {many} frames, {what}");

        // Straight, as of a machine that has no standby.
        driver.sends(few);
        hears(&ear, many, &step("straight"));
        driver.until_all_is_back(&step("straight"));

        // By the outlet, turned to it with frames on their way.
        driver.sends(few);
        agreed_to += 1;
        outlet
            .hears(standby.word(round + 1, agreed_to), false, || {
                net.outlet_turned()
            })
            .expect("the net goes by the outlet");
        hears(&ear, many, &step("as it is turned"));
        driver.until_all_is_back(&step("as it is turned"));
        driver.sends(few);
        hears(&ear, many, &step("with a yes"));
        driver.until_all_is_back(&step("with a yes"));

        // Without a yes nothing leaves.
        standby.says_yes.store(false, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(5));
        driver.sends(few);
        assert_eq!(ear.next(WHILE), None, "{}", step("no yes"));
        assert_eq!(driver.used(), driver.sent.wrapping_sub(few));

        // Neither as the machine is paused and goes on.
        if round % 2 == 0 {
            let at = net.quiesce().expect("quiet");
            assert_eq!(
                at[1].map(|at| at.next_avail),
                Some(driver.sent.wrapping_sub(few)),
                "what waits stays in the machine's ring"
            );
            net.activate(activation(Activated::AfterPause, [at[0], at[1]]))
                .expect("set going again");
            machine.kicks[1].write(1).expect("kicked");
            assert_eq!(ear.next(WHILE), None, "{}", step("paused without a yes"));
        }
        match round % 3 {
            // The standby has ended.
            0 => {
                agreed_to += 1;
                let alone = Word {
                    standby: None,
                    ..standby.word(round + 1, agreed_to)
                };
                outlet
                    .hears(alone, false, || net.outlet_turned())
                    .expect("the net goes straight again");
                standby.says_yes.store(true, Ordering::SeqCst);
            }
            _ => standby.says_yes.store(true, Ordering::SeqCst),
        }
        hears(&ear, many, &step("at last"));
        driver.until_all_is_back(&step("at last"));
        if round % 3 != 0 {
            agreed_to += 1;
            let alone = Word {
                standby: None,
                ..standby.word(round + 1, agreed_to)
            };
            outlet
                .hears(alone, false, || net.outlet_turned())
                .expect("the net goes straight again");
        }
    }
    assert_eq!(ear.next(WHILE), None, "a frame arrived twice");
    net.quiesce().expect("quiet");
}

/// A machine whose standby goes on from cuts: a frame leaves once the standby
/// has a cut that it is in, however many cuts come before that, and neither
/// more than once nor out of order. While the machine is cut nothing of its
/// memory changes, and a queue elsewhere would go on at the first frame that
/// was not given back to it.
#[test]
#[ignore = "sends frames by the host's vhost on a tap it makes: needs root, /dev/kvm, /dev/vhost-net and ip"]
fn frames_leave_once_and_in_order_with_the_cut_that_has_them() {
    let _alone = crate::vm::bus::lock(&ONE_AT_A_TIME);
    let (_tap, standby, outlet) = (Tap::new(), Standby::new(), Outlet::new());
    let ear = Ear::new();
    let (machine, mut driver) = Machine::new();
    let mut net = Net::new([2, 0, 0, 0, 0, 1], 1500, TAP, 1, outlet.clone()).expect("the tap");
    net.activate(machine.activation(Activated::ByDriver, [None; 2]))
        .expect("activated");
    let pair = virtax_pair::Pair {
        generation: 1,
        run: 7,
    };
    outlet
        .hears(standby.word(1, 1), true, || net.outlet_turned())
        .expect("the net goes by the outlet");
    let mut number = 0;
    // The machine is cut, with `meanwhile` done before it goes on. Nothing of
    // its memory changes until then.
    let mut cut = |net: &mut Net, driver: &Driver, meanwhile: &dyn Fn(u64)| {
        number += 1;
        let at = net.cut().expect("it knows how").expect("cut");
        outlet.cut(pair, number).expect("a new number");
        let before = driver.memory_as_it_is();
        assert_eq!(
            at[1].map(|at| (at.next_avail, at.next_used)),
            Some((driver.used(), driver.used())),
            "where a queue elsewhere goes on"
        );
        meanwhile(number);
        assert!(
            before == driver.memory_as_it_is(),
            "cut {number}: its memory"
        );
        net.goes_on().expect("it goes on");
        number
    };
    let first = cut(&mut net, &driver, &|_| {});
    assert!(outlet.is_held(pair, first));

    let mut heard = 0;
    let mut hears = |many: u64, step: &str| {
        for _ in 0..many {
            assert_eq!(ear.next(SOON), Some(heard), "{step}");
            heard += 1;
        }
    };
    for round in 0..60u64 {
        let many = 1 + (round * 37 % u64::from(SIZE / 2 - 1));
        let few = u16::try_from(many).expect("few");
        let step = |what: &str| format!("round {round}, {many} frames, {what}");
        driver.sends(few);
        let began = Instant::now();
        // Cut again and again, faster than any standby has a cut.
        let mut last = 0;
        for _ in 0..=round % 5 {
            last = cut(&mut net, &driver, &|_| {});
        }
        if round % 10 == 0 {
            assert_eq!(ear.next(WHILE), None, "{}", step("nobody has it"));
        }
        assert!(outlet.is_held(pair, last - 1));
        // These came after that cut.
        driver.sends(few);
        match round % 3 {
            0 => {
                assert!(outlet.is_held(pair, last));
                hears(many, &step("held"));
            }
            // The word comes while the machine is cut again: they leave, and
            // the machine hears of it later.
            1 => {
                cut(&mut net, &driver, &|_| {
                    assert!(outlet.is_held(pair, last));
                    std::thread::sleep(Duration::from_millis(20));
                });
                hears(many, &step("held during a cut"));
            }
            _ => {
                last = cut(&mut net, &driver, &|_| {});
                assert!(outlet.is_held(pair, last));
                hears(2 * many, &step("both held at once"));
                driver.until_all_is_back(&step("both"));
                continue;
            }
        }
        if round % 10 == 0 {
            assert_eq!(ear.next(WHILE), None, "{}", step("the later ones"));
        }
        let next = cut(&mut net, &driver, &|_| {});
        assert!(outlet.is_held(pair, next));
        hears(many, &step("the later ones, held"));
        driver.until_all_is_back(&step("the later ones"));
        assert!(began.elapsed() < SOON * 2, "{}", step("slow"));
    }

    // One that comes after the standby has ended leaves at once, and so does
    // what waited for it.
    driver.sends(9);
    let alone = Word {
        standby: None,
        ..standby.word(1, 2)
    };
    outlet
        .hears(alone, false, || net.outlet_turned())
        .expect("the net goes straight again");
    hears(9, "alone");
    driver.sends(9);
    hears(9, "straight");
    driver.until_all_is_back("straight");
    assert_eq!(ear.next(WHILE), None, "a frame arrived twice");
    net.quiesce().expect("quiet");
}

/// The machine has large frames back as they are taken up, so that one that
/// sends many does not wait for a yes each time its own are all on their way.
/// None leaves before its yes for that, whatever the machine writes where it
/// was, and none is lost as the net is paused.
#[test]
#[ignore = "sends frames by the host's vhost on a tap it makes: needs root, /dev/kvm, /dev/vhost-net and ip"]
fn large_frames_are_back_before_they_leave_and_leave_once() {
    let _alone = crate::vm::bus::lock(&ONE_AT_A_TIME);
    let (_tap, standby, outlet) = (Tap::new(), Standby::new(), Outlet::new());
    let ear = Ear::new();
    let (machine, mut driver) = Machine::new();
    let mut net = Net::new([2, 0, 0, 0, 0, 1], 1500, TAP, 1, outlet.clone()).expect("the tap");
    net.activate(machine.activation(Activated::ByDriver, [None; 2]))
        .expect("activated");
    outlet
        .hears(standby.word(1, 1), false, || net.outlet_turned())
        .expect("the net goes by the outlet");
    let mut heard = 0;
    for round in 0..40u64 {
        let step = |what: &str| format!("round {round}, {what}");
        standby.says_yes.store(false, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(5));
        // As many as there is room for while they wait.
        let many = 1 + round * 37 % 120;
        driver.sends_of(LARGE, u16::try_from(many).expect("few"));
        driver.until_all_is_back(&step("no yes yet"));
        for slot in 0..SIZE {
            let at = GuestAddress(BUFFERS + u64::from(slot) * 0x5000);
            let written = driver.memory.write_slice(&[0; HEADER + LONG], at);
            written.expect("room");
        }
        if round % 4 == 0 {
            assert_eq!(ear.next_of(LARGE, WHILE), None, "{}", step("no yes"));
        }
        // Small ones behind them wait in the machine's ring.
        driver.sends(3);
        std::thread::sleep(Duration::from_millis(2));
        assert_eq!(driver.used(), driver.sent.wrapping_sub(3));
        standby.says_yes.store(true, Ordering::SeqCst);
        for _ in 0..many {
            assert_eq!(ear.next_of(LARGE, SOON), Some(heard), "{}", step("large"));
            heard += 1;
        }
        for _ in 0..3 {
            assert_eq!(ear.next(SOON), Some(heard), "{}", step("small"));
            heard += 1;
        }
        driver.until_all_is_back(&step("all"));
        if round % 3 == 0 {
            // Stopped with frames on their way that the machine has back.
            driver.sends_of(LARGE, 20);
            driver.until_all_is_back(&step("before a pause"));
            let at = net.quiesce().expect("quiet");
            assert_eq!(at[1].map(|at| at.next_avail), Some(driver.sent));
            net.activate(machine.activation(Activated::AfterPause, [at[0], at[1]]))
                .expect("set going again");
            for _ in 0..20 {
                assert_eq!(ear.next_of(LARGE, SOON), Some(heard), "{}", step("paused"));
                heard += 1;
            }
        }
    }
    assert_eq!(ear.next(WHILE), None, "a frame arrived twice");
    net.quiesce().expect("quiet");
}
