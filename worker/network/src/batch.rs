//! A hash map of the packet programs read from one end to the other in few calls:
//! one for some thousands of entries, and not two for each.

use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, AsRawFd};

use aya::Pod;
use aya::maps::MapData;

const LOOKUP_BATCH: libc::c_long = 24;
/// A bucket of the map goes into one call whole, so there is room for more than
/// any has.
const AT_ONCE: u32 = 4096;

/// `bpf_attr` for `BPF_MAP_LOOKUP_BATCH`.
#[repr(C)]
struct Batch {
    in_batch: u64,
    out_batch: u64,
    keys: u64,
    values: u64,
    count: u32,
    map_fd: u32,
    elem_flags: u64,
    flags: u64,
}

/// Shows each entry of `map` to `each`. One that is there all the while is shown;
/// one that comes or goes meanwhile may be or not.
pub(crate) fn entries<K: Pod, V: Pod>(
    map: &MapData,
    mut each: impl FnMut(&K, &V),
) -> io::Result<()> {
    let fd = map.fd().as_fd().as_raw_fd();
    let map_fd = u32::try_from(fd).map_err(|_| io::ErrorKind::InvalidInput)?;
    let mut keys = vec![MaybeUninit::<K>::uninit(); AT_ONCE as usize];
    let mut values = vec![MaybeUninit::<V>::uninit(); AT_ONCE as usize];
    let (mut from, mut next) = (0u64, 0u64);
    let mut is_first = true;
    loop {
        let mut batch = Batch {
            in_batch: if is_first {
                0
            } else {
                (&raw const from).addr() as u64
            },
            out_batch: (&raw mut next).expose_provenance() as u64,
            keys: keys.as_mut_ptr().expose_provenance() as u64,
            values: values.as_mut_ptr().expose_provenance() as u64,
            count: AT_ONCE,
            map_fd,
            elem_flags: 0,
            flags: 0,
        };
        // SAFETY: the kernel reads and writes no more of the attribute than its size given here, and AT_ONCE keys and values of the map's sizes, which `Table::try_from` has compared with those of K and V; all of it lives through the call.
        let told = unsafe {
            libc::syscall(
                libc::SYS_bpf,
                LOOKUP_BATCH,
                &raw mut batch,
                size_of::<Batch>(),
            )
        };
        let failed = (told < 0).then(io::Error::last_os_error);
        let is_last = match failed {
            None => false,
            // The end, with what was found on the way there.
            Some(error) if error.raw_os_error() == Some(libc::ENOENT) => true,
            Some(error) => return Err(error),
        };
        let count = usize::try_from(batch.count.min(AT_ONCE)).unwrap_or(0);
        for (key, value) in keys[..count].iter().zip(&values[..count]) {
            // SAFETY: the kernel has written the first `count` of both, and any bytes make a Pod.
            unsafe { each(key.assume_init_ref(), value.assume_init_ref()) };
        }
        if is_last {
            return Ok(());
        }
        (from, is_first) = (next, false);
    }
}
