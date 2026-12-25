//! The identity of a storage server's local store: kept in the store, so
//! that a server knows the store it starts with from one it never had.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use serde::{Deserialize, Serialize};
use virtax_machine::VolumeName;

use crate::engine::LayerName;

const FILE: &str = "store";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Kept {
    id: String,
    /// The store is new to this server, as one it made rather than had, until
    /// a worker orders it known.
    fresh: bool,
    /// The kernel's boot id when the server last started on this store: with
    /// another one since, the power was cut, or the machine started again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    boot: Option<String>,
    /// The last server that ran on this store ended with nothing on its way to
    /// a pool, or none ever ran on it; and none runs now.
    #[serde(default)]
    quiet: bool,
    /// The live layers refused for being not in this store,
    /// by layer, each with its volume: refused until the volume is dropped.
    behind: BTreeMap<String, String>,
    /// The layers recovered from this worker and let go of here, each with
    /// its volume: nothing of them was, or will be, written after.
    #[serde(default)]
    lost: BTreeMap<String, String>,
}

/// How the store came to this server as it started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Came {
    /// The store it had, named by its identity.
    Had,
    /// A store a build before kept, which had no identity: it is the one it
    /// had, and is named now.
    Adopted,
    /// A new store, or an emptied one: fresh until a worker orders it known.
    New,
}

#[derive(Debug)]
pub struct Identity {
    path: PathBuf,
    kept: Mutex<Kept>,
}

/// The id the kernel drew as it started: another after every power cut,
/// reboot or kexec, and the same after a restart of this server. None where
/// the system tells none.
pub fn boot_id() -> Option<String> {
    let id = fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let id = id.trim();
    (!id.is_empty()).then(|| id.to_owned())
}

impl Identity {
    /// The identity of the store at `local`, made when it has none: a store
    /// that holds what a build before kept (its layers or its memory) is
    /// adopted; one that holds neither is new.
    ///
    /// A `local` that is not there is refused, never made: a disk that is
    /// to be mounted there and is not would make it look new.
    pub fn open(local: &Path) -> io::Result<(Self, Came)> {
        if !local.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "the local store {} is not there: the storage server makes no store of its own, so that a disk not mounted there does not look like a new one; mount the disk, or make the directory if this worker is new",
                    local.display()
                ),
            ));
        }
        let path = local.join(FILE);
        match fs::read(&path) {
            Ok(bytes) => {
                let kept: Kept = std::str::from_utf8(&bytes)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
                    .and_then(|text| {
                        toml::from_str(text)
                            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
                    })?;
                Ok((Self::kept(path, kept), Came::Had))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let had = ["layers", "memory"]
                    .iter()
                    .any(|part| local.join(part).exists());
                let came = match had {
                    true => Came::Adopted,
                    false => Came::New,
                };
                let identity = Self::kept(
                    path,
                    Kept {
                        id: fresh_id()?,
                        fresh: came == Came::New,
                        boot: None,
                        quiet: came == Came::New,
                        behind: BTreeMap::new(),
                        lost: BTreeMap::new(),
                    },
                );
                identity.write(&identity.kept_now())?;
                Ok((identity, came))
            }
            Err(error) => Err(error),
        }
    }

    fn kept(path: PathBuf, kept: Kept) -> Self {
        Self {
            path,
            kept: Mutex::new(kept),
        }
    }

    fn kept_mut(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn kept_now(&self) -> Kept {
        self.kept_mut().clone()
    }

    pub fn id(&self) -> String {
        self.kept_mut().id.clone()
    }

    pub fn fresh(&self) -> bool {
        self.kept_mut().fresh
    }

    /// Whether `layer` was refused and stays so.
    pub fn is_behind(&self, layer: &LayerName) -> bool {
        self.kept_mut().behind.contains_key(layer.as_str())
    }

    /// The live layers refused, with their volumes.
    pub fn behind(&self) -> Vec<(VolumeName, LayerName)> {
        self.kept_mut()
            .behind
            .iter()
            .map(|(layer, volume)| {
                (
                    VolumeName::from(volume.as_str()),
                    LayerName::from(layer.as_str()),
                )
            })
            .collect()
    }

    /// Keeps `layer` of `volume` refused, through any restart, until the
    /// volume is dropped.
    pub fn refuse(&self, volume: &VolumeName, layer: &LayerName) -> io::Result<()> {
        self.change(|kept| {
            kept.behind
                .insert(layer.as_str().to_owned(), volume.as_str().to_owned())
                .is_none()
        })
    }

    /// `volume` is dropped here: what of it was refused no longer is.
    pub fn dropped(&self, volume: &VolumeName) -> io::Result<()> {
        self.change(|kept| {
            let before = kept.behind.len();
            kept.behind.retain(|_, of| of != volume.as_str());
            kept.behind.len() != before
        })
    }

    /// Whether the kernel was started again since the server last started on
    /// this store: `boot` is another boot's id than the one kept. A store of
    /// a build before keeps none, and says no.
    pub fn cut(&self, boot: Option<&str>) -> bool {
        self.kept_mut()
            .boot
            .as_deref()
            .zip(boot)
            .is_some_and(|(kept, now)| kept != now)
    }

    /// What a start after a cut has to note is noted: the store is this
    /// boot's from now on.
    pub fn booted(&self, boot: Option<&str>) -> io::Result<()> {
        self.change(|kept| match boot {
            Some(boot) if kept.boot.as_deref() != Some(boot) => {
                kept.boot = Some(boot.to_owned());
                true
            }
            _ => false,
        })
    }

    /// A server begins on this store: whether the one before, if any, ended
    /// with nothing on its way to a pool. One of a build before did not say.
    pub fn begun(&self) -> io::Result<bool> {
        let mut was_quiet = false;
        self.change(|kept| {
            was_quiet = std::mem::take(&mut kept.quiet);
            was_quiet
        })?;
        Ok(was_quiet)
    }

    /// The server ends, with nothing of its on the way to a pool.
    pub fn ended_quiet(&self) -> io::Result<()> {
        self.change(|kept| !std::mem::replace(&mut kept.quiet, true))
    }

    /// `layers` of `volume` were recovered from this worker and are let go
    /// of here; what of the volume was refused no longer is.
    pub fn let_go(&self, volume: &VolumeName, layers: &[LayerName]) -> io::Result<()> {
        self.change(|kept| {
            let before = (kept.lost.len(), kept.behind.len());
            for layer in layers {
                kept.lost
                    .insert(layer.as_str().to_owned(), volume.as_str().to_owned());
            }
            kept.behind.retain(|_, of| of != volume.as_str());
            before != (kept.lost.len(), kept.behind.len())
        })
    }

    /// Whether `layer` was recovered from this worker and let go of here.
    pub fn is_lost(&self, layer: &LayerName) -> bool {
        self.kept_mut().lost.contains_key(layer.as_str())
    }

    /// Every layer recovered from this worker and let go of here, by volume.
    pub fn lost(&self) -> BTreeMap<VolumeName, Vec<LayerName>> {
        let mut lost: BTreeMap<VolumeName, Vec<LayerName>> = BTreeMap::new();
        for (layer, volume) in &self.kept_mut().lost {
            lost.entry(VolumeName::from(volume.as_str()))
                .or_default()
                .push(LayerName::from(layer.as_str()));
        }
        lost
    }

    /// A worker ordered the store named `id` known: it is no longer new.
    /// Answers whether `id` is this store's.
    pub fn known(&self, id: &str) -> io::Result<bool> {
        let mut ours = false;
        self.change(|kept| {
            ours = kept.id == id;
            let was = kept.fresh;
            if ours {
                kept.fresh = false;
            }
            was && ours
        })?;
        Ok(ours)
    }

    /// Changes what is kept with `change`, and writes it when it answers
    /// that it changed anything.
    fn change(&self, change: impl FnOnce(&mut Kept) -> bool) -> io::Result<()> {
        let mut kept = self.kept_mut();
        let mut next = kept.clone();
        if !change(&mut next) {
            return Ok(());
        }
        self.write(&next)?;
        *kept = next;
        Ok(())
    }

    fn write(&self, kept: &Kept) -> io::Result<()> {
        let bytes = toml::to_string(kept)
            .map_err(io::Error::other)?
            .into_bytes();
        let temporary = self.path.with_extension("next");
        {
            let mut file = fs::File::create(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
        }
        fs::rename(&temporary, &self.path)?;
        if let Some(directory) = self.path.parent() {
            fs::File::open(directory)?.sync_all()?;
        }
        Ok(())
    }
}

fn fresh_id() -> io::Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_store_is_new_adopted_or_had_and_keeps_what_it_refused_until_dropped() {
        let directory = tempfile::tempdir().unwrap();
        let local = directory.path().join("local");
        assert_eq!(
            Identity::open(&local).unwrap_err().kind(),
            io::ErrorKind::NotFound,
            "a local store that is not there is never made"
        );
        assert!(!local.exists());
        fs::create_dir_all(&local).unwrap();
        let (identity, came) = Identity::open(&local).unwrap();
        assert_eq!(came, Came::New);
        assert!(identity.fresh());
        let id = identity.id();
        let (volume, layer) = (VolumeName::from("v"), LayerName::from("v.1"));
        identity.refuse(&volume, &layer).unwrap();
        drop(identity);

        let (identity, came) = Identity::open(&local).unwrap();
        assert_eq!(came, Came::Had);
        assert_eq!(identity.id(), id);
        assert!(identity.fresh(), "fresh until a worker orders it known");
        assert!(identity.is_behind(&layer));
        assert!(!identity.known("another").unwrap());
        assert!(identity.fresh());
        assert!(identity.known(&id).unwrap());
        assert!(!identity.fresh());
        assert!(identity.is_behind(&layer), "known keeps what was refused");
        identity.dropped(&volume).unwrap();
        assert!(!identity.is_behind(&layer));

        let before = directory.path().join("before");
        fs::create_dir_all(before.join("layers")).unwrap();
        let (identity, came) = Identity::open(&before).unwrap();
        assert_eq!(came, Came::Adopted);
        assert!(!identity.fresh());
    }

    /// A store kept by a build before this one opens as it was, with no cut
    /// seen, and is this boot's from then on; a start under another boot sees
    /// a cut until it is noted; the same boot again sees none.
    #[test]
    fn a_store_sees_a_new_boot_until_it_is_noted_and_one_of_a_build_before_sees_none() {
        let directory = tempfile::tempdir().unwrap();
        let local = directory.path();
        fs::write(
            local.join(FILE),
            "id = \"abc\"\nfresh = false\n\n[behind]\n\"v.1\" = \"v\"\n",
        )
        .unwrap();
        let (identity, came) = Identity::open(local).unwrap();
        assert_eq!((came, identity.id().as_str()), (Came::Had, "abc"));
        assert!(identity.is_behind(&LayerName::from("v.1")));
        assert!(!identity.cut(Some("one")), "a build before kept no boot id");
        identity.booted(Some("one")).unwrap();
        drop(identity);

        let (identity, _) = Identity::open(local).unwrap();
        assert!(!identity.cut(Some("one")), "the service was started again");
        assert!(!identity.cut(None), "a system that tells no boot id");
        assert!(identity.cut(Some("two")));
        drop(identity);
        let (identity, _) = Identity::open(local).unwrap();
        assert!(identity.cut(Some("two")), "seen until it is noted");
        identity.booted(Some("two")).unwrap();
        identity.booted(None).unwrap();
        drop(identity);
        let (identity, _) = Identity::open(local).unwrap();
        assert!(!identity.cut(Some("two")));
        assert!(identity.cut(Some("one")));
    }

    /// Only a server that said so ended with nothing on its way, and it is
    /// said for the next start alone.
    #[test]
    fn a_start_is_told_once_that_the_server_before_left_nothing_on_its_way() {
        let directory = tempfile::tempdir().unwrap();
        let local = directory.path();
        let begun = || Identity::open(local).unwrap().0.begun().unwrap();
        assert!(begun(), "no server ran on a new store");
        assert!(!begun(), "the one before was killed");
        let (identity, _) = Identity::open(local).unwrap();
        assert!(!identity.begun().unwrap());
        identity.ended_quiet().unwrap();
        assert!(begun());
        assert!(!begun());

        let before = tempfile::tempdir().unwrap();
        fs::create_dir(before.path().join("layers")).unwrap();
        let (identity, came) = Identity::open(before.path()).unwrap();
        assert_eq!(came, Came::Adopted);
        assert!(!identity.begun().unwrap(), "a build before did not say");
    }

    #[test]
    fn what_was_let_go_of_stays_so_through_a_restart_and_is_refused_no_more() {
        let directory = tempfile::tempdir().unwrap();
        let local = directory.path();
        let (identity, _) = Identity::open(local).unwrap();
        let (v, w) = (VolumeName::from("v"), VolumeName::from("w"));
        identity.refuse(&v, &LayerName::from("v.2")).unwrap();
        identity.refuse(&w, &LayerName::from("w.1")).unwrap();
        identity
            .let_go(&v, &[LayerName::from("v.1"), LayerName::from("v.2")])
            .unwrap();
        drop(identity);
        let (identity, _) = Identity::open(local).unwrap();
        assert!(!identity.is_behind(&LayerName::from("v.2")));
        assert!(
            identity.is_behind(&LayerName::from("w.1")),
            "another disk's"
        );
        assert!(identity.is_lost(&LayerName::from("v.1")));
        assert!(!identity.is_lost(&LayerName::from("w.1")));
        assert_eq!(
            identity.lost(),
            BTreeMap::from([(v, vec![LayerName::from("v.1"), LayerName::from("v.2")])])
        );
    }
}
