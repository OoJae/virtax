//! What this worker does with what it has of a volume once it was left behind:
//! its kernel was started again, so that a log here may have lost what was
//! never synced, or the volume was recovered from it while it was cut off.

use std::collections::BTreeSet;
use std::fs;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use super::super::EngineError;
use super::super::cluster::{AnyLayer, LayerName, Segment, Told, Use, Volume, VolumeName};
use super::super::format::LayerState;
use super::super::layer::{Layer, Phase};
use super::super::store::{BEFORE, UNSYNCED, escaped};
use super::{Engine, HELD, fresh_live, name_of, remove_dir, remove_layer_dir};

/// What this server knows of the writes of some layers to the pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Quiet {
    /// Those a write of which may be on its way.
    pub writing: Vec<LayerName>,
    /// How long ago a connection to any pool was last lost or made; none when
    /// a pool cannot say.
    pub unchanged_for: Option<Duration>,
}

fn io(what: String) -> impl FnOnce(std::io::Error) -> EngineError {
    move |source| EngineError::Io { what, source }
}

impl Engine {
    /// Marks every log written here as of before the kernel's start: called
    /// once as the server starts, before anything is opened, and before the
    /// new boot's id is kept. Answers how many. A layer whose record is gone or
    /// cannot be read may have been written here, and is taken for one that was.
    pub fn mark_cut(&self) -> Result<usize, EngineError> {
        let root = &self.shared.layers_root;
        let listing = || format!("listing {}", root.display());
        let mut marked = 0;
        for entry in fs::read_dir(root).map_err(io(listing()))? {
            let entry = entry.map_err(io(listing()))?;
            let dir = entry.path();
            // What is held aside of layers lies here too, in directories no
            // layer has the name of.
            if !dir.is_dir() || entry.file_name().to_str().and_then(name_of).is_none() {
                continue;
            }
            let written_here = fs::read(dir.join("layer"))
                .ok()
                .and_then(|record| LayerState::decode(&record).ok())
                .is_none_or(|state| state.local_from != u64::MAX);
            if written_here {
                fs::File::create(dir.join(BEFORE))
                    .map_err(io(format!("marking {}", dir.display())))?;
                marked += 1;
            }
        }
        Ok(marked)
    }

    fn dir_of(&self, layer: &LayerName) -> std::path::PathBuf {
        self.shared.layers_root.join(escaped(layer.as_str()))
    }

    /// Whether what is here of `layer` was written before the kernel last
    /// started.
    pub(super) fn is_from_before(&self, layer: &LayerName) -> bool {
        self.dir_of(layer).join(BEFORE).exists()
    }

    fn is_unsynced(&self, layer: &LayerName) -> bool {
        self.dir_of(layer).join(UNSYNCED).exists()
    }

    /// Whether what is here of a live layer from before the kernel last
    /// started, with no place in the pool, is let go of unread: nothing was
    /// written to it, or it is a level disk's and no flush of what was
    /// written was answered.
    pub(super) fn nothing_to_keep(&self, layer: &LayerName) -> bool {
        let written = || {
            fs::read_dir(self.dir_of(layer))
                .into_iter()
                .flatten()
                .filter_map(Result::ok)
                .any(|entry| {
                    entry
                        .file_name()
                        .to_str()
                        .is_some_and(|file| file.parse::<u32>().is_ok())
                })
        };
        self.is_unsynced(layer) || !written()
    }

    /// The first layer of `record`, a level disk's, that is not whole and is
    /// here only as it was before the kernel last started: the pool may have
    /// more of it. One the pool has no place of may have lost anything here,
    /// and no flush of it was answered: a live one begins anew
    /// ([`Self::nothing_to_keep`]), but over a frozen one there may be more
    /// that stands on it, so the volume is recovered without both.
    pub(super) fn cut_short(&self, record: &Volume, segments: &[Segment]) -> Option<LayerName> {
        let chain = record.chain.frozen.iter().chain(&record.chain.live);
        chain
            .filter(|name| self.is_from_before(name) && self.is_unsynced(name))
            .find(|name| {
                let any = AnyLayer::Disk((*name).clone());
                let mut of = segments
                    .iter()
                    .filter(|segment| segment.layer() == Some(&any))
                    .peekable();
                let begins_anew = of.peek().is_none() && record.chain.live.as_ref() == Some(name);
                !begins_anew && of.all(|segment| matches!(segment.usage, Use::Held { .. }))
            })
            .cloned()
    }

    /// Whether `layer` was written here before the kernel last started and is
    /// not whole yet. The pool may have more of its log than this worker read
    /// back, and until its map is there, whoever closes the volume elsewhere
    /// takes that for the layer. What was written since stands on what was
    /// read back: it may not be in the pool before the map is.
    pub(super) fn is_unfinished_from_before(&self, layer: &Layer) -> bool {
        layer.phase() != Phase::Whole && self.is_from_before(&layer.name)
    }

    /// The newest of `layers`, a chain's from the oldest, that is so.
    pub(super) fn unfinished_from_before<'a>(
        &self,
        layers: &'a [Arc<Layer>],
    ) -> Option<&'a Arc<Layer>> {
        layers
            .iter()
            .rev()
            .find(|layer| self.is_unfinished_from_before(layer))
    }

    /// A new live layer over `frozen`, the last of which is the live layer of
    /// `volume` that this open read back: nothing is written to that any more.
    /// The cluster is told before the volume is open here, so before anything
    /// is written.
    pub(super) fn begin_over(
        &self,
        volume: &VolumeName,
        frozen: &[Arc<Layer>],
    ) -> Result<Arc<Layer>, EngineError> {
        let old = frozen
            .last()
            .ok_or_else(|| EngineError::NoLiveLayer(volume.clone()))?;
        let live = fresh_live(volume);
        let fresh = self.fresh_layer(&live)?;
        let end = old.seal();
        self.keep(&fresh);
        self.start_pushing(&fresh, frozen);
        tracing::warn!(%volume, frozen = %old.name, %live, end, "a volume's live layer was read back from where its log ended: it is frozen, and a new one goes on over it");
        self.shared.tell(Told::Frozen {
            volume: volume.clone(),
            live,
            was: Some(old.name.clone()),
        });
        old.sealed();
        Ok(fresh)
    }

    /// Refuses `volume`, layer `cut` of which is cut short here: the worker is
    /// told, and recovers it from the pool. Refused again at every open, for
    /// as long as the layer is here so.
    pub(super) fn refuse_cut_short(
        &self,
        volume: &VolumeName,
        record: &Volume,
        cut: &LayerName,
    ) -> EngineError {
        let live = record.chain.live.clone().unwrap_or_else(|| cut.clone());
        tracing::error!(%volume, layer = %cut, %live, "the kernel was started again since this layer was written here, and the pool may have more of it: the volume is not opened from it");
        self.shared.tell(Told::Behind {
            volume: volume.clone(),
            live: live.clone(),
            cut: true,
        });
        EngineError::Behind {
            volume: volume.clone(),
            layer: live,
        }
    }

    /// Whether this server let go of all of `layers` before, as recovered from
    /// this worker. Not when none is named: the volume may be open here.
    pub fn forgot_all(&self, layers: &[LayerName]) -> bool {
        !layers.is_empty()
            && self
                .shared
                .identity
                .get()
                .is_some_and(|identity| layers.iter().all(|layer| identity.is_lost(layer)))
    }

    /// `volume` was recovered from this worker: from here on nothing of
    /// `layers`, nor of a layer of its disk here that is not whole, is told or
    /// given back, and their pushes end before their next write. Waits for
    /// nothing, so that it can be done as the order comes: a drop of the volume
    /// under way waits for a push that may never end otherwise. Nothing, when
    /// all of them were let go of before: the volume may be open here again.
    pub fn mark_lost(&self, volume: &VolumeName, layers: &[LayerName]) {
        if self.forgot_all(layers) {
            return;
        }
        // Not waited for: an open of the volume holds it while it asks.
        let slot = self
            .volumes
            .lock()
            .ok()
            .and_then(|volumes| volumes.get(volume).cloned());
        let disk = slot.and_then(|slot| slot.try_lock().ok()?.clone());
        if let Some(disk) = &disk {
            disk.end_waiting();
        }
        let mut lost: Vec<Arc<Layer>> = disk
            .iter()
            .flat_map(|disk| {
                let chain = disk.chain();
                let layers: Vec<Arc<Layer>> = chain
                    .live
                    .iter()
                    .chain(&chain.frozen)
                    .filter(|layer| layer.phase() != Phase::Whole)
                    .cloned()
                    .collect();
                layers
            })
            .collect();
        lost.extend(
            self.open_layers()
                .into_iter()
                .filter(|layer| layers.contains(&layer.name)),
        );
        self.shared.lose(
            volume,
            layers
                .iter()
                .cloned()
                .chain(lost.iter().map(|layer| layer.name.clone())),
        );
        for layer in &lost {
            layer.removed();
        }
    }

    /// Whether one of `layers`, a disk of `volume` that is being dropped, was
    /// recovered with it from this worker meanwhile.
    pub(super) fn lost_meanwhile(&self, volume: &VolumeName, layers: &[Arc<Layer>]) -> bool {
        layers.iter().any(|layer| {
            layer.is_removed() && self.shared.lost_with(&layer.name).as_ref() == Some(volume)
        })
    }

    /// Lets go of what this worker has of `volume`, recovered from it:
    /// `layers`, and every other layer of its disk here that is not whole.
    /// Nothing of them is frozen, pushed or given back; a write of them may
    /// still be on its way to the pool after ([`Self::quiet`] says). Told
    /// with every layer of the volume ever let go of so. Done again, it only
    /// tells.
    pub fn let_go_lost(
        &self,
        volume: &VolumeName,
        layers: &[LayerName],
    ) -> Result<(), EngineError> {
        let mut names: BTreeSet<LayerName> = layers.iter().cloned().collect();
        if !self.forgot_all(layers) {
            self.unfollow(volume);
            let forgetting = self.forgetting();
            // Again: an open under way as the order came has ended.
            self.mark_lost(volume, layers);
            self.forget_held_strays_of(volume);
            let slot = self
                .volumes
                .lock()
                .map_err(|_| EngineError::Stopped)?
                .remove(volume);
            let disk = slot.and_then(|slot| slot.lock().ok()?.take());
            let mut whole = Vec::new();
            if let Some(disk) = &disk {
                let chain = disk.chain();
                for layer in chain.live.iter().chain(&chain.frozen) {
                    match layer.is_removed() {
                        true => {
                            names.insert(layer.name.clone());
                        }
                        false => whole.push(Arc::clone(layer)),
                    }
                }
            }
            drop(disk);
            // One another disk open here reads stays open for it, and is let
            // go of with that one.
            let used = self.layers_in_use();
            for name in names.iter().filter(|name| !used.contains(name)) {
                self.remove_lost(name)?;
            }
            drop(forgetting);
            self.give_up_unused(&whole)?;
            if let Some(identity) = self.shared.identity.get() {
                let names: Vec<LayerName> = names.iter().cloned().collect();
                identity
                    .let_go(volume, &names)
                    .map_err(io(String::from("keeping the store's identity")))?;
            }
            tracing::warn!(%volume, layers = ?names, "a volume recovered from this worker is let go of: what of it was not in the pool is gone");
        }
        if let Some(identity) = self.shared.identity.get() {
            names.extend(identity.lost().remove(volume).unwrap_or_default());
        }
        self.shared.tell(Told::ForgotLost {
            volume: volume.clone(),
            layers: names.into_iter().collect(),
        });
        Ok(())
    }

    fn remove_lost(&self, name: &LayerName) -> Result<(), EngineError> {
        let open: Vec<Arc<Layer>> = self
            .open_layers()
            .into_iter()
            .filter(|layer| layer.name == *name)
            .collect();
        for layer in &open {
            layer.store.fetches_ended();
            self.layers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(name);
            self.pushing
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .retain(|held| !Arc::ptr_eq(held, layer));
            remove_layer_dir(layer)?;
        }
        let root = &self.shared.layers_root;
        let file = escaped(name.as_str());
        remove_dir(&root.join(&file), name)?;
        remove_dir(&root.join(HELD).join(&file), name)
    }

    /// Which of `layers` a write to the pool may still be on its way for, and
    /// how long ago a connection to a pool was lost or made. In this order: a
    /// write sent again on another connection is answered, and its layer no
    /// longer among these, only after the loss was noted.
    pub fn quiet(&self, layers: &[LayerName]) -> Quiet {
        let writing = layers
            .iter()
            .filter(|layer| self.shared.is_writing(layer))
            .cloned()
            .collect();
        Quiet {
            writing,
            unchanged_for: self.shared.pools.unchanged_for(),
        }
    }
}
