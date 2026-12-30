//! Stand-in machines that have something to lose: a memory whose pages they
//! write, a count of what they sent, and what the driver of their disk knows. A
//! machine that goes on somewhere from its state has all of that as it was at
//! one moment, or a test sees that it has not.

use virtax_host_module::Pages as Run;
use virtax_machine::Bytes;
use virtax_storage::engine::{PageSink, PageSource};

use super::*;

const PAGE: usize = 4096;

type Page = Arc<[u8; PAGE]>;
/// Pages by where they start in their region.
type Pages = BTreeMap<u64, Page>;

/// A machine besides its pages, at one moment.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct Life {
    /// How many times it has sent something since it booted.
    pub(super) sent: u64,
    /// The last write of each place of its disk when a flush was last answered.
    pub(super) flushed: Arc<BTreeMap<u64, u64>>,
    /// What its disk's driver knew as the machine stood still for a cut.
    pub(super) driver: Option<Arc<Driver>>,
}

/// What the driver of a machine's disk knows with every request answered: the
/// last write of each place, those of the last flush, and the next one.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct Driver {
    pub(super) last: BTreeMap<u64, u64>,
    pub(super) flushed: BTreeMap<u64, u64>,
    pub(super) next_write: u64,
}

/// Whether a machine stands still for a cut.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) enum Standing {
    #[default]
    Runs,
    /// Its vmm waits for its disk's driver.
    Asked,
    Still,
}

/// The pages a machine writes as it boots, and never again.
const FIRST: u64 = 256;
/// The ones it writes one after the other from then on, one each time it sends
/// something.
const NEXT: u64 = 512;

fn page_of(what: u64) -> [u8; PAGE] {
    let mut page = [u8::try_from(what % 250 + 1).expect("small"); PAGE];
    page[..8].copy_from_slice(&what.to_le_bytes());
    page
}

impl Life {
    /// The machine whose memory is `memory` of `module` sends something: what
    /// it writes there meanwhile.
    pub(super) fn sends(&mut self, module: &Living, memory: &str) {
        if self.sent == 0 {
            for page in 0..FIRST {
                module.writes(memory, page * PAGE as u64, &page_of(1 << 40 | page));
            }
        }
        self.sent += 1;
        let page = FIRST + self.sent % NEXT;
        module.writes(memory, page * PAGE as u64, &page_of(self.sent));
    }

    /// The pages of `memory` that are not as this machine left them, and what
    /// they have instead: the count of when they were written.
    pub(super) fn misses(&self, module: &Living, memory: &str) -> Vec<(u64, u64, u64)> {
        let mut wrong = Vec::new();
        for page in 0..FIRST + NEXT {
            let wanted = match page.checked_sub(FIRST) {
                None => 1 << 40 | page,
                // The last time it was this page's turn, if it ever was.
                Some(turn) => {
                    let since = (self.sent + NEXT - turn) % NEXT;
                    match self.sent.checked_sub(since) {
                        Some(last) if last > 0 => last,
                        Some(_) | None => continue,
                    }
                }
            };
            let has = module.reads(memory, page * PAGE as u64);
            if has.as_deref() != Some(&page_of(wanted)) {
                let has = has.map_or(0, |has| {
                    u64::from_le_bytes(has[..8].try_into().expect("eight bytes"))
                });
                wrong.push((page, wanted, has));
            }
        }
        wrong
    }
}

struct Region {
    under: Vec<MemoryLayerName>,
    own: MemoryLayerName,
    pages: Pages,
    size: u64,
    /// Written since the module was last asked.
    written: BTreeSet<u64>,
    /// In which memory it lies, and where.
    lies: Option<(String, u64)>,
}

#[derive(Default)]
struct Kept {
    counter: u64,
    regions: BTreeMap<RegionName, Region>,
    frozen: BTreeMap<MemoryLayerName, Pages>,
    coming: BTreeMap<MemoryLayerName, Pages>,
    /// Nothing is laid into a memory any more; how often that was tried since.
    lays_nothing: Option<usize>,
    /// How often a region was to lie where another does.
    in_the_way: usize,
}

impl Kept {
    fn region(&mut self, name: &RegionName) -> anyhow::Result<&mut Region> {
        let region = self.regions.get_mut(name);
        region.ok_or_else(|| anyhow!("no such region {name}"))
    }

    /// The region that lies in `memory` at `at`.
    fn lying(&self, memory: &str, at: u64) -> Option<(&RegionName, u64)> {
        self.regions.iter().find_map(|(name, region)| {
            let (of, from) = region.lies.as_ref()?;
            let is_it = of == memory && (*from..from + region.size).contains(&at);
            is_it.then(|| (name, at - from))
        })
    }

    fn page(&self, region: &Region, at: u64) -> Option<Page> {
        let under = region.under.iter().rev();
        let under = under.filter_map(|layer| self.frozen.get(layer));
        let mut pages = std::iter::once(&region.pages).chain(under);
        pages.find_map(|pages| pages.get(&at).cloned())
    }

    fn read(&self, memory: &str, at: u64) -> Option<Page> {
        let (region, at) = self.lying(memory, at)?;
        self.page(&self.regions[region], at)
    }

    fn write(&mut self, memory: &str, at: u64, page: Page) -> anyhow::Result<()> {
        let lying = self.lying(memory, at);
        let (region, at) = lying.ok_or_else(|| anyhow!("nothing lies in {memory} at {at}"))?;
        let region = region.clone();
        let region = self.region(&region)?;
        region.pages.insert(at, page);
        region.written.insert(at);
        Ok(())
    }
}

/// Pages that lie one after the other, as runs of (start, bytes).
fn runs(pages: impl IntoIterator<Item = u64>) -> Vec<(u64, u64)> {
    let mut runs: Vec<(u64, u64)> = Vec::new();
    for at in pages {
        match runs.last_mut() {
            Some((from, len)) if *from + *len == at => *len += PAGE as u64,
            _ => runs.push((at, PAGE as u64)),
        }
    }
    runs
}

/// The host's memory module with every page that is in it. Its clones are the
/// same one.
#[derive(Default, Clone)]
pub(super) struct Living(Arc<Mutex<Kept>>);

impl Living {
    fn kept(&self) -> std::sync::MutexGuard<'_, Kept> {
        self.0.lock().unwrap()
    }

    /// The host lost its power.
    pub(super) fn is_lost(&self) {
        *self.kept() = Kept::default();
    }

    /// Nothing that comes for a machine's memory can be laid into it from now on,
    /// or again.
    pub(super) fn lays_nothing(&self, fails: bool) {
        self.kept().lays_nothing = fails.then_some(0);
    }

    /// How often a machine was to get a second region where it has one.
    pub(super) fn was_in_the_way(&self) -> usize {
        self.kept().in_the_way
    }

    /// Whether something that came was not laid since.
    pub(super) fn has_failed(&self) -> bool {
        self.kept().lays_nothing.is_some_and(|times| times > 0)
    }

    /// A machine writes a page of its `memory`, unless that is gone by now.
    fn writes(&self, memory: &str, at: u64, page: &[u8; PAGE]) {
        let _ = self.kept().write(memory, at, Arc::new(*page));
    }

    fn reads(&self, memory: &str, at: u64) -> Option<Page> {
        self.kept().read(memory, at)
    }
}

struct Reads(Living, String);

impl crate::memory::PagesOut for Reads {
    fn read(&self, at: u64, into: &mut [u8]) -> anyhow::Result<()> {
        let kept = self.0.kept();
        for (index, into) in into.chunks_mut(PAGE).enumerate() {
            match kept.read(&self.1, at + (index * PAGE) as u64) {
                Some(page) => into.copy_from_slice(&page[..into.len()]),
                None => into.fill(0),
            }
        }
        Ok(())
    }
}

impl Memory for Living {
    fn create(
        &self,
        size: u64,
        over: &[MemoryLayerName],
        own: &MemoryLayerName,
    ) -> anyhow::Result<Made> {
        let mut kept = self.kept();
        if let Some(missing) = over.iter().find(|layer| !kept.frozen.contains_key(*layer)) {
            bail!("the layer {missing} is not here");
        }
        kept.counter += 1;
        let name = RegionName::from(format!("region-{}", kept.counter));
        kept.regions.insert(
            name.clone(),
            Region {
                under: over.to_vec(),
                own: own.clone(),
                pages: Pages::new(),
                size,
                written: BTreeSet::new(),
                lies: None,
            },
        );
        Ok(Made {
            name,
            under: over.to_vec(),
            own: own.clone(),
        })
    }

    fn map(&self, region: &RegionName, memory: &str, at: u64) -> anyhow::Result<()> {
        let mut kept = self.kept();
        let size = kept.region(region)?.size;
        // The module has it so too: a page has one region.
        let other = kept.regions.values().find_map(|other| {
            let (of, from) = other.lies.as_ref()?;
            let overlaps = of == memory && *from < at + size && at < from + other.size;
            overlaps.then(|| other.own.clone())
        });
        if let Some(other) = other {
            kept.in_the_way += 1;
            bail!("the region with {other} lies in {memory} at {at} already");
        }
        kept.region(region)?.lies = Some((memory.to_owned(), at));
        Ok(())
    }

    fn freeze(&self, name: &RegionName, own: &MemoryLayerName) -> anyhow::Result<Made> {
        let mut kept = self.kept();
        let region = kept.region(name)?;
        let old = std::mem::replace(&mut region.own, own.clone());
        let pages = std::mem::take(&mut region.pages);
        region.under.push(old.clone());
        let under = region.under.clone();
        kept.frozen.insert(old, pages);
        Ok(Made {
            name: name.clone(),
            under,
            own: own.clone(),
        })
    }

    fn merge(
        &self,
        name: &RegionName,
        layers: &[MemoryLayerName],
        as_: &MemoryLayerName,
    ) -> anyhow::Result<Made> {
        let mut kept = self.kept();
        let mut merged = Pages::new();
        for layer in layers {
            merged.extend(kept.frozen.get(layer).cloned().unwrap_or_default());
        }
        let region = kept.region(name)?;
        let at = region
            .under
            .windows(layers.len())
            .position(|window| window == layers)
            .ok_or_else(|| anyhow!("the layers do not lie one on the other in {name}"))?;
        region.under.splice(at..at + layers.len(), [as_.clone()]);
        let (under, own) = (region.under.clone(), region.own.clone());
        kept.frozen.insert(as_.clone(), merged);
        Ok(Made {
            name: name.clone(),
            under,
            own,
        })
    }

    fn receive(&self, layer: &MemoryLayerName, _: u64) -> anyhow::Result<crate::memory::Received> {
        let mut kept = self.kept();
        let was = kept.frozen.remove(layer).is_some();
        kept.coming.insert(layer.clone(), Pages::new());
        Ok(match was {
            true => crate::memory::Received::HeldAlready,
            false => crate::memory::Received::Made,
        })
    }

    fn remove(&self, region: &RegionName) -> anyhow::Result<Outcome> {
        let removed = self.kept().regions.remove(region);
        Ok(match removed {
            Some(_) => Outcome::Done,
            None => Outcome::Missing,
        })
    }

    fn forget(&self, layer: &MemoryLayerName) -> anyhow::Result<Outcome> {
        let mut kept = self.kept();
        let mut regions = kept.regions.values();
        if regions.any(|region| region.own == *layer || region.under.contains(layer)) {
            return Ok(Outcome::InUse);
        }
        Ok(match kept.frozen.remove(layer) {
            Some(_) => Outcome::Done,
            None => Outcome::Missing,
        })
    }

    fn held(&self, layer: &MemoryLayerName) -> anyhow::Result<u64> {
        let runs = self.holds(layer)?;
        Ok(runs.iter().map(|(_, len)| len).sum())
    }

    fn written(&self, region: &RegionName, _: u64) -> anyhow::Result<Vec<(u64, u64)>> {
        let written = std::mem::take(&mut self.kept().region(region)?.written);
        Ok(runs(written))
    }

    fn is_here(&self, layer: &MemoryLayerName) -> anyhow::Result<bool> {
        let kept = self.kept();
        let is_own = kept.regions.values().any(|region| region.own == *layer);
        Ok(is_own || kept.frozen.contains_key(layer))
    }

    fn holds(&self, layer: &MemoryLayerName) -> anyhow::Result<Vec<(u64, u64)>> {
        let kept = self.kept();
        let mut regions = kept.regions.values();
        let own = regions.find(|region| region.own == *layer);
        let pages = own.map(|region| &region.pages);
        let pages = pages.or_else(|| kept.frozen.get(layer));
        Ok(pages.map_or_else(Vec::new, |pages| runs(pages.keys().copied())))
    }

    fn regions(&self) -> anyhow::Result<Option<Vec<(RegionName, MemoryLayerName)>>> {
        let kept = self.kept();
        let regions = kept.regions.iter();
        let regions = regions.map(|(name, region)| (name.clone(), region.own.clone()));
        Ok(Some(regions.collect()))
    }

    fn reader(&self, memory: &str) -> anyhow::Result<Arc<dyn crate::memory::PagesOut>> {
        Ok(Arc::new(Reads(self.clone(), memory.to_owned())))
    }

    fn write(&self, memory: &str, at: u64, data: &[u8]) -> anyhow::Result<()> {
        let mut kept = self.kept();
        if let Some(times) = &mut kept.lays_nothing {
            *times += 1;
            bail!("the test has nothing laid into {memory}");
        }
        let (mut at, mut data) = (at, data);
        while !data.is_empty() {
            let within = usize::try_from(at % PAGE as u64)?;
            let (now, rest) = data.split_at(data.len().min(PAGE - within));
            let page = at - within as u64;
            let mut whole = match kept.read(memory, page) {
                Some(before) if now.len() < PAGE => *before,
                _ => [0; PAGE],
            };
            whole[within..within + now.len()].copy_from_slice(now);
            kept.write(memory, page, Arc::new(whole))?;
            (at, data) = (at + now.len() as u64, rest);
        }
        Ok(())
    }

    fn zero(&self, memory: &str, at: u64, len: u64) -> anyhow::Result<()> {
        self.write(memory, at, &vec![0; usize::try_from(len)?])
    }

    fn unmap(&self, _: &str) {}
}

struct Goes(Pages);

impl PageSource for Goes {
    fn pages(&self) -> Vec<Run> {
        let runs = runs(self.0.keys().copied()).into_iter();
        runs.map(|(from, size)| Run {
            from: Bytes(from),
            size: Bytes(size),
        })
        .collect()
    }

    fn read(&self, from: u64, into: &mut [u8]) -> std::io::Result<()> {
        let mut done = 0;
        while done < into.len() {
            let at = from + done as u64;
            let within = usize::try_from(at % PAGE as u64).expect("small");
            let take = (PAGE - within).min(into.len() - done);
            match self.0.get(&(at - within as u64)) {
                Some(page) => into[done..done + take].copy_from_slice(&page[within..within + take]),
                None => into[done..done + take].fill(0),
            }
            done += take;
        }
        Ok(())
    }
}

struct Comes(Living, MemoryLayerName);

impl PageSink for Comes {
    fn write(&self, from: u64, data: &[u8]) -> std::io::Result<()> {
        let mut kept = self.0.kept();
        let pages = kept.coming.entry(self.1.clone()).or_default();
        let mut done = 0;
        while done < data.len() {
            let at = from + done as u64;
            let within = usize::try_from(at % PAGE as u64).expect("small");
            let take = (PAGE - within).min(data.len() - done);
            let page = pages.entry(at - within as u64);
            let page = page.or_insert_with(|| Arc::new([0; PAGE]));
            Arc::make_mut(page)[within..within + take].copy_from_slice(&data[done..done + take]);
            done += take;
        }
        Ok(())
    }

    fn finish(&self) -> std::io::Result<()> {
        let mut kept = self.0.kept();
        let pages = kept.coming.remove(&self.1).unwrap_or_default();
        kept.frozen.insert(self.1.clone(), pages);
        Ok(())
    }
}

impl virtax_storage::memory::Module for Living {
    fn outgoing(
        &self,
        layer: &virtax_host_module::MemoryLayerName,
    ) -> std::io::Result<Box<dyn PageSource>> {
        let name = MemoryLayerName::from(layer.as_str());
        let pages = self.kept().frozen.get(&name).cloned();
        let missing = || std::io::Error::other(format!("no frozen layer {name} is here"));
        Ok(Box::new(Goes(pages.ok_or_else(missing)?)))
    }

    fn incoming(
        &self,
        layer: &virtax_host_module::MemoryLayerName,
    ) -> std::io::Result<Box<dyn PageSink>> {
        let name = MemoryLayerName::from(layer.as_str());
        Ok(Box::new(Comes(self.clone(), name)))
    }
}
