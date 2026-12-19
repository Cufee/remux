//! Remux owns peer discovery and lifetime. Each active hash has one native
//! verification cache, even when multiple files or viewers are being served.
mod discovery;
mod limits;
#[cfg(test)]
mod peer_tests;
mod trackers;

use std::{
    collections::HashMap,
    net::IpAddr,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    task::{Context as TaskContext, Poll, ready},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use librqbit_core::hash_id::Id20;
use seikai_stream::{File as TorrentFile, Metadata, Policy, Priority, Swarm};
use tokio::{
    io::{AsyncRead, ReadBuf},
    sync::watch,
    task::JoinHandle,
    time::{Instant, Sleep},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

use crate::stream::TorrentSource;
use discovery::{Discovery, PeerPool};
use limits::Limits;

// A 32 MiB piece must fit even when a different range is being served.
// Keep the aggregate bounded, including probes, warmers and reconnects.
const CACHE_BYTES: usize = 48 << 20;
const MAX_SWARMS: usize = 8;
const MAX_WARM: usize = 4;
const RECONNECT_GRACE: Duration = Duration::from_secs(30);
const METADATA_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, PartialEq, Eq)]
struct SidecarSubtitleFile {
    file_idx: usize,
    path: String,
    language: Option<String>,
    is_forced: bool,
    is_hearing_impaired: bool,
}

struct Active {
    swarm: Arc<Swarm>,
    peers: PeerPool,
    metadata: watch::Receiver<Option<Arc<Metadata>>>,
}

impl Active {
    fn new(hash: Id20, discovery: &Discovery) -> Result<Self> {
        let swarm = Arc::new(Swarm::open(
            &[],
            Some(hash.0),
            CACHE_BYTES,
            Policy::AttachedOnly,
        )?);

        // Swarm::wait blocks on a condition variable. One wait per swarm
        // outlives cancelled probes, and stop() wakes it immediately.
        let (tx, metadata) = watch::channel(None);
        let peers = discovery.start(hash, &swarm, metadata.clone())?;
        let worker = swarm.clone();
        tokio::task::spawn_blocking(move || {
            let started = Instant::now();
            loop {
                match worker.wait(METADATA_TIMEOUT) {
                    Ok(meta) => {
                        debug!(
                            elapsed_ms = started
                                .elapsed()
                                .as_millis(),
                            files = meta
                                .files
                                .len(),
                            peers = worker
                                .stats()
                                .peers,
                            "torrent metadata ready"
                        );
                        let _ = tx.send(Some(meta));
                        break;
                    }
                    Err(error)
                        if error.kind() == std::io::ErrorKind::TimedOut
                            && !tx.is_closed() => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotConnected => {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(Self {
            swarm,
            peers,
            metadata,
        })
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        self.peers
            .stop();
        self.swarm
            .stop();
    }
}

#[derive(Default)]
struct Slot {
    lease: Weak<TorrentLease>,
    warmer: Weak<TorrentLease>,
    warmed_at: Option<Instant>,
    active: Option<Active>,
    idle_since: Option<Instant>,
}

impl Slot {
    fn held(&self) -> bool {
        self.lease
            .strong_count()
            != 0
            || self
                .warmer
                .strong_count()
                != 0
    }

    fn eviction_order(&self, background: bool) -> Option<(u8, Instant)> {
        if self
            .active
            .is_none()
            || self
                .lease
                .strong_count()
                != 0
        {
            return None;
        }
        if let Some(at) = self.idle_since {
            return Some((0, at));
        }
        if background {
            return None;
        }
        self.warmed_at
            .map(|at| (1, at))
    }
}

type Slots = Arc<Mutex<HashMap<Id20, Slot>>>;

struct Warmer {
    started: Instant,
    resumes: bool,
    task: JoinHandle<()>,
}

impl Drop for Warmer {
    fn drop(&mut self) {
        self.task
            .abort();
    }
}

pub struct TorrentManager {
    discovery: Discovery,
    slots: Slots,
    warm: Mutex<HashMap<TorrentSource, Warmer>>,
    cancel: CancellationToken,
    listener: Mutex<Option<JoinHandle<()>>>,
}

/// All viewers and response bodies share a foreground lease. A separate
/// warm-only lease can yield its cache when a new viewer needs the space.
pub struct TorrentLease {
    slots: Weak<Mutex<HashMap<Id20, Slot>>>,
    hash: Id20,
    background: bool,
}

impl Drop for TorrentLease {
    fn drop(&mut self) {
        let Some(slots) = self
            .slots
            .upgrade()
        else {
            return;
        };
        let mut slots = slots
            .lock()
            .unwrap();
        let Some(slot) = slots.get_mut(&self.hash) else {
            return;
        };
        let weak = if self.background {
            &slot.warmer
        } else {
            &slot.lease
        };
        if weak.as_ptr() != std::ptr::from_ref(self) || slot.held() {
            return;
        }
        if slot
            .active
            .is_none()
        {
            slots.remove(&self.hash);
            return;
        }
        let now = Instant::now();
        slot.idle_since = Some(now);
        let slots = self
            .slots
            .clone();
        let hash = self.hash;
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                tokio::time::sleep_until(now + RECONNECT_GRACE).await;
                let Some(slots) = slots.upgrade() else { return };
                let mut guard = slots
                    .lock()
                    .unwrap();
                // A subsequent playback has its own full grace period.
                if guard
                    .get(&hash)
                    .is_some_and(|slot| slot.idle_since == Some(now))
                {
                    let retired = guard.remove(&hash);
                    drop(guard);
                    drop(retired);
                }
            });
        }
    }
}

pub(crate) struct TorrentFileStream {
    lease: Arc<TorrentLease>,
    swarm: Arc<Swarm>,
    index: usize,
    pub(crate) name: String,
    pub(crate) length: u64,
}

// Reconfiguring peer bandwidth briefly takes the socket set offline. A
// transient NotConnected must not terminate ReaderStream or lose the cursor.
// Both consumers bound their waiting time. Shutdown is still a terminal error.
pub(crate) struct TorrentReader {
    range: seikai_stream::Range,
    retry: Option<Pin<Box<Sleep>>>,
}

impl AsyncRead for TorrentReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        loop {
            if let Some(delay) = &mut self.retry {
                ready!(
                    delay
                        .as_mut()
                        .poll(cx)
                );
                self.retry = None;
            }
            match Pin::new(&mut self.range).poll_read(cx, buf) {
                Poll::Ready(Err(error))
                    if error.kind() == std::io::ErrorKind::NotConnected =>
                {
                    self.retry =
                        Some(Box::pin(tokio::time::sleep(Duration::from_millis(10))));
                }
                result => return result,
            }
        }
    }
}

impl TorrentFileStream {
    fn range(
        &self,
        offset: u64,
        length: u64,
        priority: Priority,
    ) -> std::io::Result<TorrentReader> {
        let range = self
            .swarm
            .request(self.index, offset, length, priority)?;
        Ok(TorrentReader { range, retry: None })
    }

    pub(crate) fn reader(
        &self,
        offset: u64,
        length: u64,
    ) -> std::io::Result<TorrentReader> {
        let priority = if self
            .lease
            .background
        {
            Priority::Warm
        } else {
            Priority::Play
        };
        self.range(offset, length, priority)
    }

    pub(crate) fn accepted_bytes(&self) -> u64 {
        self.swarm
            .stats()
            .accepted_bytes
    }

    async fn warm(&self, resume: Option<f64>) -> Result<()> {
        let reads = warm_windows(self.length, resume)
            .into_iter()
            .map(|(offset, length)| async move {
                let mut reader = self.range(offset, length, Priority::Warm)?;
                tokio::io::copy(&mut reader, &mut tokio::io::sink()).await
            });
        futures::future::try_join_all(reads).await?;
        Ok(())
    }
}

fn warm_windows(length: u64, resume: Option<f64>) -> Vec<(u64, u64)> {
    const HEADER: u64 = 128 << 10;
    const TAIL: u64 = 64 << 10;
    let mut windows = Vec::new();
    let head = length.min(HEADER);
    if head != 0 {
        windows.push((0, head));
    }
    let tail = length
        .saturating_sub(TAIL)
        .max(head);
    if tail < length {
        windows.push((tail, length - tail));
    }
    if let Some(fraction) = resume.filter(|v| (0.0..1.0).contains(v)) {
        let offset = (fraction * length as f64) as u64;
        let start = offset.max(head);
        let end = offset
            .saturating_add(HEADER)
            .min(tail);
        if start < end {
            windows.push((start, end - start));
        }
    }
    windows
}

fn parse_hash(raw: &str) -> Result<Id20> {
    let hash = raw
        .to_ascii_uppercase()
        .parse::<Id20>()
        .map_err(|_| anyhow::anyhow!("invalid torrent info hash"))?;
    ensure!(hash.0 != [0; 20], "invalid torrent info hash");
    Ok(hash)
}

impl TorrentManager {
    async fn new(
        cache_dir: PathBuf,
        disable_dht: bool,
        peer_port: Option<u16>,
    ) -> Result<Self> {
        let slots = Slots::default();
        let cancel = CancellationToken::new();
        let guard = cancel
            .clone()
            .drop_guard();
        let (discovery, listener) =
            Discovery::new(cache_dir, disable_dht, peer_port, &cancel, &slots).await?;
        guard.disarm();
        info!(
            peer_port = discovery.port,
            dht = !disable_dht,
            max_swarms = MAX_SWARMS,
            "Seikai torrent streaming ready"
        );
        Ok(Self {
            discovery,
            slots,
            warm: Mutex::default(),
            cancel,
            listener: Mutex::new(Some(listener)),
        })
    }

    pub async fn from_config(config: &crate::Config) -> Result<Self> {
        Self::new(
            config
                .data_dir
                .join("cache"),
            config.disable_dht,
            config.torrent_peer_port,
        )
        .await
    }

    pub fn acquire(&self, raw: &str) -> Result<Arc<TorrentLease>> {
        self.acquire_for(raw, false)
    }

    fn acquire_for(&self, raw: &str, background: bool) -> Result<Arc<TorrentLease>> {
        let hash = parse_hash(raw)?;
        let mut slots = self
            .slots
            .lock()
            .unwrap();
        ensure!(
            !self
                .cancel
                .is_cancelled(),
            "P2P is disabled"
        );
        let slot = slots
            .entry(hash)
            .or_default();
        let current = if background {
            slot.warmed_at = Some(Instant::now());
            &mut slot.warmer
        } else {
            &mut slot.lease
        };
        if let Some(lease) = current.upgrade() {
            return Ok(lease);
        }
        let lease = Arc::new(TorrentLease {
            slots: Arc::downgrade(&self.slots),
            hash,
            background,
        });
        *current = Arc::downgrade(&lease);
        slot.idle_since = None;
        Ok(lease)
    }

    fn open(
        &self,
        lease: &TorrentLease,
        source: &TorrentSource,
    ) -> Result<(Arc<Swarm>, watch::Receiver<Option<Arc<Metadata>>>)> {
        let hash = lease.hash;
        let mut slots = self
            .slots
            .lock()
            .unwrap();
        ensure!(
            !self
                .cancel
                .is_cancelled(),
            "P2P is disabled"
        );
        if slots
            .get(&hash)
            .is_none_or(|slot| {
                slot.active
                    .is_none()
            })
        {
            if slots
                .values()
                .filter(|slot| {
                    slot.active
                        .is_some()
                })
                .count()
                >= MAX_SWARMS
            {
                // Prefer idle caches, then warm-only slots. Never evict
                // a foreground request or a live playback session.
                let victim = slots
                    .iter()
                    .filter_map(|(key, slot)| {
                        Some((*key, slot.eviction_order(lease.background)?))
                    })
                    .min_by_key(|(_, time)| *time)
                    .context("all torrent playback slots are busy")?
                    .0;
                slots.remove(&victim);
            }
            let slot = slots
                .get_mut(&hash)
                .context("torrent lease expired")?;
            slot.active = Some(Active::new(hash, &self.discovery)?);
        }
        let active = slots
            .get_mut(&hash)
            .and_then(|slot| {
                slot.active
                    .as_mut()
            })
            .context("torrent not active")?;
        active
            .peers
            .add_trackers(&source.trackers);
        Ok((
            active
                .swarm
                .clone(),
            active
                .metadata
                .clone(),
        ))
    }

    pub(crate) async fn resolve(
        &self,
        source: &TorrentSource,
        background: bool,
    ) -> Result<TorrentFileStream> {
        let lease = self.acquire_for(&source.info_hash, background)?;
        let (swarm, mut metadata) = self.open(&lease, source)?;
        let ready =
            tokio::time::timeout(METADATA_TIMEOUT, metadata.wait_for(Option::is_some))
                .await
                .context("timed out waiting for torrent metadata")?
                .context("torrent stopped before metadata arrived")?;
        let files = &ready
            .as_ref()
            .expect("waited for metadata")
            .files;
        let index = select_file_index(
            files,
            source.file_idx,
            source
                .file_hint
                .as_deref(),
        )?;
        let file = &files[index];
        Ok(TorrentFileStream {
            lease,
            swarm,
            index,
            name: file
                .name
                .clone(),
            length: file.length,
        })
    }

    fn managed_metadata(&self, raw: &str) -> Option<Arc<Metadata>> {
        let hash = parse_hash(raw).ok()?;
        let slots = self
            .slots
            .lock()
            .unwrap();
        slots
            .get(&hash)?
            .active
            .as_ref()?
            .metadata
            .borrow()
            .clone()
    }

    /// Start bounded low-priority reads, then hold the lease without
    /// retaining any active ranges or downloading the rest of the file.
    pub fn warm(
        self: &Arc<Self>,
        source: TorrentSource,
        resume: Option<f64>,
        hold: Duration,
    ) {
        let resume = resume.filter(|fraction| (0.0..1.0).contains(fraction));
        let mut warm = self
            .warm
            .lock()
            .unwrap();
        if self
            .cancel
            .is_cancelled()
        {
            return;
        }
        warm.retain(|_, item| {
            !item
                .task
                .is_finished()
        });
        if warm
            .get(&source)
            .is_some_and(|item| item.resumes && resume.is_none())
        {
            return;
        }
        warm.remove(&source);
        if warm.len() >= MAX_WARM {
            if let Some(oldest) = warm
                .iter()
                .min_by_key(|(_, item)| item.started)
                .map(|(key, _)| key.clone())
            {
                warm.remove(&oldest);
            }
        }
        let manager = Arc::downgrade(self);
        let key = source.clone();
        let task = tokio::spawn(async move {
            let Some(manager) = manager.upgrade() else {
                return;
            };
            let resolved = manager
                .resolve(&source, true)
                .await;
            drop(manager);
            let file = match resolved {
                Ok(file) => file,
                Err(error) => {
                    debug!("could not prewarm torrent: {error:#}");
                    return;
                }
            };
            if let Ok(Err(error)) =
                tokio::time::timeout(METADATA_TIMEOUT, file.warm(resume)).await
            {
                debug!("torrent prewarm ended: {error:#}");
            }
            tokio::time::sleep(hold).await;
        });
        warm.insert(
            key,
            Warmer {
                started: Instant::now(),
                resumes: resume.is_some(),
                task,
            },
        );
    }

    pub fn remove_unused(&self) -> usize {
        let mut slots = self
            .slots
            .lock()
            .unwrap();
        let before = slots.len();
        slots.retain(|_, slot| slot.held());
        before - slots.len()
    }

    pub fn update_limits(&self, upload_kbps: i64, download_kbps: i64) {
        self.discovery
            .update_limits(upload_kbps, download_kbps);
    }

    fn stop(&self) {
        self.cancel
            .cancel();
        self.warm
            .lock()
            .unwrap()
            .clear();
        let slots = std::mem::take(
            &mut *self
                .slots
                .lock()
                .unwrap(),
        );
        drop(slots);
    }

    pub async fn shutdown(&self) {
        self.stop();
        let listener = self
            .listener
            .lock()
            .unwrap()
            .take();
        if let Some(listener) = listener {
            let _ = listener.await;
        }
    }
}

impl Drop for TorrentManager {
    fn drop(&mut self) {
        self.stop();
    }
}

fn allowed_ip(ip: IpAddr) -> bool {
    let ip = ip.to_canonical();
    if cfg!(test) && ip.is_loopback() {
        return true;
    }
    if crate::stream::is_internal_ip(ip) || ip.is_multicast() {
        return false;
    }
    match ip {
        IpAddr::V4(v4) => {
            !matches!(v4.octets(), [0 | 240..=255, ..] | [198, 18 | 19, ..])
                && !v4.is_documentation()
        }
        IpAddr::V6(v6) => {
            (v6.segments()[0] & 0xe000) == 0x2000
                && !matches!(
                    v6.segments(),
                    [0x2001, 0x0db8, ..] | [0x3fff, 0x0000..=0x0fff, ..]
                )
        }
    }
}

impl crate::stream::StreamInfo {
    /// Return supported subtitle files associated with this stream when its
    /// torrent metadata has already been initialized. This never starts a
    /// download; subtitle bytes are requested only if a client selects a track.
    pub(crate) fn subtitle_sidecars(
        &self,
        torrent: &TorrentManager,
    ) -> Vec<crate::addons::SubtitleInfo> {
        let crate::stream::StreamDescriptor::Torrent {
            info_hash,
            file_hint,
            file_idx,
            trackers,
        } = &self.descriptor
        else {
            return Vec::new();
        };
        let Some(metadata) = torrent.managed_metadata(info_hash) else {
            return Vec::new();
        };
        let files = &metadata.files;
        let Ok(selected_idx) =
            select_file_index(files, *file_idx, file_hint.as_deref())
        else {
            return Vec::new();
        };
        select_sidecar_subtitles(files, selected_idx)
            .into_iter()
            .map(|sidecar| crate::addons::SubtitleInfo {
                id: format!("torrent:{info_hash}:{}", sidecar.file_idx),
                filename: Some(
                    sidecar
                        .path
                        .clone(),
                ),
                url: Some(crate::stream::StreamDescriptor::Torrent {
                    info_hash: info_hash.clone(),
                    file_hint: Some(sidecar.path),
                    file_idx: Some(sidecar.file_idx),
                    trackers: trackers.clone(),
                }),
                lang: sidecar.language,
                is_forced: sidecar.is_forced,
                is_hi: sidecar.is_hearing_impaired,
                from_trusted: None,
                ai_translated: None,
            })
            .collect()
    }
}

fn is_video_file(name: &str) -> bool {
    let ext = std::path::Path::new(name)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    remux_sdks::remux::VideoContainer::parse_known(&ext).is_some()
}

fn is_supported_sidecar_subtitle(name: &str) -> bool {
    std::path::Path::new(name)
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| extension.eq_ignore_ascii_case("srt"))
}

fn subtitle_language_from_name(name: &str) -> Option<String> {
    let stem = std::path::Path::new(name)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or_default();
    stem.split(|character: char| !character.is_ascii_alphabetic())
        .rev()
        .find_map(|token| {
            let lowercase = token.to_ascii_lowercase();
            if matches!(
                lowercase.as_str(),
                "cc" | "default"
                    | "forced"
                    | "foreign"
                    | "sdh"
                    | "signs"
                    | "hearing"
                    | "impaired"
                    | "hearingimpaired"
            ) || token == "HI"
            {
                return None;
            }

            isolang::Language::from_639_1(&lowercase)
                .or_else(|| isolang::Language::from_639_3(&lowercase))
                .or_else(|| {
                    remux_sdks::remux::common_audio_languages()
                        .iter()
                        .find(|(code, _)| code.eq_ignore_ascii_case(&lowercase))
                        .and_then(|(_, name)| isolang::Language::from_name(name))
                })
                .or_else(|| {
                    isolang::languages().find(|language| {
                        language
                            .to_name()
                            .eq_ignore_ascii_case(&lowercase)
                    })
                })
                .and_then(|language| language.to_639_1())
                .map(str::to_string)
        })
}

fn subtitle_stem_matches_video(selected_stem: &str, subtitle_stem: &str) -> bool {
    !selected_stem.is_empty()
        && subtitle_stem
            .strip_prefix(selected_stem)
            .is_some_and(|suffix| {
                suffix.is_empty()
                    || suffix
                        .chars()
                        .next()
                        .is_some_and(|character| !character.is_ascii_alphanumeric())
            })
}

fn select_sidecar_subtitles(
    files: &[TorrentFile],
    selected_idx: usize,
) -> Vec<SidecarSubtitleFile> {
    let Some(selected) = files.get(selected_idx) else {
        return Vec::new();
    };
    let selected_name = selected
        .name
        .replace('\\', "/");
    let selected_path = std::path::Path::new(&selected_name);
    let selected_parent = selected_path
        .parent()
        .unwrap_or_else(|| std::path::Path::new(""));
    let selected_stem = selected_path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let videos_in_parent = files
        .iter()
        .filter(|file| {
            if file.padding || !is_video_file(&file.name) {
                return false;
            }
            let normalized = file
                .name
                .replace('\\', "/");
            std::path::Path::new(&normalized)
                .parent()
                .unwrap_or_else(|| std::path::Path::new(""))
                == selected_parent
        })
        .count();

    files
        .iter()
        .enumerate()
        .filter_map(|(file_idx, file)| {
            if file.padding
                || file.length == 0
                || file.length > 20 * 1024 * 1024
                || !is_supported_sidecar_subtitle(&file.name)
            {
                return None;
            }
            let normalized = file
                .name
                .replace('\\', "/");
            let subtitle_path = std::path::Path::new(&normalized);
            let subtitle_parent = subtitle_path
                .parent()
                .unwrap_or_else(|| std::path::Path::new(""));
            let subtitle_stem = subtitle_path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .unwrap_or_default()
                .to_ascii_lowercase();
            let basename_matches =
                subtitle_stem_matches_video(&selected_stem, &subtitle_stem);
            let same_directory = subtitle_parent == selected_parent;
            let in_subtitle_directory = subtitle_parent
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| {
                    name.eq_ignore_ascii_case("subs")
                        || name.eq_ignore_ascii_case("subtitles")
                })
                && subtitle_parent
                    .parent()
                    .unwrap_or_else(|| std::path::Path::new(""))
                    == selected_parent;
            // Generic names such as `Subs/2_English.srt` are safe only when
            // the selected directory contains a single video. Filename-matched
            // subtitles remain safe for episode packs and movie collections.
            if !basename_matches
                && !(videos_in_parent == 1 && (same_directory || in_subtitle_directory))
            {
                return None;
            }
            let tokens: Vec<&str> = subtitle_stem
                .split(|character: char| !character.is_ascii_alphanumeric())
                .filter(|token| !token.is_empty())
                .collect();
            Some(SidecarSubtitleFile {
                file_idx,
                path: normalized.clone(),
                language: subtitle_language_from_name(&normalized),
                is_forced: tokens
                    .iter()
                    .any(|token| matches!(*token, "forced" | "foreign" | "signs")),
                is_hearing_impaired: tokens
                    .iter()
                    .any(|token| {
                        matches!(*token, "sdh" | "cc" | "hi" | "hearingimpaired")
                    }),
            })
        })
        .collect()
}

fn select_file_index(
    files: &[TorrentFile],
    requested_idx: Option<usize>,
    wanted_file: Option<&str>,
) -> Result<usize> {
    if files.is_empty() {
        anyhow::bail!("torrent contains no files");
    }

    if let Some(wanted) = wanted_file {
        let wanted_is_sidecar = is_supported_sidecar_subtitle(wanted);
        if let Some((index, _)) = files
            .iter()
            .enumerate()
            .find(|(_, file)| {
                !file.padding
                    && (is_video_file(&file.name)
                        || (wanted_is_sidecar
                            && is_supported_sidecar_subtitle(&file.name)))
                    && (file
                        .name
                        .eq_ignore_ascii_case(wanted)
                        || std::path::Path::new(&file.name)
                            .file_name()
                            .and_then(|name| name.to_str())
                            .is_some_and(|name| name.eq_ignore_ascii_case(wanted)))
            })
        {
            return Ok(index);
        }
    }

    if let Some(index) = requested_idx.filter(|index| {
        files
            .get(*index)
            .is_some_and(|file| !file.padding && is_video_file(&file.name))
    }) {
        return Ok(index);
    }

    let mut videos: Vec<(usize, &TorrentFile)> = files
        .iter()
        .enumerate()
        .filter(|(_, file)| !file.padding && is_video_file(&file.name))
        .collect();
    if videos.len() == 1 {
        return Ok(videos[0].0);
    }

    videos.sort_by_key(|(_, file)| std::cmp::Reverse(file.length));
    if let [largest, second, ..] = videos.as_slice() {
        // Samples and extras are common, but similarly sized videos indicate
        // a real bundle and require an exact provider hint.
        if largest
            .1
            .length
            >= second
                .1
                .length
                .saturating_mul(2)
        {
            return Ok(largest.0);
        }
    }

    match requested_idx {
        Some(index) => anyhow::bail!(
            "torrent file index {index} does not identify a video and no unique video could be selected"
        ),
        None => anyhow::bail!(
            "torrent contains {} video files; a valid file index or filename is required",
            videos.len()
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha1::{Digest, Sha1};

    const INFO: &[u8] = b"d6:lengthi1e4:name5:x.mkv12:piece lengthi16384e6:pieces20:....................e";

    fn source(hash: &str) -> TorrentSource {
        TorrentSource {
            info_hash: hash.to_owned(),
            file_idx: None,
            file_hint: None,
            trackers: Vec::new(),
        }
    }

    async fn fixture() -> (Arc<TorrentManager>, TorrentSource) {
        let dir = tempfile::tempdir().unwrap();
        let manager = Arc::new(
            TorrentManager::new(
                dir.path()
                    .to_owned(),
                true,
                Some(0),
            )
            .await
            .unwrap(),
        );
        let hash = Id20::new(Sha1::digest(INFO).into());
        let source = source(&hash.as_string());
        let _lease = manager
            .acquire(&source.info_hash)
            .unwrap();
        // Seed authenticated metadata without starting any external discovery.
        let active = Active::new(hash, &manager.discovery).unwrap();
        active
            .swarm
            .provide_metadata(INFO)
            .unwrap();
        manager
            .slots
            .lock()
            .unwrap()
            .get_mut(&hash)
            .unwrap()
            .active = Some(active);
        (manager, source)
    }

    #[test]
    fn validates_and_normalizes_hashes() {
        let hash = parse_hash("000102030405060708090a0b0c0d0e0f10111213").unwrap();
        assert_eq!(
            parse_hash("aaaqeayeaudaocajbifqydiob4ibceqt").unwrap(),
            hash
        );
        assert!(parse_hash(&"0".repeat(40)).is_err());
        assert!(parse_hash("xyz").is_err());
        assert!(parse_hash(&format!("{}&tr=bad", hash.as_string())).is_err());
    }

    #[test]
    fn warm_ranges_are_bounded_and_disjoint() {
        assert!(warm_windows(0, None).is_empty());
        assert_eq!(warm_windows(100, Some(0.5)), [(0, 100)]);
        assert_eq!(
            warm_windows(1024 << 20, Some(0.5)),
            [
                (0, 128 << 10),
                ((1024 << 20) - (64 << 10), 64 << 10),
                (512 << 20, 128 << 10)
            ]
        );
        for fraction in [None, Some(0.0), Some(f64::NAN), Some(1.0), Some(0.99)] {
            for length in [1, (128 << 10) + 2, 200 << 10, 20 << 20, u64::MAX] {
                let mut reads = warm_windows(length, fraction);
                reads.sort_unstable();
                let mut last = 0;
                for (offset, n) in reads {
                    assert!(offset >= last && n > 0 && n <= 128 << 10);
                    last = offset + n;
                    assert!(last <= length);
                }
            }
        }
    }

    #[tokio::test]
    async fn metadata_is_shared_without_media_reads_and_shutdown_releases_listener() {
        let (manager, mut source) = fixture().await;
        let port = manager
            .discovery
            .port;
        source.trackers = vec![
            crate::stream::TrackerUrl::try_new("http://192.0.2.1/no".to_owned())
                .unwrap(),
        ];
        let first = manager
            .resolve(&source, false)
            .await
            .unwrap();
        let second = manager
            .resolve(&source, false)
            .await
            .unwrap();
        assert_eq!(first.name, "x.mkv");
        assert_eq!(first.length, 1);
        assert!(Arc::ptr_eq(&first.swarm, &second.swarm));
        assert_eq!(
            first
                .swarm
                .stats()
                .requests,
            0
        );
        assert_eq!(
            first
                .swarm
                .stats()
                .ranges,
            0
        );
        assert_eq!(manager.remove_unused(), 0);
        let mut reader = first
            .reader(0, 1)
            .unwrap();
        assert_eq!(
            first
                .swarm
                .stats()
                .ranges,
            1
        );
        manager
            .shutdown()
            .await;
        let mut data = Vec::new();
        assert!(
            tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut data)
                .await
                .is_err()
        );
        assert!(
            manager
                .resolve(&source, false)
                .await
                .is_err()
        );
        let _listener = std::net::TcpListener::bind(("0.0.0.0", port)).unwrap();
    }

    #[tokio::test]
    async fn a_prefetch_proxy_body_yields_to_playback() {
        let (manager, mut source) = fixture().await;
        source.trackers = vec![
            crate::stream::TrackerUrl::try_new("http://192.0.2.1/test".to_owned())
                .unwrap(),
        ];
        let hash = parse_hash(&source.info_hash).unwrap();
        let mut headers = http::HeaderMap::new();
        headers.insert("x-remux-prefetch", http::HeaderValue::from_static("1"));
        let prefetch = source
            .serve_inner(&manager, &headers)
            .await
            .unwrap();
        let evictable = || {
            manager
                .slots
                .lock()
                .unwrap()[&hash]
                .eviction_order(false)
                .is_some()
        };
        assert!(evictable());
        let viewer = source
            .serve_inner(&manager, &http::HeaderMap::new())
            .await
            .unwrap();
        assert!(!evictable());
        drop(viewer);
        assert!(evictable());
        assert_eq!(manager.remove_unused(), 0);
        drop(prefetch);
        assert_eq!(manager.remove_unused(), 1);
        manager
            .shutdown()
            .await;
    }

    #[tokio::test]
    async fn a_foreground_viewer_can_displace_only_a_warmer() {
        let dir = tempfile::tempdir().unwrap();
        let manager = TorrentManager::new(
            dir.path()
                .to_owned(),
            true,
            Some(0),
        )
        .await
        .unwrap();
        let mut leases = Vec::new();
        let hint =
            crate::stream::TrackerUrl::try_new("http://192.0.2.1/disabled".to_owned())
                .unwrap();
        let request = |id: u8| TorrentSource {
            trackers: vec![hint.clone()],
            ..source(&Id20::new([id; 20]).as_string())
        };
        for id in 1..=MAX_SWARMS {
            let source = request(id as u8);
            let lease = manager
                .acquire_for(&source.info_hash, id == 1)
                .unwrap();
            manager
                .open(&lease, &source)
                .unwrap();
            leases.push(lease);
        }
        let next = request(99);
        let warm = manager
            .acquire_for(&next.info_hash, true)
            .unwrap();
        assert!(
            manager
                .open(&warm, &next)
                .is_err()
        );
        let play = manager
            .acquire(&next.info_hash)
            .unwrap();
        manager
            .open(&play, &next)
            .unwrap();
        assert!(
            !manager
                .slots
                .lock()
                .unwrap()
                .contains_key(&leases[0].hash)
        );
        assert_eq!(
            manager
                .slots
                .lock()
                .unwrap()
                .len(),
            MAX_SWARMS
        );
        let extra = request(100);
        let extra_lease = manager
            .acquire(&extra.info_hash)
            .unwrap();
        assert!(
            manager
                .open(&extra_lease, &extra)
                .is_err()
        );
        drop(leases);
        drop(warm);
        assert_eq!(manager.remove_unused(), MAX_SWARMS - 1);
        drop(play);
        assert_eq!(manager.remove_unused(), 1);
        manager
            .shutdown()
            .await;
    }

    #[tokio::test]
    async fn incoming_peer_is_routed_by_hash_without_consuming_handshake() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (manager, source) = fixture().await;
        let lease = manager
            .acquire(&source.info_hash)
            .unwrap();
        let mut socket = tokio::net::TcpStream::connect((
            "127.0.0.1",
            manager
                .discovery
                .port,
        ))
        .await
        .unwrap();
        let mut hello = [0; 68];
        hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
        hello[28..48].copy_from_slice(
            &lease
                .hash
                .0,
        );
        hello[48..].fill(23);
        socket
            .write_all(&hello[..20])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        socket
            .write_all(&hello[20..48])
            .await
            .unwrap();
        let mut reply = [0; 68];
        tokio::time::timeout(Duration::from_secs(3), socket.read_exact(&mut reply))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply[28..48], hello[28..48]);
        socket
            .write_all(&hello[48..])
            .await
            .unwrap();
        manager
            .shutdown()
            .await;
    }

    #[tokio::test]
    async fn reconfiguring_bandwidth_keeps_the_pending_reader() {
        let (manager, mut source) = fixture().await;
        source.trackers = vec![
            crate::stream::TrackerUrl::try_new("http://192.0.2.1/disabled".to_owned())
                .unwrap(),
        ];
        let file = manager
            .resolve(&source, false)
            .await
            .unwrap();
        let mut reader = file
            .reader(0, 1)
            .unwrap();
        file.swarm
            .online(false)
            .unwrap();
        let wait = tokio::io::AsyncReadExt::read_u8(&mut reader);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), wait)
                .await
                .is_err()
        );
        file.swarm
            .online(true)
            .unwrap();
        manager.update_limits(0, 256);
        let wait = tokio::io::AsyncReadExt::read_u8(&mut reader);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), wait)
                .await
                .is_err()
        );
        assert_eq!(
            file.swarm
                .stats()
                .ranges,
            1
        );
        drop(reader);
        assert_eq!(
            file.swarm
                .stats()
                .ranges,
            0
        );
        manager
            .shutdown()
            .await;
    }

    #[tokio::test]
    async fn cleanup_waits_for_sessions_and_readers_and_respects_reacquisition() {
        let (manager, source) = fixture().await;
        let (server, guard, token) =
            crate::integration_test::authenticated_server().await;
        let sessions = &guard
            .0
            .sessions;
        let hash = source
            .info_hash
            .as_str();
        let other = "abcdefabcdefabcdefabcdefabcdefabcdefabcd";
        sessions
            .retain_torrent("viewer-a", &manager, hash)
            .await;
        sessions
            .retain_torrent("viewer-b", &manager, hash)
            .await;
        let reader = manager
            .acquire(hash)
            .unwrap();
        let weak = Arc::downgrade(&reader);
        sessions
            .stop("viewer-a")
            .await;
        assert_eq!(manager.remove_unused(), 0);
        drop(reader);
        assert!(
            weak.upgrade()
                .is_some(),
            "viewer-b still owns the torrent"
        );
        sessions
            .retain_torrent("viewer-b", &manager, other)
            .await;
        sessions
            .stop("viewer-b")
            .await;
        assert!(
            weak.upgrade()
                .is_none()
        );
        let next = manager
            .acquire(hash)
            .unwrap();
        assert_eq!(manager.remove_unused(), 0);
        drop(next);
        assert_eq!(manager.remove_unused(), 1);
        assert!(
            manager
                .slots
                .lock()
                .unwrap()
                .is_empty()
        );

        // Exercise real playback reports too: a start replaces the previous
        // session on this device, and a stop releases the replacement.
        let media = crate::integration_test::insert_test_source(&guard.0).await;
        let auth = crate::integration_test::auth_header_with_token(&token);
        for id in ["old-session", "new-session"] {
            sessions
                .retain_torrent(id, &manager, hash)
                .await;
            server
                .post("/sessions/playing")
                .add_header(
                    http::header::AUTHORIZATION,
                    http::HeaderValue::from_str(&auth).unwrap(),
                )
                .json(&serde_json::json!({ "ItemId": media.id, "PlaySessionId": id }))
                .await
                .assert_status(http::StatusCode::NO_CONTENT);
        }
        assert!(
            sessions
                .get("old-session")
                .is_none()
        );
        let lease = manager
            .acquire(hash)
            .unwrap();
        let weak = Arc::downgrade(&lease);
        drop(lease);
        server.post("/sessions/playing/stopped")
            .add_header(http::header::AUTHORIZATION, http::HeaderValue::from_str(&auth).unwrap())
            .json(&serde_json::json!({ "ItemId": media.id, "PlaySessionId": "new-session" }))
            .await.assert_status(http::StatusCode::NO_CONTENT);
        assert!(
            weak.upgrade()
                .is_none(),
            "both removed sessions must release their references"
        );
        sessions
            .retain_torrent("orphan-request", &manager, hash)
            .await;
        let lease = manager
            .acquire(hash)
            .unwrap();
        let weak = Arc::downgrade(&lease);
        drop(lease);
        let cleanup = sessions
            .clone()
            .spawn_cleanup_task(Duration::from_millis(1), Duration::ZERO);
        tokio::time::timeout(Duration::from_secs(2), async {
            while weak
                .upgrade()
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("unclaimed requests must expire");
        cleanup.abort();
        manager
            .shutdown()
            .await;
    }

    fn file(name: &str, length: u64) -> TorrentFile {
        TorrentFile {
            padding: false,
            offset: 0,
            name: name.to_string(),
            length,
        }
    }

    #[test]
    fn bundle_uses_exact_requested_file() {
        let files = vec![
            file("Bundle/Movie.One.mkv", 2_000),
            file("Bundle/Movie.Two.mkv", 2_100),
            file("Bundle/Movie.Three.mkv", 1_900),
        ];

        assert_eq!(
            select_file_index(&files, Some(0), Some("Movie.Two.mkv")).unwrap(),
            1
        );
        assert_eq!(select_file_index(&files, Some(2), None).unwrap(), 2);
    }

    #[test]
    fn bundle_rejects_ambiguous_or_non_video_indexes() {
        let files = vec![
            file("Bundle/Movie.One.mkv", 2_000),
            file("Bundle/release.nfo", 1),
            file("Bundle/Movie.Two.mkv", 2_100),
        ];

        assert!(select_file_index(&files, Some(1), None).is_err());
        assert!(select_file_index(&files, Some(99), None).is_err());
        assert!(select_file_index(&files, None, None).is_err());
    }

    #[test]
    fn single_feature_release_ignores_samples() {
        let files = vec![
            file("Release/sample.mkv", 100),
            file("Release/Movie.mkv", 2_000),
            file("Release/subtitles.srt", 2),
        ];

        assert_eq!(select_file_index(&files, None, None).unwrap(), 1);
    }

    #[test]
    fn exact_sidecar_hint_selects_the_subtitle_file() {
        let files = vec![
            file("Movie.mkv", 2_000),
            file("Subs/English.srt", 20),
            file("release.nfo", 1),
        ];

        assert_eq!(
            select_file_index(&files, Some(1), Some("Subs/English.srt")).unwrap(),
            1
        );
    }

    #[test]
    fn single_movie_release_exposes_supported_subtitle_directory() {
        let files = vec![
            file("Movie.mkv", 2_000),
            file("Subs/2_English.srt", 20),
            file("Subs/3_English.srt", 25),
            file("Subs/4_English.ass", 30),
        ];

        let subtitles = select_sidecar_subtitles(&files, 0);
        assert_eq!(subtitles.len(), 2);
        assert_eq!(subtitles[0].file_idx, 1);
        assert_eq!(
            subtitles[0]
                .language
                .as_deref(),
            Some("en")
        );
        assert_eq!(subtitles[1].file_idx, 2);
    }

    #[test]
    fn movie_bundle_rejects_ambiguous_generic_subtitles() {
        let files = vec![
            file("Movie.One.mkv", 2_000),
            file("Movie.Two.mkv", 2_100),
            file("Subs/2_English.srt", 20),
        ];

        assert!(select_sidecar_subtitles(&files, 0).is_empty());
        assert!(select_sidecar_subtitles(&files, 1).is_empty());
    }

    #[test]
    fn episode_pack_uses_only_filename_matched_subtitles() {
        let files = vec![
            file("Show.S01E01.mkv", 1_000),
            file("Show.S01E01.en.HI.forced.srt", 10),
            file("Show.S01E02.mkv", 1_000),
            file("Show.S01E02.en.srt", 10),
            file("Show.S01E010.en.srt", 10),
        ];

        let subtitles = select_sidecar_subtitles(&files, 0);
        assert_eq!(subtitles.len(), 1);
        assert_eq!(subtitles[0].file_idx, 1);
        assert_eq!(
            subtitles[0]
                .language
                .as_deref(),
            Some("en")
        );
        assert!(subtitles[0].is_forced);
        assert!(subtitles[0].is_hearing_impaired);
    }
}
