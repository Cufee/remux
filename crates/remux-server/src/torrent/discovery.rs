//! Host-owned discovery. Only established TCP connections take one of the
//! native worker's peer slots, so slow VPN dials cannot starve a working seed.
use std::{
    collections::{HashSet, VecDeque},
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use futures::{
    StreamExt,
    stream::{FuturesUnordered, SelectAll},
};
use librqbit_core::hash_id::Id20;
use librqbit_dht::{Dht, DhtPersistenceConfig, PersistentDht};
use librqbit_dualstack_sockets::{BindOpts, TcpListener};
use seikai_stream::{Metadata, Swarm};
use tokio::{
    net::TcpStream,
    sync::{Semaphore, mpsc, watch},
    task::{JoinHandle, JoinSet},
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};
use url::Url;

use super::{Limits, Slots, allowed_ip, trackers::Trackers};
use crate::stream::{DEFAULT_TRACKERS, TrackerUrl};

const MAX_TRACKERS: usize = 20;
const MAX_ADDRESSES: usize = 2048;
const MAX_PEERS: usize = 64;
const MAX_CONNECTING: usize = 160;
const DIAL_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone)]
pub(super) struct Discovery {
    dht: Option<Dht>,
    trackers: Arc<Trackers>,
    pub(super) port: u16,
    announce: Option<u16>,
    permits: Arc<Semaphore>,
    limits: watch::Sender<Limits>,
}

impl Discovery {
    pub(super) async fn new(
        cache_dir: PathBuf,
        disable_dht: bool,
        peer_port: Option<u16>,
        cancel: &CancellationToken,
        slots: &Slots,
    ) -> Result<(Self, JoinHandle<()>)> {
        let listener = bind(peer_port)?;
        let port = listener
            .bind_addr()
            .port();
        let trackers = Arc::new(Trackers::new(cancel.child_token(), port).await?);
        let dht = if disable_dht {
            None
        } else {
            let config = DhtPersistenceConfig {
                config_filename: Some(cache_dir.join("dht.json")),
                ..Default::default()
            };
            Some(
                PersistentDht::create(
                    config,
                    None,
                    false,
                    None,
                    Some(cancel.child_token()),
                    None,
                )
                .await?,
            )
        };
        let handle = tokio::spawn(listen(listener, cancel.clone(), slots.clone()));
        Ok((
            Self {
                dht,
                trackers,
                port,
                announce: peer_port.map(|_| port),
                permits: Arc::new(Semaphore::new(400)),
                limits: watch::channel(Limits::default()).0,
            },
            handle,
        ))
    }

    pub(super) fn update_limits(&self, upload: i64, download: i64) {
        self.limits
            .send_if_modified(|limits| limits.update(upload, download));
    }

    pub(super) fn start(
        &self,
        hash: Id20,
        swarm: &Arc<Swarm>,
        metadata: watch::Receiver<Option<Arc<Metadata>>>,
    ) -> Result<PeerPool> {
        // Setting an explicit cap enables Seikai's stalled-peer eviction.
        swarm.set_peer_limit(MAX_PEERS)?;
        let mut limits = self
            .limits
            .subscribe();
        limits
            .borrow_and_update()
            .configure(swarm)?;
        let (tx, rx) = mpsc::channel(MAX_TRACKERS + MAX_PEERS);
        let worker = self.clone();
        let swarm = swarm.clone();
        let task = tokio::spawn(async move {
            if let Err(error) = worker
                .discover(hash, swarm, rx, limits, metadata)
                .await
            {
                debug!(%error, "torrent discovery ended");
            }
        });
        Ok(PeerPool {
            tx,
            trackers: HashSet::new(),
            task,
        })
    }

    async fn discover(
        &self,
        hash: Id20,
        swarm: Arc<Swarm>,
        mut rx: mpsc::Receiver<Source>,
        mut settings: watch::Receiver<Limits>,
        mut metadata: watch::Receiver<Option<Arc<Metadata>>>,
    ) -> Result<()> {
        let mut limits = settings
            .borrow()
            .clone();
        let mut bridges = JoinSet::new();
        let mut trackers = SelectAll::new();
        let mut dht: Option<librqbit_dht::RequestPeersStream> = None;
        let mut hints = TrackerHints::default();
        let mut queue = Candidates::default();
        let mut dials = FuturesUnordered::new();
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut retry = Instant::now() + Duration::from_secs(5);
        let mut progress = 0;
        let mut idle = false;
        let mut resume_dials = Instant::now();

        loop {
            let mut connected = None;
            tokio::select! {
                input = rx.recv() => match input {
                    None => return Ok(()),
                    Some(Source::Trackers(urls)) => {
                        for url in hints.add(urls) {
                            if dht.is_none() && public_tracker(&url) {
                                dht = self.dht.as_ref().map(|node| node.get_peers(hash, self.announce));
                            }
                            trackers.push(self.trackers.peers(hash, &swarm, url));
                        }
                    }
                    Some(Source::Incoming(socket)) => connected = Some((socket, None)),
                },
                ready = metadata.changed(), if hints.private.is_none() => {
                    ready?;
                    let private = metadata.borrow().as_ref().context("missing torrent metadata")?.private;
                    // Discovery can race BEP 9 only for a known public endpoint.
                    // If authenticated metadata contradicts that hint, discard
                    // the entire mixed set before retrying the original custom trackers.
                    let reset = private && hints.started_public;
                    if reset {
                        dht = None;
                        trackers.clear();
                        dials.clear();
                        queue = Candidates::default();
                        swarm.online(false)?;
                        bridges.abort_all();
                        swarm.online(true)?;
                    } else if !private && dht.is_none() {
                        dht = self.dht.as_ref().map(|node| node.get_peers(hash, self.announce));
                    }
                    for url in hints.confirm(private) {
                        trackers.push(self.trackers.peers(hash, &swarm, url));
                    }
                }
                Some(addr) = trackers.next(), if !trackers.is_empty() => queue.add(addr),
                Some(addr) = async { dht.as_mut().unwrap().next().await }, if dht.is_some() => queue.add(addr),
                Some((addr, result)) = dials.next(), if !dials.is_empty() => {
                    if let Some(socket) = result {
                        queue.useful(addr);
                        connected = Some((socket, Some(addr)));
                    }
                }
                Some(_) = bridges.join_next(), if !bridges.is_empty() => {}
                change = settings.changed() => {
                    change?;
                    let updated = settings.borrow_and_update().clone();
                    // Upload policy can only be changed before admission.
                    // Keep verified pieces, metadata, pending ranges and the
                    // same tracker identity while replacing socket policy.
                    dials.clear();
                    swarm.online(false)?;
                    bridges.abort_all();
                    updated.configure(&swarm)?;
                    swarm.online(true)?;
                    limits = updated;
                    queue.retry();
                }
                _ = tick.tick() => {
                    let stats = swarm.stats();
                    let resumed = idle && stats.ranges > 0 && stats.peers == 0;
                    idle = hints.private.is_some() && stats.ranges == 0;
                    if (resumed || Instant::now() >= retry) && dials.is_empty() && queue.pending.is_empty() {
                        // A choked or idle connection must not suppress retries
                        // for a seed that was temporarily unreachable. Do not
                        // keep dialing just to hold a warm cache open.
                        if should_retry(&stats, hints.private.is_some(), progress) {
                            queue.retry();
                        }
                        progress = stats.accepted_bytes;
                        retry = Instant::now() + Duration::from_secs(15);
                    }
                }
            }
            if let Some((stream, outbound)) = connected {
                if let Err(error) = limits
                    .attach(&swarm, stream, &mut bridges)
                    .await
                {
                    if error.kind() == io::ErrorKind::WouldBlock {
                        // An outstanding dial finished after the last slot
                        // filled. Try that responsive peer as soon as a
                        // stalled socket is evicted, without a busy loop.
                        if let Some(addr) = outbound {
                            queue.defer(addr);
                            resume_dials = Instant::now() + Duration::from_millis(250);
                        }
                    } else {
                        debug!(%error, "could not attach torrent peer");
                    }
                }
            }
            if !queue
                .pending
                .is_empty()
                && Instant::now() >= resume_dials
                && swarm
                    .stats()
                    .peers
                    < MAX_PEERS as u64
            {
                while dials.len() < MAX_CONNECTING {
                    let Some(addr) = queue
                        .pending
                        .pop_front()
                    else {
                        break;
                    };
                    dials.push(dial(
                        self.permits
                            .clone(),
                        addr,
                    ));
                }
            }
        }
    }
}

fn should_retry(
    stats: &seikai_stream::Stats,
    metadata_ready: bool,
    previous: u64,
) -> bool {
    (!metadata_ready || stats.ranges > 0)
        && (stats.peers == 0 || stats.accepted_bytes == previous)
}

// The initial descriptor pins the tracker set until the info dictionary
// is authenticated. Subsequent descriptors cannot turn a private hash into
// a public announce. Keep credentialed hints off public discovery as well.
#[derive(Default)]
struct TrackerHints {
    private: Option<bool>,
    initial: Vec<Url>,
    deferred: Vec<Url>,
    started_public: bool,
}

impl TrackerHints {
    fn add(&mut self, urls: Vec<Url>) -> Vec<Url> {
        if self.private == Some(false) {
            return urls;
        }
        if !self
            .initial
            .is_empty()
        {
            if self
                .private
                .is_none()
            {
                self.deferred
                    .extend(urls);
            }
            return Vec::new();
        }
        self.initial = urls.clone();
        let custom_only = self.private == Some(true)
            || urls
                .iter()
                .any(|url| {
                    !public_tracker(url)
                        && (url
                            .query()
                            .is_some()
                            || !matches!(
                                url.path(),
                                "" | "/" | "/announce" | "/announce/"
                            ))
                });
        if custom_only {
            let (custom, public) = urls
                .into_iter()
                .partition(|url| !public_tracker(url));
            if self
                .private
                .is_none()
            {
                self.deferred = public;
            }
            return custom;
        }
        self.started_public = urls
            .iter()
            .any(public_tracker);
        urls
    }

    fn confirm(&mut self, private: bool) -> Vec<Url> {
        self.private = Some(private);
        if !private {
            return std::mem::take(&mut self.deferred);
        }
        self.deferred
            .clear();
        if self.started_public {
            return self
                .initial
                .iter()
                .filter(|u| !public_tracker(u))
                .cloned()
                .collect();
        }
        Vec::new()
    }
}

fn public_tracker(url: &Url) -> bool {
    static PUBLIC: std::sync::LazyLock<Vec<Url>> = std::sync::LazyLock::new(|| {
        DEFAULT_TRACKERS
            .iter()
            .map(|s| Url::parse(s).expect("valid public tracker"))
            .collect()
    });
    url.scheme() == "udp"
        && PUBLIC
            .iter()
            .any(|known| {
                known.port() == url.port()
                    && known
                        .host_str()
                        .zip(url.host_str())
                        .is_some_and(|(left, right)| {
                            left.eq_ignore_ascii_case(right.trim_end_matches('.'))
                        })
            })
}

#[derive(Default)]
struct Candidates {
    seen: HashSet<SocketAddr>,
    pending: VecDeque<SocketAddr>,
    responsive: VecDeque<SocketAddr>,
}

impl Candidates {
    fn add(&mut self, addr: SocketAddr) {
        let addr = SocketAddr::new(
            addr.ip()
                .to_canonical(),
            addr.port(),
        );
        if addr.port() == 0
            || !allowed_ip(addr.ip())
            || self
                .seen
                .contains(&addr)
        {
            return;
        }
        if self
            .seen
            .len()
            >= MAX_ADDRESSES
        {
            let Some(old) = self
                .pending
                .pop_front()
            else {
                // A long-running session must still accept fresh addresses.
                self.seen
                    .clear();
                self.seen
                    .extend(
                        self.responsive
                            .iter()
                            .copied(),
                    );
                self.add(addr);
                return;
            };
            self.seen
                .remove(&old);
        }
        self.seen
            .insert(addr);
        self.pending
            .push_back(addr);
    }

    fn defer(&mut self, addr: SocketAddr) {
        if !self
            .pending
            .contains(&addr)
        {
            if self
                .pending
                .len()
                == MAX_ADDRESSES
            {
                self.pending
                    .pop_back();
            }
            self.pending
                .push_front(addr);
        }
    }

    fn useful(&mut self, addr: SocketAddr) {
        if !self
            .responsive
            .contains(&addr)
        {
            if self
                .responsive
                .len()
                == MAX_PEERS * 2
            {
                self.responsive
                    .pop_front();
            }
            self.responsive
                .push_back(addr);
        }
    }

    fn retry(&mut self) {
        self.pending
            .clone_from(&self.responsive);
        self.pending
            .extend(
                self.seen
                    .iter()
                    .filter(|a| {
                        !self
                            .responsive
                            .contains(a)
                    })
                    .copied(),
            );
        self.pending
            .truncate(MAX_ADDRESSES);
    }
}

async fn dial(
    permits: Arc<Semaphore>,
    addr: SocketAddr,
) -> (SocketAddr, Option<TcpStream>) {
    let socket = async {
        let _permit = permits
            .acquire()
            .await
            .ok()?;
        timeout(DIAL_TIMEOUT, TcpStream::connect(addr))
            .await
            .ok()?
            .ok()
    }
    .await;
    (addr, socket)
}

enum Source {
    Trackers(Vec<Url>),
    Incoming(TcpStream),
}

pub(super) struct PeerPool {
    tx: mpsc::Sender<Source>,
    trackers: HashSet<Url>,
    task: JoinHandle<()>,
}

impl PeerPool {
    pub(super) fn add_trackers(&mut self, urls: &[TrackerUrl]) {
        let mut batch = Vec::new();
        let mut collect = |raw: &str| {
            if self
                .trackers
                .len()
                + batch.len()
                < MAX_TRACKERS
                && raw.len() <= 4096
                && let Ok(url) = Url::parse(raw)
                && !self
                    .trackers
                    .contains(&url)
                && !batch.contains(&url)
            {
                batch.push(url);
            }
        };
        if urls.is_empty() {
            if !self
                .trackers
                .is_empty()
            {
                return;
            }
            for url in DEFAULT_TRACKERS {
                collect(url);
            }
        } else {
            for url in urls
                .iter()
                .take(MAX_TRACKERS)
            {
                collect(url.as_ref());
            }
        }
        if !batch.is_empty()
            && self
                .tx
                .try_send(Source::Trackers(batch.clone()))
                .is_ok()
        {
            self.trackers
                .extend(batch);
        }
    }

    pub(super) fn stop(&self) {
        self.task
            .abort();
    }
}

fn bind(port: Option<u16>) -> Result<TcpListener> {
    let Some(port) = port else {
        // Outbound-only hosts still need a nonzero tracker port.
        return Ok(TcpListener::bind_tcp(
            (Ipv4Addr::LOCALHOST, 0).into(),
            BindOpts {
                request_dualstack: false,
                ..Default::default()
            },
        )?);
    };
    let mut last = None;
    for candidate in port..=port.saturating_add(9) {
        match TcpListener::bind_tcp(
            (Ipv6Addr::UNSPECIFIED, candidate).into(),
            BindOpts::default(),
        ) {
            Ok(listener) => return Ok(listener),
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap()).context("could not bind torrent peer port")
}

async fn listen(listener: TcpListener, cancel: CancellationToken, slots: Slots) {
    let mut pending = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            Some(_) = pending.join_next(), if !pending.is_empty() => {}
            result = listener.accept(), if pending.len() < MAX_PEERS => {
                let (socket, addr) = match result {
                    Ok(pair) => pair,
                    Err(error) => {
                        warn!(%error, "torrent accept failed");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                // A VPN forwarding gateway may rewrite the source address.
                // This is an accepted socket, never an outbound destination.
                if addr.ip().is_multicast() || addr.ip().is_unspecified() { continue }
                let slots = slots.clone();
                pending.spawn(async move {
                    let Ok(Ok(hash)) = timeout(DIAL_TIMEOUT, handshake(&socket)).await else { return };
                    let slots = slots.lock().unwrap();
                    if let Some(active) = slots.get(&hash).and_then(|entry| entry.active.as_ref()) {
                        let _ = active.peers.tx.try_send(Source::Incoming(socket));
                    }
                });
            }
        }
    }
}

// The native handshake parser must still receive every byte. A peer may
// send only through the hash, then wait for our handshake before its ID.
async fn handshake(socket: &TcpStream) -> io::Result<Id20> {
    let mut buf = [0; 48];
    loop {
        let n = socket
            .peek(&mut buf)
            .await?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        if n >= 20 && !buf.starts_with(b"\x13BitTorrent protocol") {
            return Err(io::ErrorKind::InvalidData.into());
        }
        if n == buf.len() {
            return Ok(Id20::new(
                buf[28..]
                    .try_into()
                    .unwrap(),
            ));
        }
        // A short MSG_PEEK leaves the socket readable.
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidates_reject_local_networks_and_deduplicate_mapped_addresses() {
        let mut queue = Candidates::default();
        for addr in [
            "10.0.0.1:90",
            "192.168.0.1:80",
            "[::ffff:169.254.1.2]:22",
            "100.100.100.100:80",
            "192.0.2.1:80",
            "[fc00::1]:99",
            "[ff02::1]:11",
            "[2001:db8::1]:5555",
            "9.9.9.9:0",
            "224.0.0.1:11",
        ] {
            queue.add(
                addr.parse()
                    .unwrap(),
            );
        }
        assert!(
            queue
                .pending
                .is_empty()
        );
        let good: SocketAddr = "1.2.3.4:6881"
            .parse()
            .unwrap();
        queue.add(good);
        queue.add(
            "[::ffff:1.2.3.4]:6881"
                .parse()
                .unwrap(),
        );
        assert_eq!(
            queue
                .pending
                .pop_front(),
            Some(good)
        );
        assert!(
            queue
                .pending
                .is_empty()
        );
        queue.useful(good);
        queue.defer(good);
        queue.defer(good);
        assert_eq!(
            queue
                .pending
                .len(),
            1
        );
        for port in 1..=4096 {
            queue.add(SocketAddr::new(good.ip(), port));
        }
        assert!(
            queue
                .pending
                .len()
                <= MAX_ADDRESSES
        );
        assert!(
            queue
                .seen
                .len()
                <= MAX_ADDRESSES
        );
        queue.retry();
        assert_eq!(
            queue
                .pending
                .pop_front(),
            Some(good)
        );
    }

    #[tokio::test]
    async fn missing_hints_do_not_add_public_trackers_to_custom_swarm() {
        let (tx, mut rx) = mpsc::channel(MAX_TRACKERS);
        let mut pool = PeerPool {
            tx,
            trackers: HashSet::new(),
            task: tokio::spawn(async {}),
        };
        let url =
            TrackerUrl::try_new("https://example.org/announce?token=abc".to_owned())
                .unwrap();
        pool.add_trackers(&[url.clone(), url]);
        pool.add_trackers(&[]);
        assert_eq!(
            pool.trackers
                .len(),
            1
        );
        assert!(
            matches!(rx.try_recv(),Ok(Source::Trackers(urls)) if urls.len() == 1 && !public_tracker(&urls[0]))
        );
        assert!(
            rx.try_recv()
                .is_err()
        );
    }

    #[test]
    fn only_authenticated_public_swarms_expand_their_trackers() {
        let custom = Url::parse("https://example.org/announce?token=abc").unwrap();
        let public = Url::parse("udp://TRACKER.OPENTRACKR.ORG:1337").unwrap();
        assert!(public_tracker(&public));
        for private in [true, false] {
            let mut hints = TrackerHints::default();
            assert_eq!(
                hints.add(vec![custom.clone(), public.clone()]),
                [custom.clone()]
            );
            assert!(!hints.started_public);
            let other = Url::parse("https://other.org/announce").unwrap();
            assert!(
                hints
                    .add(vec![other.clone()])
                    .is_empty()
            );
            if private {
                assert!(
                    hints
                        .confirm(true)
                        .is_empty()
                );
                assert!(
                    hints
                        .add(vec![other.clone()])
                        .is_empty()
                );
            } else {
                assert_eq!(hints.confirm(false), [public.clone(), other]);
            }
        }
        let mut hints = TrackerHints::default();
        let ordinary = Url::parse("https://example.org/announce").unwrap();
        assert_eq!(
            hints
                .add(vec![public, ordinary.clone()])
                .len(),
            2
        );
        assert!(hints.started_public);
        assert_eq!(hints.confirm(true), [ordinary]);
    }

    #[test]
    fn stalled_requests_retry_even_with_a_connected_peer() {
        let mut stats = seikai_stream::Stats {
            peers: 1,
            ..Default::default()
        };
        assert!(should_retry(&stats, false, 0));
        assert!(!should_retry(&stats, true, 0));
        stats.ranges = 1;
        assert!(should_retry(&stats, true, 0));
        stats.accepted_bytes = 16384;
        assert!(!should_retry(&stats, true, 0));
        assert!(should_retry(&stats, true, 16384));
    }

    // An isolated bootstrap node points back to itself. Only get_peers
    // reveals the seed. No public router, DNS or tracker is involved.
    #[tokio::test]
    async fn public_metadata_enables_dht_and_routes_the_discovered_peer() {
        use librqbit_bencode::BencodeValue::{Bytes, Dict};
        use librqbit_dht::{DhtBuilder, DhtConfig};
        use sha1::{Digest, Sha1};
        use tokio::{io::AsyncReadExt, net::UdpSocket};
        let router = UdpSocket::bind("127.0.0.1:0")
            .await
            .unwrap();
        let addr = router
            .local_addr()
            .unwrap();
        let seed = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap();
        let seed_port = seed
            .local_addr()
            .unwrap()
            .port();
        let info = b"d6:lengthi1e4:name5:x.mkv12:piece lengthi16384e6:pieces20:....................e";
        let hash = Id20::new(Sha1::digest(info).into());
        let cancel = CancellationToken::new();
        let slots = Slots::default();
        let dir = tempfile::tempdir().unwrap();
        let (mut discovery, listener) = Discovery::new(
            dir.path()
                .to_owned(),
            true,
            Some(0),
            &cancel,
            &slots,
        )
        .await
        .unwrap();
        assert!(
            discovery
                .dht
                .is_none()
        );
        discovery.dht = Some(
            DhtBuilder::with_config(DhtConfig {
                listen_addr: Some(
                    "127.0.0.1:0"
                        .parse()
                        .unwrap(),
                ),
                bootstrap_addrs: Some(vec![addr.to_string()]),
                cancellation_token: Some(cancel.child_token()),
                ..Default::default()
            })
            .await
            .unwrap(),
        );
        let active = super::super::Active::new(hash, &discovery).unwrap();
        active
            .swarm
            .provide_metadata(info)
            .unwrap();
        let server = async {
            let mut packet = [0; 2048];
            loop {
                let (n, client) = router
                    .recv_from(&mut packet)
                    .await
                    .unwrap();
                let Dict(request) =
                    librqbit_bencode::dyn_from_bytes::<&[u8]>(&packet[..n]).unwrap()
                else {
                    panic!()
                };
                let Bytes(tid) = request[b"t".as_slice()] else {
                    panic!()
                };
                let Bytes(query) = request[b"q".as_slice()] else {
                    panic!()
                };
                let mut response = b"d1:rd2:id20:".to_vec();
                response.extend_from_slice(&hash.0);
                if query == b"get_peers" {
                    let Dict(args) = &request[b"a".as_slice()] else {
                        panic!()
                    };
                    let Bytes(id) = args[b"info_hash".as_slice()] else {
                        panic!()
                    };
                    assert_eq!(id, hash.0);
                    response.extend_from_slice(b"6:valuesl6:\x7f\0\0\x01");
                    response.extend_from_slice(&seed_port.to_be_bytes());
                    response.push(b'e');
                } else {
                    response.extend_from_slice(b"5:nodes26:");
                    response.extend_from_slice(&hash.0);
                    response.extend_from_slice(&[127, 0, 0, 1]);
                    response.extend_from_slice(
                        &addr
                            .port()
                            .to_be_bytes(),
                    );
                }
                response.extend_from_slice(format!("e1:t{}:", tid.len()).as_bytes());
                response.extend_from_slice(tid);
                response.extend_from_slice(b"1:y1:re");
                router
                    .send_to(&response, client)
                    .await
                    .unwrap();
            }
        };
        let received = async {
            let (mut socket, _) = seed
                .accept()
                .await
                .unwrap();
            let mut hello = [0; 68];
            socket
                .read_exact(&mut hello)
                .await
                .unwrap();
            assert_eq!(hello[28..48], hash.0);
        };
        timeout(Duration::from_secs(8), async {
            tokio::select! { _ = server => unreachable!(), _ = received => {} }
        })
        .await
        .expect("no DHT peer");
        cancel.cancel();
        listener
            .await
            .unwrap();
    }
}
