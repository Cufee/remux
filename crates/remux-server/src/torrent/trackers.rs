use std::{collections::HashSet, net::SocketAddr, sync::Arc, time::Duration};

use futures::{StreamExt, stream::BoxStream};
use librqbit_bencode::BencodeValue;
use librqbit_core::{compact_ip::CompactSerialize, hash_id::Id20};
use librqbit_tracker_comms::{
    TorrentStatsProvider, TrackerComms, TrackerCommsStats, TrackerCommsStatsState,
    UdpTrackerClient,
};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use seikai_stream::Swarm;
use tokio::net::lookup_host;
use tokio_util::sync::CancellationToken;
use url::{Host, Url};

use super::allowed_ip;

const MAX_RESPONSE: usize = 256 * 1024;
const TIMEOUT: Duration = Duration::from_secs(15);

pub(super) struct Trackers {
    http: reqwest::Client,
    udp: UdpTrackerClient,
    port: u16,
}

// Filter at connect time so the HTTP client cannot repeat a preflight DNS lookup.
struct TrackerDns;

impl Resolve for TrackerDns {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let addresses = lookup_host((
                name.as_str()
                    .to_owned(),
                0,
            ))
            .await?;
            Ok(Box::new(addresses.filter(|a| allowed_ip(a.ip()))) as Addrs)
        })
    }
}

struct Stats(Arc<Swarm>);

impl TorrentStatsProvider for Stats {
    fn get(&self) -> TrackerCommsStats {
        let stats = self
            .0
            .stats();
        // TrackerComms derives left by subtraction. Re-downloading evicted pieces
        // increases the wire counters without completing the torrent.
        let left = self
            .0
            .wait(Duration::ZERO)
            .map(|meta| {
                meta.length
                    .saturating_sub(stats.cache_bytes)
            })
            .unwrap_or(1);
        TrackerCommsStats {
            downloaded_bytes: stats.received_bytes,
            uploaded_bytes: self
                .0
                .uploaded(),
            total_bytes: stats
                .received_bytes
                .saturating_add(left),
            torrent_state: TrackerCommsStatsState::None,
        }
    }
}

fn valid_tracker(url: &Url) -> bool {
    if !url
        .username()
        .is_empty()
        || url
            .password()
            .is_some()
        || url
            .fragment()
            .is_some()
        || !matches!(url.scheme(), "udp" | "http" | "https")
        || !matches!(url.port_or_known_default(), Some(1..))
    {
        return false;
    }
    match url.host() {
        Some(Host::Domain(name)) => !name.is_empty(),
        Some(Host::Ipv4(ip)) => allowed_ip(ip.into()),
        Some(Host::Ipv6(ip)) => allowed_ip(ip.into()),
        None => false,
    }
}

async fn udp_urls(url: &Url) -> Option<HashSet<Url>> {
    let host = url
        .host_str()?
        .trim_matches(['[', ']']);
    let addresses = lookup_host((host, url.port()?))
        .await
        .ok()?;
    // Only pass numeric endpoints to TrackerComms. It logs its input URL.
    let mut families = HashSet::new();
    Some(
        addresses
            .filter(|a| allowed_ip(a.ip()) && families.insert(a.is_ipv4()))
            .filter_map(|addr| Url::parse(&format!("udp://{addr}")).ok())
            .collect(),
    )
}

impl Trackers {
    pub(super) async fn new(
        cancel: CancellationToken,
        port: u16,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(port != 0, "missing tracker announce port");
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .dns_resolver(Arc::new(TrackerDns))
            .timeout(TIMEOUT)
            .build()?;
        let udp = UdpTrackerClient::new(cancel, None).await?;
        Ok(Self { http, udp, port })
    }

    pub(super) fn peers(
        &self,
        hash: Id20,
        swarm: &Arc<Swarm>,
        tracker: Url,
    ) -> BoxStream<'static, SocketAddr> {
        if !valid_tracker(&tracker) {
            return futures::stream::empty().boxed();
        }
        let http = self
            .http
            .clone();
        let udp = self
            .udp
            .clone();
        let port = self.port;
        let peer = Id20::new(swarm.peer_id());
        let stats = Stats(swarm.clone());
        async_stream::stream! {
            let mut retry = Duration::from_secs(15);
            let mut started = true;
            'announce: loop {
                if tracker.scheme() == "udp" {
                    if let Ok(Some(urls)) = tokio::time::timeout(TIMEOUT, udp_urls(&tracker)).await
                        && let Some(mut stream) = TrackerComms::start(
                            hash, peer, urls.clone(), Box::new(Stats(stats.0.clone())), None, port,
                            http.clone(), udp.clone(),
                        )
                    {
                        // Numeric endpoints avoid a second, unfiltered DNS
                        // lookup. Refresh long-lived sessions on rotation.
                        let period = Duration::from_secs(30 * 60);
                        let mut refresh = tokio::time::Instant::now() + period;
                        loop {
                            match tokio::time::timeout_at(refresh, stream.next()).await {
                                Ok(Some(addr)) => yield addr,
                                Ok(None) => break,
                                Err(_) => {
                                    if let Ok(Some(next)) = tokio::time::timeout(TIMEOUT, udp_urls(&tracker)).await
                                        && next != urls
                                    {
                                        continue 'announce;
                                    }
                                    refresh = tokio::time::Instant::now() + period;
                                }
                            }
                        }
                    }
                } else {
                    let url = announce_url(&tracker, hash, peer, port, &stats.get(), started);
                    if let Some((interval, peers)) = announce(&http, url).await {
                        started = false;
                        retry = Duration::from_secs(15);
                        for addr in peers {
                            yield addr;
                        }
                        tokio::time::sleep(interval).await;
                        continue;
                    }
                }
                tokio::time::sleep(retry).await;
                retry = (retry * 2).min(Duration::from_secs(300));
            }
        }.boxed()
    }
}

fn announce_url(
    tracker: &Url,
    hash: Id20,
    peer: Id20,
    port: u16,
    stats: &TrackerCommsStats,
    started: bool,
) -> Url {
    let mut url = tracker.clone();
    let mut query = format!(
        "info_hash={}&peer_id={}&port={port}&uploaded={}&downloaded={}&left={}&compact=1&numwant=96",
        urlencoding::encode_binary(&hash.0),
        urlencoding::encode_binary(&peer.0),
        stats.uploaded_bytes,
        stats.downloaded_bytes,
        stats.get_left_to_download_bytes()
    );
    if started {
        query.push_str("&event=started");
    }
    if let Some(extra) = tracker.query() {
        query.push('&');
        query.push_str(extra);
    }
    url.set_query(Some(&query));
    url
}

// Do not propagate reqwest errors containing passkeys or tracker response text.
async fn announce(
    client: &reqwest::Client,
    url: Url,
) -> Option<(Duration, Vec<SocketAddr>)> {
    let mut response = client
        .get(url)
        .send()
        .await
        .ok()?;
    if !response
        .status()
        .is_success()
        || response
            .content_length()
            .is_some_and(|n| n > MAX_RESPONSE as u64)
    {
        return None;
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .ok()?
    {
        if chunk.len() > MAX_RESPONSE - body.len() {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    parse_response(&body)
}

fn parse_response(body: &[u8]) -> Option<(Duration, Vec<SocketAddr>)> {
    use BencodeValue::{Bytes, Dict, Integer, List};
    let Dict(fields) =
        librqbit_bencode::dyn_from_bytes::<&[u8]>(body.trim_ascii_end()).ok()?
    else {
        return None;
    };
    if fields.contains_key(b"failure reason".as_slice()) {
        return None;
    }
    let mut seconds = 30;
    for key in [b"interval".as_slice(), b"min interval"] {
        if let Some(Integer(n)) = fields.get(key) {
            seconds = seconds.max(*n);
        }
    }
    let mut result = Vec::new();
    for (key, width) in [(b"peers".as_slice(), 6), (b"peers6", 18)] {
        match fields.get(key) {
            Some(Bytes(bytes)) => {
                if !bytes
                    .len()
                    .is_multiple_of(width)
                {
                    return None;
                }
                for entry in bytes.chunks_exact(width) {
                    result.push(SocketAddr::from_slice(entry)?);
                }
            }
            Some(List(peers)) => {
                for peer in peers {
                    let Dict(peer) = peer else { continue };
                    let (Some(Bytes(ip)), Some(Integer(port))) =
                        (peer.get(b"ip".as_slice()), peer.get(b"port".as_slice()))
                    else {
                        continue;
                    };
                    if let (Some(ip), Ok(port)) = (
                        std::str::from_utf8(ip)
                            .ok()
                            .and_then(|s| {
                                s.parse()
                                    .ok()
                            }),
                        u16::try_from(*port),
                    ) {
                        result.push(SocketAddr::new(ip, port));
                    }
                }
            }
            None => {}
            _ => return None,
        }
    }
    Some((Duration::from_secs(seconds.min(86400) as u64), result))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_compact_dual_stack() {
        let mut body = b"d8:intervali50e12:min intervali80e5:peers6:\x01\x02\x03\x04\x1a\xe16:peers618:".to_vec();
        body.extend_from_slice(&std::net::Ipv6Addr::LOCALHOST.octets());
        body.extend_from_slice(b"\x01\xbbe");
        let (delay, peers) = parse_response(&body).unwrap();
        assert_eq!(delay.as_secs(), 80);
        assert_eq!(
            peers,
            [
                "1.2.3.4:6881"
                    .parse::<SocketAddr>()
                    .unwrap(),
                "[::1]:443"
                    .parse()
                    .unwrap()
            ]
        );
    }

    #[test]
    fn dictionary_and_malformed_responses() {
        let (_, peers) =
            parse_response(b"d5:peersld2:ip7:1.2.3.44:porti80eeee").unwrap();
        assert_eq!(
            peers,
            ["1.2.3.4:80"
                .parse::<SocketAddr>()
                .unwrap()]
        );
        assert!(parse_response(b"d5:peers0:e\r\n").is_some());
        assert!(parse_response(b"d5:peers0:eother").is_none());
        assert!(parse_response(b"d5:peers5:abcdee").is_none());
        assert!(parse_response(b"d14:failure reason3:bade").is_none());
    }

    #[test]
    fn announce_preserves_encoded_passkey_and_binary_ids() {
        let tracker = Url::parse("https://example.org/a?key=a%2Bb").unwrap();
        let url = announce_url(
            &tracker,
            Id20::new([255; 20]),
            Id20::new([0; 20]),
            6881,
            &TrackerCommsStats::default(),
            true,
        );
        let query = url
            .query()
            .unwrap();
        assert!(query.contains("info_hash=%FF%FF"));
        assert!(query.contains("peer_id=%00%00"));
        assert!(query.ends_with("&event=started&key=a%2Bb"));
    }

    #[tokio::test]
    async fn udp_only_receives_approved_numeric_endpoints() {
        let blocked = Url::parse("udp://10.1.2.3:9000").unwrap();
        assert!(
            udp_urls(&blocked)
                .await
                .unwrap()
                .is_empty()
        );
        let tracker = Url::parse("udp://1.2.3.4:9000/announce?token=secret").unwrap();
        assert_eq!(
            udp_urls(&tracker)
                .await
                .unwrap(),
            HashSet::from([Url::parse("udp://1.2.3.4:9000").unwrap()])
        );
    }

    #[test]
    fn reject_invalid_tracker_targets() {
        for raw in [
            "https://10.0.0.1/",
            "http://[fc00::1]/",
            "udp://example.org",
            "https://user@example.org/",
            "http://example.org:0/",
        ] {
            assert!(!valid_tracker(&Url::parse(raw).unwrap()));
        }
    }

    #[tokio::test]
    async fn udp_tracker_gets_native_identity_and_the_bound_peer_port() {
        let cancel = CancellationToken::new();
        let trackers = Trackers::new(cancel.clone(), 42421)
            .await
            .unwrap();
        let tracker = tokio::net::UdpSocket::bind("127.0.0.1:0")
            .await
            .unwrap();
        let url = Url::parse(&format!(
            "udp://{}/announce",
            tracker
                .local_addr()
                .unwrap()
        ))
        .unwrap();
        let hash = Id20::new([12; 20]);
        let swarm = Arc::new(
            Swarm::open(
                &[],
                Some(hash.0),
                1 << 20,
                seikai_stream::Policy::AttachedOnly,
            )
            .unwrap(),
        );
        let mut peers = trackers.peers(hash, &swarm, url);
        let serve = async {
            let mut buf = [0; 512];
            let (n, origin) = tracker
                .recv_from(&mut buf)
                .await
                .unwrap();
            assert_eq!(n, 16);
            assert_eq!(&buf[8..12], &[0; 4]);
            let mut reply = buf[8..16].to_vec();
            reply.extend_from_slice(&12345u64.to_be_bytes());
            tracker
                .send_to(&reply, origin)
                .await
                .unwrap();
            let (n, addr) = tracker
                .recv_from(&mut buf)
                .await
                .unwrap();
            assert_eq!(origin, addr);
            assert_eq!(n, 98);
            assert_eq!(&buf[..8], &12345u64.to_be_bytes());
            assert_eq!(&buf[8..12], &1u32.to_be_bytes());
            assert_eq!(&buf[16..36], &hash.0);
            assert_eq!(&buf[36..56], &swarm.peer_id());
            assert_eq!(&buf[96..98], &42421u16.to_be_bytes());
            let mut response = buf[8..16].to_vec();
            for stat in [60u32, 0, 1] {
                response.extend_from_slice(&stat.to_be_bytes());
            }
            response.extend_from_slice(&[127, 0, 0, 1, 0x1a, 0xe1]);
            tracker
                .send_to(&response, origin)
                .await
                .unwrap();
        };
        let (_, peer) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(serve, peers.next())
        })
        .await
        .expect("local UDP tracker timeout");
        assert_eq!(
            peer.unwrap(),
            "127.0.0.1:6881"
                .parse()
                .unwrap()
        );
        cancel.cancel();
    }
}
