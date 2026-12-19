//! Loopback-only magnet playback through the tracker, peer wire and HTTP body.
use super::{Arc, Duration, Id20, TorrentManager, TorrentSource};
use crate::stream::TrackerUrl;
use axum::{body::to_bytes, response::Response};
use http::{HeaderMap, header::RANGE};
use httpmock::MockServer;
use librqbit_bencode::BencodeValue::{Dict, Integer};
use sha1::{Digest, Sha1};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
};

const PIECE: usize = 16384;
const SUBTITLE: usize = 17;
const VIDEO: usize = 4 * PIECE - SUBTITLE;

// The video starts inside the subtitle's piece, forcing file-relative seeks
// to be translated into torrent-relative block requests.
fn metadata(data: &[u8]) -> Vec<u8> {
    let mut info = format!(
        "d5:filesld6:lengthi{SUBTITLE}e4:pathl5:x.srteed6:lengthi{VIDEO}e4:pathl5:x.mkveee\
         4:name3:box12:piece lengthi{PIECE}e6:pieces80:"
    ).into_bytes();
    for piece in data.chunks(PIECE) {
        info.extend_from_slice(&Sha1::digest(piece));
    }
    info.push(b'e');
    info
}

async fn send(socket: &mut TcpStream, payload: &[u8]) {
    socket
        .write_u32(payload.len() as u32)
        .await
        .unwrap();
    socket
        .write_all(payload)
        .await
        .unwrap();
}

async fn seed(listener: TcpListener, data: &[u8], info: &[u8], pending: &Notify) {
    let (mut socket, _) = listener
        .accept()
        .await
        .unwrap();
    let mut handshake = [0; 68];
    socket
        .read_exact(&mut handshake)
        .await
        .unwrap();
    assert_eq!(&handshake[28..48], &Sha1::digest(info)[..]);
    handshake[48..].fill(42);
    socket
        .write_all(&handshake)
        .await
        .unwrap();
    send(&mut socket, &[5, 0xf0]).await; // All four pieces
    let hello = format!(
        "\x14\0d1:md11:ut_metadatai3ee13:metadata_sizei{}ee",
        info.len()
    );
    send(&mut socket, hello.as_bytes()).await;
    send(&mut socket, &[1]).await; // Unchoke

    let mut extension = None;
    let mut served_metadata = false;
    let mut requested = Vec::new();
    loop {
        let size = socket
            .read_u32()
            .await
            .unwrap() as usize;
        assert!(size <= 32768);
        let mut msg = vec![0; size];
        socket
            .read_exact(&mut msg)
            .await
            .unwrap();
        match msg.as_slice() {
            [20, 0, hello @ ..] => {
                let Dict(fields) =
                    librqbit_bencode::dyn_from_bytes::<&[u8]>(hello).unwrap()
                else {
                    panic!("invalid extension handshake")
                };
                let Dict(map) = &fields[b"m".as_slice()] else {
                    panic!("missing extensions")
                };
                let Integer(id) = map[b"ut_metadata".as_slice()] else {
                    panic!("missing BEP 9")
                };
                extension = Some(u8::try_from(id).unwrap());
            }
            [20, 3, ..] => {
                assert!(!served_metadata, "metadata requested twice");
                served_metadata = true;
                let mut reply = vec![20, extension.unwrap()];
                reply.extend(
                    format!("d8:msg_typei1e5:piecei0e10:total_sizei{}ee", info.len())
                        .bytes(),
                );
                reply.extend_from_slice(info);
                send(&mut socket, &reply).await;
            }
            [6, ..] => {
                let index = u32::from_be_bytes(
                    msg[1..5]
                        .try_into()
                        .unwrap(),
                ) as usize;
                assert_eq!(&msg[5..], &[0, 0, 0, 0, 0, 0, 64, 0]);
                if requested.is_empty() {
                    assert_eq!(index, 3, "suffix read fetched earlier bytes");
                }
                requested.push(index);
                if index == 2 {
                    // Hold this request until the client disconnects.
                    pending.notify_one();
                    continue;
                }
                let mut reply = vec![7];
                reply.extend_from_slice(&msg[1..9]);
                reply.extend_from_slice(&data[index * PIECE..(index + 1) * PIECE]);
                send(&mut socket, &reply).await;
            }
            [8, 0, 0, 0, 2, ..] => {
                requested.sort_unstable();
                assert_eq!(requested, [0, 1, 2, 3]);
                return;
            }
            _ => {}
        }
    }
}

async fn range(
    manager: &Arc<TorrentManager>,
    source: &TorrentSource,
    value: &str,
) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(
        RANGE,
        value
            .parse()
            .unwrap(),
    );
    let response = source
        .serve_inner(manager, &headers)
        .await
        .unwrap();
    assert_eq!(response.status(), 206);
    response
}

#[tokio::test]
async fn magnet_seeks_share_one_peer_and_drop_cancels_pending_block() {
    tokio::time::timeout(Duration::from_secs(10), playback())
        .await
        .expect("local playback timed out");
}

async fn playback() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap();
    let port = listener
        .local_addr()
        .unwrap()
        .port();
    let mut reply = b"d5:peers6:\x7f\0\0\x01".to_vec();
    reply.extend_from_slice(&port.to_be_bytes());
    reply.push(b'e');
    let tracker = MockServer::start_async().await;
    let announce = tracker
        .mock_async(|when, then| {
            when.path("/announce");
            then.body(reply);
        })
        .await;
    let data: Vec<_> = (0..4 * PIECE)
        .map(|i| (i % 251) as u8)
        .collect();
    let info = metadata(&data);
    let source = TorrentSource {
        info_hash: Id20::new(Sha1::digest(&info).into()).as_string(),
        file_idx: None,
        file_hint: None,
        trackers: vec![TrackerUrl::try_new(tracker.url("/announce")).unwrap()],
    };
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
    let pending = Notify::new();
    let client = async {
        let tail = range(&manager, &source, "bytes=-31").await;
        assert_eq!(
            to_bytes(tail.into_body(), 31)
                .await
                .unwrap(),
            &data[data.len() - 31..]
        );

        let blocked = range(
            &manager,
            &source,
            &format!("bytes={}-{}", 2 * PIECE, 2 * PIECE + 7),
        )
        .await;
        pending
            .notified()
            .await;
        let cross = range(&manager, &source, "bytes=16360-16380").await;
        assert_eq!(
            to_bytes(cross.into_body(), 21)
                .await
                .unwrap(),
            &data[SUBTITLE + 16360..SUBTITLE + 16381]
        );

        let sub = TorrentSource {
            file_hint: Some("x.srt".into()),
            ..source.clone()
        };
        let subtitle = range(&manager, &sub, "bytes=0-16").await;
        assert_eq!(
            to_bytes(subtitle.into_body(), SUBTITLE)
                .await
                .unwrap(),
            &data[..SUBTITLE]
        );
        assert_eq!(manager.remove_unused(), 0);
        drop(blocked);
    };
    tokio::join!(seed(listener, &data, &info, &pending), client);
    assert_eq!(manager.remove_unused(), 1);
    announce
        .assert_async()
        .await;
    manager
        .shutdown()
        .await;
}
