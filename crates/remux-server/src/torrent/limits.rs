//! Upload credit is shared by all native swarms. A positive download limit
//! applies to the peer sockets, including speculative reads and verification
//! overhead. The normal unlimited path hands the connected socket straight
//! to the native engine.
use std::{io, net::Ipv4Addr, sync::Arc, time::Duration};

use seikai_stream::{Swarm, UploadBudget};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Mutex,
    task::JoinSet,
    time::Instant,
};

#[derive(Clone, Default)]
pub(super) struct Limits {
    rates: (u64, u64),
    upload: Option<UploadBudget>,
    download: Option<Arc<Download>>,
}

fn bytes_per_second(kbps: i64) -> u64 {
    (kbps.max(0) as u64).saturating_mul(1024)
}

impl Limits {
    pub(super) fn update(&mut self, upload: i64, download: i64) -> bool {
        let up = bytes_per_second(upload);
        let down = bytes_per_second(download);
        if self.rates == (up, down) {
            return false;
        }
        self.rates = (up, down);
        self.upload =
            (up != 0).then(|| UploadBudget::new(u64::MAX, up).expect("nonzero budget"));
        self.download = (down != 0).then(|| {
            Arc::new(Download {
                bytes_per_second: down,
                next: Mutex::new(Instant::now()),
            })
        });
        true
    }

    pub(super) fn configure(&self, swarm: &Swarm) -> io::Result<()> {
        swarm.set_upload_budget(
            self.upload
                .as_ref(),
        )
    }

    pub(super) async fn attach(
        &self,
        swarm: &Swarm,
        socket: TcpStream,
        bridges: &mut JoinSet<()>,
    ) -> io::Result<()> {
        socket.set_nodelay(true)?;
        let Some(budget) = self
            .download
            .clone()
        else {
            return swarm.attach(socket.into_std()?);
        };

        // Give the native worker the same TCP interface even when the host
        // needs to pace incoming traffic. Accept only the paired endpoint.
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let local = TcpStream::connect(listener.local_addr()?).await?;
        let (forwarder, peer) = listener
            .accept()
            .await?;
        if peer != local.local_addr()? {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        forwarder.set_nodelay(true)?;
        swarm.attach(local.into_std()?)?;
        bridges.spawn(async move {
            let (mut from_peer, mut to_peer) = socket.into_split();
            let (mut from_native, mut to_native) = forwarder.into_split();
            tokio::select! {
                _ = tokio::io::copy(&mut from_native, &mut to_peer) => {}
                _ = async {
                    let size = (budget.bytes_per_second / 32).clamp(32, 16 << 10) as usize;
                    let mut buf = vec![0; size];
                    loop {
                        let n = from_peer.read(&mut buf).await?;
                        if n == 0 { return Ok::<(), io::Error>(()); }
                        budget.acquire(n).await;
                        to_native.write_all(&buf[..n]).await?;
                    }
                } => {}
            }
        });
        Ok(())
    }
}

struct Download {
    bytes_per_second: u64,
    next: Mutex<Instant>,
}

impl Download {
    async fn acquire(&self, bytes: usize) {
        // Queue fairly. A disconnected reader forfeits no future time.
        let mut next = self
            .next
            .lock()
            .await;
        if *next > Instant::now() {
            tokio::time::sleep_until(*next).await;
        }
        // Keep at most 5 ms of credit when timers wake late. Resetting to
        // now per chunk would penalize high rates by an entire timer tick.
        *next = (*next).max(Instant::now() - Duration::from_millis(5))
            + Duration::from_secs_f64(bytes as f64 / self.bytes_per_second as f64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn live_settings_share_one_budget_across_swarms() {
        let mut limits = Limits::default();
        assert!(!limits.update(0, -1));
        assert!(
            limits
                .upload
                .is_none()
                && limits
                    .download
                    .is_none()
        );
        assert!(limits.update(32, 64));
        assert!(!limits.update(32, 64));
        let other = limits.clone();
        let first = limits
            .download
            .as_ref()
            .unwrap();
        let second = other
            .download
            .as_ref()
            .unwrap();
        assert!(Arc::ptr_eq(first, second));
        first
            .acquire(8192)
            .await;
        let reserved = *first
            .next
            .lock()
            .await;
        second
            .acquire(1)
            .await;
        assert!(Instant::now() >= reserved);
        assert!(limits.update(0, 0));
        assert!(
            limits
                .upload
                .is_none()
                && limits
                    .download
                    .is_none()
        );
    }
}
