use std::{
    io,
    sync::Arc,
    time::{Duration, Instant},
};

use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
};

#[cfg(unix)]
use {
    tokio::net::{UnixListener, UnixStream},
    std::os::unix::fs::PermissionsExt,
};

use tokio_util::codec::{Framed, LengthDelimitedCodec};
use futures::{SinkExt, StreamExt};

use rkyv::{Archive, Deserialize, Serialize};
use bytecheck::CheckBytes;

pub const IPC_SCHEMA_VERSION: u32 = 1;
const MAX_FRAME_SIZE: usize = 2048; // Hard limit to prevent OOM/DOS

/// =======================
/// Core Zero-Copy Schema
/// =======================

// ⚠️ archive_copy: DO NOT add non-Copy fields (String, Vec, Box, etc.)
// Breaking this rule will cause Undefined Behavior (UB) at runtime.
#[derive(Archive, Serialize, Deserialize, Debug)]
#[archive_copy] 
#[archive(check_bytes)]
pub struct Envelope {
    pub v: u32,
    pub id: u64,
    pub ttl_ms: u32,
    /// Relative to process start; wraps every ~49 days.
    pub sent_at_ms: u32,
    pub payload: Payload,
}

#[derive(Archive, Serialize, Deserialize, Debug)]
#[archive(check_bytes)]
pub enum Payload {
    Ping(u64),
    Opportunity(Opportunity),
    Ack(Ack),
    Error(ErrorMsg),
}

#[derive(Archive, Serialize, Deserialize, Debug)]
#[archive(check_bytes)]
pub struct Opportunity {
    pub strategy: Strategy,
    pub dex: Dex,
    pub mint: [u8; 32],
    pub min_liquidity_lamports: u64,
    pub max_slippage_bps: u32,
    pub max_delay_ms: u32,
    pub suggested_size_lamports: Option<u64>,
}

#[derive(Archive, Serialize, Deserialize, Debug, Clone)]
#[archive(check_bytes)]
pub struct Ack {
    pub request_id: u64,
    pub accepted: bool,
    pub reason: Option<AckReason>,
}

#[derive(Archive, Serialize, Deserialize, Debug)]
#[archive(check_bytes)]
pub struct ErrorMsg {
    pub request_id: Option<u64>,
    pub message: u32, 
}

#[derive(Archive, Serialize, Deserialize, Debug, Clone, Copy)]
#[archive(check_bytes)]
pub enum AckReason { Stale, Rejected, Accepted, Overloaded }

#[derive(Archive, Serialize, Deserialize, Debug, Clone, Copy)]
#[archive(check_bytes)]
pub enum Strategy { RaydiumPoolSnipe }

#[derive(Archive, Serialize, Deserialize, Debug, Clone, Copy)]
#[archive(check_bytes)]
pub enum Dex { Raydium, Orca, Meteora, Pumpfun }

/// =======================
/// Server & Transport
/// =======================

#[derive(Clone)]
pub enum IpcEndpoint {
    Tcp(String),
    #[cfg(unix)]
    Uds(String),
}

pub async fn run_ipc_server<F, Fut>(
    endpoint: IpcEndpoint,
    max_concurrency: usize,
    handler: F,
) -> io::Result<()>
where
    F: Fn(&ArchivedEnvelope) -> Fut + Send + Sync + Clone + 'static,
    Fut: std::future::Future<Output = Ack> + Send,
{
    let semaphore = Arc::new(Semaphore::new(max_concurrency));
    let start = Instant::now();

    match endpoint {
        IpcEndpoint::Tcp(addr) => {
            let listener = TcpListener::bind(addr).await?;
            loop {
                let (stream, _) = listener.accept().await?;
                let _ = stream.set_nodelay(true); 
                spawn_stream(stream, handler.clone(), semaphore.clone(), start);
            }
        }
        #[cfg(unix)]
        IpcEndpoint::Uds(path) => {
            let _ = std::fs::remove_file(&path);
            let listener = UnixListener::bind(&path)?;
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o660));
            loop {
                let (stream, _) = listener.accept().await?;
                spawn_stream(stream, handler.clone(), semaphore.clone(), start);
            }
        }
    }
}

fn spawn_stream<S, F, Fut>(
    stream: S,
    handler: F,
    semaphore: Arc<Semaphore>,
    start: Instant,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    F: Fn(&ArchivedEnvelope) -> Fut + Send + Sync + Clone + 'static,
    Fut: std::future::Future<Output = Ack> + Send,
{
    tokio::spawn(async move {
        // Option A: Immediate drop on saturation for pure HFT performance.
        let _permit = match semaphore.try_acquire() {
            Ok(p) => p,
            Err(_) => return, 
        };

        if let Err(_e) = handle_stream(stream, handler, start).await {
            // Hot path: use tracing/logging here if needed.
        }
    });
}

async fn handle_stream<S, F, Fut>(
    stream: S,
    handler: F,
    start: Instant,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
    F: Fn(&ArchivedEnvelope) -> Fut + Send + Sync + Clone,
    Fut: std::future::Future<Output = Ack> + Send,
{
    let mut codec = LengthDelimitedCodec::builder()
        .max_frame_length(MAX_FRAME_SIZE)
        .new_codec();
    
    let mut framed = Framed::new(stream, codec);

    while let Some(frame) = framed.next().await {
        let bytes = frame?;

        let archived = rkyv::check_archived_root::<Envelope>(&bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "corrupt IPC frame"))?;

        let now_ms = start.elapsed().as_millis() as u32;
        if now_ms.saturating_sub(archived.sent_at_ms) > archived.ttl_ms {
            send_ack(&mut framed, archived.id, false, Some(AckReason::Stale)).await?;
            continue;
        }

        let ack = (handler)(archived).await;
        send_ack(&mut framed, ack.request_id, ack.accepted, ack.reason).await?;
    }
    Ok(())
}

async fn send_ack<S>(
    framed: &mut Framed<S, LengthDelimitedCodec>,
    request_id: u64,
    accepted: bool,
    reason: Option<AckReason>,
) -> io::Result<()>
where S: AsyncRead + AsyncWrite + Unpin {
    let env = Envelope {
        v: IPC_SCHEMA_VERSION,
        id: request_id,
        ttl_ms: 1000,
        // sent_at_ms unused for responses
        sent_at_ms: 0,
        payload: Payload::Ack(Ack { request_id, accepted, reason }),
    };

    let bytes = rkyv::to_bytes::<_, 128>(&env)
        .map_err(|_| io::Error::new(io::ErrorKind::Other, "Encode fail"))?;

    framed.send(bytes.into()).await
}