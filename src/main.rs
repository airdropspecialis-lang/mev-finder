use anyhow::{Context, Result};
use log::{info, warn, error};
use std::{env, time::Duration};
use tokio::{
    net::TcpStream,
    sync::mpsc,
    time::sleep,
    io::AsyncWriteExt,
};
use tokio_util::sync::CancellationToken;

use solana_sdk::{native_mint, pubkey::Pubkey};

use futures::StreamExt;
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient};
use yellowstone_grpc_proto::geyser::{
    subscribe_update::UpdateOneof,
    SubscribeRequest,
    SubscribeRequestPing,
};

mod filter;
mod ipc;

use crate::filter::{self, TargetDex};
use crate::ipc::{Envelope, Payload, Opportunity, Dex, Strategy};

#[derive(Clone)]
struct Cfg {
    grpc_url: String,
    grpc_token: String,
    titan_host: String,
    titan_port: u16,
}

fn load_cfg() -> Result<Cfg> {
    dotenvy::dotenv().ok();

    Ok(Cfg {
        grpc_url: env::var("GRPC_URL").context("GRPC_URL missing")?,
        grpc_token: env::var("GRPC_TOKEN").context("GRPC_TOKEN missing")?,
        titan_host: env::var("IPC_HOST").unwrap_or_else(|_| "127.0.0.1".to_string()),
        titan_port: env::var("IPC_PORT")
            .unwrap_or_else(|_| "9000".to_string())
            .parse()
            .context("invalid IPC_PORT")?,
    })
}

/// ---------------- IPC SENDER ----------------

async fn titan_sender(
    cfg: Cfg,
    mut rx: mpsc::Receiver<Envelope>,
    shutdown: CancellationToken,
) -> Result<()> {
    let mut stream: Option<TcpStream> = None;

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                info!("ipc sender stopped");
                return Ok(());
            }

            msg = rx.recv() => {
                let Some(env) = msg else { return Ok(()); };

                if stream.is_none() {
                    let addr = format!("{}:{}", cfg.titan_host, cfg.titan_port);
                    match TcpStream::connect(&addr).await {
                        Ok(s) => {
                            info!("connected to titan ipc {}", addr);
                            stream = Some(s);
                        }
                        Err(e) => {
                            warn!("ipc connect failed: {e}, retrying...");
                            sleep(Duration::from_secs(1)).await;
                            continue;
                        }
                    }
                }

                if let Some(s) = stream.as_mut() {
                    let mut bytes = serde_json::to_vec(&env)?;
                    bytes.push(b'\n');

                    if let Err(e) = s.write_all(&bytes).await {
                        warn!("ipc send failed: {e}");
                        stream = None;
                    }
                }
            }
        }
    }
}

/// ---------------- GRPC LOOP ----------------

async fn run_grpc(
    cfg: Cfg,
    tx_ipc: mpsc::Sender<Envelope>,
    shutdown: CancellationToken,
) -> Result<()> {
    let wsol = native_mint::id().to_bytes(); // ONE TIME

    loop {
        info!("grpc connecting → {}", cfg.grpc_url);

        let mut builder = GeyserGrpcClient::build_from_shared(cfg.grpc_url.clone())
            .context("invalid GRPC_URL")?;

        if cfg.grpc_url.starts_with("https://") {
            builder = builder
                .tls_config(ClientTlsConfig::new())
                .context("tls config failed")?;
        }

        let mut client = builder
            .x_token(Some(cfg.grpc_token.clone()))
            .context("x-token failed")?
            .connect()
            .await
            .context("grpc connect failed")?;

        let (mut sub_tx, mut stream) = client.subscribe().await?;

        sub_tx.send(SubscribeRequest {
            transactions: filter::raydium_transaction_filters(),
            ping: Some(SubscribeRequestPing { id: 1 }),
            ..Default::default()
        }).await?;

        info!("grpc subscribed");

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),

                msg = stream.next() => {
                    let update = match msg {
                        Some(Ok(u)) => u,
                        Some(Err(e)) => {
                            warn!("grpc stream error: {e}");
                            break;
                        }
                        None => break,
                    };

                    let oneof = match update.update_oneof {
                        Some(u) => u,
                        None => continue,
                    };

                    let UpdateOneof::Transaction(tx_update) = oneof else { continue };

                    let Some(dex) = filter::verify_opportunity(&tx_update) else { continue };

                    let tx_info = match tx_update.transaction.as_ref() {
                        Some(t) => t,
                        None => continue,
                    };

                    let msg_inner = match tx_info.transaction.as_ref().and_then(|t| t.message.as_ref()) {
                        Some(m) => m,
                        None => continue,
                    };

                    if msg_inner.account_keys.len() <= 9 {
                        continue;
                    }

                    let mint_a: [u8;32] = msg_inner.account_keys[8].clone().try_into().unwrap_or([0;32]);
                    let mint_b: [u8;32] = msg_inner.account_keys[9].clone().try_into().unwrap_or([0;32]);

                    let target_mint = if mint_a == wsol {
                        mint_b
                    } else if mint_b == wsol {
                        mint_a
                    } else {
                        continue;
                    };

                    if target_mint == [0;32] {
                        continue;
                    }

                    let env = Envelope {
                        payload: Payload::Opportunity(Opportunity {
                            strategy: Strategy::RaydiumPoolSnipe,
                            dex: match dex {
                                TargetDex::Raydium => Dex::Raydium,
                                TargetDex::PumpFun => Dex::PumpFun,
                            },
                            mint: target_mint,
                        }),
                    };

                    if tx_ipc.send(env).await.is_ok() {
                        info!("🔥 OPPORTUNITY {}", Pubkey::new_from_array(target_mint));
                    }
                }
            }
        }

        sleep(Duration::from_secs(1)).await;
    }
}

/// ---------------- MAIN ----------------

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    env_logger::init();
    let cfg = load_cfg()?;

    info!("mev_finder started");
    info!("grpc_url={}", cfg.grpc_url);
    info!("ipc={}{}", cfg.titan_host, cfg.titan_port);

    let shutdown = CancellationToken::new();
    let (tx, rx) = mpsc::channel::<Envelope>(1024);

    {
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            shutdown.cancel();
        });
    }

    {
        let cfg2 = cfg.clone();
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            if let Err(e) = titan_sender(cfg2, rx, shutdown).await {
                error!("ipc sender failed: {e:#}");
            }
        });
    }

    run_grpc(cfg, tx, shutdown).await
}
