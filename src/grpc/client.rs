use anyhow::{Context, Result};
use yellowstone_grpc_client::{GeyserGrpcClient, ClientTlsConfig};

pub struct GeyserClient {
    pub url: String,
    pub token: String,
}

impl GeyserClient {
    pub fn new(url: String, token: String) -> Self {
        Self { url, token }
    }

    pub async fn connect(&self) -> Result<GeyserGrpcClient<tonic::transport::Channel>> {
        let tls = ClientTlsConfig::new().with_native_roots();

        let client = GeyserGrpcClient::build_from_shared(self.url.clone())
            .context("invalid GRPC_URL")?
            .x_token(Some(self.token.clone()))
            .context("failed to set GRPC token")?
            .tls_config(tls)
            .context("failed to set tls config")?
            .connect()
            .await
            .context("failed to connect to geyser grpc")?;

        Ok(client)
    }
}
