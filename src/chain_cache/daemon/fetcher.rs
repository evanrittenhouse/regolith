use crate::error::Error;
use std::future::Future;
use std::path::PathBuf;

// tar path: TLS -> decompression -> tar parse -> (optional recompress) -> EROFS -> NVMe

pub trait ChainFetcher: Send + Sync + 'static {
    fn fetch_chain(
        &self,
        chain_id: &str,
    ) -> impl Future<Output = Result<Option<PathBuf>, Error>> + Send;
}

struct DockerFetcher;

impl ChainFetcher for DockerFetcher {
    fn fetch_chain(
        &self,
        chain_id: &str,
    ) -> impl Future<Output = Result<Option<PathBuf>, Error>> + Send {
        std::future::pending()
    }
}
