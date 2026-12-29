use std::net::{IpAddr, Ipv4Addr, SocketAddr as StdSocketAddr};

use foundations::settings::net::SocketAddr;
use foundations::settings::settings;
use foundations::telemetry::settings::TelemetrySettings;

const DEFAULT_GOSSIP_PORT: u16 = 7280;
const DEFAULT_PEER_PORT: u16 = 7281;

#[settings(impl_default = false)]
#[derive(Default, PartialEq, Eq)]
pub enum MkfsErofsImageMethod {
    /// Stream layers directly from an OCI registry via `mkfs.erofs --oci`.
    #[serde(rename = "OciStream")]
    OciStream,
    /// Download layer blobs and pipe tar streams into `mkfs.erofs --tar=f`.
    #[default]
    #[serde(rename = "TarStream")]
    TarStream,
    /// Lazy-loads over a peer-to-peer cache.
    #[serde(rename = "Lazy")]
    Lazy(GossipSettings),
}

#[settings(impl_default = false)]
#[derive(Default, Copy, PartialEq, Eq)]
pub enum PeerTransportMethod {
    /// Stream EROFS layers over gRPC/TCP.
    #[default]
    #[serde(rename = "Grpc")]
    Grpc,
}

#[settings(impl_default = false)]
#[derive(PartialEq, Eq)]
pub struct GossipSettings {
    /// Unique identifier for this daemon node in the gossip cluster.
    pub node_id: String,
    /// Logical cluster name; only daemons sharing a `cluster_id` gossip together.
    pub cluster_id: String,
    /// UDP address this daemon binds and advertises for chitchat gossip.
    pub listen_addr: SocketAddr,
    /// Address this daemon binds and advertises for peer layer transfers.
    pub peer_addr: SocketAddr,
    /// Initial seed peer addresses (`host:port`) used to join the cluster.
    pub seed_nodes: Vec<String>,
    /// Transport protocol used for peer-to-peer layer transfers.
    pub transport: PeerTransportMethod,
}

impl Default for GossipSettings {
    fn default() -> Self {
        Self {
            node_id: String::new(),
            cluster_id: "regolith".to_owned(),
            listen_addr: StdSocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), DEFAULT_GOSSIP_PORT)
                .into(),
            peer_addr: StdSocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), DEFAULT_PEER_PORT)
                .into(),
            seed_nodes: Vec::new(),
            transport: PeerTransportMethod::default(),
        }
    }
}

#[settings]
pub struct DaemonSettings {
    /// Method used to invoke `mkfs.erofs` when building layer images.
    #[serde(rename = "mkfserofs-image-method")]
    pub mkfserofs_image_method: MkfsErofsImageMethod,
    /// Telemetry (logging, metrics, telemetry server) configuration.
    pub telemetry: TelemetrySettings,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_tar_stream() {
        let settings = DaemonSettings::default();
        assert_eq!(
            settings.mkfserofs_image_method,
            MkfsErofsImageMethod::TarStream
        );
    }

    #[test]
    fn parses_mkfserofs_image_method_from_yaml() {
        let oci: DaemonSettings =
            foundations::settings::from_yaml_str("mkfserofs-image-method: OciStream").unwrap();
        assert_eq!(oci.mkfserofs_image_method, MkfsErofsImageMethod::OciStream);

        let tar: DaemonSettings =
            foundations::settings::from_yaml_str("mkfserofs-image-method: TarStream").unwrap();
        assert_eq!(tar.mkfserofs_image_method, MkfsErofsImageMethod::TarStream);

        let lazy: DaemonSettings = foundations::settings::from_yaml_str(
            r#"
mkfserofs-image-method:
  Lazy:
    node_id: node-1
    cluster_id: prod
    listen_addr: 10.0.0.2:7300
    peer_addr: 10.0.0.2:7301
    seed_nodes:
      - 10.0.0.1:7300
"#,
        )
        .unwrap();
        assert_eq!(
            lazy.mkfserofs_image_method,
            MkfsErofsImageMethod::Lazy(GossipSettings {
                node_id: "node-1".into(),
                cluster_id: "prod".into(),
                listen_addr: "10.0.0.2:7300".parse::<StdSocketAddr>().unwrap().into(),
                peer_addr: "10.0.0.2:7301".parse::<StdSocketAddr>().unwrap().into(),
                seed_nodes: vec!["10.0.0.1:7300".into()],
                transport: PeerTransportMethod::Grpc,
            })
        );

        let empty: DaemonSettings = foundations::settings::from_yaml_str("{}").unwrap();
        assert_eq!(
            empty.mkfserofs_image_method,
            MkfsErofsImageMethod::TarStream
        );
    }
}
