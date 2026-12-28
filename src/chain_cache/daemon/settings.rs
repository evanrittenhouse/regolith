use std::net::{IpAddr, Ipv4Addr, SocketAddr as StdSocketAddr};

use foundations::settings::net::SocketAddr;
use foundations::settings::settings;

const DEFAULT_GOSSIP_PORT: u16 = 7280;

#[settings(impl_default = false)]
#[derive(Default, Copy, PartialEq, Eq)]
pub enum MkfsErofsImageMethod {
    /// Stream layers directly from an OCI registry via `mkfs.erofs --oci`.
    #[serde(rename = "OciStream")]
    OciStream,
    /// Download layer blobs and pipe tar streams into `mkfs.erofs --tar=f`.
    #[default]
    #[serde(rename = "TarStream")]
    TarStream,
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
    /// Initial seed peer addresses (`host:port`) used to join the cluster.
    pub seed_nodes: Vec<String>,
}

impl Default for GossipSettings {
    fn default() -> Self {
        Self {
            node_id: String::new(),
            cluster_id: "regolith".to_owned(),
            listen_addr: StdSocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), DEFAULT_GOSSIP_PORT)
                .into(),
            seed_nodes: Vec::new(),
        }
    }
}

#[settings]
#[derive(PartialEq, Eq)]
pub struct DaemonSettings {
    /// Method used to invoke `mkfs.erofs` when building layer images.
    #[serde(rename = "mkfserofs-image-method")]
    pub mkfserofs_image_method: MkfsErofsImageMethod,
    /// Cluster membership gossip configuration.
    pub gossip: GossipSettings,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_tar_stream_and_localhost_gossip() {
        let settings = DaemonSettings::default();
        assert_eq!(
            settings.mkfserofs_image_method,
            MkfsErofsImageMethod::TarStream
        );
        assert_eq!(settings.gossip.cluster_id, "regolith");
        assert_eq!(
            StdSocketAddr::from(settings.gossip.listen_addr),
            "127.0.0.1:7280".parse::<StdSocketAddr>().unwrap()
        );
        assert!(settings.gossip.seed_nodes.is_empty());
    }

    #[test]
    fn parses_mkfserofs_image_method_and_gossip_from_yaml() {
        let oci: DaemonSettings = foundations::settings::from_yaml_str(
            r#"
mkfserofs-image-method: OciStream
gossip:
  node_id: node-1
  cluster_id: prod
  listen_addr: 10.0.0.2:7300
  seed_nodes:
    - 10.0.0.1:7300
"#,
        )
        .unwrap();
        assert_eq!(oci.mkfserofs_image_method, MkfsErofsImageMethod::OciStream);
        assert_eq!(oci.gossip.node_id, "node-1");
        assert_eq!(oci.gossip.cluster_id, "prod");
        assert_eq!(
            StdSocketAddr::from(oci.gossip.listen_addr),
            "10.0.0.2:7300".parse::<StdSocketAddr>().unwrap()
        );
        assert_eq!(oci.gossip.seed_nodes, vec!["10.0.0.1:7300"]);

        let tar: DaemonSettings =
            foundations::settings::from_yaml_str("mkfserofs-image-method: TarStream").unwrap();
        assert_eq!(tar.mkfserofs_image_method, MkfsErofsImageMethod::TarStream);

        let empty: DaemonSettings = foundations::settings::from_yaml_str("{}").unwrap();
        assert_eq!(
            empty.mkfserofs_image_method,
            MkfsErofsImageMethod::TarStream
        );
        assert_eq!(
            StdSocketAddr::from(empty.gossip.listen_addr),
            "127.0.0.1:7280".parse::<StdSocketAddr>().unwrap()
        );
    }
}
