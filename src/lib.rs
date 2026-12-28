//! Node-side shared EROFS `virtio-pmem` and control-plane `virtio-vsock` integration for
//! Firecracker microVMs.

pub mod chain_cache;
pub mod error;
pub mod snapshotter;
pub mod vmm_client;

pub use chain_cache::{
    Admin, AdminClient, AdminService, AttachVmRequest, AttachVmResponse, CachePolicy, ChainFetcher,
    DaemonSettings, GossipSettings, GrpcPeerServer, GrpcPeerTransport, HostDaemon, LruCache,
    MkfsErofsImageMethod, PMEM_ALIGN_BYTES, PeerFetcher, PeerGossip, PeerNode, PeerTransport,
    PeerTransportMethod, PmemPool, ReleaseVmRequest, ReleaseVmResponse, SLAB_SIZE_BYTES,
    SecondTouchLru, SharedPmem, UpstreamFetcher, VmControlServer, VmType,
};
pub use error::Error;
pub use snapshotter::{
    AcquireChainLeaseRequest, AcquireChainLeaseResponse, ChainLease, ControlPlaneClient,
    DmLinearDevice, LinearSegment, OciLayerSource, RegolithSnapshotter, ReleaseChainLeaseRequest,
    ReleaseChainLeaseResponse, vsock_host_socket_path,
};
pub use vmm_client::{MIN_GUEST_CID, VsockDevice};
