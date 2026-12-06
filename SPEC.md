**problem**: running containres in microVMs means each guest has its own page cache and disk allocation. when containers share lots of layers, their page caches are bloated with identical bytes. additionally, their disks are bloated with additional bytes

surface:
1. host daemon for managing the pmem pool and fetching layers from cache
1. guest-side daemon for creating `dm-linear` devices over `/dev/pmem0` (need to look into this more)
    - this was sorta my idea - stick all EROFS images onto the drive at predefined offsets
1. probably a guest-side snapshotter for assmebling the shared subsets into the container on the guest

# storage layer

Single shared pmem pool: Attach one large host file as /dev/pmem0 to every microVM. Your host daemon places ChainID EROFS slices at aligned offsets inside that file, and the guest creates dm-linear devices over /dev/pmem0 for the slices it needs (unlike loop, dm-linear preserves FS-DAX) and mounts each with -o dax=always. (**copied from `agy`**)
    • Caveat: any VM attached to /dev/pmem0 can read the raw bytes of the whole file, so only put shared/homogenous base layers in a common pool; keep anything tenant-private on a separate device.

**deprecated**: the general idea is to have a `ublk` device on the host, mounted into each of the guest microVMs. the device will contain the most common/longest subsets of chains found on the node. our daemon, behind the device, will keep track of chain IDs (see open questions) and ensure that the bytes backing those IDs are kept on disk. by definition, more frequently used subsets will remain in host page cache. 

## container layers in the page cache

the snapshotter relies on `ChainID` rather than individual layers. this is because the overlayfs changes from each layer can change depending on the previous layers.

the fundamental unit stored on the ublk device will be chain subsets. chain subsets should be initially evicted LRU-style, ref-counted to avoid bricking/slowing down I/O on existing containers. we can also weight evictions by chain length if we want to get fancy.

# p2p caching between nodes

general idea is to RDMA node page caches so we can reuse chain subsets from other nodes. 

rendezvous hashing with node-name + the chainID subset to ensure that nodes get it consistently. 
    - need weighting against the node's resources
    - need (configurable) top-k caching to protect against node death

# code

this should remain as hypervisor-agnostic as possible so that we can 

# open questions

- [ ] how can we map guest-side container chain subsets to physical blocks on disk (in the ublk device)?
- [x] how can we do chainID subsets that don't start from base? e.g. L0..L3 can be cached, but what about L1..L4?
    -  A given layer’s Chain ID is computed based on the Chain ID of its predecessor layers and its own Diff ID; the only time a Diff ID and Chain ID are equal is for the first layer of an image. [karp]
- [ ] do we _need_ EROFS? what benefit does it actually give?
- [ ] page-faulting over DAX will freeze the full guest CPU during faults. RDMA ensures that isn't long if the node stays alive, but what do we do if the node fails?
    - background-loading onto the node means that we waste disk space
- [ ] cache eviction strategy
    - weighting? LRU? refcounting? will certainly need some form of lease for microVMs
    - ~~handling offsets could be a fucking pain. e.g., you evict a 10GB image and want to replace it with a 20GB image when the disk is full; that'll overlap/overwrite shit~~
        - `dm-linear` DOES NOT require a single contiguous range thankfully!
- [ ] fault tolerance
    - DAXing the node means that page cache accesses will freeze the whole CPU - **this must be fast**. if the node containing the RDMA target crashes, we're totally fucked
    - pull the layers onto two nodes, maybe? how could we coordinate access?
- [ ] is DAX actually best?
    - ublk + `O_DIRECT` on the guest side should write to host page caches, plus would get treated as async disk.
        - this leaves everything `anonymous` to the host, so it can't easily reclaim the memory. with DAX, the host can easily reclaim clean pages
        - skipping the page cache means every file I/O must be copied, since the guest has to interact with the "disk" (the host cache)
    - duplication??





[karp]: https://samuel.karp.dev/blog/2024/12/containerd-internals-images/
