# Storage Layer - Shared pmem Pool with Offsets

General idea is to use a single shared pmem pool for EROFS files. Attach one large host file as /dev/pmem0 to every microVM. Your host daemon places ChainID EROFS slices at aligned offsets inside that file, and the guest creates dm-linear devices over /dev/pmem0 for the slices it needs (unlike loop, dm-linear preserves FS-DAX) and mounts each with -o dax=always. (**copied from `agy`**)
    • Caveat: any VM attached to /dev/pmem0 can read the raw bytes of the whole file, so only put shared/homogenous base layers in a common pool; keep anything tenant-private on a separate device.

## chain slice algorithm

TODO


# Snapshotter

the snapshotter relies on `ChainID` rather than individual layers. this is because the overlayfs changes from each layer can change depending on the previous layers.

the fundamental unit stored on the ublk device will be chain subsets. chain subsets should be initially evicted LRU-style, ref-counted to avoid bricking/slowing down I/O on existing containers. we can also weight evictions by chain length if we want to get fancy.

1. snapshotter asks host-side daemon, do you have these layers?
    - by keeping this request over VSOCK we can avoid the full-CPU freeze
1. daemon somehow sticks the chainID into the pool and returns the offsets/length 
1. snapshotter creates a R/O dm-linear device over /dev/pmem0 from those offsets, then `mount -t erofs -o ro,dax=always`. containerd sees this as the lower-layer 

snapshotter must ask for chainIDs over VSOCK


# Deprecated / Scratch

**deprecated**: the general idea is to have a `ublk` device on the host, mounted into each of the guest microVMs. the device will contain the most common/longest subsets of chains found on the node. our daemon, behind the device, will keep track of chain IDs (see open questions) and ensure that the bytes backing those IDs are kept on disk. by definition, more frequently used subsets will remain in host page cache. 

