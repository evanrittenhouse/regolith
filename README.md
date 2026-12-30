# Regolith

RL environments are very rarely compute-bound. You're typically waiting for inference, WebSearch tools, etc. Binpacking RL environments onto a node is therefore mainly bottlenecked on RAM and disk. 

A naive setup for running RL environments:
1. Each RL environment gets a microVM for full kernel isolation.
1. RL environments themselves are typically packaged as Dockerfiles. Container runtimes in the guests pull the Dockerfiles and set up the container.
1. The agent runs the task. and gets a score.

This setup is great for isolation, but leads to lots of wasted resources when handling containers with layers. Each guest gets its own data disk and its own RAM. Pulling containers in the guest means, by virtue of that same isolation, that we can't _share_ any container layers in the way we could running the containers natively on the host machine. 

`regolith` fixes that by sharing layers across microVMs on the machine, allowing you to binpack more concurrent RL environments and take full advantage of your VM-hours. Its primary use case is to help reduce RAM use across guests - a nice **secondary** benefit of using `regolith` is that images with cached layers pull much faster in the guests. 
 
## Benchmarks

As a naive benchmark, we keep starting and running TerminalBench containers until we observe our first OOMKill. All of the underlying Firecracker microVMs are in an 8GiB RAM cgroup. 

I didn't run the actual environments, just pulled some images down and ran this command:
```bash
crictl exec "$CTR" sh -c 'find /usr /lib -type f -exec cat {} + >/dev/null 2>&1 || true'
```

This ensures that we fault the files under `/usr` and `/lib` into the page cache. Once that's done, we measure anonymous RAM on the host, as well as the Firecracker crgoup's reported memory usage.


| Metric | `naive` (`overlayfs`) | `regolith` (matched `vm00`–`vm10`, `n=11`) | `regolith` (all `vm00`–`vm19`, `n=20`) |
|---|---:|---:|---:|
| **Max concurrent healthy microVMs** | **10** | — | **19** (**1.90x**) |
| **First OOM trigger** | `vm10` (`cobol-modernization`, `oom_kill=1`) | — | `vm19` (`dna-assembly`, `oom_kill=1`) |
| **Host `cgroup_cur` at 10 VMs (`vm09`)** | 8192.0 MiB | 7962.8 MiB | — |
| **Host `anon` RAM at 10 VMs (`vm09`)** | 7905.2 MiB (**790.5 MiB/VM**) | 4122.8 MiB (**412.3 MiB/VM**, **-47.8%**) | — |
| **Host `anon` RAM at max healthy VMs** | 7905.2 MiB (10 VMs, **790.5 MiB/VM**) | — | 7716.2 MiB (19 VMs, **406.1 MiB/VM**) |
| **Host `cgroup_peak`** | 8192.0 MiB | 8197.8 MiB | 8202.0 MiB |
| **Pull time — min** | 3.90 s | 1.80 s | 1.80 s |
| **Pull time — p50** | **11.43 s** | **13.98 s** | **10.95 s** |
| **Pull time — p90** | **17.46 s** | **23.06 s** | **52.92 s** |
| **Pull time — max** | 21.70 s | 36.63 s | 235.05 s (`vm17`) |


**NOTE**: p90 pull time is higher for `regolith` across all VMs. This is because the 18th and 19th tasks took 235 and 133 seconds respectively. Without those two, p90 pull time was 26.35 seconds.

## Settings and Usage 

### `erofs-host-daemon`

```text
--config <PATH>
    Path to a YAML DaemonSettings file. Configures `mkfserofs-image-method`
    (`TarStream`, `OciStream`, or `Lazy` with `node_id`, `cluster_id`,
    `listen_addr`, `peer_addr`, `seed_nodes`, and `transport: Grpc`) and
    `telemetry` (logging and `/metrics` server).

--pool <PATH>
    Path to the sparse virtio-pmem backing file.
    [default: /var/lib/erofs-layer-share/pool.img]

--pool-size-mib <MIB>
    Total size of the backing pool file in MiB (must be a multiple of 2 MiB).
    [default: 1024]

--work-dir <PATH>
    Scratch directory for transient OCI blob downloads and mkfs.erofs builds.
    [default: /var/lib/erofs-layer-share/work]

--pmem-id <ID>
    virtio-pmem device ID registered with Firecracker.
    [default: layers]

--vsock-port <PORT>
    Host-side vsock port for guest snapshotter control-plane connections.
    [default: 5252]

--admin-socket <PATH>
    Unix domain socket for the host Admin gRPC service (AttachVm / ReleaseVm).
    [default: /run/erofs-layer-share/admin.sock]

--vm <ID:API_SOCKET:VSOCK_UDS>
    Attach a Firecracker microVM at startup (repeatable).

--no-second-touch
    Use plain LRU eviction instead of Second-Touch LRU.
```

### `erofs-snapshotter`

```text
--socket <PATH>
    Unix domain socket served to containerd as a remote snapshotter.
    [default: /run/erofs-layer-share/snapshotter.sock]

--root <PATH>
    Guest root directory for lowerdir mounts and active overlay snapshots.

--pmem <PATH>
    Guest block device path for the shared virtio-pmem pool (e.g. /dev/pmem0).

--vsock-port <PORT>
    Host vsock port to connect to for control-plane RPCs.
    [default: 5252]

--control-socket <PATH>
    Connect to the host control plane over a Unix socket instead of vsock.
```

## Limitations

`regolith` doesn't help much layers with large sparse files. Due to limitations in the OCI spec (well, really, inconsistencies between TAR parsers), sparse files are not supported in the OCI spec. `regolith` doesn't aim to optimize multi-tenant or heterogenous workloads. 

`regolith` currently only supports Firecracker.

## Future Work 

I plan on looking at how to improve pull times further, but again, pull times are a secondary target. I'd also like to support more hypervisors/VMMs - PRs are welcome for that! Lastly, here are some performance optimizations that I'd like to tackle:

1. Persistent storage for the snapshotter
1. Content-addressable/block-based storage on the host. Storage is currently keyed off the OCI chain ID, which is essentially diffed against the previous chain. It would be much better if we could manage blocks across the different EROFS layers instead of at the chain level.
1. P2P caching for layers and/or blocks. This would also unlock lazy-loading since we could unpack the layer on pull, then cache the uncompressed+aligned blocks. There's no way to do DAX+zero-copy EROFS AFAICT

**NOTE**: this started as a learning project for me, but the benchmarks are promising and I hope that it can help some folks! It may not be ready for production yet.

## How It Works

The core idea is leveraging the host's page cache across all of the guests to access shared layers. There are two key components here:
1. A host-side daemon which manages a chain cache.
1. A guest-side snapshotter.

### Host Daemon

The host daemon acts as a server for the guest snapshotter. Fundamentally, it converts OCI layers into EROFS filesystem images. It writes these filesystem images to a sparse file, split into many "slabs"; slabs may be discontiguous for more efficient use of cache space. The daemon then keeps a cache of the chain ID and its corresponding slabs in the backing file. The cache is an LRU cache, and keeps 

The daemon exposes a gRPC server which contains two methods, `AttachVm` and `ReleaseVm`. The user should call the former before he or she boots a VM. This attaches the aforementioned sparse file to the guest in the form of a `virtio-pmem` device. `virtio-pmem` devices `mmap()` this backing file directly into guest RAM. 

When the guest makes a request for a chain, the daemon returns the cache entry that has the blocks in its backing file. 

### Guest Snapshotter

When typical containerized workloads attempt to pull an image (e.g., `docker pull`), the client, Docker in this case, requests the layers from containerd. These layers are typically TAR archives that are pulled down, unpacked in the guest, and then ran.

`regolith` has its own snapshotter which makes requests to the host daemon. The snapshotter then creates a `dm-linear` device out of those blocks (essentially merging the discontiguous ranges) and mounts that device as the lowerdir for the guest-side container.

Crucially, we mount the `dm-linear` device with `dax=always`. DAX skips the guest's page cache entirely (and is why we have to convert the OCI images to EROFS). Each guest uses the host's page cache rather than double-copying shared layers (in the host when it reads the layer from its backing file to respond, and in the guest when the memory is actually used). Leveraging the host's page cache also lets the host reclaim clean pages (as opposed to typically-opaque guest anonymous RAM, which can't be reclaimed).
