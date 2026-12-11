# gcache ↔ JuiceFS Contract

Single source of truth for the facts `pkg/gcache` depends on. If an upstream
sync changes any of these, the contract tests fail and only the bridge/wiring
needs a touch-up. Keep updated when contracts change.

Owner: ProjectInitiative fork. Last verified against upstream `f654a80c`.

## 1. Block key format

Produced by `pkg/chunk/cached_store.go` `rSlice.key()`:

* hash-prefix mode: `<id>_` + hex(murmur3 of `<id>_<indx>_<size>`) (via `utils.Hash`)
* plain mode: `<id>_<indx>_<size>`

Keys are simultaneously object-storage keys. gcache treats them as opaque
strings — placement hashes the string as-is.

## 2. Full-block Get signature

`cachedStore.load()` fetches objects ONLY in this shape:

```go
storage.Get(ctx, key, 0, -1, object.WithRequestID(&id), object.WithStorageClass(&sc))
```

`off == 0 && limit == -1` ⇒ full object ⇒ the only shape the client-side
decorator intercepts. Partial reads (`off>0` or `limit>0`) pass through
untouched (seekable fast path / range warmup semantics preserved).
`AttrGetter` options must be forwarded to the underlying Get on fall-through.

## 3. Compression round-trip (critical)

* `load()` receives **volume-format** bytes from `Get()` and decompresses
  itself via `store.compressor` (`pkg/compress`, selected by string:
  "zstd" / "lz4" / "none").
* Local cache files store **decompressed** bytes (`diskCache`).
* Therefore the peer wire ALWAYS carries volume-format bytes: the server
  reads decompressed bytes from its cache and re-compresses on serve when
  the volume uses compression (per-frame `algo` flag: WireRaw/WireCompressed).
* The client decorator never decompresses (it cannot know the decompressed
  size; `load()` does that internally) — it returns wire bytes as-is.
* For AI/training volumes created with `--compress none` (the common case)
  server re-compression cost is zero.

## 4. ServerSource interface (server side, via bridge)

The peer server needs exactly this from a mount's `*cachedStore` (adapters in
`pkg/chunk/gcache_bridge.go`; structural typing, no imports either way):

```go
type ServerSource interface {
    LoadCached(key string) (io.ReadCloser, error)          // os.ErrNotExist if absent
    FillFromStorage(ctx context.Context, key string) (io.ReadCloser, error)
    CompressAlgo() string                                   // "none"/"lz4"/"zstd"
    CompressBound(n int) int
    CompressPayload(dst, src []byte) (int, error)
}
```

Bridge maps: `bcache.load(key)` → LoadCached; load+cache variant of
`cachedStore.load()` → FillFromStorage; `store.compressor` passthrough for
the rest. NOTE: `ReadCloser` here is `chunk.ReadCloser` (pkg/chunk/cache_manager.go:255).

## 5. Membership registry integration point

* Registration happens after `metaCli.NewSession(true)` in `cmd/mount.go`
  (requires an open meta connection).
* Member uuid = gcache.NewUUID() (fresh per mount process, independent of
  meta session ids).
* Redis impl: per-group HASH `<prefix>gcache/<group>`, field = uuid, value =
  JSON `{uuid,addr,weight,version,ts}`; `EXPIRE` refreshed per heartbeat
  (10s interval, 90s TTL); `HGETALL` to list; ts-staleness backstop.
* tkv impl: keys `<prefix>gcache/<group>/<uuid>`; range scan to list;
  ts-based pruning.
* SQL impl (dbMeta: pgx / mysql / sqlite3): table `<tablePrefix>gcache_members`
  (default `jfs_gcache_members`), columns `group_name`/`uuid`/`addr`/`weight`/
  `version`/`ts`, PK (group_name, uuid). Created lazily via Sync2 on first
  Register/List (sync.Once per registry). Heartbeat upsert — `ON CONFLICT
  (group_name, uuid) DO UPDATE` for pgx/sqlite3, `ON DUPLICATE KEY UPDATE` for
  mysql. List = SELECT WHERE group_name AND ts fresh, ORDER BY uuid, plus a
  best-effort DELETE of stale rows (any group). Column is `group_name` (not
  `group` — reserved word in postgres/mysql). Redis impl unchanged; tkv is
  follow-up work.

## 6. Wire protocol (v1)

```
20-byte header, little-endian:
  magic 3 bytes 'G','C',1 | type u8 | algo u8 | xid u32 | klen u16 | plen u64
  type: 0x01 BLOCK_REQ, 0x02 BLOCK_RESP, 0x03 ERROR
  requests:   algo=0, klen>0, key follows, plen=0
  responses:  klen=0, payload follows; algo=WireRaw|WireCompressed
  ERROR:      plen=^uint64(0), klen>0, error string follows
```

Client may pipeline requests per connection; responses carry matching xid.
(Implementation note: current clients use one in-flight request per pooled
connection — xid stays 0; pipelining remains a valid future extension.)

### 6a. Ranged reads (fork extension, backward compatible)

```
type 0x06 RANGE_REQ: header plen=16; body = key (klen) || off u64 || len u64
response: standard BLOCK_RESP, algo=WireRaw, plen = bytes served
  payload = raw block bytes (decompressed, post-decrypt) at [off, off+len)
```

* The response is NOT volume-format for compressed volumes — it is the exact
  window the owner's local-cache `ReadAt` would return. Only new clients send
  0x06 and only they interpret the payload (the chunk-layer hook consumes it
  directly as file bytes; it never reaches `load()`).
* Old servers reject the unknown type (`sendError`+close). Clients memoize
  the rejection per peer for 5 minutes (`rangeNo` map) and fall back. Any
  plen != requested is a protocol error → fallback. No version bump needed;
  all pre-existing frames are byte-identical.
* Server-side validation: `off >= 0`, `0 < len <= maxRangePayload (4 MiB)`;
  the range is clamped to the key-embedded block size when parseable
  (`<id>_<indx>_<size>`, plain mode; hash-prefix keys carry no size and rely
  on the panic-guarded positional read in the bridge).
* Optional source extension (structural, ServeConn type-asserts):
  `RangeSource.LoadCachedRange(key string, off, limit int64) (io.ReadCloser, error)`
  — implemented by `GcacheBridge` via `cachedStore.loadCachedRange`
  (positional read from the local cache; NO whole-block read, NO decompress,
  NO re-compress). Owner miss ⇒ `FillFromStorage` (the designated-copy fill)
  then serve. Metrics: `remotecache_range_gets/_bytes/_errors`.
* Client eligibility: `--peer-range-read` + read ≤ blockSize/4; wired via
  `chunk.SetPeerRangeLoaderOnStore` (atomic loader on cachedStore); any
  failure falls through to the pre-existing seekable-range / full-block paths.
  Counters: `blockcache_peer_range_hits/_bytes`.

## 7. Failure semantics (enterprise parity)

* `--remote-timeout` per attempt (default 65s), one retry on transient errors.
* 31 consecutive failures → evict peer from consumer's local view:
  `remove peer %s after %d failures in a row`.
* Successful op re-adds: `add peer %s back after %s`.
* Any peer read failure ⇒ fall through to underlying object storage Get.

## 8. Metrics (Prometheus, enterprise-parity names)

* `juicefs_remotecache_gets`, `juicefs_remotecache_bytes` (counters)
* `juicefs_remotecache_errors` (counter)
* `juicefs_remotecache_durations` (histogram, seconds)
* `juicefs_peer_failures` (gauge vec by peer addr)

## 9. Flags added by this fork (cmd/mount.go)

`--cache-group` (strings slice), `--group-weight`, `--group-listen`,
`--group-advertise`, `--group-heartbeat`, `--remote-timeout`, `--no-sharing`,
`--fill-group-cache`, `--peer-range-read`, `--read-socket` (readsvc),
`--rdma-network`. Names mirror the enterprise command reference where they
overlap.

## 10. Committed Go signatures (both workers code against these EXACTLY)

```go
// pkg/gcache/manager.go (committed, compiling):
func NewUUID() string
func NewManager(cfg Config, reg Registry, src ServerSource) *Manager   // src may be nil
func (m *Manager) SetSource(src ServerSource)                          // two-phase init
func (m *Manager) Start(ctx context.Context) error
func (m *Manager) Stop()
func (m *Manager) Addr() string
func (m *Manager) UUID() string
func (m *Manager) Members(group string) []Member                       // excludes self
// Config: Groups []string, ListenAddr, AdvertiseAddr string, Weight int,
//         Heartbeat, RPCTimeout time.Duration, NoSharing, FillOnUpload bool

// pkg/gcache/server.go (stubs to REPLACE, signatures are locked):
func ServeConn(ctx context.Context, conn net.Conn, src ServerSource, timeout time.Duration)
func NewRingStorage(inner object.ObjectStorage, rc *RingClient, members func(group string) []Member, selfUUID string) object.ObjectStorage
func SetBlockSizeOnStorage(os object.ObjectStorage, n int64) // Get also engages on off==0 && limit==blockSize
// Member.Addrs: multi-rail endpoints; --group-advertise "ip1:p,ip2:p" + ListenAddr ":p" (wildcard). dialFailover tries each.
```

```go
// pkg/gcache/client.go (worker 1 creates; RingClient type must be:
type RingClient struct { /* fields free */ }
func NewRingClient(timeout time.Duration, maxFailures int) *RingClient
// Fetch(ctx context.Context, group, key string, members []Member) (io.ReadCloser, error)
// MarkSuccess(peer string)  // clears failure counter, logs add-back
// MarkFailure(peer string)  // increments; at maxFailures evicts + logs removal
```

Wiring shape for cmd/mount.go (worker 2, do not deviate):

```go
if groups := c.StringSlice("cache-group"); len(groups) > 0 {
    gcfg := gcache.Config{Groups: groups, ...}
    var src gcache.ServerSource
    bridge := chunk.NewGcacheBridge(store)   // store is chunk.ChunkStore; asserts internally
    src = bridge
    mgr := gcache.NewManager(gcfg, registry, nil)
    mgr.SetSource(src)
    rc := gcache.NewRingClient(gcfg.RPCTimeout, gcache.DefaultMaxFailures)
    blob = gcache.NewRingStorage(blob, rc, mgr.Members, mgr.UUID())
    // NOTE: blob wrap must happen BEFORE chunk.NewCachedStore(blob, ...)
    // but bridge needs store -> use SetSource AFTER NewCachedStore:
    //   1. mgr := gcache.NewManager(gcfg, registry, nil)
    //   2. blob = gcache.NewRingStorage(blob, rc, mgr.Members, mgr.UUID())
    //   3. store := chunk.NewCachedStore(blob, ...)
    //   4. mgr.SetSource(chunk.NewGcacheBridge(store))
    //   5. mgr.Start(ctx); defer mgr.Stop()
}
```

Build env: cgo deps require CC — run builds inside `nix-shell -p stdenv.cc`.

## 11. Contract tests

`pkg/gcache/contract_test.go` verifies: ObjectStorage interface shape (§2),
key format sample hash round-trip (§1), compressor string selection (§3),
ServerSource satisfiable by a test adapter (§4). Run before/after upstream
sync: `go test ./pkg/gcache/ -run TestContract`.

**Strict verification mode (opt-in):** `SetStrictRDMA(true)` forbids the TCP
fallback entirely — a member without `RdmaAddr` is an error, the RDMA retry
backoff is bypassed (every fetch attempts the endpoint), and enabling it
flushes the connection pool so previously pooled TCP connections are not
reused. Production clients default to strict OFF (normal fallback chain).

## 11. RDMA transport (enterprise 5.3 parity)

* Client: `Transport` interface (transport.go): `Dial(ctx, addr) (net.Conn, error)`
  + `Name() string`. TCP default; rsockets backend is build-tag gated
  (`-tags rdma`, rdma_rsocket.go: real librdmacm rsockets datapath with
  deadline support; without the tag `ErrRdmaUnsupported`). Tagged binaries
  require librdmacm.so.1 at load time; verify devices with `rping` first.
* Failover state machine (`dialFailover`): prefer `Member.RdmaAddr` unless in
  backoff; RDMA failure → TCP + 5m backoff (`rdmaRetryInterval` =
  IORPC_RDMA_RETRY_DURATION parity); success clears backoff (failback);
  TCP-only members never touch RDMA.
* Server: Manager dual-listens when `Config.RdmaNics` is set (TCP always +
  RDMA listener); startup RDMA failure is fatal (enterprise semantics, no
  silent fallback). Advertised via `Member.RdmaAddr` in the registry.
* Flag: `--rdma-network eth1:eth2` (NIC list; parseRdmaNics in cmd/).
* Wire protocol, frame loop, and ServeConn are transport-agnostic — a verbs
  (RC QP) transport later only implements Transport + a listener.

## 12. Strict one-copy sharded persistence + mid-stream recovery

* **Strict one-copy ownership**: only the block's rendezvous owner persists a
  copy in its local cache. Peer-fetched payloads (`payloadReader`,
  `peerReader`) and non-owner object-storage fallbacks (`noCacheReader`)
  carry a `NoLocalCache()` marker; `cachedStore.load` (pkg/chunk) skips
  `bcache.cache` for marked readers. The owner's own fill path
  (`fillFromStorage`, forceCache) is unaffected — it IS the persistent copy.
* **Mid-stream recovery**: `peerReader` tracks the expected payload length;
  if the peer stream breaks before plen bytes (peer timeout, eviction, TCP
  reset), the block is re-read once from object storage with the consumed
  prefix skipped. A second breakage surfaces `io.ErrUnexpectedEOF` (never a
  silent short read); `io.ReadFull` in `load` already rejects short reads.
* **Per-chunk deadlines (server)**: `writeResp`/push-reads refresh the socket
  deadline every `writeChunk` (512 KiB) instead of one absolute deadline
  spanning fill+compress+payload. The old absolute deadline aborted
  mid-payload whenever the owner's fill or a slow consumer exceeded
  `--remote-timeout` — the client saw a truncated stream ("unexpected EOF")
  and the read surfaced as EIO to the application.

## 13. Owner-directed fallback persistence (fresh/gcache-distributed-2026-12)

* **Problem**: with §12 alone, a full-block Get whose peer fetch fails falls
  back to object storage and persists nothing anywhere: the reader is marked
  NoLocalCache, and the owner only fills when a later request reaches it.
  Under a long cold read this left the group with ZERO persistent copies of
  a block that every member kept re-fetching (measured on the 4-node DGX
  ring: ~93% of miss bytes came from the object store, ~7 GiB from peers).
* **Fix**: the non-owner's fallback Get buffers the block (bounded by
  `maxBlockPayload` = 64 MiB, in practice ≤ blockSize) and fires a
  `RingClient.Push` to the block's rendezvous owner (fire-and-forget,
  deduped per key via `ringStorage.pushInFlight`). The owner's `StorePushed`
  persists the designated copy; the reader still does not cache. When the
  payload exceeds the wire limit, no push is attempted and the read streams
  exactly as before (buffered prefix + remainder, still NoLocalCache).
* **Degraded-read decision (owner unreachable)**: the fork FALLS BACK TO
  OBJECT STORAGE rather than failing the mount or returning EIO. Justified
  by CONTRACT.md §7 (enterprise parity: the client always stays
  serviceable) and the workload shape (a training/inference job with one
  dead member must keep running). Every fallback read still attempts the
  owner push, so when the owner rejoins (registry heartbeat), the next
  fallback read converges the group back to one persistent copy; while the
  owner is absent, reads remain correct but re-fetch from object storage.
  Empty member view (`len(members)==0`) or self-owned blocks keep the
  pre-existing behavior: read from object storage and cache locally
  (there is no owner to hold the single copy, so a reader-local copy is the
  only available persistence).
