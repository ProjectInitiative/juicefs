# Local JuiceFS `gcache` Integration Testing

Two local paths exercise a real 3-node distributed `gcache` ring backed by PostgreSQL + S3 before shipping an image to the cluster.

## 1. Declarative NixOS multi-VM suite (recommended)

Modeled on `jit-auth`'s `runNixOSTest` harness: spins up 4 isolated NixOS VMs on a virtual LAN (`infra` running PostgreSQL + Garage 2.6 S3 with bucket `jfs-gcache-test`, matching prod — plus `node1`/`node2`/`node3` each running `juicefs mount --cache-group=test-ring`).

*(Using Garage instead of MinIO also avoids `minio`'s insecure-package mark in `nixos-unstable`.)*

- Flake: `flake.nix`
- Test: `nix/tests/gcache-vm-integration.nix`

Run on any NixOS/Linux host with KVM (use `path:.#...` while iterating on uncommitted files):

- Check flake evaluation: `nix flake check --no-build path:.`
- Run the full 4-VM integration test on `aarch64-linux` (e.g. `surface-ultra`): `nix build -L path:.#checks.aarch64-linux.gcache-vm-integration`
- Run the full 4-VM integration test on `x86_64-linux`: `nix build -L path:.#checks.x86_64-linux.gcache-vm-integration`
- Build the `juicefs` binary (with `-tags rdma`): `nix build path:.#juicefs`

*(Note: replace `path:.` with `.` once changes are committed. `flake.nix` ships `vendorHash = pkgs.lib.fakeHash;` on first commit — replace it with the hash printed by `nix build path:.#juicefs` once.)*

### What it verifies
1. **Legacy 7-column `jfs_gcache_members` migration on real PostgreSQL**: seeds the pre-RDMA schema + row before starting `node1`, asserts `Sync2` adds `rdma_addr` and `rdma_addrs` with the legacy row preserved.
2. **Membership convergence**: asserts all 3 nodes register live rows in `jfs_gcache_members` (and checks `rdma_addr` population if `rdma_rxe` is available).
3. **`CsExtend` boundary SHA-256 integrity**: writes `131072` (`0x20000`), `704512`, `786432`, `840640`, and `6 MiB` files on `node1`, drops page caches on `node2`/`node3`, verifies exact SHA-256 match and clean logs (`0` `unexpected EOF`, `0` `NewOffPage(0)`, `0` `panic:`).
4. **Peer failure & rejoin**: stops `node2`, confirms `node1`/`node3` keep reading cleanly, restarts `node2`, confirms rejoin and intact reads.

## 2. Fast single-host / Docker script

For quick iteration with a prebuilt `./juicefs` binary (`nix shell nixpkgs#gcc -c go build .`) and `psql` in `PATH` (e.g. inside `nix develop` or `nix shell nixpkgs#postgresql`). By default the script starts ephemeral PostgreSQL 16 + Garage 2.6 (`dxflrs/garage:v2.6.0`, matching `flake.nix` and prod parity); pass `--s3-backend minio` (or `S3_BACKEND=minio`) to use MinIO instead.

- Ephemeral Docker Postgres + Garage 2.6: `./integration/gcache_local_test.sh --juicefs ./juicefs`
- Ephemeral Docker Postgres + MinIO: `./integration/gcache_local_test.sh --s3-backend minio --juicefs ./juicefs`
- With optional Soft-RoCE probe: `./integration/gcache_local_test.sh --rxe --juicefs ./juicefs`
- With explicit RDMA NIC (asserts `rdma_addr` in `jfs_gcache_members`): `RDMA_NIC=eth0 ./integration/gcache_local_test.sh --rxe --juicefs ./juicefs`
- Against existing Postgres + S3 (CI / devShell): `PG_DSN=postgres://... S3_ENDPOINT=http://127.0.0.1:3900 S3_BUCKET=jfs-gcache-test S3_ACCESS_KEY=... S3_SECRET_KEY=... ./integration/gcache_local_test.sh --juicefs ./juicefs`

In addition to SHA-256 checks across all `CsExtend` boundary sizes, the script verifies `legacy-seed` row survival after `Sync2`, prints `jfs_gcache_members` and `juicefs_remotecache_*` peer metrics, fails on `remove peer` **before** the kill test (allowing it only after killing `node2`), and always fails on `unexpected EOF`, `NewOffPage(0)`, or `panic:`.

Note on `_FUSE_FD_COMM`: `cmd/mount.go:684` only initializes `gcache` inside the worker stage where `_FUSE_FD_COMM` is set (so the supervisor stage never pollutes `jfs_gcache_members`). Normal `juicefs mount` automatically spawns that worker child.

## 3. Soft-RoCE (`rdma_rxe`) vs real ConnectX-7 hardware

- **Laptop / VM**: `nix/tests/gcache-vm-integration.nix` runs a best-effort `modprobe rdma_rxe` and `rdma link add rxe_eth1 type rxe netdev eth1`. Confirmed working on `aarch64-linux` NixOS VMs: `rsocket` (`librdmacm`) transfers real cross-node traffic with `0` TCP fallbacks (`rdma_addr`/`rdma_addrs` populated with real VM IPs in Postgres).
- **Differences from ConnectX-7**: `rdma_rxe` validates `librdmacm`/`rsocket` framing, registry persistence, and failover state machines, but does **not** reproduce dual-PF ConnectX-7 `mode legacy` steering, hardware QP/CQ limits, or PFC/ECN behavior.

## 4. Resolved advertise bugs (fixed on `feat/gcache-nixos-vm-tests`)

Both bugs found during audit and the first 4-VM `rdma_rxe` test run are now fixed in `pkg/gcache/manager.go` (covered by `pkg/gcache/advertise_test.go`):
1. **`auto-c7` bind-collision ephemeral-port bug**: `resolveTCPAdvertise` now passes the actual bound `ln.Addr()` to `autoC7Advertise(...)` instead of stale `m.cfg.ListenAddr`.
2. **Non-`auto-c7` `0.0.0.0` / `[::]` RDMA advertise bug**: `resolveRDMAAdvertise` now preserves explicit `RdmaAdvertise` values untouched, uses `autoC7Advertise(boundRDMAAddr)` under `auto-c7`, and otherwise rewrites unspecified wildcard RDMA hosts using the resolved TCP host(s) paired with the bound RDMA port.
