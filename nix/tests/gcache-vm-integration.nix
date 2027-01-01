# Multi-VM NixOS end-to-end integration test for JuiceFS distributed gcache.
#
# Spins up 4 isolated NixOS VMs on a virtual LAN (192.168.1.0/24 via vlan 1):
#   - infra (192.168.1.10): PostgreSQL (`juicefs_cache` meta DB) + Garage S3
#     with bucket `jfs-gcache-test` created at boot
#   - node1 (192.168.1.11), node2 (192.168.1.12), node3 (192.168.1.13):
#     each mounts the same volume via `juicefs mount --cache-group=test-ring`
#     with its own local disk cache (`/var/lib/jfs-cache`), FUSE3 mount
#     (`/mnt/jfs`), and metrics endpoint (`:9567`).
#
# Exercises:
#   1. Legacy 7-column `jfs_gcache_members` upgrade on real PostgreSQL
#      (Sync2 adds `rdma_addr` and `rdma_addrs` without losing the legacy row).
#   2. Cross-node cache-group membership registration & heartbeat convergence.
#   3. Byte-for-byte SHA-256 integrity across CsExtend boundary sizes
#      (0x20000, 704512, 786432, 840640, and 6 MiB) written on node1 and read
#      on node2/node3 after dropping Linux page caches.
#   4. Clean mount logs (0 `unexpected EOF`, 0 `NewOffPage(0)`, 0 panics).
#   5. Peer kill (node2), fallback read on node1/node3, restart & rejoin.
#   6. Optional Soft-RoCE (`rdma_rxe`) probe and TCP vs RDMA reporting.
{ pkgs, juicefs }:
let
  metaDsn = "postgres://postgres@192.168.1.10:5432/juicefs_cache?sslmode=disable";
  s3Endpoint = "http://192.168.1.10:3900";
  s3Bucket = "${s3Endpoint}/jfs-gcache-test";
  accessKey = "GK000000000000000000000001";
  secretKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

  mkNode =
    ip:
    {
      config,
      pkgs,
      lib,
      ...
    }:
    {
      virtualisation = {
        memorySize = 1024;
        cores = 2;
        vlans = [ 1 ];
      };

      networking = {
        useDHCP = false;
        firewall.enable = false;
        interfaces.eth1.ipv4.addresses = [
          {
            address = ip;
            prefixLength = 24;
          }
        ];
      };

      programs.fuse.userAllowOther = true;
      environment.systemPackages = with pkgs; [
        juicefs
        fuse3
        rdma-core
        iproute2
        postgresql
        curl
        coreutils
        python3
      ];

      # Best-effort Soft-RoCE setup: enables real librdmacm/rsocket testing when
      # the NixOS VM kernel ships rdma_rxe; cleanly falls back to TCP otherwise.
      systemd.services.gcache-rxe-probe = {
        description = "Optional Soft-RoCE (rdma_rxe) device setup for gcache test";
        wantedBy = [ "multi-user.target" ];
        after = [ "network-online.target" ];
        wants = [ "network-online.target" ];
        serviceConfig = {
          Type = "oneshot";
          RemainAfterExit = true;
        };
        path = with pkgs; [
          kmod
          iproute2
          rdma-core
          coreutils
        ];
        script = ''
          set -u
          rm -f /run/gcache-rdma-nic
          if modprobe rdma_rxe 2>/dev/null; then
            if rdma link add rxe_eth1 type rxe netdev eth1 2>/dev/null || rdma link show 2>/dev/null | grep -q rxe_eth1; then
              echo "eth1" > /run/gcache-rdma-nic
              echo "rdma_rxe enabled on eth1"
              exit 0
            fi
          fi
          echo "rdma_rxe unavailable in VM kernel; gcache will run over TCP"
        '';
      };

      systemd.tmpfiles.rules = [
        "d /var/lib/jfs-cache 0755 root root -"
        "d /mnt/jfs 0755 root root -"
      ];

      # Started explicitly by the Python test driver (after infra format +
      # legacy 7-column schema seeding). `juicefs mount` spawns its worker
      # child with `_FUSE_FD_COMM`, which activates the gcache wiring in
      # cmd/mount.go:684.
      systemd.services.juicefs-gcache = {
        description = "JuiceFS gcache mount (${ip})";
        after = [
          "network-online.target"
          "gcache-rxe-probe.service"
        ];
        wants = [
          "network-online.target"
          "gcache-rxe-probe.service"
        ];
        path = with pkgs; [
          juicefs
          fuse3
          rdma-core
          coreutils
          util-linux
        ];
        serviceConfig = {
          Type = "simple";
          Restart = "no";
          ExecStopPost = "-${pkgs.fuse3}/bin/fusermount3 -u -z /mnt/jfs";
        };
        script = ''
          set -euo pipefail
          EXTRA_ARGS=""
          if [ -s /run/gcache-rdma-nic ]; then
            EXTRA_ARGS="--rdma-network=$(cat /run/gcache-rdma-nic)"
          fi
          exec ${juicefs}/bin/juicefs mount \
            "${metaDsn}" \
            /mnt/jfs \
            --cache-dir=/var/lib/jfs-cache \
            --cache-size=1024 \
            --cache-group=test-ring \
            --group-listen="${ip}:13913" \
            --group-advertise="${ip}:13913" \
            --group-heartbeat=2s \
            --remote-timeout=5s \
            --fill-group-cache \
            --metrics=0.0.0.0:9567 \
            --buffer-size=64 \
            --prefetch=1 \
            $EXTRA_ARGS
        '';
      };
    };
in
pkgs.testers.runNixOSTest {
  name = "juicefs-gcache-vm-integration";

  nodes = {
    infra =
      { pkgs, ... }:
      {
        virtualisation = {
          memorySize = 1024;
          cores = 2;
          vlans = [ 1 ];
        };

        networking = {
          useDHCP = false;
          firewall.enable = false;
          interfaces.eth1.ipv4.addresses = [
            {
              address = "192.168.1.10";
              prefixLength = 24;
            }
          ];
        };

        services.postgresql = {
          enable = true;
          enableTCPIP = true;
          ensureDatabases = [ "juicefs_cache" ];
          authentication = pkgs.lib.mkOverride 10 ''
            local all all trust
            host all all 127.0.0.1/32 trust
            host all all 192.168.1.0/24 trust
          '';
        };

        services.garage = {
          enable = true;
          package = pkgs.garage_2;
          environmentFile = pkgs.writeText "garage.env" ''
            GARAGE_RPC_SECRET=00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff
          '';
          settings = {
            replication_factor = 1;
            db_engine = "sqlite";
            rpc_bind_addr = "127.0.0.1:3901";
            rpc_public_addr = "127.0.0.1:3901";
            s3_api = {
              s3_region = "us-east-1";
              api_bind_addr = "0.0.0.0:3900";
              root_domain = ".s3.garage.localhost";
            };
          };
        };

        systemd.services.garage-init-bucket = {
          description = "Configure single-node Garage layout, key, and jfs-gcache-test bucket";
          wantedBy = [ "multi-user.target" ];
          after = [ "garage.service" ];
          requires = [ "garage.service" ];
          serviceConfig = {
            Type = "oneshot";
            RemainAfterExit = true;
          };
          path = with pkgs; [
            coreutils
            gnugrep
            gawk
          ];
          script = ''
            set -euxo pipefail
            GARAGE=/run/current-system/sw/bin/garage
            for _ in $(seq 1 30); do
              if "$GARAGE" status >/dev/null 2>&1; then
                break
              fi
              sleep 1
            done
            "$GARAGE" status
            NODE_ID="$("$GARAGE" status | awk '/HEALTHY NODES/{flag=1; next} flag && /^[0-9a-f]/{print $1; exit}')"
            test -n "$NODE_ID"
            if ! "$GARAGE" layout show | grep -q "$NODE_ID"; then
              "$GARAGE" layout assign -z dc1 -c 2G "$NODE_ID"
              "$GARAGE" layout apply --version 1
            fi
            "$GARAGE" key import --yes -n gcache-test-key "${accessKey}" "${secretKey}" || true
            "$GARAGE" bucket create jfs-gcache-test || true
            "$GARAGE" bucket allow --read --write --owner jfs-gcache-test --key gcache-test-key
          '';
        };

        environment.systemPackages = with pkgs; [
          juicefs
          postgresql
          curl
        ];
      };

    node1 = mkNode "192.168.1.11";
    node2 = mkNode "192.168.1.12";
    node3 = mkNode "192.168.1.13";
  };

  testScript = ''
    import shlex

    meta_dsn = "${metaDsn}"
    s3_bucket = "${s3Bucket}"
    ak = "${accessKey}"
    sk = "${secretKey}"
    sizes = [131072, 704512, 786432, 840640, 6 * 1024 * 1024]

    def psql(sql: str) -> str:
        return infra.succeed(
            f"psql '{meta_dsn}' -Atc {shlex.quote(sql)}"
        ).strip()

    def check_logs_clean(node, name: str):
        logs = node.succeed("journalctl -u juicefs-gcache --no-pager || true")
        for needle in ("unexpected EOF", "NewOffPage(0)", "panic:"):
            assert needle not in logs, f"{name} log contains {needle!r}:\n{logs}"

    start_all()
    infra.wait_for_unit("postgresql.service")
    infra.wait_for_unit("garage.service")
    infra.wait_for_unit("garage-init-bucket.service")

    # Format the JuiceFS volume from infra.
    infra.succeed(
        f"juicefs format --storage=s3 --bucket='{s3_bucket}' "
        f"--access-key='{ak}' --secret-key='{sk}' '{meta_dsn}' gcache-test"
    )

    # Seed a legacy 7-column jfs_gcache_members table (no rdma_addr/rdma_addrs)
    # with one live-timestamp row to verify rolling-upgrade Sync2 migration.
    psql(
        "CREATE TABLE IF NOT EXISTS jfs_gcache_members ("
        "group_name varchar(255) NOT NULL, "
        "uuid varchar(64) NOT NULL, "
        "addr varchar(255) NOT NULL, "
        "addrs varchar(1023) NOT NULL DEFAULT ''', "
        "weight integer NOT NULL, "
        "version varchar(64) NOT NULL, "
        "ts bigint NOT NULL, "
        "PRIMARY KEY (group_name, uuid));"
    )
    psql(
        "INSERT INTO jfs_gcache_members "
        "(group_name, uuid, addr, addrs, weight, version, ts) VALUES "
        "('test-ring', 'legacy-seed', '192.168.1.99:13913', '192.168.1.99:13913', "
        "1, 'legacy', EXTRACT(EPOCH FROM NOW())::bigint);"
    )

    for node in (node1, node2, node3):
        node.wait_for_unit("gcache-rxe-probe.service")

    rxe_state = {
        name: node.succeed("cat /run/gcache-rdma-nic 2>/dev/null || echo tcp").strip()
        for name, node in (("node1", node1), ("node2", node2), ("node3", node3))
    }
    print(f"gcache transport mode per node: {rxe_state}")

    # Start node1 first so it executes Sync2 on the legacy 7-column table.
    node1.succeed("systemctl start juicefs-gcache.service")
    node1.wait_until_succeeds("mountpoint -q /mnt/jfs", timeout=60)
    node1.wait_until_succeeds(
        "curl -sf http://127.0.0.1:9567/metrics >/dev/null", timeout=30
    )

    cols = set(
        psql(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = current_schema() AND table_name='jfs_gcache_members';"
        ).splitlines()
    )
    assert "rdma_addr" in cols and "rdma_addrs" in cols, (
        f"Sync2 did not add RDMA columns; got {sorted(cols)}"
    )
    legacy_row = psql(
        "SELECT addr || '|' || rdma_addr || '|' || rdma_addrs "
        "FROM jfs_gcache_members WHERE uuid='legacy-seed';"
    )
    assert legacy_row == "192.168.1.99:13913||", f"legacy row altered: {legacy_row!r}"

    # Start node2 and node3 and verify all 3 live nodes register in the ring.
    for node in (node2, node3):
        node.succeed("systemctl start juicefs-gcache.service")
        node.wait_until_succeeds("mountpoint -q /mnt/jfs", timeout=60)
        node.wait_until_succeeds(
            "curl -sf http://127.0.0.1:9567/metrics >/dev/null", timeout=30
        )

    infra.wait_until_succeeds(
        f"test $(psql '{meta_dsn}' -Atc \"SELECT count(*) FROM jfs_gcache_members "
        "WHERE group_name='test-ring' AND uuid <> 'legacy-seed';\") -ge 3",
        timeout=30,
    )
    members_dump = psql(
        "SELECT uuid, addr, rdma_addr, rdma_addrs FROM jfs_gcache_members "
        "WHERE group_name='test-ring' ORDER BY uuid;"
    )
    print(f"jfs_gcache_members after join:\n{members_dump}")

    if all(v != "tcp" for v in rxe_state.values()):
        unsafe_rows = psql(
            "SELECT uuid, addr, rdma_addr, rdma_addrs FROM jfs_gcache_members "
            "WHERE group_name='test-ring' AND uuid <> 'legacy-seed' AND ("
            "length(rdma_addr) = 0 OR length(rdma_addrs) = 0 OR "
            "strpos(rdma_addr, '0.0.0.0') > 0 OR strpos(rdma_addrs, '0.0.0.0') > 0 OR "
            "strpos(rdma_addr, '[::]') > 0 OR strpos(rdma_addrs, '[::]') > 0);"
        )
        assert unsafe_rows == "", (
            f"live members advertised invalid RDMA endpoints (empty/wildcard):\n{unsafe_rows}"
        )
        rdma_rows = int(
            psql(
                "SELECT count(*) FROM jfs_gcache_members "
                "WHERE group_name='test-ring' AND uuid <> 'legacy-seed' AND "
                "length(rdma_addr) > 0 AND length(rdma_addrs) > 0;"
            )
        )
        assert rdma_rows == 3, f"expected 3 populated rdma_addr/rdma_addrs rows with rdma_rxe, got {rdma_rows}"
    # Write CsExtend boundary test files on node1 and capture SHA-256 sums.
    expected = {}
    for sz in sizes:
        path = f"/mnt/jfs/boundary_{sz}.bin"
        node1.succeed(
            f"python3 -c \"import os; data=bytes((i*131+{sz})%251 for i in range({sz})); "
            f"open('{path}','wb').write(data)\""
        )
        expected[sz] = node1.succeed(f"sha256sum '{path}'").split()[0]

    # Drop page caches and verify byte-for-byte reads on node2 and node3.
    for name, node in (("node2", node2), ("node3", node3)):
        node.succeed("sync && echo 3 > /proc/sys/vm/drop_caches")
        for sz, digest in expected.items():
            path = f"/mnt/jfs/boundary_{sz}.bin"
            got = node.succeed(f"sha256sum '{path}'").split()[0]
            assert got == digest, f"{name} SHA-256 mismatch for {path}: {got} != {digest}"
        check_logs_clean(node, name)

    # Report peer cache metrics across nodes and verify the RDMA data path
    # actually ran without TCP fallback when Soft-RoCE is active.
    fallback_lines = []
    for name, node in (("node1", node1), ("node2", node2), ("node3", node3)):
        metrics = node.succeed(
            "curl -sf http://127.0.0.1:9567/metrics | grep -E '^juicefs_(remotecache|peer_failures)' || true"
        )
        print(f"=== {name} remotecache metrics ===\n{metrics}")
        logs_during = node.succeed("journalctl -u juicefs-gcache --no-pager || true")
        fallback_lines += [
            f"{name}: {line}"
            for line in logs_during.splitlines()
            if "rdma dial" in line and "falling back to tcp" in line
        ]
    if all(v != "tcp" for v in rxe_state.values()):
        assert not fallback_lines, (
            "RDMA transport fell back to TCP with rdma_rxe active:\n"
            + "\n".join(fallback_lines)
        )
    elif fallback_lines:
        print("RDMA fallback lines (rdma_rxe inactive):\n" + "\n".join(fallback_lines))

    # Peer kill -> fallback read on node1/node3 -> restart & rejoin.
    node2.succeed("systemctl stop juicefs-gcache.service")
    for name, node in (("node1", node1), ("node3", node3)):
        node.succeed("sync && echo 3 > /proc/sys/vm/drop_caches")
        for sz, digest in expected.items():
            path = f"/mnt/jfs/boundary_{sz}.bin"
            got = node.succeed(f"sha256sum '{path}'").split()[0]
            assert got == digest, f"{name} post-kill SHA-256 mismatch for {path}: {got} != {digest}"
        check_logs_clean(node, name)

    node2.succeed("systemctl start juicefs-gcache.service")
    node2.wait_until_succeeds("mountpoint -q /mnt/jfs", timeout=60)
    node2.wait_until_succeeds(
        "curl -sf http://127.0.0.1:9567/metrics >/dev/null", timeout=30
    )
    infra.wait_until_succeeds(
        f"test $(psql '{meta_dsn}' -Atc \"SELECT count(*) FROM jfs_gcache_members "
        "WHERE group_name='test-ring' AND uuid <> 'legacy-seed';\") -ge 3",
        timeout=30,
    )
    node2.succeed("sync && echo 3 > /proc/sys/vm/drop_caches")
    for sz, digest in expected.items():
        path = f"/mnt/jfs/boundary_{sz}.bin"
        got = node2.succeed(f"sha256sum '{path}'").split()[0]
        assert got == digest, f"node2 rejoin SHA-256 mismatch for {path}: {got} != {digest}"
    check_logs_clean(node2, "node2")
    check_logs_clean(node1, "node1")
    check_logs_clean(node3, "node3")
    print("ALL GCACHE MULTI-VM INTEGRATION CHECKS PASSED")
  '';
}
