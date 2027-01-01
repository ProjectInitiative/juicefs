#!/usr/bin/env bash
# Fast local integration test runner for JuiceFS distributed gcache.
#
# Runs a 3-node JuiceFS gcache ring against real PostgreSQL + S3 (Garage 2.6 default, or MinIO):
#   - Legacy 7-column jfs_gcache_members schema upgrade via Sync2 (preserving legacy row)
#   - 3-node mount & ring membership (note: juicefs mount spawns a worker
#     with _FUSE_FD_COMM automatically, activating cmd/mount.go:684 gcache)
#   - Byte-for-byte SHA-256 reads across CsExtend boundary sizes:
#       0x20000 (131072), 704512, 786432, 840640, and 6 MiB
#   - juicefs_remotecache_* peer-hit metrics printout
#   - Peer kill -> fallback read -> restart/rejoin
#   - Log scan for unexpected EOF, NewOffPage(0), panic: (and strict remove peer pre-kill)
#   - Optional --rxe probe for Soft-RoCE (rdma_rxe) readiness (checks rdma_addr when RDMA_NIC is set)
#
# Usage:
#   ./integration/gcache_local_test.sh [--rxe] [--juicefs /path/to/juicefs] [--s3-backend garage|minio]
#
# Either supply existing services via env vars:
#   PG_DSN=postgres://postgres:postgres@127.0.0.1:5432/juicefs_cache?sslmode=disable
#   S3_ENDPOINT=http://127.0.0.1:3900
#   S3_BUCKET=jfs-gcache-test S3_ACCESS_KEY=... S3_SECRET_KEY=...
#   (S3_BUCKET may also be a full http(s)://... URL)
# or let the script start ephemeral postgres + garage (or minio) containers via docker.
# Optional Docker image overrides: PG_IMAGE, GARAGE_IMAGE, MINIO_IMAGE, MC_IMAGE.
# To actually bind RDMA when --rxe is passed, set RDMA_NIC=<netdev> (note: --rdma-network
# is fatal if the binary lacks -tags rdma or librdmacm cannot open a device).
set -euo pipefail

JUICEFS_BIN="${JUICEFS_BIN:-./juicefs}"
S3_BACKEND="${S3_BACKEND:-garage}"
PG_IMAGE="${PG_IMAGE:-postgres:16-alpine}"
GARAGE_IMAGE="${GARAGE_IMAGE:-dxflrs/garage:v2.6.0}"
MINIO_IMAGE="${MINIO_IMAGE:-quay.io/minio/minio:latest}"
MC_IMAGE="${MC_IMAGE:-quay.io/minio/mc:latest}"
ENABLE_RXE=0
STARTED_CONTAINERS=()
MOUNT_PIDS=()
TMPDIR_ROOT=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --rxe) ENABLE_RXE=1; shift ;;
    --juicefs)
      [[ $# -ge 2 ]] || { echo "--juicefs requires a path" >&2; exit 2; }
      JUICEFS_BIN="$2"
      shift 2
      ;;
    --s3-backend)
      [[ $# -ge 2 ]] || { echo "--s3-backend requires garage or minio" >&2; exit 2; }
      S3_BACKEND="$2"
      shift 2
      ;;
    -h|--help) sed -n '2,26p' "$0"; exit 0 ;;
    *) echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
done

case "$S3_BACKEND" in
  garage|minio) ;;
  *) echo "Invalid S3_BACKEND/ --s3-backend: $S3_BACKEND (expected garage or minio)" >&2; exit 2 ;;
esac

log() { printf '[gcache-test] %s\n' "$*"; }
die() { printf '[gcache-test] ERROR: %s\n' "$*" >&2; exit 1; }

cleanup() {
  local rc=$?
  set +e
  for pid in "${MOUNT_PIDS[@]:-}"; do
    [[ -n "$pid" ]] && kill "$pid" 2>/dev/null || true
  done
  if [[ -n "$TMPDIR_ROOT" ]]; then
    for i in 1 2 3; do
      fusermount3 -u -z "${TMPDIR_ROOT}/mnt${i}" 2>/dev/null || fusermount -u -z "${TMPDIR_ROOT}/mnt${i}" 2>/dev/null || true
    done
  fi
  for c in "${STARTED_CONTAINERS[@]:-}"; do
    [[ -n "$c" ]] && docker rm -f "$c" >/dev/null 2>&1 || true
  done
  if [[ $rc -eq 0 && -n "$TMPDIR_ROOT" ]]; then
    rm -rf "$TMPDIR_ROOT"
  elif [[ -n "$TMPDIR_ROOT" ]]; then
    log "Keeping ${TMPDIR_ROOT} for failure inspection"
  fi
  exit "$rc"
}
trap cleanup EXIT

command -v "$JUICEFS_BIN" >/dev/null 2>&1 || [[ -x "$JUICEFS_BIN" ]] || die "juicefs binary not found: $JUICEFS_BIN"
command -v psql >/dev/null 2>&1 || die "psql required in PATH"
command -v python3 >/dev/null 2>&1 || die "python3 required in PATH"
command -v curl >/dev/null 2>&1 || die "curl required in PATH"
command -v sha256sum >/dev/null 2>&1 || die "sha256sum required in PATH"

if [[ $ENABLE_RXE -eq 1 ]]; then
  log "Probing Soft-RoCE (rdma_rxe) readiness..."
  if command -v rdma >/dev/null 2>&1; then
    RXE_LINKS="$(rdma link show 2>/dev/null || true)"
    if [[ -n "$RXE_LINKS" ]]; then
      printf '%s\n' "$RXE_LINKS"
      if [[ -z "${RDMA_NIC:-}" ]]; then
        DETECTED_DEV="$(printf '%s\n' "$RXE_LINKS" | awk '/state ACTIVE/{for(i=1;i<=NF;i++) if($i=="netdev"){print $(i+1); exit}}')"
        if [[ -n "$DETECTED_DEV" ]]; then
          log "Detected active RDMA netdev '${DETECTED_DEV}' (set RDMA_NIC=${DETECTED_DEV} to pass --rdma-network)"
        fi
      fi
    else
      log "No RDMA links reported (continuing on TCP)"
    fi
  else
    log "rdma tool not installed; skipping rdma link show (continuing on TCP)"
  fi
  if command -v ip >/dev/null 2>&1; then
    ip -br link show || true
  fi
fi

TMPDIR_ROOT="$(mktemp -d -t jfs-gcache-integ.XXXXXX)"
for i in 1 2 3; do
  mkdir -p "${TMPDIR_ROOT}/mnt${i}" "${TMPDIR_ROOT}/cache${i}"
done

# Start ephemeral Postgres + S3 (Garage 2.6 default, or MinIO) via Docker if env vars were not provided.
if [[ -z "${PG_DSN:-}" ]]; then
  command -v docker >/dev/null 2>&1 || die "Set PG_DSN/S3_ENDPOINT or install docker"
  PG_NAME="jfs-gcache-pg-$$"
  log "Starting ephemeral PostgreSQL container ${PG_NAME} (${PG_IMAGE})..."
  docker run -d --name "$PG_NAME" -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=juicefs_cache -p 127.0.0.1:15432:5432 "$PG_IMAGE" >/dev/null
  STARTED_CONTAINERS+=("$PG_NAME")
  PG_DSN="postgres://postgres:postgres@127.0.0.1:15432/juicefs_cache?sslmode=disable"
  for _ in $(seq 1 30); do
    psql "$PG_DSN" -Atc 'SELECT 1' >/dev/null 2>&1 && break
    sleep 1
  done
  psql "$PG_DSN" -Atc 'SELECT 1' >/dev/null || die "PostgreSQL failed to become ready"
fi

S3_BUCKET_INPUT="${S3_BUCKET:-jfs-gcache-test}"
if [[ "$S3_BUCKET_INPUT" == http://* || "$S3_BUCKET_INPUT" == https://* ]]; then
  S3_BUCKET_NAME="${S3_BUCKET_INPUT##*/}"
  BUCKET_URL="$S3_BUCKET_INPUT"
else
  S3_BUCKET_NAME="${S3_BUCKET_INPUT#/}"
  BUCKET_URL=""
fi

if [[ "$S3_BACKEND" == "garage" ]]; then
  S3_ACCESS_KEY="${S3_ACCESS_KEY:-GK000000000000000000000001}"
  S3_SECRET_KEY="${S3_SECRET_KEY:-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef}"
else
  S3_ACCESS_KEY="${S3_ACCESS_KEY:-minioadmin}"
  S3_SECRET_KEY="${S3_SECRET_KEY:-minioadmin123}"
fi

if [[ -z "${S3_ENDPOINT:-}" && -z "$BUCKET_URL" ]]; then
  command -v docker >/dev/null 2>&1 || die "Set S3_ENDPOINT or install docker"
  S3_NAME="jfs-gcache-s3-$$"
  if [[ "$S3_BACKEND" == "garage" ]]; then
    log "Starting ephemeral Garage 2.6 container ${S3_NAME} (${GARAGE_IMAGE})..."
    GARAGE_CONF="${TMPDIR_ROOT}/garage.toml"
    cat >"$GARAGE_CONF" <<'EOF'
metadata_dir = "/var/lib/garage/meta"
data_dir = "/var/lib/garage/data"
db_engine = "sqlite"
replication_factor = 1
rpc_bind_addr = "127.0.0.1:3901"
rpc_public_addr = "127.0.0.1:3901"
rpc_secret = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

[s3_api]
s3_region = "garage"
api_bind_addr = "0.0.0.0:3900"
root_domain = ".s3.garage.localhost"
EOF
    chmod 0644 "$GARAGE_CONF"
    docker run -d --name "$S3_NAME" -v "${GARAGE_CONF}:/etc/garage.toml:ro" -p 127.0.0.1:13900:3900 "$GARAGE_IMAGE" /garage server >/dev/null
    STARTED_CONTAINERS+=("$S3_NAME")
    S3_ENDPOINT="http://127.0.0.1:13900"
    for _ in $(seq 1 30); do
      docker exec "$S3_NAME" /garage status >/dev/null 2>&1 && break
      sleep 1
    done
    docker exec "$S3_NAME" /garage status >/dev/null 2>&1 || die "Garage failed to become ready"
    NODE_ID="$(docker exec "$S3_NAME" /garage status | awk '/^=== HEALTHY NODES ===/{flag=1; next} flag && /^[0-9a-f]/{print $1; exit}')"
    [[ -n "$NODE_ID" ]] || die "Could not determine Garage node ID"
    if ! docker exec "$S3_NAME" /garage layout show | grep -q "$NODE_ID"; then
      docker exec "$S3_NAME" /garage layout assign -z dc1 -c 2G "$NODE_ID" >/dev/null
      docker exec "$S3_NAME" /garage layout apply --version 1 >/dev/null
    fi
    docker exec "$S3_NAME" /garage key import --yes -n gcache-test-key "$S3_ACCESS_KEY" "$S3_SECRET_KEY" >/dev/null 2>&1 || true
    docker exec "$S3_NAME" /garage bucket create "$S3_BUCKET_NAME" >/dev/null 2>&1 || true
    docker exec "$S3_NAME" /garage bucket allow --read --write --owner "$S3_BUCKET_NAME" --key gcache-test-key >/dev/null
    for _ in $(seq 1 30); do
      http_code="$(curl -s -o /dev/null -w '%{http_code}' "${S3_ENDPOINT}/" || echo "000")"
      [[ "$http_code" != "000" ]] && break
      sleep 1
    done
    [[ "${http_code:-000}" != "000" ]] || die "Garage S3 endpoint failed to listen on ${S3_ENDPOINT}"
  else
    log "Starting ephemeral MinIO container ${S3_NAME} (${MINIO_IMAGE})..."
    docker run -d --name "$S3_NAME" -e MINIO_ROOT_USER="$S3_ACCESS_KEY" -e MINIO_ROOT_PASSWORD="$S3_SECRET_KEY" -p 127.0.0.1:19000:9000 "$MINIO_IMAGE" server /data >/dev/null
    STARTED_CONTAINERS+=("$S3_NAME")
    S3_ENDPOINT="http://127.0.0.1:19000"
    for _ in $(seq 1 30); do
      curl -sf "${S3_ENDPOINT}/minio/health/live" >/dev/null && break
      sleep 1
    done
    curl -sf "${S3_ENDPOINT}/minio/health/live" >/dev/null || die "MinIO failed to become ready"
    docker run --rm --network host "$MC_IMAGE" alias set local "$S3_ENDPOINT" "$S3_ACCESS_KEY" "$S3_SECRET_KEY" >/dev/null
    docker run --rm --network host "$MC_IMAGE" mb --ignore-existing "local/${S3_BUCKET_NAME}" >/dev/null
  fi
fi

if [[ -z "$BUCKET_URL" ]]; then
  BUCKET_URL="${S3_ENDPOINT%/}/${S3_BUCKET_NAME}"
fi
log "Formatting volume against ${BUCKET_URL}..."
"$JUICEFS_BIN" format --storage=s3 --bucket="$BUCKET_URL" --access-key="$S3_ACCESS_KEY" --secret-key="$S3_SECRET_KEY" "$PG_DSN" gcache-local-test

log "Seeding legacy 7-column jfs_gcache_members table..."
psql "$PG_DSN" -v ON_ERROR_STOP=1 -c "DROP TABLE IF EXISTS jfs_gcache_members;" >/dev/null
psql "$PG_DSN" -v ON_ERROR_STOP=1 -c "CREATE TABLE jfs_gcache_members (group_name varchar(255) NOT NULL, uuid varchar(64) NOT NULL, addr varchar(255) NOT NULL, addrs varchar(1023) NOT NULL DEFAULT '', weight integer NOT NULL, version varchar(64) NOT NULL, ts bigint NOT NULL, PRIMARY KEY (group_name, uuid));" >/dev/null
psql "$PG_DSN" -v ON_ERROR_STOP=1 -c "INSERT INTO jfs_gcache_members (group_name, uuid, addr, addrs, weight, version, ts) VALUES ('local-ring', 'legacy-seed', '127.0.0.1:29999', '127.0.0.1:29999', 1, 'legacy', EXTRACT(EPOCH FROM NOW())::bigint);" >/dev/null

start_node() {
  local idx="$1"
  local port=$((13920 + idx))
  local mport=$((9570 + idx))
  local logf="${TMPDIR_ROOT}/node${idx}.log"
  local extra=()
  if [[ $ENABLE_RXE -eq 1 && -n "${RDMA_NIC:-}" ]]; then
    extra+=(--rdma-network="$RDMA_NIC")
  fi
  "$JUICEFS_BIN" mount "$PG_DSN" "${TMPDIR_ROOT}/mnt${idx}" \
    --cache-dir="${TMPDIR_ROOT}/cache${idx}" \
    --cache-size=512 \
    --cache-group=local-ring \
    --group-listen="127.0.0.1:${port}" \
    --group-advertise="127.0.0.1:${port}" \
    --group-heartbeat=2s \
    --remote-timeout=5s \
    --fill-group-cache \
    --metrics="127.0.0.1:${mport}" \
    "${extra[@]}" >"$logf" 2>&1 &
  MOUNT_PIDS[$idx]=$!
  for _ in $(seq 1 30); do
    curl -sf "http://127.0.0.1:${mport}/metrics" >/dev/null 2>&1 && return 0
    sleep 1
  done
  cat "$logf" >&2
  die "node${idx} failed to start"
}

check_logs() {
  local idx="$1"
  local mode="${2:-strict}"
  local logf="${TMPDIR_ROOT}/node${idx}.log"
  [[ -f "$logf" ]] || die "node${idx} log file missing: ${logf}"
  for pat in "unexpected EOF" "NewOffPage(0)" "panic:"; do
    if grep -Fq "$pat" "$logf"; then
      die "node${idx} log matched forbidden pattern '${pat}' (see ${logf})"
    fi
  done
  if grep -Fq "remove peer" "$logf"; then
    if [[ "$mode" == "strict" ]]; then
      die "node${idx} unexpectedly logged 'remove peer' before kill test (see ${logf})"
    fi
    log "INFO: node${idx} logged expected 'remove peer' during/after kill test"
  fi
}

print_remotecache_metrics() {
  local idx mport out
  for idx in 1 2 3; do
    mport=$((9570 + idx))
    out="$(curl -sf "http://127.0.0.1:${mport}/metrics" | grep -E '^juicefs_(remotecache|peer_failures)' || true)"
    log "=== node${idx} remotecache metrics ==="
    if [[ -n "$out" ]]; then
      printf '%s\n' "$out"
    else
      log "(no juicefs_remotecache* series emitted)"
    fi
  done
}

log "Starting node1 (triggers Sync2 migration)..."
start_node 1
COLS="$(psql "$PG_DSN" -Atc "SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name='jfs_gcache_members' ORDER BY column_name;" | tr '\n' ',')"
log "jfs_gcache_members columns: ${COLS}"
[[ "$COLS" == *"rdma_addr,"* && "$COLS" == *"rdma_addrs,"* ]] || die "Sync2 missing rdma_addr/rdma_addrs columns: ${COLS}"
LEGACY_ROW="$(psql "$PG_DSN" -Atc "SELECT addr || '|' || rdma_addr || '|' || rdma_addrs FROM jfs_gcache_members WHERE uuid='legacy-seed';")"
log "Legacy row post-Sync2: ${LEGACY_ROW}"
[[ "$LEGACY_ROW" == "127.0.0.1:29999||" ]] || die "Legacy row missing or altered after Sync2: '${LEGACY_ROW}'"

log "Starting node2 and node3..."
start_node 2
start_node 3
LIVE_COUNT=0
for _ in $(seq 1 15); do
  LIVE_COUNT="$(psql "$PG_DSN" -Atc "SELECT count(*) FROM jfs_gcache_members WHERE group_name='local-ring' AND uuid <> 'legacy-seed';")"
  [[ "$LIVE_COUNT" -ge 3 ]] && break
  sleep 1
done
log "Live registered members: ${LIVE_COUNT}"
[[ "$LIVE_COUNT" -ge 3 ]] || die "Expected >=3 live members in jfs_gcache_members, got ${LIVE_COUNT}"
MEMBERS_DUMP="$(psql "$PG_DSN" -Atc "SELECT uuid, addr, rdma_addr, rdma_addrs FROM jfs_gcache_members WHERE group_name='local-ring' ORDER BY uuid;")"
log "jfs_gcache_members after join:"
printf '%s\n' "$MEMBERS_DUMP"

if [[ $ENABLE_RXE -eq 1 && -n "${RDMA_NIC:-}" ]]; then
  RDMA_ROWS="$(psql "$PG_DSN" -Atc "SELECT count(*) FROM jfs_gcache_members WHERE group_name='local-ring' AND uuid <> 'legacy-seed' AND rdma_addr <> '';")"
  log "Live members with rdma_addr populated: ${RDMA_ROWS}"
  [[ "$RDMA_ROWS" -ge 3 ]] || die "Expected >=3 live members with rdma_addr when RDMA_NIC=${RDMA_NIC}, got ${RDMA_ROWS}"
fi

SIZES=(131072 704512 786432 840640 6291456)
declare -A DIGESTS
log "Writing CsExtend boundary test files on node1..."
for sz in "${SIZES[@]}"; do
  f="${TMPDIR_ROOT}/mnt1/boundary_${sz}.bin"
  python3 -c 'import sys; p, sz = sys.argv[1], int(sys.argv[2]); open(p, "wb").write(bytes((i*131+sz)%251 for i in range(sz)))' "$f" "$sz"
  DIGESTS[$sz]="$(sha256sum "$f" | awk '{print $1}')"
done

log "Verifying SHA-256 reads on node2 and node3..."
for idx in 2 3; do
  for sz in "${SIZES[@]}"; do
    got="$(sha256sum "${TMPDIR_ROOT}/mnt${idx}/boundary_${sz}.bin" | awk '{print $1}')"
    [[ "$got" == "${DIGESTS[$sz]}" ]] || die "node${idx} SHA-256 mismatch for ${sz}: ${got} != ${DIGESTS[$sz]}"
  done
  check_logs "$idx" strict
done
check_logs 1 strict
print_remotecache_metrics

log "Killing node2 and verifying fallback reads on node1/node3..."
kill "${MOUNT_PIDS[2]}" 2>/dev/null || true
wait "${MOUNT_PIDS[2]}" 2>/dev/null || true
MOUNT_PIDS[2]=""
fusermount3 -u -z "${TMPDIR_ROOT}/mnt2" 2>/dev/null || fusermount -u -z "${TMPDIR_ROOT}/mnt2" 2>/dev/null || true
for idx in 1 3; do
  for sz in "${SIZES[@]}"; do
    got="$(sha256sum "${TMPDIR_ROOT}/mnt${idx}/boundary_${sz}.bin" | awk '{print $1}')"
    [[ "$got" == "${DIGESTS[$sz]}" ]] || die "node${idx} post-kill SHA-256 mismatch for ${sz}"
  done
  check_logs "$idx" allow-remove-peer
done

log "Restarting node2 and verifying rejoin..."
start_node 2
for _ in $(seq 1 15); do
  LIVE_COUNT="$(psql "$PG_DSN" -Atc "SELECT count(*) FROM jfs_gcache_members WHERE group_name='local-ring' AND uuid <> 'legacy-seed';")"
  [[ "$LIVE_COUNT" -ge 3 ]] && break
  sleep 1
done
log "Live registered members after node2 rejoin: ${LIVE_COUNT}"
for sz in "${SIZES[@]}"; do
  got="$(sha256sum "${TMPDIR_ROOT}/mnt2/boundary_${sz}.bin" | awk '{print $1}')"
  [[ "$got" == "${DIGESTS[$sz]}" ]] || die "node2 rejoin SHA-256 mismatch for ${sz}"
done
for idx in 1 2 3; do
  check_logs "$idx" allow-remove-peer
done

log "PASS — all local gcache integration checks succeeded"
