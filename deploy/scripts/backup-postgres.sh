#!/bin/sh
# Logical backup of LYAPUNOV PostgreSQL with integrity check and retention.
# Runs against the primary over TLS using SCRAM credentials injected from a secret.
# Required environment:
#   PGHOST, PGUSER, PGPASSWORD, PGDATABASE (default lyapunov),
#   BACKUP_DIR (default /backups), BACKUP_RETENTION_DAYS (default 14),
#   PGSSLROOTCERT (recommended: /etc/ssl/postgres/ca.crt)
set -eu

DB="${PGDATABASE:-lyapunov}"
BACKUP_DIR="${BACKUP_DIR:-/backups}"
RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-14}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
TARGET="${BACKUP_DIR}/${DB}-${STAMP}.dump"

mkdir -p "$BACKUP_DIR"
umask 077

SSL_OPTS=""
if [ -n "${PGSSLROOTCERT:-}" ]; then
  SSL_OPTS="sslmode=verify-full&sslrootcert=${PGSSLROOTCERT}"
fi

echo "[backup] starting logical backup of ${DB} at ${STAMP}"
PGPASSWORD="$PGPASSWORD" pg_dump \
  --host="$PGHOST" \
  --port="${PGPORT:-5432}" \
  --username="$PGUSER" \
  --dbname="${DB}?${SSL_OPTS}" \
  --format=custom \
  --no-owner \
  --no-privileges \
  --compress=9 \
  --file="$TARGET"

echo "[backup] verifying archive table of contents"
PGPASSWORD="$PGPASSWORD" pg_restore --list "$TARGET" >/dev/null
sha256sum "$TARGET" > "${TARGET}.sha256"

echo "[backup] completed: ${TARGET}"
echo "[backup] checksum: $(cat "${TARGET}.sha256")"

# Remove old backups only after the new backup and its checksum succeeded.
find "$BACKUP_DIR" -maxdepth 1 -type f \
  -name "${DB}-*.dump" -mtime "+${RETENTION_DAYS}" -delete
find "$BACKUP_DIR" -maxdepth 1 -type f \
  -name "${DB}-*.dump.sha256" -mtime "+${RETENTION_DAYS}" -delete
