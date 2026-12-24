#!/bin/sh
# Restore a LYAPUNOV logical backup into an EMPTY target database.
# Usage: restore-postgres.sh /backups/lyapunov-YYYYMMDDTHHMMSSZ.dump
#
# Safety: refuses to restore unless CONFIRM_RESTORE=yes and the target database
# has no LYAPUNOV tables. Stop the worker, consumer, reliability-api, api and
# metrics-updater workloads before restoring; restart them only after the
# schema version and row counts have been verified.
set -eu

DUMP="${1:-}"
if [ -z "$DUMP" ] || [ ! -f "$DUMP" ]; then
  echo "Usage: $0 <backup.dump>" >&2
  exit 2
fi
if [ "${CONFIRM_RESTORE:-}" != "yes" ]; then
  echo "Refusing to restore without CONFIRM_RESTORE=yes" >&2
  exit 2
fi
if [ -f "${DUMP}.sha256" ]; then
  (cd "$(dirname "$DUMP")" && sha256sum -c "$(basename "${DUMP}.sha256")")
fi

DB="${PGDATABASE:-lyapunov}"
SSL_OPTS=""
if [ -n "${PGSSLROOTCERT:-}" ]; then
  SSL_OPTS="sslmode=verify-full&sslrootcert=${PGSSLROOTCERT}"
fi

EXISTING="$(PGPASSWORD="$PGPASSWORD" psql -X -t -A \
  --host="$PGHOST" --port="${PGPORT:-5432}" --username="$PGUSER" \
  --dbname="${DB}?${SSL_OPTS}" \
  -c "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public'")"
if [ "$EXISTING" -ne 0 ]; then
  echo "Refusing to restore into non-empty database ${DB} (${EXISTING} tables)" >&2
  exit 2
fi

echo "[restore] restoring ${DUMP} into ${DB}"
PGPASSWORD="$PGPASSWORD" pg_restore \
  --host="$PGHOST" --port="${PGPORT:-5432}" --username="$PGUSER" \
  --dbname="${DB}?${SSL_OPTS}" \
  --no-owner --no-privileges --exit-on-error \
  "$DUMP"

echo "[restore] verifying Flyway migration history and schema"
PGPASSWORD="$PGPASSWORD" psql -X -v ON_ERROR_STOP=1 \
  --host="$PGHOST" --port="${PGPORT:-5432}" --username="$PGUSER" \
  --dbname="${DB}?${SSL_OPTS}" \
  -c "SELECT version, description, success FROM flyway_schema_history ORDER BY installed_rank" \
  -c "SELECT count(*) AS outbox_events FROM outbox_events" \
  -c "SELECT count(*) AS consumer_dead_letters FROM consumer_dead_letters"

echo "[restore] complete. Restart LYAPUNOV workloads and check /api/v1/health/ready."
