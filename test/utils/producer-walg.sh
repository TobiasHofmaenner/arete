# Runs a PostgreSQL server, archives its WAL with wal-g and takes a base
# backup. When it ends, every WAL segment is in the repository. Needs a
# writable current directory, the PostgreSQL programs and wal-g in PATH, and
# the environment of wal-g.
set -eu
export PGDATA="$PWD/data" PGHOST="$PWD" PGUSER=postgres
trap 'cat "$PWD/log" 2>/dev/null' EXIT
initdb --username=postgres --auth=trust --no-sync > /dev/null
cat >> "$PGDATA/postgresql.conf" <<CONF
listen_addresses = ''
unix_socket_directories = '$PWD'
archive_mode = on
archive_command = 'wal-g wal-push %p'
fsync = off
CONF
pg_ctl start --wait --log="$PWD/log" > /dev/null
psql --quiet -c "CREATE TABLE numbers AS SELECT generate_series(1, 100000) AS n"
wal-g backup-push "$PGDATA"
for _ in 1 2 3 4; do
  psql --quiet -c "INSERT INTO numbers SELECT generate_series(1, 1000)" -c "SELECT pg_switch_wal()" > /dev/null
done
# The server ends only after it has archived all WAL.
pg_ctl stop --wait > /dev/null
trap - EXIT
