#!/bin/sh
# Starts a Postgres that only this container can reach, then the demo.
set -eu
data=/tmp/payonce-data
if [ ! -s "$data/PG_VERSION" ]; then
  initdb -D "$data" -U payonce --auth=trust -E UTF8 --locale=C >/dev/null
fi
pg_ctl -D "$data" -w -t 120 -l /tmp/postgres.log \
  -o "-c listen_addresses=127.0.0.1 -c unix_socket_directories=/tmp -c shared_buffers=48MB" start >/dev/null ||
  { cat /tmp/postgres.log; exit 1; }
export DATABASE_URL="postgres://payonce@127.0.0.1:5432/postgres?sslmode=disable"
exec payonce serve -demo -workers 3
