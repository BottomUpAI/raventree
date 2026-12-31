#!/bin/sh
# A throwaway Postgres for tests, from binaries already on the machine.
#   scripts/pg-local.sh start DIR PORT   make DIR (if new) and start Postgres on 127.0.0.1:PORT
#   scripts/pg-local.sh kill9 DIR        SIGKILL the postmaster and every backend: a crash
# Set PGBIN to the directory holding initdb and postgres (default: the newest under /usr/lib/postgresql).
# The user is "raventree" and the password "raventree-test". Nothing here is secret: it is a test database.
set -eu
cmd=$1; dir=$2; port=${3:-5432}
PGBIN=${PGBIN:-$(ls -d /usr/lib/postgresql/*/bin | sort -V | tail -1)}
case $cmd in
start)
  if [ ! -f "$dir/PG_VERSION" ]; then
    mkdir -p "$dir"; chmod 700 "$dir"
    printf 'raventree-test' > "$dir.pw"
    "$PGBIN/initdb" -D "$dir" -U raventree --pwfile="$dir.pw" --auth-host=scram-sha-256 --auth-local=trust -E UTF8 >/dev/null
    printf "listen_addresses='127.0.0.1'\nmax_connections=300\nunix_socket_directories='%s'\n" "$dir" >> "$dir/postgresql.conf"
  fi
  rm -f "$dir/postmaster.pid"
  "$PGBIN/pg_ctl" -D "$dir" -o "-p $port" -l "$dir.log" -w start >/dev/null ;;
kill9)
  pid=$(head -1 "$dir/postmaster.pid")
  # the postmaster and all its children, killed together
  pkill -9 -P "$pid" 2>/dev/null || true
  kill -9 "$pid" 2>/dev/null || true ;;
esac
