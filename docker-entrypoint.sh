#!/bin/sh
set -eu

data_dir=${DATA_DIR:-/app/data}
mkdir -p "$data_dir"
chown -R 65532:65532 "$data_dir"
chmod 0700 "$data_dir"

exec gosu 65532:65532 /usr/local/bin/uptime-monitor "$@"
