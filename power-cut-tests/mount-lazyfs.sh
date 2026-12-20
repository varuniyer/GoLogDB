#!/bin/bash
# Mounts LazyFS at /mnt/lazyfs over /var/lib/lazyfs, with its command pipe at /run/lazyfs.fifo. The
# first argument is the lazyfs binary.
set -euo pipefail
lazyfs=$1
mkdir --parents /mnt/lazyfs /var/lib/lazyfs
cat > /run/lazyfs.toml <<'CONFIGURATION'
[faults]
fifo_path="/run/lazyfs.fifo"
[cache]
apply_eviction=false
[cache.simple]
custom_size="1gb"
blocks_per_page=1
[filesystem]
log_all_operations=false
logfile=""
CONFIGURATION
setsid "$lazyfs" /mnt/lazyfs --config-path /run/lazyfs.toml -o allow_other -o modules=subdir -o subdir=/var/lib/lazyfs -f > /run/lazyfs.log 2>&1 &
for _ in {1..20}; do
	if mountpoint --quiet /mnt/lazyfs; then
		exit 0
	fi
	sleep 1
done
cat /run/lazyfs.log >&2
exit 1
