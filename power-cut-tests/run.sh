#!/bin/bash
# Runs one power-cut test of the store's test binary as root, which must pass without a skip. Two controls
# follow, and each must fail on a lost commit or a lost backup, as its grep requires.
set -euo pipefail
test=$1 binary=$2
shift 2
output=$(mktemp)
sudo --preserve-env "$binary" -test.run "^$test\$" -test.v -test.timeout 30m "$@" 2>&1 | tee "$output"
grep --quiet -- "^--- PASS: $test" "$output"
if sudo --preserve-env GOLOGDB_WRITER_SYNC_DOES_NOTHING=1 "$binary" -test.run "^$test\$" -test.v -test.timeout 30m 2>&1 | tee "$output"; then
	echo "The control passed, so the test cannot see a lost commit." >&2
	exit 1
fi
grep --quiet --extended-regexp "the writer printed [0-9]+ and the store holds|the open after [0-9]+ acknowledged commits failed|contents differ|The writer's (open|read) failed|the printed backup" "$output"
# xfs writes a file to disk when it closes after a truncate, which a backup does, so only the other file systems lose it.
if [[ ${GOLOGDB_POWERCUT_FILE_SYSTEM:-} == xfs ]]; then
	exit 0
fi
if sudo --preserve-env GOLOGDB_BACKUP_SYNC_DOES_NOTHING=1 "$binary" -test.run "^$test\$" -test.v -test.timeout 30m 2>&1 | tee "$output"; then
	echo "The second control passed, so the test cannot see a lost backup." >&2
	exit 1
fi
grep --quiet "the printed backup" "$output"
