#!/bin/bash
# Runs one power-cut test of the store's test binary as root, and then its control, a writer whose
# sync does nothing. The test must pass without a skip, and the control must fail on a lost commit.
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
grep --quiet --extended-regexp "the writer printed [0-9]+ and the store holds|the open after [0-9]+ acknowledged commits failed|contents differ|The writer's (open|read) failed" "$output"
