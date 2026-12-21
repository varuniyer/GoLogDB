#!/bin/bash
# Runs one power-cut test of the store's test binary as root, which must pass without a skip. The controls
# that follow must each fail on a lost commit, a lost backup, a lost follower commit, or a commit that a synchronous writer acknowledged before the follower held it, as their greps require.
set -euo pipefail
test=$1 binary=$2
shift 2
output=$(mktemp)
sudo --preserve-env "$binary" -test.run "^$test\$" -test.v -test.timeout 30m "$@" 2>&1 | tee "$output"
grep --quiet -- "^--- PASS: $test" "$output"
# control VARIABLE MESSAGE PATTERN runs the test with VARIABLE set and requires a failure that PATTERN matches.
control() {
	if sudo --preserve-env "$1=1" "$binary" -test.run "^$test\$" -test.v -test.timeout 30m 2>&1 | tee "$output"; then
		echo "$2" >&2
		exit 1
	fi
	grep --quiet --extended-regexp "$3" "$output"
}
if [[ $test == TestSynchronous* ]]; then
	control GOLOGDB_FOLLOWER_SYNC_DOES_NOTHING "The first control passed, so the test cannot see a lost follower commit." "the follower printed [0-9]+ and holds|the follower fails to open"
	control GOLOGDB_ACKNOWLEDGE_BEFORE_FOLLOWER "The second control passed, so the test cannot see a commit that the writer acknowledged before the follower held it." "the follower printed [0-9]+ and holds|the follower fails to open"
	exit 0
fi
if [[ $test == TestFollower* ]]; then
	control GOLOGDB_FOLLOWER_SYNC_DOES_NOTHING "The control passed, so the test cannot see a lost follower commit." "the follower printed [0-9]+ and holds|the follower fails to open"
	exit 0
fi
control GOLOGDB_WRITER_SYNC_DOES_NOTHING "The control passed, so the test cannot see a lost commit." "the writer printed [0-9]+ and the store holds|the open after [0-9]+ acknowledged commits failed|contents differ|The writer's (open|read) failed|the printed backup"
# xfs writes a file to disk when it closes after a truncate, which a backup does, so only the other file systems lose it.
if [[ ${GOLOGDB_POWERCUT_FILE_SYSTEM:-} == xfs ]]; then
	exit 0
fi
control GOLOGDB_BACKUP_SYNC_DOES_NOTHING "The second control passed, so the test cannot see a lost backup." "the printed backup"
