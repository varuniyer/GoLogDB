#!/usr/bin/env bash
# Runs every check of this repository, as root on a throwaway Fedora instance with the newest stable Go on PATH.
# $1 is a checkout of confined. The checks run as nobody on copies of the checkouts.
set -euo pipefail
# The lock makes the checks of the other repositories on this instance wait, because one dnf runs at a time.
flock /var/tmp/check-dnf.lock dnf -y -q install git diffutils findutils util-linux sudo python3 gcc gcc-c++ cmake make pkgconf-pkg-config fuse3 fuse3-devel device-mapper e2fsprogs xfsprogs kmod
work=$(mktemp -d /var/tmp/c.XXXXXX)
trap 'rm -rf "$work"' EXIT
cp -a "$(dirname "$(realpath "$0")")" "$work/repository"
cp -a "$(realpath "$1")" "$work/confined"
mkdir "$work/home" "$work/tmp"
chown -R nobody:nobody "$work"
chmod 755 "$work"
# /tmp is memory on Fedora, so builds and tests write under $work.
export work CGO_ENABLED=0 GOFLAGS='-trimpath -buildvcs=false' architectures='arm64 amd64'

# in_parallel runs each command in the background, prints each log whole, and fails if any command failed. A
# background job starts with SIGINT and SIGQUIT ignored, which the tests of signals must not inherit.
in_parallel() {
    local command pid status=0 index=0 pids=() logs=()
    for command in "$@"; do
        logs+=("$(mktemp "$work/tmp/log.XXXXXX")")
        (trap - INT QUIT; $command) > "${logs[-1]}" 2>&1 &
        pids+=($!)
    done
    for command in "$@"; do
        pid=${pids[index]}
        if wait "$pid"; then echo "=== The check $command passed."; else echo "=== The check $command failed."; status=1; fi
        cat "${logs[index]}"
        index=$((index + 1))
    done
    return "$status"
}

static_checks() {
    unformatted=$("$(go env GOROOT)/bin/gofmt" -l .)
    [ -z "$unformatted" ] || { echo "gofmt would change these files: $unformatted"; exit 1; }
    go vet ./...
    outside=$(go list -deps -f '{{with .Module}}{{if not .Main}}{{$.ImportPath}}{{end}}{{end}}' .)
    [ -z "$outside" ] || { echo "These packages come from outside the standard library: $outside"; exit 1; }
    go run golang.org/x/vuln/cmd/govulncheck@latest ./...
}

fuzz() {
    go test -run '^$' -fuzz "^$1\$" -fuzztime 60s "$2"
}

python_client() {
    go build -o "$work/gologdb" .
    clients/python/fetch-python.sh "$work/python"
    "$work/python/bin/python3" -m venv "$work/environment"
    "$work/environment/bin/pip" install --quiet ./clients/python
    (cd clients/python && GOLOGDB_BINARY="$work/gologdb" "$work/environment/bin/python" -m unittest --verbose test_gologdb test_read_set test_synchronous)
    "$work/environment/bin/pip" install --quiet basedpyright ruff
    "$work/environment/bin/basedpyright" --warnings --pythonpath "$work/environment/bin/python" --project clients/python
    "$work/environment/bin/ruff" format --no-cache --check clients/python
}

system_call_lists() {
    go build -C "$work/confined/generator" -o "$work/bin/" ./go-system-calls
    for architecture in $architectures; do
        GOARCH=$architecture "$work/bin/go-system-calls" . > "$work/$architecture"
        GOARCH=$architecture "$work/bin/go-system-calls" -never-called hashCommand,backupCommand,verifyCommand,rebuildIndexCommand . > "$work/server-$architecture"
        for list in $architecture server-$architecture; do
            diff --unified system-calls/"$list" "$work/$list" || { echo "system-calls/$list is stale. Write the lists again with the commands in docs/system-calls.md."; exit 1; }
        done
    done
}

cross_builds() {
    for architecture in $architectures; do
        GOARCH=$architecture go build -o "$work/gologdb-linux-$architecture" .
    done
}

# The power-cut tests run as root below, on this test binary and this LazyFS.
lazyfs_build() {
    git init --quiet "$work/lazyfs"
    git -C "$work/lazyfs" fetch --quiet --depth 1 https://github.com/dsrhaslab/lazyfs 3edad01aa936b81fed9bd64e47e725fc5ef6c977
    git -C "$work/lazyfs" checkout --quiet FETCH_HEAD
    # The toml library that LazyFS fetches asks for a CMake older than CMake 4 accepts without this.
    export CMAKE_POLICY_VERSION_MINIMUM=3.5
    (cd "$work/lazyfs/libs/libpcache" && ./build.sh)
    (cd "$work/lazyfs/lazyfs" && ./build.sh)
}

unprivileged_checks() {
    cd "$work/repository"
    go get -u -t ./...
    go mod tidy
    in_parallel static_checks 'go test -timeout 40m ./...' 'env CGO_ENABLED=1 go test -race -timeout 40m ./...' "fuzz FuzzReplay ./store" "fuzz FuzzReplayArbitraryPayloads ./store" "fuzz FuzzMutatedLog ./store" "fuzz FuzzVerify ./store" "fuzz FuzzBackupMutatedLog ./store" "fuzz FuzzChunk ./store" "fuzz FuzzIndexFile ./store" "fuzz FuzzDecodeRequest ." python_client system_call_lists cross_builds "go test -c -o $work/store.test ./store" lazyfs_build
}
export -f unprivileged_checks in_parallel static_checks fuzz python_client system_call_lists cross_builds lazyfs_build
setpriv --reuid=nobody --regid=nobody --clear-groups --no-new-privs env -u GOPATH -u GOCACHE -u GOMODCACHE -u XDG_CACHE_HOME HOME="$work/home" TMPDIR="$work/tmp" SHELL=/bin/bash bash -euo pipefail -c unprivileged_checks

# run.sh requires each test's line of success, so a skipped power-cut test fails the check.
cd "$work/repository"
export TMPDIR="$work/tmp"
flock /var/tmp/check-dnf.lock dnf -y -q install "kernel-modules-core-$(uname -r)"
modprobe dm-flakey
# flakey runs one dm-flakey test on the file system $1. Each run makes its own image and devices.
flakey() {
    GOLOGDB_POWERCUT_FILE_SYSTEM=$1 power-cut-tests/run.sh "$2" "$work/store.test" "${@:3}"
}

# The LazyFS tests share one mount, so they run one after another.
lazyfs_tests() {
    export GOLOGDB_LAZYFS_DIRECTORY=/mnt/lazyfs/store GOLOGDB_LAZYFS_FIFO=/run/lazyfs.fifo
    power-cut-tests/mount-lazyfs.sh "$work/lazyfs/lazyfs/build/lazyfs"
    for test in TestPowerCutLazyFS TestReplicaPowerCutLazyFS TestSynchronousPowerCutLazyFS; do
        power-cut-tests/run.sh "$test" "$work/store.test"
    done
}

# A failed control leaves its file system mounted under $work, so the trap unmounts each before it removes $work.
trap 'umount --lazy /mnt/lazyfs 2>/dev/null || true; awk -v work="$work/" "index(\$2, work) == 1 { print \$2 }" /proc/mounts | xargs -r umount --lazy; rm -rf "$work"' EXIT
commands=(lazyfs_tests)
for file_system in ext4 xfs; do
    commands+=("flakey $file_system TestPowerCutFlakey" "flakey $file_system TestPowerCutFlakey -powerrecovery")
    commands+=("flakey $file_system TestReplicaPowerCutFlakey" "flakey $file_system TestSynchronousPowerCutFlakey")
done
in_parallel "${commands[@]}"
