#!/bin/bash
set -uo pipefail
. /opt/bench/shared-functions.sh
OUT=$B/out
STORE_DIR=$B/store
mkdir -p $OUT $STORE_DIR
ulimit -n 65536
BADGER_PROPS=(-p badger.dir=$D/badger -p badger.sync_writes=true)

pids() { [ -s $STORE_DIR/store.pid ] && pgrep -s "$(cat $STORE_DIR/store.pid)" | tr '\n' ' '; }
launch() { setsid "$@" > $STORE_DIR/store.log 2>&1 < /dev/null & echo $! > $STORE_DIR/store.pid; }
waitport() {
	for _ in $(seq 240); do (exec 3<>/dev/tcp/127.0.0.1/$1) 2>/dev/null && return 0; sleep 0.5; done
	echo "The port $1 never opened."; tail -5 $STORE_DIR/store.log; return 1
}

case ${1:-} in
start)
	store=$2
	rm -rf $D
	mkdir -p $D
	case $store in
	gologdb-tls)
		launch $B/bin/gologdb -data-directory $D -admin-password-hash $B/adminhash -listen 0.0.0.0:7001 -certificate $B/server.pem -key $B/server.key
		waitport 7001 || exit 1
		$B/bin/create-project-credential -address 127.0.0.1:7001 -certificate-authority-file $B/pub/ca.pem -admin-password-file $B/adminpw -password-file $B/pub/projpw || exit 1 ;;
	gologdb-sync)
		# The primary answers no write before the replica is up to date, so the replica starts before the project's credential is set.
		launch $B/bin/gologdb -data-directory $D -admin-password-hash $B/adminhash -listen 0.0.0.0:7001 -certificate $B/server.pem -key $B/server.key -replication-password-hash $B/replhash -replication-networks 172.31.0.0/16 -synchronous-replicas 1
		waitport 7001 || exit 1
		echo $3 > $B/replica.ip
		curl -sf --max-time 60 "http://$3:8000/do?a=start-replica&a=$(cat $B/ip)" || { echo "The replica did not start."; exit 1; }
		ok=0
		for _ in $(seq 120); do
			if $B/bin/create-project-credential -address 127.0.0.1:7001 -certificate-authority-file $B/pub/ca.pem -admin-password-file $B/adminpw -password-file $B/pub/projpw > /dev/null 2>&1; then ok=1; break; fi
			sleep 1
		done
		[ $ok = 1 ] || { echo "The replica never became up to date."; exit 1; } ;;
	valkey-always)
		launch $B/bin/valkey-server --port 0 --tls-port 6379 --tls-cert-file $B/server.pem --tls-key-file $B/server.key --tls-ca-cert-file $B/pub/ca.pem --tls-auth-clients no --bind 0.0.0.0 --protected-mode no --dir $D --appendonly yes --appendfsync always --save ''
		waitport 6379 || exit 1 ;;
	etcd)
		launch $B/bin/etcd --data-dir $D --cert-file $B/server.pem --key-file $B/server.key --listen-client-urls https://0.0.0.0:2379 --advertise-client-urls https://$(cat $B/ip):2379 --quota-backend-bytes 8589934592 --log-level warn
		waitport 2379 || exit 1 ;;
	*) echo "The store $store is unknown."; exit 1 ;;
	esac
	echo "The store $store started." ;;
counters) statline ;;
info) echo "kernel=$(uname -r) nproc=$(nproc) mem_kb=$(awk '/MemTotal/{print $2}' /proc/meminfo) fs=$(findmnt -no FSTYPE,OPTIONS -T $BIG | tr ' ' :) $($B/bin/valkey-server --version | cut -c1-40 | tr ' ' _) $($B/bin/etcd --version | head -1 | tr ' ' _) $($BIG/go/bin/go version | tr ' ' _) gologdb=$(git -C $REPO rev-parse --short HEAD) selinux=$(getenforce 2>/dev/null)" ;;
start-replica)
	rm -rf $D; mkdir -p $D
	curl -sf http://$2:8000/file?name=ca.pem -o $B/primary-ca.pem || exit 1
	curl -sf http://$2:8000/file?name=replpw -o $B/replpw || exit 1
	chmod 600 $B/replpw
	launch $B/bin/gologdb -data-directory $D -admin-password-hash $B/adminhash -replica-of $2:7001 -replica-password-file $B/replpw -replica-certificate-authority-file $B/primary-ca.pem -replica-synchronous -listen 0.0.0.0:7001 -certificate $B/server.pem -key $B/server.key
	waitport 7001 || exit 1
	echo "The replica started." ;;
netreset) nft reset counters table inet bench > /dev/null 2>&1; echo "The network counters were reset." ;;
stop)
	line=$(statline)
	[ -s $B/replica.ip ] && curl -sf --max-time 120 "http://$(cat $B/replica.ip):8000/do?a=stop" > /dev/null
	: > $B/replica.ip
	kill -TERM $(cat $STORE_DIR/store.pid)
	for i in $(seq 120); do [ -z "$(pids)" ] && break; [ $i = 100 ] && kill -KILL $(pids); sleep 0.5; done
	: > $STORE_DIR/store.pid
	rm -rf $D
	echo "$line" ;;
run-plan) shift; setsid $B/run-plan.sh "$@" > /dev/null 2>&1 < /dev/null & echo "The job started." ;;
badger) setsid $0 badger-run $2 > $OUT/badger.log 2>&1 < /dev/null & echo "The job started." ;;
badger-run)
	TAG=$2
	DB=badger
	st=badger
	for variant in nofinish finish; do
		rm -rf $D; mkdir -p $D
		PROPS=("${BADGER_PROPS[@]}")
		RC=$RECORDS
		[ $variant = nofinish ] && BASE=("${BASE_NOFINISH[@]}")
		loadphase $st-$variant
		for wl in ${BADGER_WLS:-a b f}; do runwl $st-$variant $wl 64 r1; done
		if [ $variant = finish ]; then
			for wl in c d e; do runwl $st-$variant $wl 64 r1; done
			for wl in a b c f d e; do runwl $st-$variant $wl 1 r1; done
		fi
		rm -rf $D
	done
	say "I $TAG The badger run is done."
	cp $OUT/results.txt $B/pub/badger.done ;;
embedded-run)
	TAG=$2
	DB=$3
	rm -rf $D; mkdir -p $D
	case $DB in
	boltdb) PROPS=(-p bolt.path=$D/bolt.db) ;;
	badger) PROPS=("${BADGER_PROPS[@]}") ;;
	gologdbstore) PROPS=(-p gologdbstore.dir=$D/store) ;;
	pebble) PROPS=(-p pebble.dir=$D/pebble) ;;
	esac
	RC=$RECORDS
	loadphase $DB
	say "D $TAG:$DB holds the loaded records, which take $(du -sb $D | cut -f1) bytes."
	for round in 1 2 3 4 5; do
		for wl in a b c f d e; do runwl $DB $wl 64 r$round; done
	done
	for round in 1 2 3 4 5; do
		for wl in a b c f d e; do runwl $DB $wl 1 r$round; done
	done
	say "I $TAG The $DB embedded run is done."
	cp $OUT/results.txt $B/pub/embedded.done ;;
syncinprocess-run)
	TAG=$2
	: > $OUT/results.txt
	mkdir -p $D/inprocess /dev/shm/inprocess
	for dir in $D/inprocess /dev/shm/inprocess; do
		say "I $TAG The synchronous in-process run is on $dir, which is $(findmnt -no FSTYPE,SOURCE -T $dir | tr ' ' :)."
		(cd $REPO && GOLOGDB_MEASURE=1 TMPDIR=$dir go test -timeout 60m -run TestMeasureSynchronousWrites -v . 2>&1 | grep -a '^RESULT' | while read -r l; do say "Y $TAG $dir $l"; done)
	done
	say "I $TAG The synchronous in-process run is done."
	cp $OUT/results.txt $B/pub/syncinprocess.done ;;
readbuffers-run)
	TAG=$2
	: > $OUT/results.txt
	R=$BIG/readbuffers
	rm -rf $R; mkdir -p $R
	cp -r $REPO $R/src
	rm -rf $R/src/.git
	cp $B/memory-endpoint.go.txt $R/src/memory_endpoint.go
	(cd $R/src && go build -o $R/gologdb .)
	say "I $TAG The debug server is built."
	for round in 1 2 3 4 5; do $B/readbuffers.sh $round 30 $R; done
	say "I $TAG The read buffers run is done."
	cp $OUT/results.txt $B/pub/readbuffers.done ;;
*) echo "This action is unknown."; exit 1 ;;
esac
