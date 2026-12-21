#!/bin/bash
set -uo pipefail
. /opt/bench/common.sh
OUT=$B/out
STORE_DIR=$B/store
mkdir -p $OUT $STORE_DIR
ulimit -n 65536
BADGER_PROPS=(-p badger.dir=$D/badger -p badger.sync_writes=true)
PG=(setpriv --reuid=postgres --regid=postgres --init-groups)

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
	echo $store > $STORE_DIR/store
	mkdir -p $D
	case $store in
	gologdb-tls)
		launch $B/bin/gologdb -data $D -admin-password-hash $B/adminhash -listen 0.0.0.0:7001 -certificate $B/server.pem -key $B/server.key
		waitport 7001 || exit 1
		$B/bin/gladmin -addr 127.0.0.1:7001 -ca $B/pub/ca.pem -admin-password-file $B/adminpw -password-file $B/pub/projpw || exit 1 ;;
	valkey-always)
		launch /usr/bin/valkey-server --port 0 --tls-port 6379 --tls-cert-file $B/server.pem --tls-key-file $B/server.key --tls-ca-cert-file $B/pub/ca.pem --tls-auth-clients no --bind 0.0.0.0 --protected-mode no --dir $D --appendonly yes --appendfsync always --save ''
		waitport 6379 || exit 1 ;;
	etcd)
		launch $B/bin/etcd --data-dir $D --cert-file $B/server.pem --key-file $B/server.key --listen-client-urls https://0.0.0.0:2379 --advertise-client-urls https://$(cat $B/ip):2379 --quota-backend-bytes 8589934592 --log-level warn
		waitport 2379 || exit 1 ;;
	pg)
		chown postgres:postgres $D
		"${PG[@]}" initdb -D $D --auth-local=trust --auth-host=reject > $STORE_DIR/initdb.log 2>&1 || { tail -5 $STORE_DIR/initdb.log; exit 1; }
		install -o postgres -g postgres -m 0600 $B/server.pem $D/server.crt
		install -o postgres -g postgres -m 0600 $B/server.key $D/server.key
		cat $B/pg.conf >> $D/postgresql.conf
		printf 'ssl = on\nssl_cert_file = '"'"'server.crt'"'"'\nssl_key_file = '"'"'server.key'"'"'\n' >> $D/postgresql.conf
		echo 'hostssl all all 0.0.0.0/0 trust' >> $D/pg_hba.conf
		launch "${PG[@]}" postgres -D $D
		waitport 5432 || exit 1
		for _ in $(seq 60); do psql -h /tmp -U postgres -qc 'select 1' > /dev/null 2>&1 && break; sleep 0.5; done
		psql -h /tmp -U postgres -qc 'create role bench login superuser' -c 'create database bench owner bench' || exit 1 ;;
	*) echo "The store $store is unknown."; exit 1 ;;
	esac
	echo "The store $store started." ;;
stat) statline ;;
info) echo "kernel=$(uname -r) nproc=$(nproc) mem_kb=$(awk '/MemTotal/{print $2}' /proc/meminfo) fs=$(findmnt -no FSTYPE,OPTIONS -T $BIG | tr ' ' :) $(valkey-server --version | cut -c1-40 | tr ' ' _) $(postgres --version | tr ' ' _) $($B/bin/etcd --version | head -1 | tr ' ' _) $($BIG/go/bin/go version | tr ' ' _) gologdb=$(git -C $REPO rev-parse --short HEAD) selinux=$(getenforce 2>/dev/null)" ;;
netreset) nft reset counters table inet bench > /dev/null 2>&1; echo "The network counters were reset." ;;
stop)
	line=$(statline)
	sig=TERM
	[ "$(cat $STORE_DIR/store 2>/dev/null)" = pg ] && sig=INT
	kill -$sig $(cat $STORE_DIR/store.pid)
	for i in $(seq 120); do [ -z "$(pids)" ] && break; [ $i = 100 ] && kill -KILL $(pids); sleep 0.5; done
	: > $STORE_DIR/store.pid
	rm -rf $D
	echo "$line" ;;
driver) shift; setsid $B/driver.sh "$@" > /dev/null 2>&1 < /dev/null & echo "The job started." ;;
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
	sqlite) PROPS=(-p sqlite.db=$D/sqlite.db) ;;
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
*) echo "This action is unknown."; exit 1 ;;
esac
