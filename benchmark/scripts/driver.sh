#!/bin/bash
# driver.sh runs on the load generator and drives one plan against one server instance:
# driver.sh NAME TAG SERVER_IP PLAN STORE [FOLLOWER_IP], where PLAN names one or more of item1, scale, extended, nofinish, badger, and sync, joined by _.
set -uo pipefail
NAME=$1 TAG=$2 SERVER_IP=$3 PLAN=$4 STORE=${5:-} FOLLOWER=${6:-}
. /opt/bench/common.sh
OUT=$B/run/$NAME
mkdir -p $OUT
CTL=http://$SERVER_IP:8000
ulimit -n 65536


until curl -sf --max-time 5 "$CTL/file?name=ready" > /dev/null; do sleep 5; done
curl -sf "$CTL/file?name=ca.pem" -o $B/ca-$NAME.pem
curl -sf "$CTL/file?name=projpw" -o $B/projpw-$NAME
curl -sf "$CTL/file?name=server.pem" -o $B/server-$NAME.pem
curl -sf "$CTL/file?name=server.key" -o $B/server-$NAME.key
say "I $TAG driver starts plan=$PLAN $STORE $(date -u +%H:%M:%S) records=$RECORDS secs=$SECS nproc=$(nproc)"
say "I $TAG The server reports $(ctl info)."


begin() {
	local store=$1
	case $store in
	gologdb-tls) DB=gologdb; PROPS=(-p gologdb.address=$SERVER_IP:7001 -p gologdb.certificate_authority_file=$B/ca-$NAME.pem -p gologdb.password_file=$B/projpw-$NAME) ;;
	valkey-*) DB=redis; PROPS=(-p redis.addr=$SERVER_IP:6379 -p redis.tls_ca=$B/ca-$NAME.pem) ;;
	etcd) DB=etcd; PROPS=(-p etcd.endpoints=https://$SERVER_IP:2379 -p etcd.cacert_file=$B/ca-$NAME.pem -p etcd.cert_file=$B/server-$NAME.pem -p etcd.key_file=$B/server-$NAME.key) ;;
	esac

	ctl start $store > $OUT/$store.start.txt || { say "E $TAG:$store start failed: $(tail -3 $OUT/$store.start.txt | tr '\n' ' ')"; ctl stop > /dev/null; return 1; }
	RC=$RECORDS
	loadphase $store
	say "D $TAG:$store holds the loaded records and reports $(sstat)."
}

T=(-address $SERVER_IP:7001 -certificate-authority-file $B/ca-$NAME.pem -password-file $B/projpw-$NAME -control-address $CTL -seconds ${T2SECS:-15})
for plan in ${PLAN//_/ }; do
case $plan in
item1)
	begin $STORE || exit 1
	for round in 1 2 3 4 5; do
		for wl in a b c f d e; do
			for t in 1 64; do runwl $STORE $wl $t r$round; done
		done
	done
	say "D $TAG:$STORE ended with $(ctl stop)." ;;
scale)
	begin $STORE || exit 1
	for wl in a b c d f; do
		for round in 1 2 3; do runwl $STORE $wl 64 r$round; done
	done
	say "D $TAG:$STORE ended with $(ctl stop)." ;;
nofinish)
	# Without finishoperations, the signal that ends a run cancels the operations under way.
	BASE=("${BASE_NOFINISH[@]}")
	case $STORE in
	etcd) begin etcd && { for t in 1 64; do runwl etcd a $t nofinish; done; ctl stop > /dev/null; } ;;
	esac ;;
badger)
	# Badger runs inside the go-ycsb process on the server instance, which saves its lines when it ends.
	ctl badger $TAG > /dev/null
	until curl -sf "$CTL/file?name=badger.done" -o $OUT/badger.done; do sleep 20; done
	grep -a '^[IRLDXE] ' $OUT/badger.done | while read -r l; do echo "$l" >> $OUT/results.txt; echo "$l" > $TTY; done ;;
sync)
	# Each round runs the primary without a follower and then with a synchronous follower on another instance, each on a fresh store.
	for round in 1 2 3 4 5; do
		for mode in asynchronous synchronous; do
			if [ $mode = asynchronous ]; then start=(gologdb-tls); else start=(gologdb-sync $FOLLOWER); fi
			ctl start "${start[@]}" > $OUT/sync.start.txt || { say "E $TAG:$mode start failed: $(tail -3 $OUT/sync.start.txt | tr '\n' ' ')"; ctl stop > /dev/null; exit 1; }
			$B/bin/syncwrites -address $SERVER_IP:7001 -certificate-authority-file $B/ca-$NAME.pem -password-file $B/projpw-$NAME -seconds ${SYNCSECS:-10} -label "$mode r$round" 2>&1 | while read -r l; do say "$TAG $l"; done
			ctl stop > /dev/null
		done
	done ;;
extended)
	ctl start gologdb-tls > /dev/null || exit 1
	$B/bin/extended -mode load "${T[@]}" | while read -r l; do say "$TAG $l"; done
	$B/bin/extended -variants extended,plain "${T[@]}" 2>&1 | while read -r l; do say "$TAG $l"; done
	say "D $TAG:gologdb-tls ended with $(ctl stop)." ;;
esac
done
say "I $TAG driver done plan=$PLAN $STORE $(date -u +%H:%M:%S)"
