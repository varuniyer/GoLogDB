#!/bin/bash
# driver.sh runs on the load generator and drives one plan against one server instance:
# driver.sh NAME TAG SERVER_IP PLAN STORE, where PLAN names one or more of item1 STORE, scale, tier2, nofinish, and badger, joined by _.
set -uo pipefail
NAME=$1 TAG=$2 SERVER_IP=$3 PLAN=$4 STORE=${5:-}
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
export PGSSLROOTCERT=$B/ca-$NAME.pem
say "I $TAG driver starts plan=$PLAN $STORE $(date -u +%H:%M:%S) records=$RECORDS secs=$SECS nproc=$(nproc)"
say "I $TAG The server reports $(ctl info)."


begin() {
	local store=$1
	case $store in
	gologdb-tls) DB=gologdb; PROPS=(-p gologdb.addr=$SERVER_IP:7001 -p gologdb.ca=$B/ca-$NAME.pem -p gologdb.password_file=$B/projpw-$NAME) ;;
	valkey-*) DB=redis; PROPS=(-p redis.addr=$SERVER_IP:6379 -p redis.tls_ca=$B/ca-$NAME.pem) ;;
	etcd) DB=etcd; PROPS=(-p etcd.endpoints=https://$SERVER_IP:2379 -p etcd.cacert_file=$B/ca-$NAME.pem -p etcd.cert_file=$B/server-$NAME.pem -p etcd.key_file=$B/server-$NAME.key) ;;
	pg) DB=pg; PROPS=(-p pg.host=$SERVER_IP -p pg.user=bench -p pg.db=bench -p pg.sslmode=verify-full) ;;
	esac

	ctl start $store > $OUT/$store.start.txt || { say "E $TAG:$store start failed: $(tail -3 $OUT/$store.start.txt | tr '\n' ' ')"; ctl stop > /dev/null; return 1; }
	RC=$RECORDS
	loadphase $store
	say "D $TAG:$store holds the loaded records and reports $(sstat)."
}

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
	for store in gologdb-tls pg valkey-always etcd; do
		begin $store || continue
		for wl in a b c d f; do
			for round in 1 2 3; do runwl $store $wl 64 r$round; done
		done
		say "D $TAG:$store ended with $(ctl stop)."
	done ;;
nofinish)
	# Without finishoperations, the signal that ends a run cancels the operations under way.
	BASE=("${BASE_NOFINISH[@]}")
	case $STORE in
	etcd) begin etcd && { for t in 1 64; do runwl etcd a $t nofinish; done; ctl stop > /dev/null; } ;;
	pg) begin pg && { for t in 64 256; do runwl pg e $t nofinish; done; ctl stop > /dev/null; } ;;
	esac ;;
badger)
	# Badger runs inside the go-ycsb process on the server instance, which saves its lines when it ends.
	ctl badger $TAG > /dev/null
	until curl -sf "$CTL/file?name=badger.done" -o $OUT/badger.done; do sleep 20; done
	grep -a '^[IRLDXE] ' $OUT/badger.done | while read -r l; do echo "$l" >> $OUT/results.txt; echo "$l" > $TTY; done ;;
tier2)
	T=(-addr $SERVER_IP:7001 -ca $B/ca-$NAME.pem -password-file $B/projpw-$NAME -dsn "postgres://bench@$SERVER_IP/bench?sslmode=verify-full" -ctl $CTL -secs ${T2SECS:-15})
	ctl start gologdb-tls > /dev/null || exit 1
	$B/bin/tier2 -mode load -store gologdb "${T[@]}" | while read -r l; do say "$TAG $l"; done
	$B/bin/tier2 -ways tier2,plain "${T[@]}" 2>&1 | while read -r l; do say "$TAG $l"; done
	say "D $TAG:gologdb-tls ended with $(ctl stop)."
	ctl start pg > /dev/null || exit 1
	$B/bin/tier2 -mode load -store pg "${T[@]}" | while read -r l; do say "$TAG $l"; done
	$B/bin/tier2 -ways pg "${T[@]}" 2>&1 | while read -r l; do say "$TAG $l"; done
	say "D $TAG:pg ended with $(ctl stop)." ;;
esac
done
say "I $TAG driver done plan=$PLAN $STORE $(date -u +%H:%M:%S)"
