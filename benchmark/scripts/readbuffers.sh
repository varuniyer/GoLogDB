#!/bin/bash
# readbuffers.sh ROUND SECS DIRECTORY runs one fresh server on processor 0 with its data directory in memory, loads it, and runs workloads C and E
# at 64 and 256 threads from go-ycsb on processors 1 to 3, and prints one line per run with the allocation, the collector's share, and the peak PSS.
set -uo pipefail
. /opt/bench/shared-functions.sh
OUT=$B/out
round=$1 secs=$2
R=$3
M=/dev/shm/readbuffers-$round
PORT=7012 DEBUG=127.0.0.1:6072
rm -rf $M; mkdir -p $M $R/r$round
setsid taskset -c 0 env GOLOGDB_DEBUG=$DEBUG $R/gologdb -data-directory $M -admin-password-hash $B/adminhash -listen 127.0.0.1:$PORT > $R/r$round/server.log 2>&1 < /dev/null &
for _ in $(seq 100); do (exec 3<>/dev/tcp/127.0.0.1/$PORT) 2>/dev/null && break; sleep 0.2; done
pid=$(pgrep -f -- "-data-directory $M" | head -1)
$B/bin/create-project-credential -address 127.0.0.1:$PORT -admin-password-file $B/adminpw -password-file $B/pub/projpw || { say "E The project credential of the read buffers run $round could not be set."; kill $pid; exit 1; }
PROPS=(-p gologdb.address=127.0.0.1:$PORT -p gologdb.password_file=$B/pub/projpw)
PLAIN=(-p writeallfields=true -p maxscanlength=100 --interval 100000)
lg=(taskset -c 1-3)
mem() { curl -s "http://$DEBUG/mem" > $R/r$round/mem.$1.json; }
"${lg[@]}" $B/bin/go-ycsb load gologdb -P $W/workloada "${PROPS[@]}" "${PLAIN[@]}" -p recordcount=$RECORDS --threads 64 > $R/r$round/load.txt 2>&1
rc=$RECORDS
sleep 8
for spec in c:64 c:256 e:64 e:256; do
	wl=${spec%%:*} t=${spec##*:}
	tag=$wl$t
	mem $tag.before
	( while kill -0 $pid 2>/dev/null; do awk '/^Pss:/{print $2}' /proc/$pid/smaps_rollup >> $R/r$round/pss.$tag; sleep 1; done ) &
	sampler=$!
	out=$R/r$round/run.$tag.txt
	"${lg[@]}" timeout -s TERM -k 40 $secs $B/bin/go-ycsb run gologdb -P $W/workload$wl "${PROPS[@]}" "${PLAIN[@]}" -p recordcount=$rc -p operationcount=2000000000 --threads $t > $out 2>&1
	mem $tag.after
	kill $sampler 2>/dev/null
	wait $sampler 2>/dev/null
	s=$(summ $out)
	rc=$((rc+$(echo "$s" | grep -o 'INSERT:[0-9]*' | cut -d: -f2 | head -1 | grep . || echo 0)))
	say "M r$round $wl t$t $s $(python3 -I $B/memory-difference.py $R/r$round/mem.$tag.before.json $R/r$round/mem.$tag.after.json $R/r$round/pss.$tag "$s")"
	sleep 3
done
kill -TERM $pid
sleep 3
rm -rf $M
