# shared-functions.sh holds what run-plan.sh and server.sh share.
B=/opt/bench
REPO=${REPO:-/opt/gologdb}
BIG=${BIG:-/opt/store-volume}
TTY=${TTY:-/dev/ttyS0}
RECORDS=${RECORDS:-500000}
SECS=${SECS:-30}
W=$B/workloads
D=$BIG/data
PORTS="7001, 6379, 2379"
BASE=(-p writeallfields=true -p debug.pprof=127.0.0.1:0 -p maxscanlength=100 -p finishoperations=true -p badger.retry=true -p silence=false --interval 100000)
BASE_NOFINISH=("${BASE[@]/finishoperations=true/finishoperations=false}")
BASE_NOFINISH=("${BASE_NOFINISH[@]/badger.retry=true/badger.retry=false}")

say() { echo "$*" >> $OUT/results.txt; echo "$*" > $TTY; }

cpu() { awk 'NR==1{print $2+$3+$4+$7+$8+$9, $6, $2+$3+$4+$5+$6+$7+$8+$9}' /proc/stat; }

pct() { echo "$(( ($4-$1)*100/($6-$3+1) ))/$(( ($5-$2)*100/($6-$3+1) ))"; }

ycsb() {
	local out=$1 secs=$2 sent=0 start=$SECONDS
	shift 2
	$B/bin/go-ycsb "$@" > $out 2>&1 &
	local pid=$!
	while kill -0 $pid 2>/dev/null; do
		if [ $sent = 0 ] && [ $secs != none ] && [ $((SECONDS-start)) -ge $secs ]; then kill -TERM $pid; sent=1; start=$SECONDS; fi
		if [ $sent = 0 ] && [ $secs = none ] && [ $((SECONDS-start)) -ge 3000 ]; then kill -TERM $pid; sent=1; start=$SECONDS; fi
		if [ $sent = 1 ] && [ $((SECONDS-start)) -ge 40 ]; then kill -KILL $pid; fi
		sleep 0.5
	done
	wait $pid
}

summ() {
	awk '/^Run finished/{f=1} f && / - Takes\(s\)/{gsub(",",""); n=$1; sub("READ_MODIFY_WRITE","RMW",n); printf "%s:%s:%s:%s:%s ", n, $6, $8, $16, $22}' "$1"
}

errors() { grep -a '^operation err' "$1" | cut -c1-120 | sort | uniq -c | sort -rn | head -${2:-3} | tr -s ' ' | tr '\n' '|' | tr ' ' '_'; }

cpuof() { echo "$1" | grep -o 'cpu=[0-9/]*' | cut -d= -f2 | tr / ' '; }

RC=$RECORDS

say_missing_summary() { [ -n "$1" ] || say "E $TAG:$3 The run printed no summary, and its last output is: $(tail -c 400 $2 | tr '\n' ' ')"; }
loadphase() {
	local store=$1 out=$OUT/$1.load.txt t0=$SECONDS
	ycsb $out none load $DB -P $W/workloada "${PROPS[@]}" "${BASE[@]}" -p recordcount=$RECORDS --threads 64
	local s=$(summ $out)
	say "L $TAG:$store secs=$((SECONDS-t0)) $s"
	say_missing_summary "$s" $out "$store load"
	local e=$(errors $out)
	[ -n "$e" ] && say "X $TAG:$store load $e"
}

runwl() {
	local store=$1 wl=$2 t=$3 tag=$4 out=$OUT/$1.$2.$3.$4.txt e
	local c0=$(cpu) s0=$(cpuof "$(sstat)")
	ycsb $out $SECS run $DB -P $W/workload$wl "${PROPS[@]}" "${BASE[@]}" -p recordcount=$RC -p operationcount=2000000000 --threads $t
	local c1=$(cpu) s1=$(cpuof "$(sstat)") s=$(summ $out)
	RC=$((RC+$(echo "$s" | grep -o 'INSERT:[0-9]*' | cut -d: -f2 | head -1 | grep . || echo 0)))
	say "R $TAG:$store $wl t$t $tag $s lg=$(pct $c0 $c1) sv=$(pct $s0 $s1)"
	say_missing_summary "$s" $out "$store $wl t$t"
	e=$(errors $out)
	[ -n "$e" ] && say "X $TAG:$store $wl t$t $tag $e"
	rm -f $out
}

server_control_endpoint() { local q="" a; for a in "$@"; do q="$q&a=$a"; done; curl -s --fail-with-body --max-time 600 "$CONTROL_ADDRESS/do?${q#&}"; }

statline() {
	echo "du=$(du -sb $D | cut -f1) cpu=$(cpu | tr ' ' /) $(nft list counters table inet bench 2>/dev/null | awk '/counter/{n=$2} /packets/{printf "%s=%s/%s ", n, $2, $4}')"
}

# sstat reads the server's statistics through the control endpoint, or on the server itself when CONTROL_ADDRESS is empty.
sstat() { if [ -n "${CONTROL_ADDRESS:-}" ]; then server_control_endpoint counters; else statline; fi; }
