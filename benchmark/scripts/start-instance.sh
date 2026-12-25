#!/bin/bash
# start-instance.sh prepares one instance of the benchmark and runs from the clone of this repository that user data made.
# start-instance.sh loadgen, or start-instance.sh server LOADGEN_IP NAME TAG PLAN STORE [REPLICA_IP].
set -eEuo pipefail
ROLE=$1
. /opt/gologdb/benchmark/scripts/shared-functions.sh
export BIG TTY HOME=/root
note() { echo "YB $ROLE $*" > $TTY; }
trap 'note "FAILED at line $LINENO: $(tail -c 300 /var/log/bench-boot.log | tr "\n" " ")"' ERR
exec >> /var/log/bench-boot.log 2>&1
ip=$(ip -4 -o addr show scope global | awk '{print $4}' | cut -d/ -f1 | head -1)
mkdir -p $B/bin $B/pub $B/out $B/run $BIG
cp $REPO/benchmark/scripts/*.sh $REPO/benchmark/scripts/memory-endpoint.go.txt $REPO/benchmark/scripts/memory-difference.py $B/
chmod +x $B/*.sh
note "The instance began booting."
if [ $ROLE = server ]; then
	# The root file system keeps the image's size, and the rest of the volume becomes ext4 for the stores.
	disk=/dev/$(lsblk -no PKNAME $(findmnt -no SOURCE / | sed 's/\[.*//'))
	echo ',,L' | sfdisk --append --no-reread --force $disk
	partx -u $disk || partprobe $disk
	udevadm settle
	part=$(lsblk -lnpo NAME $disk | tail -1)
	[ "$(lsblk -bno SIZE $part)" -gt 20000000000 ]
	mkfs.ext4 -q -F -E lazy_itable_init=0,lazy_journal_init=0 $part
	mount $part $BIG
	note "The data file system is $(findmnt -no SOURCE,FSTYPE,SIZE,OPTIONS $BIG | tr -s ' ')"
fi
pkgs="git-core tar gzip procps-ng python3 iproute curl util-linux util-linux-script"
[ $ROLE = server ] && pkgs="$pkgs gcc make pkgconf-pkg-config openssl-devel strace nftables openssl e2fsprogs"
dnf -y -q install $pkgs
note "The packages are installed."

cd $BIG
curl -fsSL 'https://go.dev/dl/?mode=json' -o go.json
read -r gofile gosha < <(python3 -c 'import json; r=json.load(open("go.json"))[0]; f=[f for f in r["files"] if f["os"]=="linux" and f["arch"]=="arm64" and f["kind"]=="archive"][0]; print(f["filename"], f["sha256"])')
curl -fsSL -o $gofile https://go.dev/dl/$gofile
echo "$gosha  $gofile" | sha256sum -c -
tar -xzf $gofile
rm $gofile
export PATH=$BIG/go/bin:$PATH GOPATH=$BIG/gopath GOCACHE=$BIG/gocache GOFLAGS=-mod=mod CGO_ENABLED=0 GOTOOLCHAIN=local
note "$(go version) passed its checksum."

git clone -q https://github.com/pingcap/go-ycsb src-ycsb
git -C src-ycsb checkout -q f030f9942393a8febbf4365c2d582711723159f5
git -C src-ycsb apply $REPO/benchmark/go-ycsb.patch
cp -r src-ycsb/workloads $B/workloads
(cd src-ycsb && go mod edit -require=GoLogDB/benchmark@v0.0.0 -replace=GoLogDB/benchmark=$REPO/benchmark -require=GoLogDB@v0.0.0 -replace=GoLogDB=$REPO && go build -o $B/bin/ ./cmd/go-ycsb)
(cd $REPO/benchmark && go build -o $B/bin/ ./cmd/benchmark ./cmd/server-control-endpoint ./cmd/operation-benchmark ./cmd/create-project-credential ./cmd/synchronous-writes)
if [ $ROLE = server ]; then
LOADGEN=$2 NAME=$3 TAG=$4 PLAN=$5 STORE=$6 REPLICA=${7:-}
(cd $REPO && go build -o $B/bin/gologdb .)
curl -fsSL -o etcd.tgz https://github.com/etcd-io/etcd/releases/download/v3.7.5/etcd-v3.7.5-linux-arm64.tar.gz
echo 'f213bf7cad661ff125d07dae8f9453425861a214e27946eab7d71babba20b9db  etcd.tgz' | sha256sum -c -
tar -xzf etcd.tgz --strip-components=1 -C $B/bin etcd-v3.7.5-linux-arm64/etcd
rm etcd.tgz
curl -fsSL -o valkey.tgz https://github.com/valkey-io/valkey/archive/refs/tags/9.2.2.tar.gz
echo '3f9c5968701a17f16497f77396e2d1ea658c65533a455a0584d7d93fb6c072c8  valkey.tgz' | sha256sum -c -
mkdir valkey-src
tar -xzf valkey.tgz --strip-components=1 -C valkey-src
make -s -C valkey-src -j"$(nproc)" BUILD_TLS=yes valkey-server
cp valkey-src/src/valkey-server $B/bin/
rm -rf valkey.tgz valkey-src
note "The benchmark programs are built."

echo $ip > $B/ip
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout $B/ca.key -out $B/pub/ca.pem -days 2 -subj /CN=bench-ca
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout $B/server.key -out $B/server.csr -subj /CN=bench-server
printf 'subjectAltName=IP:%s,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' $ip > $B/san.cnf
openssl x509 -req -in $B/server.csr -CA $B/pub/ca.pem -CAkey $B/ca.key -CAcreateserial -days 2 -out $B/server.pem -extfile $B/san.cnf
head -c 24 /dev/urandom | base64 | tr -d '\n' > $B/adminpw
head -c 24 /dev/urandom | base64 | tr -d '\n' > $B/pub/projpw
cp $B/server.pem $B/server.key $B/pub/
# gologdb hash reads the password from a terminal, which script supplies.
(cat $B/adminpw; echo) | script -qec "$B/bin/gologdb hash > $B/adminhash" /dev/null > /dev/null
[ -s $B/adminhash ]
head -c 24 /dev/urandom | base64 | tr -d '\n' > $B/pub/replpw
(cat $B/pub/replpw; echo) | script -qec "$B/bin/gologdb hash > $B/replhash" /dev/null > /dev/null
[ -s $B/replhash ]
nft add table inet bench
nft 'add chain inet bench in { type filter hook input priority 0; }'
nft 'add chain inet bench out { type filter hook output priority 0; }'
nft add counter inet bench cin
nft add counter inet bench cout
nft "add rule inet bench in iifname != \"lo\" tcp dport { $PORTS } counter name cin"
nft "add rule inet bench out oifname != \"lo\" tcp sport { $PORTS } counter name cout"
fi
touch $B/pub/ready
systemd-run --unit=bench-server-control-endpoint -p LimitNOFILE=65536 --setenv=BIG=$BIG --setenv=HOME=/root $B/bin/server-control-endpoint $B
note "The instance is ready at $ip."
[ $ROLE = loadgen ] && exit 0
case $PLAN in
embedded | syncinprocess | readbuffers)
	setsid $B/bin/benchmark server $PLAN-run $TAG $STORE > $B/out/$PLAN.log 2>&1 < /dev/null &
	note "The $PLAN run is started."
	exit 0 ;;
replica) exit 0 ;;
esac
until curl -sf --max-time 10 "http://$LOADGEN:8000/do?a=run-plan&a=$NAME&a=$TAG&a=$ip&a=$PLAN&a=$STORE${REPLICA:+&a=$REPLICA}"; do sleep 10; done
note "The run-plan script is started."
