# shared-functions.sh holds what start-instance.sh reads.
B=/opt/bench
REPO=${REPO:-/opt/gologdb}
BIG=${BIG:-/opt/store-volume}
TTY=${TTY:-/dev/ttyS0}
PORTS="7001, 6379, 2379"
