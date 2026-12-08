#!/usr/bin/env bash
# Deploys the sharded Raft KV store to 3 Azure VMs (one node per VM) and
# runs tests and fault injection against the live deployment.
#
#   deploy/azure/azure.sh login        sign in to Azure (device code, in your browser)
#   deploy/azure/azure.sh up           create the VMs and network, then deploy
#   deploy/azure/azure.sh deploy       ship the committed code (HEAD) to the VMs and restart
#   deploy/azure/azure.sh status       containers, ranges and leaders
#   deploy/azure/azure.sh url          the web UI addresses (visualizer, metadata dashboard)
#   deploy/azure/azure.sh split KEY    split the range that owns KEY at KEY (admin login)
#   deploy/azure/azure.sh rebalance    spread range leaders evenly across nodes (admin login)
#   deploy/azure/azure.sh allow_ssh    allow SSH from your current IP (after switching networks)
#   deploy/azure/azure.sh admin        the logins for the UI's admin controls and Grafana
#   deploy/azure/azure.sh bench [kv|bank|linear] [seconds]
#   deploy/azure/azure.sh crash N | restart N | isolate N | delay N 100ms | heal [N]
#   deploy/azure/azure.sh chaos [seconds]
#   deploy/azure/azure.sh ssh N
#   deploy/azure/azure.sh down         delete everything (the whole resource group)
#
# Settings (environment variables):
#   RG=kvstore-rg  LOCATION=centralus  VM_SIZE=Standard_B2ps_v2 (ARM64)  IMAGE=<Ubuntu 22.04 arm64>
#   SUBSCRIPTION=<name or id; default: the CLI's current subscription>
#   SSH_CIDR=<your public IP>/32  UI_CIDR=*  AUTO_SPLIT_KEYS=0
#   DEPLOY_REF=<git ref to deploy, e.g. origin/main; default: HEAD>. Another ref
#     runs as a separate Docker project with its own data, with this
#     checkout's deploy files; deploying HEAD again switches back.
#   DNS_LABEL=<label for <label>.<location>.cloudapp.azure.com; default: random>
#
# The Azure CLI runs from its official Docker image when `az` is not installed.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
HERE="$ROOT/deploy/azure"
STATE="$HERE/.state"
SITE="$HERE/.site"     # the UI's DNS label
ADMIN="$HERE/.admin"   # admin login: line 1 user:password, line 2 bcrypt hash
GRAFANA="$HERE/.grafana"  # Grafana admin password
RG="${RG:-kvstore-rg}"
# Defaults fit Azure for Students: its allowed regions include centralus and
# its quota covers the ARM64 Bpsv2 family (the images build natively on ARM).
LOCATION="${LOCATION:-centralus}"
VM_SIZE="${VM_SIZE:-Standard_B2ps_v2}"
IMAGE="${IMAGE:-Canonical:0001-com-ubuntu-server-jammy:22_04-lts-arm64:latest}"
# Standard SSD: a 30 GB Premium disk (P4) is capped at 120 IOPS, which Raft
# and Pebble fsyncs exhaust; a 30 GB Standard SSD (E4) allows 500 and costs less.
DISK_SKU="${DISK_SKU:-StandardSSD_LRS}"
UI_CIDR="${UI_CIDR:-*}"
AUTO_SPLIT_KEYS="${AUTO_SPLIT_KEYS:-0}"
KEY="${KEY:-$HOME/.ssh/kvstore_azure}"
USER_NAME=azureuser
NODES=(1 2 3)
REF="${DEPLOY_REF:-HEAD}"
# HEAD keeps the original project (and its data volumes); any other ref
# gets its own project so the two never share data.
if [ "$REF" = HEAD ]; then PROJECT=kvstore OTHER=kvstore-alt; else PROJECT=kvstore-alt OTHER=kvstore; fi
private_ip() { echo "10.10.0.1$1"; }

log() { printf '\033[1m==> %s\033[0m\n' "$*"; }
die() { echo "error: $*" >&2; exit 1; }

az() {
  if type -P az >/dev/null 2>&1; then
    command az "$@"
  else
    mkdir -p "$HOME/.azure"
    docker run --rm -i -v "$HOME/.azure:/root/.azure" -v "$HERE:/work" -w /work \
      mcr.microsoft.com/azure-cli az "$@"
  fi
}

# The CLI container sees this directory as /work.
cloud_init_path() {
  if type -P az >/dev/null 2>&1; then echo "$HERE/cloud-init.yml"; else echo /work/cloud-init.yml; fi
}

public_ip() {
  [ -f "$STATE" ] || die "no deployment found; run: $0 up"
  awk -v n="$1" '$1==n {print $2}' "$STATE"
}

ssh_opts=(-i "$KEY" -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$HERE/.known_hosts" -o ConnectTimeout=10 -o LogLevel=ERROR)
on() { local n=$1; shift; ssh "${ssh_opts[@]}" "$USER_NAME@$(public_ip "$n")" "$@"; }

cmd_login() {
  az login --use-device-code >/dev/null
  az account show --query '{subscription:name, user:user.name}' -o table
}

ensure_key() {
  if [ ! -f "$KEY" ]; then
    log "creating SSH key $KEY"
    ssh-keygen -t rsa -b 4096 -N "" -C kvstore-azure -f "$KEY" >/dev/null
  fi
}

cmd_up() {
  ensure_key
  az account show >/dev/null 2>&1 || die "not signed in; run: $0 login"
  [ -n "${SUBSCRIPTION:-}" ] && az account set --subscription "$SUBSCRIPTION"
  log "subscription: $(az account show --query name -o tsv | tr -d '\r')"
  local cidr="${SSH_CIDR:-}"
  if [ -z "$cidr" ]; then
    cidr="$(curl -fsS https://api.ipify.org)/32" || die "could not detect your public IP; set SSH_CIDR"
  fi
  log "resource group $RG in $LOCATION"
  az group create -n "$RG" -l "$LOCATION" -o none
  log "network 10.10.0.0/24 (SSH from $cidr, web UI from $UI_CIDR)"
  az network nsg create -g "$RG" -n kv-nsg -o none
  az network nsg rule create -g "$RG" --nsg-name kv-nsg -n ssh --priority 100 \
    --source-address-prefixes "$cidr" --destination-port-ranges 22 --access Allow --protocol Tcp -o none
  az network nsg rule create -g "$RG" --nsg-name kv-nsg -n web-ui --priority 110 \
    --source-address-prefixes "$UI_CIDR" --destination-port-ranges 80 --access Allow --protocol Tcp -o none
  az network vnet create -g "$RG" -n kv-vnet --address-prefix 10.10.0.0/16 \
    --subnet-name kv-subnet --subnet-prefix 10.10.0.0/24 -o none
  az network vnet subnet update -g "$RG" --vnet-name kv-vnet -n kv-subnet --network-security-group kv-nsg -o none

  local pub; pub="$(cat "$KEY.pub")"
  for n in "${NODES[@]}"; do
    log "VM kv$n ($VM_SIZE, private IP $(private_ip "$n"))"
    az vm create -g "$RG" -n "kv$n" --image "$IMAGE" --size "$VM_SIZE" \
      --admin-username "$USER_NAME" --ssh-key-values "$pub" \
      --vnet-name kv-vnet --subnet kv-subnet --private-ip-address "$(private_ip "$n")" \
      --public-ip-sku Standard --nsg "" --os-disk-size-gb 30 --storage-sku "$DISK_SKU" \
      --custom-data "$(cloud_init_path)" --no-wait -o none
  done
  log "waiting for the VMs"
  for n in "${NODES[@]}"; do az vm wait -g "$RG" -n "kv$n" --created -o none; done
  : >"$STATE"
  for n in "${NODES[@]}"; do
    echo "$n $(az vm show -d -g "$RG" -n "kv$n" --query publicIps -o tsv | tr -d '\r')" >>"$STATE"
  done
  cat "$STATE"
  cmd_deploy
}

# Public entry point: a DNS name on VM 1's IP (needed for the Let's Encrypt
# certificate) and HTTPS through the firewall. Safe to run repeatedly.
ensure_web() {
  [ -s "$SITE" ] || echo "${DNS_LABEL:-kvstore-$(openssl rand -hex 3)}" >"$SITE"
  az network nsg rule show -g "$RG" --nsg-name kv-nsg -n https -o none 2>/dev/null \
    || az network nsg rule create -g "$RG" --nsg-name kv-nsg -n https --priority 120 \
      --source-address-prefixes "$UI_CIDR" --destination-port-ranges 443 --access Allow --protocol Tcp -o none
  az network nsg rule show -g "$RG" --nsg-name kv-nsg -n dashboard -o none 2>/dev/null \
    || az network nsg rule create -g "$RG" --nsg-name kv-nsg -n dashboard --priority 130 \
      --source-address-prefixes "$UI_CIDR" --destination-port-ranges 8443 --access Allow --protocol Tcp -o none
  az network nsg rule show -g "$RG" --nsg-name kv-nsg -n grafana -o none 2>/dev/null \
    || az network nsg rule create -g "$RG" --nsg-name kv-nsg -n grafana --priority 140 \
      --source-address-prefixes "$UI_CIDR" --destination-port-ranges 9443 --access Allow --protocol Tcp -o none
  az network public-ip update -g "$RG" -n kv1PublicIP --dns-name "$(cat "$SITE")" -o none
  cmd_allow_ssh
}

# SSH stays limited to one address; move it to this machine's current public
# IP (e.g. after switching networks). SSH_CIDR overrides the detected address.
cmd_allow_ssh() {
  local cidr="${SSH_CIDR:-$(curl -fsS https://api.ipify.org)/32}"
  az network nsg rule update -g "$RG" --nsg-name kv-nsg -n ssh --source-address-prefixes "$cidr" -o none
  log "SSH allowed from $cidr only"
}

site_address() { echo "$(cat "$SITE").$LOCATION.cloudapp.azure.com"; }

ensure_admin() {
  [ -n "$(sed -n 2p "$ADMIN" 2>/dev/null)" ] && return 0
  local pw hash; pw="$(openssl rand -base64 24 | tr -d '/+=' | cut -c1-20)"
  hash="$(docker run --rm caddy:2 caddy hash-password --plaintext "$pw" | tr -d '\r')"
  case "$hash" in \$2*) ;; *) die "could not hash the admin password (is Docker running?)" ;; esac
  (umask 077; printf 'admin:%s\n%s\n' "$pw" "$hash" >"$ADMIN")
}

ensure_grafana() {
  [ -s "$GRAFANA" ] && return 0
  (umask 077; openssl rand -base64 24 | tr -d '/+=' | cut -c1-20 >"$GRAFANA")
}

# Prometheus scrape targets: every KV node's HTTP port over the private
# network, and the visualizer on VM 1's loopback.
prometheus_targets() {
  on 1 'mkdir -p ~/kvstore/deploy/azure/.targets'
  local nodes="" i
  for i in "${NODES[@]}"; do
    nodes+="${nodes:+,}{\"targets\": [\"$(private_ip "$i"):8081\"], \"labels\": {\"node\": \"kv$i\"}}"
  done
  echo "[$nodes]" | on 1 'cat > ~/kvstore/deploy/azure/.targets/kvnodes.json'
  echo '[{"targets": ["127.0.0.1:8090"], "labels": {"node": "visualizer"}}]' \
    | on 1 'cat > ~/kvstore/deploy/azure/.targets/visualizer.json'
}

env_file() {
  local n=$1 kv="" khttp="" mraft="" mhttp="" murls="" rnodes="" kaddrs="" kurls=""
  for i in "${NODES[@]}"; do
    local ip; ip=$(private_ip "$i")
    kv+="${kv:+,}$i=$ip:7000"; khttp+="${khttp:+,}$i=$ip:8081"
    mraft+="${mraft:+,}$i=$ip:9090"; mhttp+="${mhttp:+,}$i=$ip:8080"
    murls+="${murls:+,}http://$ip:8080"; rnodes+="${rnodes:+,}$i=$ip:8081"
    kaddrs+="${kaddrs:+,}$ip:7000"; kurls+="${kurls:+,}http://$ip:8081"
  done
  cat <<EOF
NODE_ID=$n
KV_PEERS=$kv
KV_HTTP_PEERS=$khttp
METADATA_URLS=$murls
METADATA_PEERS=$mraft
METADATA_HTTP_PEERS=$mhttp
RANGE_NODES=$rnodes
AUTO_SPLIT_KEYS=$AUTO_SPLIT_KEYS
KV_ADDRS=$kaddrs
KV_HTTP_URLS=$kurls
EOF
  if [ "$n" = 1 ]; then
    # Single quotes keep Compose from expanding the $ signs in the hash.
    echo "SITE_ADDRESS=$(site_address)"
    echo "ADMIN_USER=$(head -1 "$ADMIN" | cut -d: -f1)"
    echo "ADMIN_HASH='$(sed -n 2p "$ADMIN")'"
    echo "GRAFANA_ADMIN_PASSWORD='$(cat "$GRAFANA")'"
  fi
}

deploy_one() {
  local n=$1
  until on "$n" true 2>/dev/null; do sleep 5; done
  on "$n" 'cloud-init status --wait >/dev/null 2>&1 || true; until docker info >/dev/null 2>&1 || sudo docker info >/dev/null 2>&1; do sleep 3; done'
  git -C "$ROOT" archive --format=tar "$REF" | on "$n" 'rm -rf ~/kvstore && mkdir -p ~/kvstore && tar -x -C ~/kvstore'
  if [ "$REF" != HEAD ]; then
    # Older refs may lack the Azure deploy files; use this checkout's.
    git -C "$ROOT" archive --format=tar HEAD deploy/azure 2-SharingAndMetadata/Dockerfile | on "$n" 'tar -x -C ~/kvstore'
  fi
  env_file "$n" | on "$n" 'cat > ~/kvstore/deploy/azure/.env'
  [ "$n" = 1 ] && prometheus_targets
  local profile="" recreate="" compose
  [ "$n" = 1 ] && profile="--profile ui"
  compose="sudo docker compose -p $PROJECT $profile --env-file .env -f node-compose.yml"
  # The UI and proxy bind-mount files from ~/kvstore, which was just replaced;
  # recreate them so they see the new files, not the deleted directory.
  [ "$n" = 1 ] && recreate="&& $compose up -d --force-recreate ui prometheus grafana proxy"
  on "$n" "cd ~/kvstore/deploy/azure && (sudo docker compose -p $OTHER down --remove-orphans >/dev/null 2>&1 || true) && $compose up -d --build $recreate" >"$HERE/.deploy-$n.log" 2>&1 \
    || { tail -20 "$HERE/.deploy-$n.log"; die "deploy on kv$n failed (log: $HERE/.deploy-$n.log)"; }
  echo "kv$n deployed"
}

cmd_deploy() {
  [ "$REF" != HEAD ] || [ -z "$(git -C "$ROOT" status --porcelain -- . ':!deploy/azure/.state' ':!deploy/azure/.known_hosts')" ] \
    || echo "note: uncommitted changes are not deployed; deploying commit $(git -C "$ROOT" rev-parse --short HEAD)"
  ensure_admin
  ensure_grafana
  ensure_web
  log "public entry point: https://$(site_address)"
  log "deploying $REF ($(git -C "$ROOT" rev-parse --short "$REF")) as project $PROJECT"
  log "building and starting on all VMs (first build takes a few minutes)"
  local pids=()
  for n in "${NODES[@]}"; do deploy_one "$n" & pids+=($!); done
  for p in "${pids[@]}"; do wait "$p"; done
  cmd_register
  cmd_status
  cmd_url
  log "admin login for split / rebalance: $0 admin"
}

cmd_register() {
  log "registering ranges with the metadata service"
  for _ in $(seq 1 40); do
    if on 1 "sudo docker exec metadata python -m backend.cmd.ranges register --node-url http://$(private_ip 1):8081 --range-ids 1,2 --metadata-url http://127.0.0.1:8080" >/dev/null 2>&1 \
      || on 1 "curl -fsS http://127.0.0.1:8080/api/metadata/ranges" 2>/dev/null | grep -q '"id"'; then
      return 0
    fi
    sleep 3
  done
  die "range registration did not succeed"
}

cmd_status() {
  for n in "${NODES[@]}"; do
    echo "kv$n ($(public_ip "$n")): $(on "$n" "sudo docker ps --format '{{.Names}}={{.Status}}' | tr '\n' ' '")"
  done
  on 1 "curl -fsS http://127.0.0.1:8080/api/metadata/ranges" | python3 -c "$(cat <<'PY'
import json, sys
d = json.load(sys.stdin)
print("metadata version", d["version"])
for r in d["ranges"]:
    start, end = r["startKey"] or "-inf", r["endKey"] or "+inf"
    print("  range %6d  [%s, %s)  leader node %s" % (r["id"], start, end, r["leaderId"]))
PY
)"
}

cmd_url() {
  if [ -s "$SITE" ]; then
    echo "visualizer:         https://$(site_address)"
    echo "metadata dashboard: https://$(site_address):8443"
    echo "grafana:            https://$(site_address):9443"
  else
    echo "http://$(public_ip 1)"
  fi
}

admin_post() {
  [ -s "$ADMIN" ] || die "no admin login yet; run: $0 deploy"
  curl -fsS -u "$(head -1 "$ADMIN")" -H "Content-Type: application/json" -d "$2" \
    "https://$(site_address):8443/api/admin/$1"
  echo
}

cmd_split() { [ -n "${1:-}" ] || die "usage: $0 split KEY"; admin_post split "{\"key\": \"$1\"}"; sleep 2; cmd_status; }
cmd_rebalance() { admin_post rebalance '{}'; sleep 2; cmd_status; }

cmd_admin() {
  [ -s "$ADMIN" ] || die "no admin login yet; run: $0 deploy"
  echo "user: $(head -1 "$ADMIN" | cut -d: -f1)"
  echo "password: $(head -1 "$ADMIN" | cut -d: -f2-)"
  if [ -s "$GRAFANA" ]; then echo "grafana (https://$(site_address):9443): admin / $(cat "$GRAFANA")"; fi
}

cmd_bench() {
  local workload=${1:-bank} secs=${2:-20} addrs
  addrs="$(private_ip 1):7000,$(private_ip 2):7000,$(private_ip 3):7000"
  on 1 "sudo docker run --rm --network host --entrypoint kvbench kvstore:dev --addrs $addrs --workload $workload --duration ${secs}s --concurrency 8"
}

# Faults act on the real VMs: process crashes, iptables partitions on the
# private network, and tc netem delay.
cmd_crash() { on "$1" 'sudo docker kill kv >/dev/null && echo "kv killed"'; }
cmd_restart() { on "$1" 'sudo docker start kv metadata >/dev/null && echo "kv restarted"'; }
cmd_isolate() {
  local n=$1 others=""
  for i in "${NODES[@]}"; do [ "$i" = "$n" ] || others+="$(private_ip "$i") "; done
  on "$n" "sudo iptables -N KVFAULT 2>/dev/null; sudo iptables -C INPUT -j KVFAULT 2>/dev/null || sudo iptables -I INPUT -j KVFAULT; sudo iptables -C OUTPUT -j KVFAULT 2>/dev/null || sudo iptables -I OUTPUT -j KVFAULT; for ip in $others; do sudo iptables -A KVFAULT -s \$ip -j DROP; sudo iptables -A KVFAULT -d \$ip -j DROP; done; echo 'kv$n isolated from $others'"
}
cmd_delay() {
  local n=$1 d=${2:-100ms}
  on "$n" "dev=\$(ip route show default | awk '{print \$5; exit}'); sudo tc qdisc replace dev \$dev root netem delay $d && echo \"added $d delay on kv$n\""
}
cmd_heal() {
  local targets=("${NODES[@]}"); [ $# -gt 0 ] && targets=("$1")
  for n in "${targets[@]}"; do
    on "$n" "sudo iptables -F KVFAULT 2>/dev/null; dev=\$(ip route show default | awk '{print \$5; exit}'); sudo tc qdisc del dev \$dev root 2>/dev/null; sudo docker start kv metadata >/dev/null; true"
  done
  echo "healed"
}
cmd_chaos() {
  local secs=${1:-60} end=$((SECONDS + ${1:-60}))
  while [ $SECONDS -lt $end ]; do
    local n=$((RANDOM % 3 + 1))
    case $((RANDOM % 3)) in
      0) echo "chaos: crash kv$n"; cmd_crash "$n" ;;
      1) echo "chaos: isolate kv$n"; cmd_isolate "$n" ;;
      2) echo "chaos: 50ms delay on kv$n"; cmd_delay "$n" 50ms ;;
    esac
    sleep 6
    cmd_heal "$n" >/dev/null
    sleep 4
  done
  cmd_heal
}

cmd_ssh() { local n=${1:-1}; [ $# -gt 0 ] && shift; on "$n" "$@"; }

cmd_down() {
  log "deleting resource group $RG (all VMs, disks, IPs and the network)"
  az group delete -n "$RG" --yes
  rm -f "$STATE" "$HERE/.known_hosts"
}

case "${1:-}" in
  login | up | deploy | register | status | url | admin | allow_ssh | split | rebalance | bench | crash | restart | isolate | delay | heal | chaos | ssh | down)
    c=$1; shift; "cmd_$c" "$@" ;;
  *) sed -n '2,29p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
