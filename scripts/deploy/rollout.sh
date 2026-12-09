#!/usr/bin/env bash
# Roll out new binaries to the Vultr devnet with a simultaneous stop/start (no node misses blocks).
set -euo pipefail
cd "$(dirname "$0")/../.."
SSH=(ssh -i .deploy/id_ed25519 -o UserKnownHostsFile=.deploy/known_hosts -o BatchMode=yes -o ConnectTimeout=10)
RS="ssh -i .deploy/id_ed25519 -o UserKnownHostsFile=.deploy/known_hosts -o BatchMode=yes"
IPS=$(python3 -c 'import json; s=json.load(open(".deploy/state.json")); print(" ".join(v["ip"] for k,v in sorted(s["servers"].items())))')
INFRA=$(python3 -c 'import json; s=json.load(open(".deploy/state.json")); print(s["servers"]["val0"]["ip"])')
for ip in $IPS; do rsync -az -e "$RS" target/release/abci-simplex "root@$ip:/opt/cw/bin/abci-simplex.new" & done; wait
rsync -az -e "$RS" ../celestia-node/build/celestia "root@$INFRA:/opt/cw/bin/celestia.new"
rsync -az --delete --exclude bootnodes.json --exclude config.json -e "$RS" explorer/dist/ "root@$INFRA:/opt/cw/www/"
echo uploaded
for ip in $IPS; do "${SSH[@]}" "root@$ip" 'systemctl stop $(systemctl list-units --plain --no-legend "cw-node*" "cw-app*" | cut -d" " -f1)' & done; wait
for ip in $IPS; do "${SSH[@]}" "root@$ip" 'mv /opt/cw/bin/abci-simplex.new /opt/cw/bin/abci-simplex' & done; wait
for ip in $IPS; do "${SSH[@]}" "root@$ip" 'systemctl start $(systemctl list-unit-files --plain --no-legend "cw-node*" | cut -d" " -f1)' & done; wait
echo "nodes restarted"
"${SSH[@]}" "root@$INFRA" 'systemctl stop cw-bridge && mv /opt/cw/bin/celestia.new /opt/cw/bin/celestia && systemctl start cw-bridge'
echo "bridge restarted"
