#!/usr/bin/env python3
"""Deploy a celestia-app devnet on abci-simplex to Vultr, with a celestia-node bridge and the
explorer (Lumina light node in the browser).

    export VULTR_API_KEY=...
    python3 scripts/deploy/vultr.py up        # create servers, genesis, services, explorer
    python3 scripts/deploy/vultr.py status    # heights on every node, explorer URL
    python3 scripts/deploy/vultr.py ssh <i|infra>
    python3 scripts/deploy/vultr.py down      # delete servers, firewall group and SSH key

Layout: one validator per server (VALIDATOR_REGIONS), plus an infra server running a full node,
the celestia-node bridge, the explorer behind Caddy (HTTPS on <ip>.sslip.io, a free hostname,
which browsers need for WebTransport), and a blob generator so squares are not empty.

Needs locally: build/celestia-appd, target/release/abci-simplex (built for the servers' OS, see
BUILD below), ../celestia-node/build/celestia, explorer/dist (explorer/build.sh), caddy.
State (server ids, IPs, generated homes) lives in .deploy/.

Experimental and unaudited: for test networks only.
"""
import json
import os
import shlex
import subprocess
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEPLOY = os.path.join(ROOT, ".deploy")
STATE = os.path.join(DEPLOY, "state.json")
KEY = os.path.join(DEPLOY, "id_ed25519")
TAG = "commonware-abci-devnet"
API = "https://api.vultr.com/v2"

CHAIN_ID = os.environ.get("CHAIN_ID", "simplex-devnet-1")
# (region, city, [lat, lon]) per genesis validator.
VALIDATOR_REGIONS = [
    ("ewr", "New Jersey", [40.73, -74.17]),
    ("ord", "Chicago", [41.88, -87.63]),
    ("dfw", "Dallas", [32.78, -96.80]),
    ("lax", "Los Angeles", [34.05, -118.24]),
]
STAKES = os.environ.get("STAKES", "300,300,100,100")
INFRA_REGION = ("ewr", "New Jersey", [40.73, -74.17])
VALIDATOR_PLAN = os.environ.get("VALIDATOR_PLAN", "vc2-2c-4gb")
INFRA_PLAN = os.environ.get("INFRA_PLAN", "vc2-4c-8gb")
# Run the full node, bridge, explorer and blob generator on val0's server instead of a separate
# one (e.g. when the account's monthly fee limit allows no fifth server).
COLOCATE = os.environ.get("COLOCATE", "1") == "1"
OS_NAME = os.environ.get("OS_NAME", "Ubuntu 26.04 LTS x64")

SIMD = os.environ.get("SIMD", os.path.join(ROOT, "build/celestia-appd"))
NODE = os.environ.get("NODE", os.path.join(ROOT, "target/release/abci-simplex"))
CELESTIA = os.environ.get("CELESTIA", os.path.join(ROOT, "../celestia-node/build/celestia"))
CADDY = os.environ.get("CADDY", subprocess.run(["sh", "-c", "command -v caddy"], capture_output=True, text=True).stdout.strip())
EXPLORER = os.path.join(ROOT, "explorer/dist")

N = len(VALIDATOR_REGIONS)
FULL = N  # index of the infra server's full node
# The bridge reads blocks and finality proofs from a node that has the finalization certificate of
# every height. A node that caught up by backfill only has certificates from then on, so use node0
# (a validator on the same server, live from genesis) rather than the full node.
BRIDGE_CORE = int(os.environ.get("BRIDGE_CORE", "0"))
REMOTE = "/opt/cw"


def abci_port(i): return 26658 + 10 * i
def rpc_port(i): return 26657 + 10 * i
def p2p_port(i): return 3000 + i
def app_grpc_port(i): return 9090 + 10 * i
def block_api_port(i): return 9098 + 10 * i


# ---- Vultr API ---------------------------------------------------------------------------------

def api(method, path, body=None):
    key = os.environ.get("VULTR_API_KEY")
    if not key:
        sys.exit("VULTR_API_KEY is not set")
    req = urllib.request.Request(API + path, method=method, data=json.dumps(body).encode() if body else None,
                                 headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    for attempt in range(5):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                data = r.read()
                return json.loads(data) if data else {}
        except urllib.error.HTTPError as e:
            if e.code == 429 and attempt < 4:
                time.sleep(2 + attempt)
                continue
            raise RuntimeError(f"Vultr {method} {path}: {e.code} {e.read().decode()[:300]}") from None


def paged(path, key):
    out, cursor = [], ""
    while True:
        r = api("GET", f"{path}?per_page=500" + (f"&cursor={cursor}" if cursor else ""))
        out += r[key]
        cursor = r.get("meta", {}).get("links", {}).get("next", "")
        if not cursor:
            return out


def load_state():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def save_state(s):
    os.makedirs(DEPLOY, exist_ok=True)
    json.dump(s, open(STATE, "w"), indent=2)


# ---- shell helpers -----------------------------------------------------------------------------

def sh(*args, **kw):
    return subprocess.run(args, check=True, text=True, capture_output=kw.pop("capture", True), **kw).stdout


SSH_OPTS = ["-i", KEY, "-o", "StrictHostKeyChecking=accept-new", "-o", f"UserKnownHostsFile={DEPLOY}/known_hosts",
            "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15", "-o", "BatchMode=yes"]


def ssh(ip, cmd, check=True, capture=True):
    r = subprocess.run(["ssh", *SSH_OPTS, f"root@{ip}", cmd], text=True, capture_output=capture)
    if check and r.returncode != 0:
        raise RuntimeError(f"ssh {ip}: {cmd[:120]}\n{(r.stderr or '')[-2000:]}")
    return r.stdout


def rsync(ip, src, dst, *extra):
    # rsync creates only the last path component; make the parents first.
    parent = dst.rstrip("/").rsplit("/", 1)[0] or "/"
    subprocess.run(["rsync", "-az", "--partial", *extra, f"--rsync-path=mkdir -p {shlex.quote(parent)} && rsync",
                    "-e", "ssh " + " ".join(map(shlex.quote, SSH_OPTS)),
                    src, f"root@{ip}:{dst}"], check=True)


def put(ip, path, content, mode="644"):
    subprocess.run(["ssh", *SSH_OPTS, f"root@{ip}", f"mkdir -p {shlex.quote(os.path.dirname(path))} && "
                    f"cat > {shlex.quote(path)} && chmod {mode} {shlex.quote(path)}"],
                   input=content, text=True, check=True)


# ---- servers -----------------------------------------------------------------------------------

def ensure_ssh_key(s):
    if not os.path.exists(KEY):
        os.makedirs(DEPLOY, exist_ok=True)
        sh("ssh-keygen", "-t", "ed25519", "-N", "", "-C", TAG, "-f", KEY)
    if s.get("sshkey_id"):
        return
    pub = open(KEY + ".pub").read().strip()
    s["sshkey_id"] = api("POST", "/ssh-keys", {"name": TAG, "ssh_key": pub})["ssh_key"]["id"]
    save_state(s)


def ensure_firewall(s):
    if s.get("firewall_id"):
        return
    fw = api("POST", "/firewalls", {"description": TAG})["firewall_group"]["id"]
    rules = [("tcp", "22"), ("tcp", "3000:3010"), ("tcp", "80"), ("tcp", "443"), ("udp", "443"),
             ("tcp", "2121"), ("udp", "2121")]
    for proto, port in rules:
        for ip_type, subnet in (("v4", "0.0.0.0"), ("v6", "::")):
            api("POST", f"/firewalls/{fw}/rules", {"ip_type": ip_type, "protocol": proto, "subnet": subnet,
                                                    "subnet_size": 0, "port": port, "notes": TAG})
    s["firewall_id"] = fw
    save_state(s)


def os_id():
    for o in paged("/os", "os"):
        if o["name"] == OS_NAME:
            return o["id"]
    sys.exit(f"OS {OS_NAME!r} not offered; set OS_NAME (see GET /v2/os)")


def create_servers(s):
    servers = s.setdefault("servers", {})
    oid = os_id()
    wanted = {f"val{i}": (r[0], VALIDATOR_PLAN) for i, r in enumerate(VALIDATOR_REGIONS)}
    if not COLOCATE:
        wanted["infra"] = (INFRA_REGION[0], INFRA_PLAN)
    for name, (region, plan) in wanted.items():
        if name in servers:
            continue
        inst = api("POST", "/instances", {
            "region": region, "plan": plan, "os_id": oid, "label": f"{TAG}-{name}", "hostname": f"cw-{name}",
            "tags": [TAG], "sshkey_id": [s["sshkey_id"]], "firewall_group_id": s["firewall_id"],
            "backups": "disabled", "enable_ipv6": False})["instance"]
        servers[name] = {"id": inst["id"], "region": region, "plan": plan}
        save_state(s)
        print(f"created {name}: {region} {plan} ({inst['id']})")
    print("waiting for servers to boot…")
    for name, srv in servers.items():
        for _ in range(120):
            inst = api("GET", f"/instances/{srv['id']}")["instance"]
            if inst["status"] == "active" and inst["main_ip"] not in ("", "0.0.0.0"):
                srv["ip"] = inst["main_ip"]
                break
            time.sleep(5)
        else:
            sys.exit(f"{name} did not become active")
        save_state(s)
    for name, srv in servers.items():
        for _ in range(60):
            if subprocess.run(["ssh", *SSH_OPTS, f"root@{srv['ip']}", "true"], capture_output=True).returncode == 0:
                break
            time.sleep(5)
        else:
            sys.exit(f"cannot ssh to {name} ({srv['ip']})")
        print(f"{name}: {srv['ip']} ({srv['region']})")


# ---- chain -------------------------------------------------------------------------------------

def infra_ip(s):
    return s["servers"]["infra" if "infra" in s["servers"] else "val0"]["ip"]


def host_of(s, i):
    return infra_ip(s) if i == FULL else s["servers"][f"val{i}"]["ip"]


def init_homes(s):
    homes = os.path.join(DEPLOY, "homes")
    if os.path.exists(os.path.join(homes, "val0/config/genesis.json")):
        return homes
    env = dict(os.environ, APP="celestia", N=str(N), F="1", STAKES=STAKES, DEVNET=homes, SIMD=SIMD, NODE=NODE,
               CHAIN_ID=CHAIN_ID)
    sh(os.path.join(ROOT, "scripts/devnet.sh"), "init", env=env)
    return homes


def node_unit(s, i):
    ip = host_of(s, i)
    home = f"{REMOTE}/val{i}"
    boot = ""
    if i != 0:
        key0 = sh(NODE, "show-node-key", "--home", os.path.join(DEPLOY, "homes/val0")).strip()
        boot = f" --bootstrappers {key0}@{host_of(s, 0)}:{p2p_port(0)}"
    app = f"""[Unit]
Description=celestia-appd (node{i})
After=network-online.target
# The app must never outlive its consensus node: a node that restarts replays the block it was
# executing, and an app still holding that block's uncommitted state (the SDK reuses it) computes a
# different app hash. Stopping or crashing the node stops the app; starting the node starts it.
BindsTo=cw-node{i}.service
[Service]
Environment=HOME=/root
ExecStart={REMOTE}/bin/celestia-appd start --home {home} --with-comet=false --transport socket --address tcp://127.0.0.1:{abci_port(i)} --force-no-bbr
Restart=always
RestartSec=3
LimitNOFILE=65536
[Install]
WantedBy=multi-user.target
"""
    node = f"""[Unit]
Description=abci-simplex (node{i})
After=cw-app{i}.service
Requires=cw-app{i}.service
[Service]
Environment=HOME=/root RUST_LOG=info
ExecStart={REMOTE}/bin/abci-simplex start --home {home} --abci tcp://127.0.0.1:{abci_port(i)} --p2p 0.0.0.0:{p2p_port(i)} --p2p-dialable {ip}:{p2p_port(i)} --rpc 127.0.0.1:{rpc_port(i)} --grpc 127.0.0.1:{block_api_port(i)} --moniker node{i}{boot}
Restart=always
RestartSec=3
LimitNOFILE=65536
[Install]
WantedBy=multi-user.target
"""
    return app, node


def provision_base(ip):
    ssh(ip, "sysctl -qw net.core.rmem_max=7500000 net.core.wmem_max=7500000 && "
            "printf 'net.core.rmem_max=7500000\\nnet.core.wmem_max=7500000\\n' > /etc/sysctl.d/90-quic.conf && "
            f"mkdir -p {REMOTE}/bin && (command -v rsync >/dev/null || (apt-get -qq update && apt-get -qq install -y rsync)) && "
            "(ufw disable >/dev/null 2>&1 || true) && "
            "(swapon --show | grep -q /swapfile || (fallocate -l 4G /swapfile && chmod 600 /swapfile && mkswap -q /swapfile "
            "&& swapon /swapfile && echo '/swapfile none swap sw 0 0' >> /etc/fstab))")


def deploy_nodes(s):
    homes = init_homes(s)
    done = set()
    for i in range(N + 1):
        ip = host_of(s, i)
        if ip not in done:
            provision_base(ip)
            done.add(ip)
        rsync(ip, SIMD, f"{REMOTE}/bin/celestia-appd")
        rsync(ip, NODE, f"{REMOTE}/bin/abci-simplex")
        rsync(ip, os.path.join(homes, f"val{i}") + "/", f"{REMOTE}/val{i}/", "--exclude", "*.log", "--exclude", "*.pid")
        app, node = node_unit(s, i)
        put(ip, f"/etc/systemd/system/cw-app{i}.service", app)
        put(ip, f"/etc/systemd/system/cw-node{i}.service", node)
        # Re-runs leave running nodes alone: a restarted node backfills the heights it missed
        # without their finalization certificates, so it can't serve their light proofs.
        ssh(ip, f"systemctl daemon-reload && systemctl enable -q cw-app{i} cw-node{i} && "
                f"(systemctl is-active -q cw-node{i} || (systemctl restart cw-app{i} && sleep 3 && systemctl restart cw-node{i}))")
        print(f"node{i} started on {ip}")


def wait_height(ip, i, h, timeout=300):
    end = time.time() + timeout
    while time.time() < end:
        out = ssh(ip, f"curl -sf 127.0.0.1:{rpc_port(i)}/status || true")
        try:
            if int(json.loads(out)["result"]["sync_info"]["latest_block_height"]) >= h:
                return True
        except Exception:
            pass
        time.sleep(3)
    return False


# ---- infra: bridge, explorer, blobs ------------------------------------------------------------

def sslip(ip):
    return ip.replace(".", "-") + ".sslip.io"


def deploy_infra(s):
    ip = infra_ip(s)
    if not wait_height(ip, FULL, 2):
        sys.exit("the full node is not syncing; check `vultr.py ssh infra` → journalctl -u cw-node4")
    genesis_hash = json.loads(ssh(ip, f"curl -sf '127.0.0.1:{rpc_port(FULL)}/block?height=1'"))["result"]["block_id"]["hash"]
    rsync(ip, CELESTIA, f"{REMOTE}/bin/celestia")
    rsync(ip, CADDY, f"{REMOTE}/bin/caddy")
    rsync(ip, os.path.join(ROOT, "explorer/bootnodes.sh"), f"{REMOTE}/bin/bootnodes.sh")
    rsync(ip, os.path.join(ROOT, "scripts/deploy/blobgen.py"), f"{REMOTE}/bin/blobgen.py")
    bridge = f"{REMOTE}/bridge"
    # The shrex server's per-peer rate and stream limits make browser light nodes wait: most of
    # their sample requests hit Lumina's 1 s open-stream timeout and are retried, so a 16-share
    # square takes seconds. Fine to lift on a demo bridge whose only clients are explorers.
    env = (f"CELESTIA_CUSTOM={CHAIN_ID}:{genesis_hash} CELESTIA_SHREX_DISABLE_RATE_LIMITING=1 "
           "CELESTIA_SHREX_DISABLE_RESOURCE_LIMITS=1")
    ssh(ip, f"test -d {bridge} || ({env} {REMOTE}/bin/celestia bridge init --node.store {bridge} --keyring.backend test >/dev/null 2>&1 && "
            f"sed -i 's|^  ListenAddresses = .*|  ListenAddresses = [\"/ip4/{ip}/tcp/2121\", \"/ip4/{ip}/udp/2121/quic-v1\", \"/ip4/{ip}/udp/2121/quic-v1/webtransport\"]|; "
            f"s|^  NoAnnounceAddresses = .*|  NoAnnounceAddresses = []|' {bridge}/config.toml)")
    put(ip, "/etc/systemd/system/cw-bridge.service", f"""[Unit]
Description=celestia-node bridge
After=cw-node{FULL}.service
[Service]
Environment=HOME=/root {env}
ExecStart={REMOTE}/bin/celestia bridge start --node.store {bridge} --keyring.backend test --core.ip 127.0.0.1 --core.port {app_grpc_port(BRIDGE_CORE)} --core.commonware 127.0.0.1:{block_api_port(BRIDGE_CORE)} --rpc.port 26800 --rpc.skip-auth --rpc.addr 127.0.0.1
Restart=always
RestartSec=5
LimitNOFILE=65536
[Install]
WantedBy=multi-user.target
""")
    # The bridge's WebTransport certificates rotate: refresh the browser bootnodes every minute.
    put(ip, "/etc/systemd/system/cw-bootnodes.service", f"""[Unit]
Description=refresh explorer bootnodes.json
[Service]
Type=oneshot
Environment=PUBLIC_IP={ip}
ExecStart={REMOTE}/bin/bootnodes.sh {REMOTE}/www/bootnodes.json
""")
    put(ip, "/etc/systemd/system/cw-bootnodes.timer", """[Unit]
Description=refresh explorer bootnodes.json
[Timer]
OnBootSec=30
OnUnitActiveSec=60
[Install]
WantedBy=timers.target
""")
    # Explorer: static files + runtime config, RPC proxied (same origin, websocket included).
    validators = []
    for i, (_, city, loc) in enumerate(VALIDATOR_REGIONS):
        info = json.load(open(os.path.join(DEPLOY, f"homes/val{i}/config/priv_validator_key.json")))
        validators.append({"address": info["address"].upper(), "moniker": f"node{i}", "city": city, "location": loc})
    config = {"chain_id": CHAIN_ID, "rpc": "/rpc", "bootnodes_url": "/bootnodes.json", "validators": validators,
              "bridges": [{"name": "bridge + full node + explorer", "city": INFRA_REGION[1],
                           "location": [INFRA_REGION[2][0] - 1.5, INFRA_REGION[2][1] + 1.5]}]}
    rsync(ip, EXPLORER + "/", f"{REMOTE}/www/", "--delete", "--exclude", "bootnodes.json", "--exclude", "config.json")
    put(ip, f"{REMOTE}/www/config.json", json.dumps(config, indent=2))
    host = sslip(ip)
    put(ip, f"{REMOTE}/Caddyfile", f"""{host} {{
	encode zstd gzip
	root * {REMOTE}/www
	handle_path /rpc/* {{
		reverse_proxy 127.0.0.1:{rpc_port(FULL)}
	}}
	header /bootnodes.json Cache-Control no-store
	header /config.json Cache-Control no-store
	file_server
}}
""")
    put(ip, "/etc/systemd/system/cw-caddy.service", f"""[Unit]
Description=Caddy (explorer)
After=network-online.target
[Service]
Environment=HOME=/root
ExecStart={REMOTE}/bin/caddy run --config {REMOTE}/Caddyfile --adapter caddyfile
Restart=always
RestartSec=5
AmbientCapabilities=CAP_NET_BIND_SERVICE
[Install]
WantedBy=multi-user.target
""")
    # Blob generator: PayForBlobs from the funded `alice` account (val0's test keyring).
    rsync(ip, os.path.join(DEPLOY, "homes/val0/keyring-test") + "/", f"{REMOTE}/client/keyring-test/")
    put(ip, "/etc/systemd/system/cw-blobgen.service", f"""[Unit]
Description=blob generator (PayForBlobs)
After=cw-node{FULL}.service
[Service]
Environment=HOME=/root APPD={REMOTE}/bin/celestia-appd CLIENT_HOME={REMOTE}/client RPC=http://127.0.0.1:{rpc_port(FULL)} CHAIN_ID={CHAIN_ID}
ExecStart=/usr/bin/python3 {REMOTE}/bin/blobgen.py
Restart=always
RestartSec=10
[Install]
WantedBy=multi-user.target
""")
    ssh(ip, "systemctl daemon-reload && systemctl enable -q cw-bridge && systemctl restart cw-bridge && sleep 15 && "
            "systemctl enable -q --now cw-bootnodes.timer && systemctl start cw-bootnodes && "
            "systemctl enable -q --now cw-caddy cw-blobgen")
    print(f"explorer: https://{host}/")


# ---- commands ----------------------------------------------------------------------------------

def up():
    for path, what in ((SIMD, "build/celestia-appd"), (NODE, "abci-simplex"), (CELESTIA, "celestia (node)"),
                       (EXPLORER + "/main.js", "explorer/dist (explorer/build.sh)"), (CADDY or "/nonexistent", "caddy")):
        if not os.path.exists(path):
            sys.exit(f"missing {what}: {path}")
    s = load_state()
    ensure_ssh_key(s)
    ensure_firewall(s)
    create_servers(s)
    deploy_nodes(s)
    deploy_infra(s)
    status()


def status():
    s = load_state()
    if not s.get("servers"):
        sys.exit("nothing deployed")
    for i in range(N + 1):
        ip = host_of(s, i)
        out = ssh(ip, f"curl -sf 127.0.0.1:{rpc_port(i)}/status || true", check=False)
        try:
            si = json.loads(out)["result"]["sync_info"]
            st = f"height {si['latest_block_height']} app_hash {si['latest_app_hash'][:16]}…"
        except Exception:
            st = "down"
        print(f"node{i} {ip:15} {st}")
    infra = infra_ip(s)
    bn = ssh(infra, f"cat {REMOTE}/www/bootnodes.json 2>/dev/null || true", check=False).strip()
    print(f"bridge bootnodes: {bn[:120]}{'…' if len(bn) > 120 else ''}")
    print(f"explorer: https://{sslip(infra)}/")


def down():
    s = load_state()
    for name, srv in list(s.get("servers", {}).items()):
        try:
            api("DELETE", f"/instances/{srv['id']}")
            print(f"deleted {name} ({srv.get('ip')})")
        except RuntimeError as e:
            print(e)
        del s["servers"][name]
        save_state(s)
    time.sleep(5)
    for k, path in (("firewall_id", "/firewalls/"), ("sshkey_id", "/ssh-keys/")):
        if s.get(k):
            for _ in range(12):
                try:
                    api("DELETE", path + s[k])
                    break
                except RuntimeError as e:
                    last = e
                    time.sleep(10)
            else:
                print(last)
            s.pop(k)
            save_state(s)
    print("done; generated homes remain in .deploy/homes (delete .deploy to start over)")


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    if cmd == "up":
        up()
    elif cmd == "status":
        status()
    elif cmd == "down":
        down()
    elif cmd == "ssh":
        s = load_state()
        who = sys.argv[2]
        ip = infra_ip(s) if who == "infra" else s["servers"][f"val{who}"]["ip"]
        os.execvp("ssh", ["ssh", *SSH_OPTS[:-2], f"root@{ip}", *sys.argv[3:]])
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
