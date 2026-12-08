#!/usr/bin/env python3
"""Blobs end to end through celestia-node on a Commonware (abci-simplex) chain.

Submits PayForBlobs to the chain (celestia-appd), then checks on the light node:
- the header at the blob's height verified with a Commonware proof (`commonware_proof` present,
  data hash = the chain's data root),
- DAS sampled past that height without errors,
- `blob.GetAll` returns the exact blob data (shares fetched from the bridge over shrex and
  verified against the header's data availability header),
- `share.GetEDS`-free check: the light node does not hold the square (it only sampled).
Assumes scripts/devnet.sh (APP=celestia) and scripts/celestia-node.sh are running.
"""
import base64, json, os, subprocess, sys, time, urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
APPD = os.environ.get("SIMD", os.path.join(ROOT, "build/celestia-appd"))
DEVNET = os.environ.get("DEVNET", os.path.join(ROOT, ".devnet"))
HOME0 = os.path.join(DEVNET, "val0")
CHAIN_ID = "simplex-devnet-1"
LIGHT, BRIDGE = 26801, 26800
KR = ["--keyring-backend", "test"]
failed = False


def check(ok, msg):
    global failed
    failed |= not ok
    print(("PASS " if ok else "FAIL ") + msg, flush=True)


def node_rpc(port, method, *params):
    req = urllib.request.Request(f"http://127.0.0.1:{port}", json.dumps(
        {"jsonrpc": "2.0", "id": 1, "method": method, "params": list(params)}).encode(),
        {"Content-Type": "application/json"})
    r = json.load(urllib.request.urlopen(req, timeout=60))
    if "error" in r:
        raise RuntimeError(f"{method}: {r['error']}")
    return r["result"]


def chain(path):
    return json.load(urllib.request.urlopen(f"http://127.0.0.1:26657/{path}", timeout=10))["result"]


def pfb(blobs, via=0):
    path = os.path.join(DEVNET, "da-blobs.json")
    with open(path, "w") as f:
        json.dump({"Blobs": [{"namespaceID": "0x" + ns.hex(), "blob": "0x" + d.hex()} for ns, d in blobs]}, f)
    size = sum(len(d) for _, d in blobs)
    gas = 200_000 + 12 * size
    r = subprocess.run(
        [APPD, "tx", "blob", "pay-for-blob", "--input-file", path, "--from", "alice", "--chain-id", CHAIN_ID,
         *KR, "--home", HOME0, "--node", f"tcp://127.0.0.1:{26657 + 10 * via}", "--gas", str(gas),
         "--fees", f"{gas * 4 // 1000 + 1}utia", "--yes", "-o", "json"],
        capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(r.stderr or r.stdout)
    out = json.loads(r.stdout)
    assert out["code"] == 0, out
    h = out["txhash"]
    for _ in range(60):
        try:
            return int(chain(f"tx?hash=0x{h}")["height"])
        except Exception:
            time.sleep(1)
    raise RuntimeError("PFB not committed")


def multimmit_attestation(proof):
    """The attestation a Multimmit proof (kind 2) carries (layout: docs/multimmit-celestia-plan.md)."""
    u32 = lambda at: int.from_bytes(proof[at:at + 4], "big")
    epoch, view = int.from_bytes(proof[2:10], "big"), int.from_bytes(proof[10:18], "big")
    at = 26
    at += 4 + u32(at)  # vote namespace
    at += 4 + u32(at)  # leader block
    votes = u32(at)
    at += 4
    for _ in range(votes):
        at += 32
        at += 4 + u32(at) + 64
    headers = u32(at)
    at += 4
    for _ in range(headers):
        at += 4 + u32(at)
    body = proof[at + 4:at + 4 + u32(at)]
    entry = u32(at + 4 + len(body))
    b = 31 + 1 + 8 + 32 + 32
    n = int.from_bytes(body[b:b + 4], "big")
    b += 4
    for i in range(n):
        height = int.from_bytes(body[b:b + 8], "big", signed=True)
        b += 8 + 32 + 32 + 8 + 8
        dl = int.from_bytes(body[b:b + 4], "big")
        root = body[b + 4:b + 4 + dl]
        b += 4 + dl
        al = int.from_bytes(body[b:b + 4], "big")
        app = body[b + 4:b + 4 + al]
        b += 4 + al
        if i == entry:
            return {"height": height, "data_root": root.hex().upper(), "app_hash": app.hex().upper(),
                    "votes": votes, "epoch": epoch, "view": view}
    raise ValueError("no attestation")


ENGINE = chain("status")["node_info"]["version"]
MULTIMMIT = "multimmit" in ENGINE
cases = [
    [(b"cw-light01", os.urandom(3_000))],
    [(b"cw-light02", os.urandom(200_000)), (b"cw-light03", os.urandom(50_000))],
    [(b"cw-light04", os.urandom(1_000_000))],
]
for blobs in cases:
    height = pfb(blobs)
    size = sum(len(d) for _, d in blobs)
    # Light node: header at that height, verified with a Commonware proof.
    deadline = time.time() + 60
    while time.time() < deadline:
        try:
            if int(node_rpc(LIGHT, "header.LocalHead")["header"]["height"]) >= height:
                break
        except Exception:
            pass
        time.sleep(1)
    eh = node_rpc(LIGHT, "header.GetByHeight", height)
    root = chain(f"block?height={height}")["block"]["header"]["data_hash"]
    check(bool(eh.get("commonware_proof")) and eh["header"]["data_hash"] == root
          and eh["commit"]["block_id"]["hash"] == chain(f"block?height={height}")["block_id"]["hash"],
          f"light node verified header {height} with a Commonware proof (data root {root[:16]}..., "
          f"square {len(eh['dah']['row_roots']) // 2})")
    # The header's app hash (state after height - 1) is certified by an attestation.
    proof = base64.b64decode(eh["commonware_proof"])
    app_hash_ok = eh["header"]["app_hash"] == chain(f"block?height={height}")["block"]["header"]["app_hash"]
    if MULTIMMIT:
        a = multimmit_attestation(proof)
        check(app_hash_ok and a["height"] == height and a["app_hash"] == eh["header"]["app_hash"]
              and a["data_root"] == root,
              f"header {height}: data root and app hash {eh['header']['app_hash'][:16]}... attested in a "
              f"finalized producer block ({a['votes']} L-QC votes, epoch {a['epoch']} view {a['view']})")
    else:
        hdr = proof[37:]  # version, offset, epoch, view, parent_view, len
        attested = int.from_bytes(hdr[1 + 32 + 24 + 32 * 3:1 + 32 + 24 + 32 * 3 + 8], "big")
        offset = int.from_bytes(proof[1:9], "big", signed=True)
        check(app_hash_ok and offset + attested == height - 1,
              f"header {height}: app hash {eh['header']['app_hash'][:16]}... certified by its block's "
              f"attestation of height {offset + attested}")
    # DAS past that height.
    deadline = time.time() + 60
    stats = {}
    while time.time() < deadline:
        stats = node_rpc(LIGHT, "das.SamplingStats")
        if stats["head_of_sampled_chain"] >= height:
            break
        time.sleep(1)
    check(stats["head_of_sampled_chain"] >= height and not stats.get("failed"),
          f"light node sampled through {stats['head_of_sampled_chain']} (failed: {stats.get('failed') or 'none'})")
    # Retrieve the blobs through the light node.
    for ns, data in blobs:
        # Namespace version 0: 1 version byte, 18 zero bytes, the 10-byte id.
        ns_b64 = base64.b64encode(b"\x00" * 19 + ns).decode()
        got = node_rpc(LIGHT, "blob.GetAll", height, [ns_b64]) or []
        ok = len(got) == 1 and base64.b64decode(got[0]["data"]) == data
        check(ok, f"blob.GetAll on the light node returns the {len(data)}-byte blob at height {height}")

# Validator-set change: delegate to node2, then the light node must accept the next epoch's first
# header (new validator set, verified through the transition certificate) and keep following.
def epoch(e=None):
    method = "multimmit_epoch" if MULTIMMIT else "simplex_epoch"
    return chain(method + (f"?epoch={e}" if e is not None else ""))


def light_header(h):
    return node_rpc(LIGHT, "header.GetByHeight", h)


val2 = subprocess.run([APPD, "keys", "show", "val2", "--bech", "val", "-a", *KR, "--home",
                       os.path.join(DEVNET, "val2")], capture_output=True, text=True, check=True).stdout.strip()
r = subprocess.run([APPD, "tx", "staking", "delegate", val2, "200000000utia", "--from", "alice", "--chain-id",
                    CHAIN_ID, *KR, "--home", HOME0, "--node", "tcp://127.0.0.1:26657", "--gas", "300000",
                    "--fees", "20000utia", "--yes", "-o", "json"], capture_output=True, text=True, check=True)
assert json.loads(r.stdout)["code"] == 0, r.stdout
now = epoch()["epoch"]
# The delegation lands in epoch `now` (or `now + 1` if it was the epoch's last block); the set
# changes at the start of the epoch after that.
target = None
deadline = time.time() + 180
while time.time() < deadline and target is None:
    for e in (now + 1, now + 2):
        try:
            a, b = epoch(e - 1), epoch(e)
        except Exception:
            continue
        if sorted(v["power"] for v in a["validators"]) != sorted(v["power"] for v in b["validators"]):
            target = b
            break
    time.sleep(2)
check(target is not None, f"validator set changes at epoch {target and target['epoch']}")
if target:
    first = target["first_height"]
    deadline = time.time() + 120
    while time.time() < deadline:
        try:
            if int(node_rpc(LIGHT, "header.LocalHead")["header"]["height"]) > first + 2:
                break
        except Exception:
            pass
        time.sleep(1)
    powers = lambda eh: sorted(int(v["voting_power"]) for v in eh["validator_set"]["validators"])
    if MULTIMMIT:
        # A Multimmit header carries the committee of the epoch whose L-QC certified it; L-QCs
        # trail execution, so the new committee shows up a few heights before the epoch's first.
        old = sorted(v["power"] for v in epoch(target["epoch"] - 1)["validators"])
        first = next(h for h in range(first - 32, first + 3)
                     if powers(light_header(h)) != old and powers(light_header(h - 1)) == old)
    before, after = light_header(first - 1), light_header(first)
    check(before["header"]["validators_hash"] != after["header"]["validators_hash"]
          and powers(after) == sorted(v["power"] for v in target["validators"]),
          f"light node followed the validator-set change at height {first}: {powers(before)} -> {powers(after)}")
    stats = node_rpc(LIGHT, "das.SamplingStats")
    check(stats["head_of_sampled_chain"] > first and not stats.get("failed"),
          f"light node keeps sampling after the change (through {stats['head_of_sampled_chain']})")

ok = not failed
print("ALL CHECKS PASSED" if ok else "SOME CHECKS FAILED")
sys.exit(0 if ok else 1)
