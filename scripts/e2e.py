#!/usr/bin/env python3
"""End-to-end test: Cosmos SDK (Go) state machine + Commonware simplex (Rust) consensus.

The app is `simd` (default) or celestia-app with APP=celestia, which adds phase 2b: PayForBlobs
of 2 KB to 1.5 MB submitted through validators and the full node, with the data square size and
data root (from PrepareProposal, checked by ProcessProposal) identical on every node.

Topology: 4 genesis validators with stake 300/300/100/100 (node0-3), 1 genesis full node (node4),
20-block epochs, one node joining later by state sync (node5).

 1. Keys & genesis: consensus parameters come from genesis.json; every validator participates
    with its node (p2p) key and signs with its separate consensus key.
 2. Txs + RPC: a burst of bank sends is gossiped and executed everywhere; `tx`, `tx_search`,
    websocket subscriptions, proofs; identical app hashes; real `decided_last_commit`.
 3. Stake-weighted consensus: heavy validators lead more often; node0+node1 (75% of stake) finalize
    alone with node2+node3 down; with only node0 down (3 of 4 validators up but 62.5% of stake)
    the chain halts, and resumes when node0 returns.
 4. On-chain registry: node4 binds its node key with a registry tx, joins with `create-validator`
    and becomes a signing participant (with its own node key) in the very next epoch.
 5. Double signing: node3 is restarted in equivocation test mode; honest validators commit the
    evidence with the exact height of the double-signed vote, the SDK slashes, jails and
    tombstones node3 at that height, and node3 leaves the consensus set in the next epoch.
 6. State sync: node5 (not in genesis) is admitted as an observer by an on-chain registry tx from a
    validator, verifies validator sets from genesis through transition certificates (no trusted
    hash), restores an SDK snapshot certified by one, and follows the chain.
"""
import base64
import hashlib
import json
import os
import re
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# APP=celestia runs the same test against celestia-app (build/celestia-appd, see
# scripts/build-celestia-app.sh) and adds a data-availability phase (blobs, data roots).
APP = os.environ.get("APP", "simd")
CELESTIA = APP == "celestia"
SIMD = os.environ.get("SIMD", os.path.join(ROOT, "build/celestia-appd" if CELESTIA else "build/simd"))
DENOM = "utia" if CELESTIA else "stake"
# celestia-app enforces a network minimum gas price.
FEES = ["--fees", "20000utia"] if CELESTIA else []
NODE = os.path.join(ROOT, "target/release/abci-simplex")
DEVNET = os.environ.get("DEVNET", os.path.join(ROOT, ".devnet"))
DEVNET_SH = os.path.join(ROOT, "scripts/devnet.sh")
CHAIN_ID = "simplex-devnet-1"
N, F = 4, 1
EPOCH = 20
STAKES = [300, 300, 100, 100]
KR = ["--keyring-backend", "test"]
HOME0 = os.path.join(DEVNET, "val0")
failures = []
ENV = dict(os.environ, N=str(N), F=str(F), EPOCH_LENGTH=str(EPOCH), SIMD=SIMD,
           STAKES=",".join(map(str, STAKES)), APP=APP)


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def check(cond, msg):
    log(("PASS " if cond else "FAIL ") + msg)
    if not cond:
        failures.append(msg)
    return cond


def sh(*args, env=None):
    r = subprocess.run(list(args), capture_output=True, text=True, env=env or ENV)
    if r.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} failed: {r.stderr or r.stdout}")
    return r.stdout


def home(i):
    return os.path.join(DEVNET, f"val{i}")


def rpc_port(i):
    return 26657 + 10 * i


def rpc(i, method, **params):
    qs = "&".join(f"{k}={urllib.parse.quote(str(v), safe='')}" for k, v in params.items())
    with urllib.request.urlopen(f"http://127.0.0.1:{rpc_port(i)}/{method}?{qs}", timeout=5) as r:
        return json.load(r)


def height(i):
    try:
        return int(rpc(i, "status")["result"]["sync_info"]["latest_block_height"])
    except Exception:
        return -1


def wait_until(pred, timeout, what):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if pred():
                return True
        except Exception:
            pass
        time.sleep(0.5)
    log(f"timeout waiting for {what}")
    return False


def node(i):
    return ["--node", f"tcp://127.0.0.1:{rpc_port(i)}"]


def balance(addr, i):
    out = json.loads(sh(SIMD, "q", "bank", "balances", addr, *node(i), "-o", "json"))
    return sum(int(c["amount"]) for c in out["balances"] if c["denom"] == DENOM)


def find(obj, key):
    if isinstance(obj, dict):
        if key in obj:
            return obj[key]
        for v in obj.values():
            r = find(v, key)
            if r is not None:
                return r
    return None


def tx(args, i, frm, home_dir, gas="300000"):
    out = json.loads(sh(SIMD, "tx", *args, "--from", frm, "--chain-id", CHAIN_ID, *KR,
                        "--home", home_dir, *node(i), "--gas", gas, *FEES, "--yes", "-o", "json"))
    return out["txhash"], out["code"], out.get("raw_log", "")


def send_offline(frm, to, amount, i, seq, acc, tmp):
    unsigned = os.path.join(tmp, "unsigned.json")
    signed = os.path.join(tmp, f"signed-{seq}.json")
    with open(unsigned, "w") as f:
        f.write(sh(SIMD, "tx", "bank", "send", frm, to, f"{amount}{DENOM}", "--chain-id", CHAIN_ID,
                   *KR, "--home", HOME0, *FEES, "--generate-only"))
    with open(signed, "w") as f:
        f.write(sh(SIMD, "tx", "sign", unsigned, "--from", frm, "--offline", "--account-number",
                   str(acc), "--sequence", str(seq), "--chain-id", CHAIN_ID, *KR, "--home", HOME0))
    out = json.loads(sh(SIMD, "tx", "broadcast", signed, *node(i), "-o", "json"))
    return out["txhash"], out["code"], out.get("raw_log", "")


def committed(i, h):
    try:
        return "result" in rpc(i, "tx", hash="0x" + h)
    except Exception:
        return False


def tx_ok(i, h, timeout=30):
    return wait_until(lambda: committed(i, h), timeout, "tx") and \
        rpc(i, "tx", hash="0x" + h)["result"]["tx_result"]["code"] == 0


def app_hash_at(i, h):
    return rpc(i, "block_results", height=h)["result"]["app_hash"]


def compare_app_hashes(nodes, upto, start=1):
    for h in range(start, upto + 1):
        hashes = {i: app_hash_at(i, h) for i in nodes}
        if len(set(hashes.values())) != 1:
            return h, hashes
    return None, None


def cons_key(i):
    return sh(NODE, "show-validator-key", "--home", home(i)).strip()


def node_key(i):
    return sh(NODE, "show-node-key", "--home", home(i)).strip()


def cons_address(i):
    with open(os.path.join(home(i), "config/priv_validator_key.json")) as f:
        return json.load(f)["address"].upper()


def epoch_of(h):
    """Epoch of an ABCI height (initial_height 1): epochs end at multiples of EPOCH."""
    return 0 if h <= EPOCH else (h - EPOCH - 1) // EPOCH + 1


def simplex_block(i, h):
    return rpc(i, "simplex_block", height=h)["result"]


def epoch_info(i=0, epoch=None):
    params = {} if epoch is None else {"epoch": epoch}
    return rpc(i, "simplex_epoch", **params)["result"]


def progress(nodes, blocks, timeout):
    start = max(height(i) for i in nodes)
    ok = wait_until(lambda: min(height(i) for i in nodes) >= start + blocks, timeout, "progress")
    return ok, start, min(height(i) for i in nodes)


def signed_addresses(i, h):
    sigs = rpc(i, "block", height=h)["result"]["block"]["last_commit"]["signatures"]
    return {s["validator_address"] for s in sigs if s["block_id_flag"] == 2}, len(sigs)


def grep_log(i, pattern, name="node.log"):
    with open(os.path.join(home(i), name)) as f:
        return re.sub(r"\x1b\[[0-9;]*m", "", f.read()).count(pattern)


# --- minimal websocket client (stdlib only) ------------------------------------------------------
class WS:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=120)
        key = base64.b64encode(os.urandom(16)).decode()
        self.s.sendall((f"GET /websocket HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\n"
                        f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
                        "Sec-WebSocket-Version: 13\r\n\r\n").encode())
        resp = b""
        while b"\r\n\r\n" not in resp:
            resp += self.s.recv(1)
        assert b" 101 " in resp.split(b"\r\n")[0], resp

    def send(self, obj):
        payload = json.dumps(obj).encode()
        mask = os.urandom(4)
        n = len(payload)
        hdr = bytes([0x81]) + (bytes([0x80 | n]) if n < 126 else bytes([0x80 | 126]) + n.to_bytes(2, "big"))
        self.s.sendall(hdr + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))

    def _read(self, n):
        buf = b""
        while len(buf) < n:
            chunk = self.s.recv(n - len(buf))
            if not chunk:
                raise EOFError
            buf += chunk
        return buf

    def recv(self):
        while True:
            b0, b1 = self._read(2)
            n = b1 & 0x7F
            if n == 126:
                n = int.from_bytes(self._read(2), "big")
            elif n == 127:
                n = int.from_bytes(self._read(8), "big")
            data = self._read(n)
            if b0 & 0x0F == 1:
                return json.loads(data)


def phase_keys():
    log("== 1. keys & genesis parameters")
    info = epoch_info()
    vals = info["validators"]
    by_cons = {v["consensus_key"]: v for v in vals}
    ok = len(vals) == N and info["total_power"] == sum(STAKES) and info["epoch_length"] == EPOCH
    for i in range(N):
        v = by_cons.get(cons_key(i))
        ok = ok and v is not None and v["node_key"] == node_key(i) and v["node_key"] != v["consensus_key"] \
            and v["power"] == STAKES[i]
    check(ok, f"epoch 0 from genesis: {N} validators, power {STAKES}, epoch length {EPOCH}, "
              "node keys distinct from consensus keys")
    check(info["observers"] == [node_key(4)], "genesis full node (node4) is an observer by node key")


def phase_txs(alice, bob):
    log("== 2. transactions, RPC, determinism")
    bob0 = balance(bob, 2)
    ws_events = []
    ws = WS(rpc_port(1))
    ws.send({"jsonrpc": "2.0", "id": 7, "method": "subscribe",
             "params": {"query": f"tm.event='Tx' AND transfer.recipient='{bob}'"}})
    assert ws.recv()["result"] == {}

    def listen():
        try:
            while True:
                m = ws.recv()
                if m.get("result", {}).get("data", {}).get("type") == "tendermint/event/Tx":
                    ws_events.append(m)
        except Exception:
            pass
    threading.Thread(target=listen, daemon=True).start()

    acct = json.loads(sh(SIMD, "q", "auth", "account", alice, *node(0), "-o", "json"))
    acc_num, seq0 = int(find(acct, "account_number") or 0), int(find(acct, "sequence") or 0)
    K, AMOUNT = 10, 1000
    tmp = os.path.join(DEVNET, "txs")
    os.makedirs(tmp, exist_ok=True)
    hashes = [send_offline("alice", bob, AMOUNT, 0, seq0 + k, acc_num, tmp)[0] for k in range(K)]
    check(wait_until(lambda: all(committed(3, h) for h in hashes), 30, "txs")
          and all(rpc(3, "tx", hash="0x" + h)["result"]["tx_result"]["code"] == 0 for h in hashes),
          f"{K} txs sent to node0 committed with code 0 (looked up on node3)")
    time.sleep(2)
    check(all(balance(bob, i) == bob0 + K * AMOUNT for i in range(N + F)),
          "same balances on all 5 nodes")
    wait_until(lambda: len(ws_events) >= K, 10, "ws events")
    check(len(ws_events) == K, f"websocket subscription delivered {len(ws_events)}/{K} Tx events")
    out = json.loads(sh(SIMD, "q", "txs", "--query", f"transfer.recipient='{bob}'", *node(2), "-o", "json"))
    check(int(out["total_count"]) == K, f"`simd q txs --query ...` finds {out['total_count']} txs")
    common = min(height(i) for i in range(N + F))
    bad, hs = compare_app_hashes(range(N + F), common)
    check(bad is None, f"identical app hash on all nodes for heights 1..{common}"
          + ("" if bad is None else f" (diverged at {bad}: {hs})"))
    signed, total = signed_addresses(0, common)
    check(total == N and len(signed) >= 2, f"decided_last_commit at {common}: {len(signed)}/{total} real signers")


def phase_blobs():
    """celestia-app only: PayForBlobs of increasing size, submitted through different nodes."""
    log("== 2b. celestia data availability: blobs, data squares, data roots")
    tmp = os.path.join(DEVNET, "blobs")
    os.makedirs(tmp, exist_ok=True)
    cases = [  # (submitted via node, [(namespace, blob size)])
        (0, [("0x636f6d6d6f6e77617265", 2_000)]),
        (2, [("0x73696d706c6578000001", 100_000), ("0x73696d706c6578000002", 100_000)]),
        (4, [("0x626c6f622d6c61726765", 1_500_000)]),
    ]
    for k, (via, blobs) in enumerate(cases):
        path = os.path.join(tmp, f"blobs-{k}.json")
        datas = [os.urandom(size) for _, size in blobs]
        with open(path, "w") as f:
            json.dump({"Blobs": [{"namespaceID": ns, "blob": "0x" + d.hex()}
                                 for (ns, _), d in zip(blobs, datas)]}, f)
        size = sum(s for _, s in blobs)
        # ~8 gas per blob byte (rounded up to shares) plus a fixed cost; nodes' local minimum gas
        # price is 0.004 utia/gas.
        gas = 200_000 + 12 * size
        out = json.loads(sh(SIMD, "tx", "blob", "pay-for-blob", "--input-file", path, "--from", "alice",
                            "--chain-id", CHAIN_ID, *KR, "--home", HOME0, *node(via), "--gas", str(gas),
                            "--fees", f"{gas * 4 // 1000 + 1}utia", "--yes", "-o", "json"))
        h = out["txhash"]
        if out["code"] != 0:
            log(f"CheckTx rejected the PayForBlobs: {out.get('raw_log')}")
        ok = out["code"] == 0 and tx_ok(4, h, 60)
        r = rpc(4, "tx", hash="0x" + h)["result"] if ok else {}
        events = [e["type"] for e in r.get("tx_result", {}).get("events", [])]
        hgt = int(r.get("height", 0))
        blocks = [rpc(i, "block", height=hgt)["result"]["block"] for i in range(N + F)] if ok else []
        roots = {(b["header"]["data_hash"], b["data"]["square_size"]) for b in blocks}
        root, square = next(iter(roots)) if len(roots) == 1 else ("", "0")
        check(ok and "celestia.blob.v1.EventPayForBlobs" in events and len(roots) == 1
              and len(root) == 64 and int(square) > 1,
              f"PayForBlobs of {len(blobs)} blob(s), {size} bytes, sent via node{via}: committed at "
              f"height {hgt}, square size {square}, same data root {root[:16]}... on all {N + F} nodes")
        # /block serves the BlobTx as proposed (blobs included) on every node; /tx serves the
        # executed inner transaction, hashing to the tx hash (as celestia-core).
        stored = [[base64.b64decode(t) for t in b["data"]["txs"]] for b in blocks]
        inner = base64.b64decode(r.get("tx", ""))
        check(ok and all(any(all(d in t for d in datas) for t in txs) for txs in stored)
              and inner and all(d not in inner for d in datas)
              and hashlib.sha256(inner).hexdigest().upper() == h,
              f"/block returns the blob data on all {N + F} nodes; /tx returns the inner tx "
              f"({len(inner)} bytes, sha256 = tx hash)")
    common = min(height(i) for i in range(N + F))
    diff = [h for h in range(1, common + 1)
            if len({rpc(i, "block", height=h)["result"]["block"]["header"]["data_hash"]
                    for i in range(N + F)}) != 1]
    check(not diff, f"identical data roots on all nodes for heights 1..{common}")
    rejected = sum(grep_log(i, "Rejected proposal", "simd.log") for i in range(N + F))
    check(rejected == 0, f"celestia-app accepted every proposal in ProcessProposal ({rejected} rejected)")


def phase_weights():
    log("== 3. stake-weighted consensus")
    wait_until(lambda: min(height(i) for i in range(N)) >= 41, 120, "40 blocks")
    top = 41
    counts = {}
    for h in range(2, top + 1):
        p = rpc(0, "block", height=h)["result"]["block"]["header"]["proposer_address"]
        counts[p] = counts.get(p, 0) + 1
    heavy = sum(counts.get(cons_address(i), 0) for i in (0, 1))
    light = sum(counts.get(cons_address(i), 0) for i in (2, 3))
    check(heavy >= 2 * light, f"leaders proportional to stake (expected ~3:1): heavy validators "
                              f"proposed {heavy} of {heavy + light} blocks, light ones {light}")

    sh(DEVNET_SH, "stop-node", "2")
    sh(DEVNET_SH, "stop-node", "3")
    log("stopped node2 + node3 (2 of 4 validators, 25% of stake)")
    ok, a, b = progress([0, 1, 4], 5, 60)
    check(ok, f"node0 + node1 (75% of stake) finalize alone: {a} -> {b} "
              "(count-based BFT would need 3 of 4)")
    sh(DEVNET_SH, "start-node", "2")
    sh(DEVNET_SH, "start-node", "3")
    target = height(0)
    check(wait_until(lambda: min(height(i) for i in range(N + F)) >= target, 90, "catch-up"),
          "node2 + node3 restarted and caught up")

    sh(DEVNET_SH, "stop-node", "0")
    log("stopped node0 only (3 of 4 validators up, but only 62.5% of stake)")
    time.sleep(6)
    h1 = max(height(i) for i in (1, 2, 3))
    time.sleep(15)
    h2 = max(height(i) for i in (1, 2, 3))
    check(h2 <= h1 + 1, f"chain halts without > 2/3 of stake ({h1} -> {h2} in 15s; "
                        "count-based BFT would continue)")
    sh(DEVNET_SH, "start-node", "0")
    ok, a, b = progress([0, 1, 2, 3], 3, 90)
    check(ok, f"node0 back: finalization resumes ({a} -> {b})")


def phase_join():
    log("== 4. on-chain registry: node4 binds its node key and joins as a validator")
    out = json.loads(sh(NODE, "registry", "--home", home(4), "--node", "http://127.0.0.1:26657",
                        "bind-node-key"))
    log(f"registry tx {out}")
    ok = wait_until(lambda: rpc(1, "simplex_registry")["result"]["bindings"].get(cons_key(4)) == node_key(4),
                    40, "binding")
    check(ok, "node-key binding of node4 committed on chain (seen on node1)")

    pubkey = sh(SIMD, "comet", "show-validator", "--home", home(4)).strip()
    vfile = os.path.join(DEVNET, "node4-validator.json")
    with open(vfile, "w") as f:
        json.dump({"pubkey": json.loads(pubkey), "amount": f"100000000{DENOM}", "moniker": "node4",
                   "commission-rate": "0.1", "commission-max-rate": "0.2",
                   "commission-max-change-rate": "0.01", "min-self-delegation": "1"}, f)
    h, code, raw = tx(["staking", "create-validator", vfile], 0, "val4", home(4))
    check(tx_ok(0, h), "node4 create-validator committed (power 100)")
    at = int(rpc(0, "tx", hash="0x" + h)["result"]["height"])
    e = epoch_of(at)
    wait_until(lambda: epoch_info(0)["current_epoch"] >= e + 1, 2 * EPOCH + 30, "next epoch")
    info = epoch_info(0, e + 1)
    v = {x["consensus_key"]: x for x in info["validators"]}.get(cons_key(4))
    check(v is not None and v["node_key"] == node_key(4) and v["power"] == 100,
          f"create-validator at height {at} (epoch {e}) takes effect in the next epoch {e + 1}: "
          f"node4 participates with its node key (total power {info['total_power']})")
    ok, a, b = progress([0, 1, 2, 3, 4], 10, 60)
    # A certificate only needs > 2/3 of the stake, so look at a window of blocks.
    hits = sum(cons_address(4) in signed_addresses(0, h)[0] for h in range(a + 1, b + 1))
    check(hits > 0, f"node4 signs finalizations (in {hits} of the last {b - a} commits)")


def phase_double_sign():
    log("== 5. double signing")
    valoper3 = sh(SIMD, "keys", "show", "val3", "--bech", "val", "-a", *KR, "--home", home(3)).strip()
    before = json.loads(sh(SIMD, "q", "staking", "validator", valoper3, *node(0), "-o", "json"))
    tokens0 = int(find(before, "tokens"))
    h0 = height(0)
    sh(DEVNET_SH, "stop-node", "3")
    sh(DEVNET_SH, "start-node", "3", env=dict(ENV, ABCI_SIMPLEX_TEST_EQUIVOCATE="1"))
    log("restarted node3 in equivocation test mode")

    def slashed():
        v = json.loads(sh(SIMD, "q", "staking", "validator", valoper3, *node(0), "-o", "json"))
        return find(v, "jailed") is True
    ok = wait_until(slashed, 120, "jailing") and wait_until(
        lambda: any(i.get("tombstoned") for i in json.loads(sh(
            SIMD, "q", "slashing", "signing-infos", *node(0), "-o", "json")).get("info", [])),
        30, "tombstone")
    v = json.loads(sh(SIMD, "q", "staking", "validator", valoper3, *node(0), "-o", "json"))
    tokens1 = int(find(v, "tokens"))
    # Exactly the app's SlashFractionDoubleSign (simd 5%, celestia-app 2%; downtime differs).
    with open(os.path.join(HOME0, "config/genesis.json")) as f:
        frac = float(json.load(f)["app_state"]["slashing"]["params"]["slash_fraction_double_sign"])
    check(ok and abs(tokens1 - round(tokens0 * (1 - frac))) <= 1,
          f"node3 jailed and slashed {frac:.0%} for double signing ({tokens0} -> {tokens1} tokens)")
    infos = json.loads(sh(SIMD, "q", "slashing", "signing-infos", *node(0), "-o", "json"))
    tomb = [i for i in infos.get("info", []) if i.get("tombstoned")]
    check(len(tomb) == 1, f"node3 tombstoned ({len(tomb)} tombstoned validator)")
    evidence = sum(grep_log(i, "submitted duplicate-vote evidence") for i in (0, 1, 2))
    check(evidence > 0, "duplicate-vote evidence was committed in a block and passed to the app")

    # Exact infraction height: the block the double-signed view produced on the canonical chain.
    inc_h, evs = next((h, b["evidence"]) for h in range(h0, height(0) + 1)
                      for b in [simplex_block(0, h)] if b["evidence"])
    ev = evs[0]
    ih = ev["infraction_height"]
    at, before = simplex_block(0, ih), simplex_block(0, ih - 1)
    exact = (at["epoch"], at["view"]) >= (ev["epoch"], ev["view"]) > (before["epoch"], before["view"])
    sdk = json.loads(sh(SIMD, "q", "evidence", "list", *node(0), "-o", "json"))
    sdk_heights = sorted(int(find(e, "height")) for e in sdk.get("evidence", []))
    check(exact and ih <= inc_h and sdk_heights[:1] == [ih],
          f"infraction height {ih} is the block of the double-signed view (epoch {ev['epoch']}, view "
          f"{ev['view']}), not the including block {inc_h}; x/evidence recorded height {sdk_heights}")

    e = epoch_of(inc_h)
    wait_until(lambda: epoch_info(0)["current_epoch"] >= e + 1, 2 * EPOCH + 30, "next epoch")
    removed = cons_key(3) not in {x["consensus_key"] for x in epoch_info(0, e + 1)["validators"]}
    check(removed, f"node3 jailed at height {inc_h} (epoch {e}) is out of the consensus set in the "
                   f"next epoch {e + 1}")
    sh(DEVNET_SH, "stop-node", "3")
    ok, a, b = progress([0, 1, 2, 4], 3, 60)
    check(ok, f"chain continues without node3 ({a} -> {b})")


def phase_state_sync():
    log("== 6. on-chain observer + state sync")
    out = sh(DEVNET_SH, "add-node", "5")
    k5 = node_key(5)
    log(out.strip())
    out = json.loads(sh(NODE, "registry", "--home", home(0), "--node", "http://127.0.0.1:26657",
                        "add-observer", k5))
    log(f"registry tx {out}")
    ok = wait_until(lambda: k5 in epoch_info(0)["observers"], 3 * EPOCH * 2 + 30, "observer")
    check(ok, f"node5 admitted as an observer by a validator's registry tx (epoch {epoch_info(0)['epoch']})")

    sh(DEVNET_SH, "start-node", "5", "--state-sync")
    log("started node5 with --state-sync (no trusted hash)")
    ok = wait_until(lambda: height(5) >= height(0) - 1 and height(5) > 0, 180, "node5 sync")
    check(ok, f"node5 state-synced and follows the chain (height {height(5)})")
    earliest = int(rpc(5, "status")["result"]["sync_info"]["earliest_block_height"])
    check(earliest > EPOCH and grep_log(5, "state sync: snapshot restored") == 1,
          f"node5 restored a snapshot at height {earliest} instead of replaying from genesis")
    check(grep_log(5, "trust root is the genesis validator set") >= 1
          and grep_log(5, "restored app hash matches the transition certificate") == 1,
          "node5 verified validator sets from genesis and the snapshot against a transition certificate")
    progress([0, 5], 3, 60)
    common = min(height(i) for i in (0, 1, 2, 4, 5))
    bad, hs = compare_app_hashes([0, 1, 2, 4, 5], common, start=earliest)
    check(bad is None, f"node5 app hash identical to the validators for heights {earliest}..{common}"
          + ("" if bad is None else f" (diverged at {bad}: {hs})"))


def main():
    log("starting devnet: 4 validators (stake 300/300/100/100) + 1 full node, 20-block epochs")
    subprocess.run([DEVNET_SH, "stop"], capture_output=True, env=ENV)
    sh(DEVNET_SH, "start")
    check(wait_until(lambda: all(height(i) >= 3 for i in range(N + F)), 90, "height 3"),
          "validators finalize blocks and the full node follows")
    alice = sh(SIMD, "keys", "show", "alice", "-a", *KR, "--home", HOME0).strip()
    bob = sh(SIMD, "keys", "show", "bob", "-a", *KR, "--home", HOME0).strip()

    phase_keys()
    phase_txs(alice, bob)
    if CELESTIA:
        phase_blobs()
    phase_weights()
    phase_join()
    phase_double_sign()
    phase_state_sync()

    live = [0, 1, 2, 4]
    common = min(height(i) for i in live)
    bad, hs = compare_app_hashes(live, common)
    check(bad is None, f"final: identical app hash on nodes {live} for heights 1..{common}"
          + ("" if bad is None else f" (diverged at {bad}: {hs})"))
    cur = epoch_info(0)["current_epoch"]
    certs = [simplex_block(0, e * EPOCH + 1)["transition"] for e in range(1, cur + 1)]
    check(all(c and c["epoch"] == e for e, c in zip(range(1, cur + 1), certs)),
          f"every epoch start (1..{cur}) carries a transition certificate "
          f"(signers: {[c and c['signers'] for c in certs]})")
    vals = json.loads(sh(SIMD, "q", "staking", "validators", *node(0), "-o", "json"))["validators"]
    jailed = sorted(v["description"]["moniker"] for v in vals if v.get("jailed"))
    check(jailed == ["node3"], f"only the double-signer is jailed (jailed: {jailed}); honest light "
                               "validators are not penalized for downtime")
    a, b = common - 20, common
    light = [cons_address(2), cons_address(4)]
    recorded = sum(addr in signed_addresses(0, h)[0] for h in range(a + 1, b + 1) for addr in light)
    check(recorded >= 30, f"light validators recorded as signers in {recorded}/40 recent commits "
                          "(late votes included in decided_last_commit)")
    errors = sum(grep_log(i, " ERROR ") for i in (0, 1, 2, 4, 5))
    check(errors == 0, f"no ERROR lines in honest nodes' logs ({errors})")
    rejected = sum(grep_log(i, "app rejected finalized block") for i in (0, 1, 2, 4, 5))
    check(rejected == 0, f"the app accepted every finalized block in ProcessProposal ({rejected} rejected)")
    print()
    for i in live + [5]:
        s = rpc(i, "status")["result"]["sync_info"]
        log(f"node{i}: height={s['latest_block_height']} app_hash={s['latest_app_hash'][:16]}...")
    if failures:
        log(f"{len(failures)} check(s) FAILED")
        for f in failures:
            log(f"  - {f}")
        sys.exit(1)
    log("ALL CHECKS PASSED")


if __name__ == "__main__":
    try:
        main()
    finally:
        if os.environ.get("KEEP_RUNNING") != "1":
            subprocess.run([DEVNET_SH, "stop"], capture_output=True, env=ENV)
