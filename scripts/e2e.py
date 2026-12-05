#!/usr/bin/env python3
"""End-to-end test: Cosmos SDK (Go) state machine + Commonware simplex (Rust) consensus.

Topology: 4 genesis validators (node0-3) + 1 full node (node4), 20-block epochs.

 1. Liveness: all 5 nodes finalize blocks; the full node follows as a non-voting observer.
 2. Txs: a burst of bank sends via node0 is gossiped, committed and executed everywhere.
 3. RPC: persistent index (`tx`), `tx_search` through the stock CLI, `block_search`, websocket
    `subscribe` (Tx events) and abci_query proofs.
 4. Determinism: identical app hash on every node at every height; blocks carry attestations
    whose finalization signers become `decided_last_commit` (real signer sets).
 5. Dynamic validator set: node4 runs `create-validator` and becomes a signing participant at the
    next epoch boundary - proven by halting node0 (5 validators need 4 votes).
 6. Validator removal: node3 unbonds and leaves at the next epoch - proven by halting node3 too
    (remaining set of 4 needs 3 votes: node1, node2, node4).
 7. Recovery: node0 restarts and catches up; node2's app data is rolled back to an older backup
    and the node replays the missing finalized blocks from consensus storage.
"""
import base64
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SIMD = os.environ.get("SIMD", os.path.join(ROOT, "build/simd"))
DEVNET = os.environ.get("DEVNET", os.path.join(ROOT, ".devnet"))
DEVNET_SH = os.path.join(ROOT, "scripts/devnet.sh")
CHAIN_ID = "simplex-devnet-1"
N, F = 4, 1
TOTAL = N + F
EPOCH = 20
KR = ["--keyring-backend", "test"]
HOME0 = os.path.join(DEVNET, "val0")
failures = []
ENV = dict(os.environ, N=str(N), F=str(F), EPOCH_LENGTH=str(EPOCH))


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def check(cond, msg):
    log(("PASS " if cond else "FAIL ") + msg)
    if not cond:
        failures.append(msg)
    return cond


def sh(*args):
    r = subprocess.run(list(args), capture_output=True, text=True, env=ENV)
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
    return sum(int(c["amount"]) for c in out["balances"] if c["denom"] == "stake")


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
                        "--home", home_dir, *node(i), "--gas", gas, "--yes", "-o", "json"))
    return out["txhash"], out["code"], out.get("raw_log", "")


def send_offline(frm, to, amount, i, seq, acc, tmp):
    """generate-only -> sign offline with an explicit sequence -> broadcast (for bursts)."""
    unsigned = os.path.join(tmp, "unsigned.json")
    signed = os.path.join(tmp, f"signed-{seq}.json")
    with open(unsigned, "w") as f:
        f.write(sh(SIMD, "tx", "bank", "send", frm, to, f"{amount}stake", "--chain-id", CHAIN_ID,
                   *KR, "--home", HOME0, "--generate-only"))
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


def app_hash_at(i, h):
    return rpc(i, "block_results", height=h)["result"]["app_hash"]


def compare_app_hashes(nodes, upto, start=1):
    for h in range(start, upto + 1):
        hashes = {i: app_hash_at(i, h) for i in nodes}
        if len(set(hashes.values())) != 1:
            return h, hashes
    return None, None


def node_key(i):
    return sh(os.path.join(ROOT, "target/release/abci-simplex"), "--home", home(i), "--show-key").strip()


def cons_address(i):
    with open(os.path.join(home(i), "config/priv_validator_key.json")) as f:
        return json.load(f)["address"].upper()


def epoch_entries(i):
    """(epoch, participants, signer) for every 'entered epoch' line of node i."""
    out = []
    with open(os.path.join(home(i), "node.log")) as f:
        for line in f:
            line = re.sub(r"\x1b\[[0-9;]*m", "", line)
            if "entered epoch" in line:
                parts = dict(kv.split("=", 1) for kv in line.split() if "=" in kv)
                out.append((int(parts["epoch"]), int(parts["participants"]),
                            parts["signer"].startswith("true")))
    return out


def progress(nodes, blocks, timeout):
    start = max(height(i) for i in nodes)
    ok = wait_until(lambda: min(height(i) for i in nodes) >= start + blocks, timeout, "progress")
    return ok, start, min(height(i) for i in nodes)


def signed_addresses(i, h):
    sigs = rpc(i, "block", height=h)["result"]["block"]["last_commit"]["signatures"]
    return {s["validator_address"] for s in sigs if s["block_id_flag"] == 2}, len(sigs)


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


def main():
    log("starting devnet: 4 validators + 1 full node, 20-block epochs")
    subprocess.run([DEVNET_SH, "stop"], capture_output=True, env=ENV)
    sh(DEVNET_SH, "start")
    check(wait_until(lambda: all(height(i) >= 3 for i in range(TOTAL)), 90, "height 3"),
          "4 validators finalize blocks and the full node follows")

    alice = sh(SIMD, "keys", "show", "alice", "-a", *KR, "--home", HOME0).strip()
    bob = sh(SIMD, "keys", "show", "bob", "-a", *KR, "--home", HOME0).strip()
    bob0 = balance(bob, 2)

    # ---- websocket subscription ---------------------------------------------------------------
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

    # ---- tx burst -----------------------------------------------------------------------------
    acct = json.loads(sh(SIMD, "q", "auth", "account", alice, *node(0), "-o", "json"))
    acc_num, seq0 = int(find(acct, "account_number") or 0), int(find(acct, "sequence") or 0)
    K, AMOUNT = 10, 1000
    tmp = os.path.join(DEVNET, "txs")
    os.makedirs(tmp, exist_ok=True)
    hashes = [send_offline("alice", bob, AMOUNT, 0, seq0 + k, acc_num, tmp)[0] for k in range(K)]
    log(f"broadcast {K} txs via node0")
    check(wait_until(lambda: all(committed(3, h) for h in hashes), 30, "txs"),
          f"all {K} txs committed (looked up on node3)")
    results = [rpc(3, "tx", hash="0x" + h)["result"] for h in hashes]
    check(all(r["tx_result"]["code"] == 0 for r in results), "all txs executed with code 0")
    tx_heights = sorted({int(r["height"]) for r in results})
    proposers = {rpc(0, "block", height=h)["result"]["block"]["header"]["proposer_address"] for h in tx_heights}
    log(f"txs landed in blocks {tx_heights} proposed by {len(proposers)} validator(s)")
    time.sleep(2)
    bals = {i: balance(bob, i) for i in range(TOTAL)}
    check(all(b == bob0 + K * AMOUNT for b in bals.values()),
          f"bob's balance is {bob0 + K * AMOUNT} on all 5 nodes (incl. full node)")

    # ---- RPC ------------------------------------------------------------------------------------
    wait_until(lambda: len(ws_events) >= K, 10, "ws events")
    check(len(ws_events) == K, f"websocket subscription on node1 delivered {len(ws_events)}/{K} Tx events")
    out = json.loads(sh(SIMD, "q", "txs", "--query", f"transfer.recipient='{bob}'", *node(2), "-o", "json"))
    check(int(out["total_count"]) == K, f"`simd q txs --query transfer.recipient=...` finds {out['total_count']} txs")
    bs = rpc(2, "block_search", query='"block.height>=2 AND block.height<=5"')["result"]
    check(bs["total_count"] == "4", f"block_search block.height in [2,5] -> {bs['total_count']} blocks")
    q = rpc(0, "abci_query", path='"/store/bank/key"', data="0x00", prove="true")["result"]["response"]
    check(q.get("proofOps") is not None, "abci_query prove=true returns proof ops")

    # ---- determinism + real commit info ---------------------------------------------------------
    common = min(height(i) for i in range(TOTAL))
    bad, hs = compare_app_hashes(range(TOTAL), common)
    check(bad is None, f"identical app hash on all 5 nodes for heights 1..{common}"
          + ("" if bad is None else f" (diverged at {bad}: {hs})"))
    signed, total = signed_addresses(0, common)
    genesis_vals = {cons_address(i) for i in range(N)}
    check(total == N and len(signed) >= 3 and signed <= genesis_vals,
          f"block {common} decided_last_commit: {len(signed)}/{total} real signers from the finalization certificate")

    # ---- validator joins ------------------------------------------------------------------------
    pubkey = sh(SIMD, "comet", "show-validator", "--home", home(4)).strip()
    vfile = os.path.join(DEVNET, "node4-validator.json")
    with open(vfile, "w") as f:
        json.dump({"pubkey": json.loads(pubkey), "amount": "100000000stake", "moniker": "node4",
                   "commission-rate": "0.1", "commission-max-rate": "0.2",
                   "commission-max-change-rate": "0.01", "min-self-delegation": "1"}, f)
    h, code, raw = tx(["staking", "create-validator", vfile], 0, "val4", home(4))
    check(wait_until(lambda: committed(0, h), 30, "create-validator") and
          rpc(0, "tx", hash="0x" + h)["result"]["tx_result"]["code"] == 0,
          "node4 create-validator tx committed")
    check(len(rpc(0, "validators")["result"]["validators"]) == 5, "app validator set now has 5 members")
    ok = wait_until(lambda: any(p == 5 and s for _, p, s in epoch_entries(4)), 3 * EPOCH + 30, "node4 signer epoch")
    joined = [e for e, p, s in epoch_entries(4) if p == 5 and s]
    check(ok, f"node4 entered epoch {joined[0] if joined else '?'} as a signing participant (5 validators)")
    sh(DEVNET_SH, "stop-node", "0")
    log("stopped node0: 5 validators need 4 votes, so progress requires node4")
    ok, a, b = progress([1, 2, 3, 4], 5, 60)
    check(ok, f"chain progresses without node0 ({a} -> {b}), node4 is voting")
    signed, total = signed_addresses(1, b)
    check(cons_address(4) in signed, f"node4 appears as a signer in decided_last_commit ({len(signed)}/{total})")

    # ---- validator leaves -----------------------------------------------------------------------
    valoper3 = sh(SIMD, "keys", "show", "val3", "--bech", "val", "-a", *KR, "--home", home(3)).strip()
    h, code, raw = tx(["staking", "unbond", valoper3, "100000000stake"], 1, "val3", home(3))
    check(wait_until(lambda: committed(1, h), 30, "unbond") and
          rpc(1, "tx", hash="0x" + h)["result"]["tx_result"]["code"] == 0, "node3 unbond tx committed")
    before = len(epoch_entries(1))
    ok = wait_until(lambda: any(p == 4 for _, p, _ in epoch_entries(1)[before:]), 3 * EPOCH + 30, "4-member epoch")
    check(ok, "node3 removed from the participant set at the next epoch boundary (4 validators)")
    sh(DEVNET_SH, "stop-node", "3")
    log("stopped node3 too: remaining set {node0(down), node1, node2, node4} needs 3 votes")
    ok, a, b = progress([1, 2, 4], 5, 60)
    check(ok, f"chain progresses with node1, node2, node4 ({a} -> {b})")

    # ---- recovery -------------------------------------------------------------------------------
    sh(DEVNET_SH, "start-node", "0")
    target = max(height(i) for i in (1, 2, 4))
    check(wait_until(lambda: height(0) >= target, 120, "node0 catch-up"),
          f"node0 restarted and caught up to {target} (across epoch transitions)")
    sh(DEVNET_SH, "stop-node", "2")
    backup = os.path.join(home(2), "data.bak")
    shutil.copytree(os.path.join(home(2), "data"), backup)
    sh(DEVNET_SH, "start-node", "2")
    goal = max(height(i) for i in (0, 1, 4)) + 5
    wait_until(lambda: height(2) >= goal, 90, "node2 progress")
    sh(DEVNET_SH, "stop-node", "2")
    shutil.rmtree(os.path.join(home(2), "data"))
    shutil.move(backup, os.path.join(home(2), "data"))
    log("rolled node2's simd data back to an older backup")
    sh(DEVNET_SH, "start-node", "2")
    target = max(height(i) for i in (0, 1, 4))
    check(wait_until(lambda: height(2) >= target, 120, "node2 replay"),
          f"node2 replayed missing blocks from consensus storage and caught up to {target}")
    with open(os.path.join(home(2), "node.log")) as f:
        check("replaying finalized blocks" in f.read(), "node2 logged the replay")

    live = [0, 1, 2, 4]
    ok, a, b = progress(live, 3, 60)
    check(ok, "network keeps finalizing after recovery")
    common = min(height(i) for i in live)
    bad, hs = compare_app_hashes(live, common)
    check(bad is None, f"identical app hash on nodes {live} for heights 1..{common}"
          + ("" if bad is None else f" (diverged at {bad}: {hs})"))
    with open(os.path.join(home(0), "simd.log")) as f:
        log(f"(info) SDK optimistic-execution aborts on node0: {f.read().count('OE aborted')}")

    print()
    for i in live:
        s = rpc(i, "status")["result"]["sync_info"]
        log(f"node{i}: height={s['latest_block_height']} app_hash={s['latest_app_hash'][:16]}...")
    if failures:
        log(f"{len(failures)} check(s) FAILED")
        sys.exit(1)
    log("ALL CHECKS PASSED")


if __name__ == "__main__":
    try:
        main()
    finally:
        if os.environ.get("KEEP_RUNNING") != "1":
            subprocess.run([DEVNET_SH, "stop"], capture_output=True, env=ENV)
