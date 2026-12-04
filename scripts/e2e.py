#!/usr/bin/env python3
"""End-to-end test: Cosmos SDK (Go) state machine + Commonware simplex (Rust) consensus.

1. Start a 4-validator devnet (scripts/devnet.sh).
2. Send a burst of bank transfers with the stock `simd` CLI through validator 0's RPC.
3. Check every tx is committed (looked up on another validator), balances agree everywhere,
   and all validators computed the same app hash at every height.
4. Kill validator 3 (both processes): the remaining 3/4 must keep finalizing and accept txs.
5. Restart validator 3: it must catch up (marshal backfill -> FinalizeBlock replay) and agree.
"""
import json
import os
import subprocess
import sys
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SIMD = os.environ.get("SIMD", os.path.join(ROOT, "build/simd"))
DEVNET = os.environ.get("DEVNET", os.path.join(ROOT, ".devnet"))
CHAIN_ID = "simplex-devnet-1"
N = 4
KR = ["--keyring-backend", "test"]
HOME0 = os.path.join(DEVNET, "val0")
failures = []


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def check(cond, msg):
    log(("PASS " if cond else "FAIL ") + msg)
    if not cond:
        failures.append(msg)


def sh(*args, check_rc=True):
    r = subprocess.run(list(args), capture_output=True, text=True)
    if check_rc and r.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} failed: {r.stderr or r.stdout}")
    return r.stdout


def rpc_port(i):
    return 26657 + 10 * i


def rpc(i, method, **params):
    qs = "&".join(f"{k}={v}" for k, v in params.items())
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
        if pred():
            return True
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


def send(frm, to, amount, i):
    """Online send: the CLI queries account number/sequence over abci_query."""
    out = json.loads(sh(SIMD, "tx", "bank", "send", frm, to, f"{amount}stake", "--chain-id",
                        CHAIN_ID, *KR, "--home", HOME0, *node(i), "--yes", "-o", "json"))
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


def app_hash_at(i, h):
    return rpc(i, "block_results", height=h)["result"]["app_hash"]


def compare_app_hashes(nodes, upto, start=1):
    for h in range(start, upto + 1):
        hashes = {i: app_hash_at(i, h) for i in nodes}
        if len(set(hashes.values())) != 1:
            return h, hashes
    return None, None


def main():
    log("starting devnet")
    subprocess.run([os.path.join(ROOT, "scripts/devnet.sh"), "stop"], capture_output=True)
    time.sleep(1)
    sh(os.path.join(ROOT, "scripts/devnet.sh"), "start")
    check(wait_until(lambda: all(height(i) >= 3 for i in range(N)), 60, "height 3"),
          "all 4 validators finalize blocks")

    alice = sh(SIMD, "keys", "show", "alice", "-a", *KR, "--home", HOME0).strip()
    bob = sh(SIMD, "keys", "show", "bob", "-a", *KR, "--home", HOME0).strip()
    bob0 = balance(bob, 2)

    # ---- tx burst ---------------------------------------------------------------------------
    acct = json.loads(sh(SIMD, "q", "auth", "account", alice, *node(0), "-o", "json"))
    acc_num = int(find(acct, "account_number") or 0)
    seq0 = int(find(acct, "sequence") or 0)
    K, AMOUNT = 10, 1000
    hashes = []
    tmp = os.path.join(DEVNET, "txs")
    os.makedirs(tmp, exist_ok=True)
    for k in range(K):
        h, code, raw = send_offline("alice", bob, AMOUNT, 0, seq0 + k, acc_num, tmp)
        if code != 0:
            log(f"CheckTx rejected tx {k}: {raw}")
        hashes.append(h)
    log(f"broadcast {K} txs via val0 RPC (account {acc_num}, sequences {seq0}..{seq0 + K - 1})")

    def committed():
        for h in hashes:
            try:
                rpc(3, "tx", hash="0x" + h)["result"]
            except Exception:
                return False
        return True

    check(wait_until(committed, 30, "txs committed"), f"all {K} txs committed (queried on val3)")
    results = [rpc(3, "tx", hash="0x" + h)["result"] for h in hashes]
    check(all(r["tx_result"]["code"] == 0 for r in results), "all txs executed successfully (code 0)")
    tx_heights = sorted({int(r["height"]) for r in results})
    proposers = {rpc(0, "block", height=h)["result"]["block"]["header"]["proposer_address"] for h in tx_heights}
    log(f"txs landed in blocks {tx_heights} proposed by {len(proposers)} distinct validator(s)")
    time.sleep(2)
    bals = {i: balance(bob, i) for i in range(N)}
    check(all(b == bob0 + K * AMOUNT for b in bals.values()),
          f"bob's balance is {bob0 + K * AMOUNT} on every validator: {bals}")

    common = min(height(i) for i in range(N))
    bad, hs = compare_app_hashes(range(N), common)
    check(bad is None, f"identical app hash on all validators for heights 1..{common}"
          + ("" if bad is None else f" (diverged at {bad}: {hs})"))

    # ---- crash fault --------------------------------------------------------------------------
    sh(os.path.join(ROOT, "scripts/devnet.sh"), "stop-node", "3")
    log("stopped validator 3 (simd + abci-simplex)")
    h_before = max(height(i) for i in range(3))
    ok = wait_until(lambda: min(height(i) for i in range(3)) >= h_before + 5, 60, "progress without val3")
    check(ok, f"3/4 validators keep finalizing (from {h_before} to {min(height(i) for i in range(3))})")
    h, code, _ = send("alice", bob, 7, 1)
    ok = wait_until(lambda: "result" in rpc(2, "tx", hash="0x" + h), 30, "tx while val3 down")
    check(ok and code == 0, "tx sent via val1 committed while val3 is down")

    # ---- recovery ----------------------------------------------------------------------------
    sh(os.path.join(ROOT, "scripts/devnet.sh"), "start-node", "3")
    log("restarted validator 3")
    target = max(height(i) for i in range(3))
    ok = wait_until(lambda: height(3) >= target, 90, "val3 catch-up")
    check(ok, f"val3 caught up to height {target} (now {height(3)})")
    time.sleep(2)
    common = min(height(i) for i in range(N))
    fresh = rpc(3, "status")["result"]["sync_info"]
    # val3's in-memory block index only covers blocks executed since restart
    start = int(fresh["earliest_block_height"]) or 1
    bad, hs = compare_app_hashes(range(N), common, start=start)
    check(bad is None, f"val3 agrees on app hash for re-executed heights {start}..{common}"
          + ("" if bad is None else f" (diverged at {bad}: {hs})"))
    check(balance(bob, 3) == balance(bob, 0), "val3 serves the same bank state after catch-up")
    h_now = max(height(i) for i in range(N))
    ok = wait_until(lambda: min(height(i) for i in range(N)) >= h_now + 3, 30, "progress with val3")
    check(ok, "all 4 validators keep finalizing after recovery")

    print()
    for i in range(N):
        s = rpc(i, "status")["result"]["sync_info"]
        log(f"val{i}: height={s['latest_block_height']} app_hash={s['latest_app_hash'][:16]}…")
    if failures:
        log(f"{len(failures)} check(s) FAILED")
        sys.exit(1)
    log("ALL CHECKS PASSED")


if __name__ == "__main__":
    try:
        main()
    finally:
        if os.environ.get("KEEP_RUNNING") != "1":
            subprocess.run([os.path.join(ROOT, "scripts/devnet.sh"), "stop"], capture_output=True)
