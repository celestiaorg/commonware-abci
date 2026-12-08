#!/usr/bin/env python3
"""Quick Multimmit devnet smoke test: tx burst from one account + txs via other nodes."""
import json, os, subprocess, sys, time, urllib.request
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SIMD = os.path.join(ROOT, "build/simd"); D = os.path.join(ROOT, ".devnet"); H0 = D + "/val0"
KR = ["--keyring-backend", "test"]; CID = "simplex-devnet-1"; NODES = int(os.environ.get("NODES", "6"))
def sh(*a): return subprocess.run(a, capture_output=True, text=True, check=True).stdout
def rpc(i, m, **p):
    q = "&".join(f"{k}={v}" for k, v in p.items())
    return json.load(urllib.request.urlopen(f"http://127.0.0.1:{26657+10*i}/{m}?{q}", timeout=5))
def height(i):
    try: return int(rpc(i, "status")["result"]["sync_info"]["latest_block_height"])
    except Exception: return -1
def node(i): return ["--node", f"tcp://127.0.0.1:{26657+10*i}"]
def bal(a, i): return int(next((c["amount"] for c in json.loads(sh(SIMD, "q", "bank", "balances", a, *node(i), "-o", "json"))["balances"] if c["denom"] == "stake"), 0))
alice = sh(SIMD, "keys", "show", "alice", "-a", *KR, "--home", H0).strip()
bob = sh(SIMD, "keys", "show", "bob", "-a", *KR, "--home", H0).strip()
acct = json.loads(sh(SIMD, "q", "auth", "account", alice, *node(0), "-o", "json"))
def find(o, k):
    if isinstance(o, dict):
        if k in o: return o[k]
        for v in o.values():
            r = find(v, k)
            if r is not None: return r
acc, seq = int(find(acct, "account_number") or 0), int(find(acct, "sequence") or 0)
b0 = bal(bob, 0); K = int(os.environ.get("K", "20")); hashes = []; t0 = time.time()
tmp = D + "/txs"; os.makedirs(tmp, exist_ok=True)
for k in range(K):
    u = sh(SIMD, "tx", "bank", "send", "alice", bob, "1000stake", "--chain-id", CID, *KR, "--home", H0, "--generate-only")
    open(tmp + "/u.json", "w").write(u)
    s = sh(SIMD, "tx", "sign", tmp + "/u.json", "--from", "alice", "--offline", "--account-number", str(acc), "--sequence", str(seq + k), "--chain-id", CID, *KR, "--home", H0)
    open(tmp + f"/s{k}.json", "w").write(s)
    out = json.loads(sh(SIMD, "tx", "broadcast", tmp + f"/s{k}.json", *node(k % NODES), "-o", "json"))
    hashes.append(out["txhash"]); assert out["code"] == 0, out
print(f"broadcast {K} txs (seq {seq}..{seq+K-1}) round-robin to {NODES} nodes in {time.time()-t0:.1f}s")
def committed(h):
    try: return rpc(3, "tx", hash="0x" + h)["result"]["tx_result"]["code"]
    except Exception: return None
dl = time.time() + 60
while time.time() < dl and any(committed(h) is None for h in hashes): time.sleep(0.5)
codes = [committed(h) for h in hashes]
print("tx result codes:", codes)
hs = [int(rpc(3, "tx", hash="0x" + h)["result"]["height"]) for h in hashes if committed(h) is not None]
print("committed at heights", sorted(set(hs)), f"latency ~{time.time()-t0:.1f}s from first broadcast")
time.sleep(2)
print("bob balance delta per node:", [bal(bob, i) - b0 for i in range(NODES)])
top = min(height(i) for i in range(NODES))
ah = {i: rpc(i, "block_results", height=top)["result"]["app_hash"] for i in range(NODES)}
print("app hash at", top, "identical:", len(set(ah.values())) == 1)
ok = all(c == 0 for c in codes) and len(set(ah.values())) == 1
print("OK" if ok else "FAIL"); sys.exit(0 if ok else 1)
