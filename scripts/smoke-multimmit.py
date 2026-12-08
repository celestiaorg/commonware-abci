#!/usr/bin/env python3
"""Quick Multimmit devnet smoke test: tx burst from one account + txs via other nodes.

With APP=celestia (devnet started with APP=celestia), the app is celestia-app and a blob phase
follows: PayForBlobs through different validators, then the same data root and square size on
every node at every height, and no proposal rejected by celestia-app.
"""
import json, os, subprocess, sys, time, urllib.request
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CELESTIA = os.environ.get("APP") == "celestia"
SIMD = os.path.join(ROOT, "build/celestia-appd" if CELESTIA else "build/simd"); D = os.path.join(ROOT, ".devnet"); H0 = D + "/val0"
DENOM = "utia" if CELESTIA else "stake"; FEES = ["--fees", "2000utia"] if CELESTIA else []
TOTAL = NODES_TOTAL = int(os.environ.get("TOTAL", "7"))
KR = ["--keyring-backend", "test"]; CID = "simplex-devnet-1"; NODES = int(os.environ.get("NODES", "6"))
def sh(*a): return subprocess.run(a, capture_output=True, text=True, check=True).stdout
def rpc(i, m, **p):
    q = "&".join(f"{k}={v}" for k, v in p.items())
    return json.load(urllib.request.urlopen(f"http://127.0.0.1:{26657+10*i}/{m}?{q}", timeout=5))
def height(i):
    try: return int(rpc(i, "status")["result"]["sync_info"]["latest_block_height"])
    except Exception: return -1
def node(i): return ["--node", f"tcp://127.0.0.1:{26657+10*i}"]
def bal(a, i): return int(next((c["amount"] for c in json.loads(sh(SIMD, "q", "bank", "balances", a, *node(i), "-o", "json"))["balances"] if c["denom"] == DENOM), 0))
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
    u = sh(SIMD, "tx", "bank", "send", "alice", bob, f"1000{DENOM}", "--chain-id", CID, *KR, "--home", H0, *FEES, "--generate-only")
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

if CELESTIA:
    import base64
    tmpb = D + "/blobs"; os.makedirs(tmpb, exist_ok=True)
    cases = [(0, [(b"mm-blob-01", 2_000)]), (2, [(b"mm-blob-02", 100_000), (b"mm-blob-03", 100_000)]),
             (4, [(b"mm-blob-04", 1_500_000)])]
    for k, (via, blobs) in enumerate(cases):
        datas = [os.urandom(s) for _, s in blobs]
        path = f"{tmpb}/b{k}.json"
        json.dump({"Blobs": [{"namespaceID": "0x" + ns.hex(), "blob": "0x" + d.hex()} for (ns, _), d in zip(blobs, datas)]}, open(path, "w"))
        size = sum(len(d) for d in datas); gas = 200_000 + 12 * size
        out = json.loads(sh(SIMD, "tx", "blob", "pay-for-blob", "--input-file", path, "--from", "alice", "--chain-id", CID,
                            *KR, "--home", H0, *node(via), "--gas", str(gas), "--fees", f"{gas * 4 // 1000 + 1}utia", "--yes", "-o", "json"))
        assert out["code"] == 0, out
        h = out["txhash"]
        dl = time.time() + 60
        while time.time() < dl and committed(h) is None: time.sleep(0.5)
        r = rpc(3, "tx", hash="0x" + h)["result"] if committed(h) is not None else {}
        hgt = int(r.get("height", 0))
        blocks = [rpc(i, "block", height=hgt)["result"]["block"] for i in range(TOTAL)] if hgt else []
        roots = {(b["header"]["data_hash"], b["data"]["square_size"]) for b in blocks}
        has_blobs = all(any(all(d in base64.b64decode(t) for d in datas) for t in b["data"]["txs"]) for b in blocks)
        events = [e["type"] for e in r.get("tx_result", {}).get("events", [])]
        good = (committed(h) == 0 and len(roots) == 1 and int(next(iter(roots))[1]) > 1 and has_blobs
                and "celestia.blob.v1.EventPayForBlobs" in events)
        print(("PASS" if good else "FAIL"), f"PayForBlobs {size} bytes via node{via}: height {hgt}, square/root {roots}")
        ok &= good
    time.sleep(2)
    top = min(height(i) for i in range(TOTAL))
    diff = [x for x in range(1, top + 1)
            if len({rpc(i, "block", height=x)["result"]["block"]["header"]["data_hash"] for i in range(TOTAL)}) != 1]
    print(("PASS" if not diff else "FAIL"), f"identical data roots on all {TOTAL} nodes for heights 1..{top}")
    rejected = sum(open(f"{D}/val{i}/simd.log").read().count("Rejected proposal") for i in range(TOTAL))
    print(("PASS" if rejected == 0 else "FAIL"), f"celestia-app rejected {rejected} proposals")
    ok &= not diff and rejected == 0
print("OK" if ok else "FAIL"); sys.exit(0 if ok else 1)
