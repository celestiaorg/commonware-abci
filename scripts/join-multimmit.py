#!/usr/bin/env python3
"""Multimmit devnet: node6 (full node) binds its node key, joins with create-validator, and
produces in the next epoch; then node5 unbonds and leaves the next epoch."""
import json, os, subprocess, sys, time, urllib.request
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SIMD = ROOT + "/build/simd"; NODE = ROOT + "/multimmit/target/release/abci-multimmit"; D = ROOT + "/.devnet"
KR = ["--keyring-backend", "test"]; CID = "simplex-devnet-1"; EPOCH = 20
def sh(*a): return subprocess.run(a, capture_output=True, text=True, check=True).stdout
def rpc(i, m, **p):
    q = "&".join(f"{k}={v}" for k, v in p.items())
    return json.load(urllib.request.urlopen(f"http://127.0.0.1:{26657+10*i}/{m}?{q}", timeout=5))
def epoch(i=0, e=None): return rpc(i, "multimmit_epoch", **({} if e is None else {"epoch": e}))["result"]
def height(i):
    try: return int(rpc(i, "status")["result"]["sync_info"]["latest_block_height"])
    except Exception: return -1
def node(i): return ["--node", f"tcp://127.0.0.1:{26657+10*i}"]
def key(i, what): return sh(NODE, what, "--home", f"{D}/val{i}").strip()
def wait(pred, t, what):
    dl = time.time() + t
    while time.time() < dl:
        try:
            if pred(): return True
        except Exception: pass
        time.sleep(1)
    print("timeout:", what); return False
fails = []
def check(c, m):
    print(("PASS " if c else "FAIL ") + m, flush=True)
    if not c: fails.append(m)

print(sh(NODE, "registry", "--home", f"{D}/val6", "--node", "http://127.0.0.1:26657", "bind-node-key").strip())
check(wait(lambda: rpc(1, "multimmit_registry")["result"]["bindings"].get(key(6, "show-validator-key")) == key(6, "show-node-key"), 40, "binding"),
      "node6 node-key binding committed on chain")
pub = json.loads(sh(SIMD, "comet", "show-validator", "--home", f"{D}/val6"))
vf = D + "/node6-validator.json"
json.dump({"pubkey": pub, "amount": "100000000stake", "moniker": "node6", "commission-rate": "0.1",
           "commission-max-rate": "0.2", "commission-max-change-rate": "0.01", "min-self-delegation": "1"}, open(vf, "w"))
out = json.loads(sh(SIMD, "tx", "staking", "create-validator", vf, "--from", "val6", "--chain-id", CID, *KR,
                    "--home", f"{D}/val6", *node(0), "--gas", "300000", "--yes", "-o", "json"))
wait(lambda: rpc(0, "tx", hash="0x" + out["txhash"])["result"]["tx_result"]["code"] == 0, 40, "create-validator")
at = int(rpc(0, "tx", hash="0x" + out["txhash"])["result"]["height"]); e = (at - 1) // EPOCH
print(f"create-validator committed at height {at} (epoch {e})")
wait(lambda: epoch()["current_epoch"] >= e + 1, 3 * EPOCH, "next epoch")
v = {x["consensus_key"]: x for x in epoch(0, e + 1)["validators"]}.get(key(6, "show-validator-key"))
check(v is not None and v["node_key"] == key(6, "show-node-key"),
      f"node6 is a participant of epoch {e + 1} (the next epoch) with its own node key, chain {v and v['chain']}")
time.sleep(8)
log = open(f"{D}/val6/node.log").read()
check(f"starting epoch instance epoch={e+1} participants=7" in log and "me=Some(" in log.split(f"epoch={e+1} participants=7")[1][:80],
      "node6 runs epoch as a signing producer")
# node5 unbonds
val5 = sh(SIMD, "keys", "show", "val5", "--bech", "val", "-a", *KR, "--home", f"{D}/val5").strip()
out = json.loads(sh(SIMD, "tx", "staking", "unbond", val5, "100000000stake", "--from", "val5", "--chain-id", CID, *KR,
                    "--home", f"{D}/val5", *node(5), "--gas", "300000", "--yes", "-o", "json"))
wait(lambda: rpc(0, "tx", hash="0x" + out["txhash"])["result"]["tx_result"]["code"] == 0, 40, "unbond")
at = int(rpc(0, "tx", hash="0x" + out["txhash"])["result"]["height"]); e = (at - 1) // EPOCH
wait(lambda: epoch()["current_epoch"] >= e + 1, 3 * EPOCH, "next epoch")
gone = key(5, "show-validator-key") not in {x["consensus_key"] for x in epoch(0, e + 1)["validators"]}
check(gone, f"node5 unbonded at height {at} (epoch {e}) is out of epoch {e + 1}")
h0 = height(0); time.sleep(10)
check(height(0) > h0 + 3, f"chain continues ({h0} -> {height(0)})")
top = min(height(i) for i in range(7))
bad = [h for h in range(1, top + 1) if len({rpc(i, "block_results", height=h)["result"]["app_hash"] for i in range(7)}) != 1]
check(not bad, f"identical app hash on all 7 nodes for heights 1..{top}")
sys.exit(1 if fails else 0)
