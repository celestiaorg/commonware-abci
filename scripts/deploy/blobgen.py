#!/usr/bin/env python3
"""Submit PayForBlobs of random sizes in a loop, so the devnet's data squares are not empty.

Env: APPD (celestia-appd), CLIENT_HOME (holds keyring-test with the funded `alice` key), RPC
(node RPC, e.g. http://127.0.0.1:26697), CHAIN_ID, INTERVAL (seconds between blobs, default 4),
MAX_BLOB (bytes, default 400000).
"""
import json, os, random, subprocess, sys, tempfile, time, urllib.request

APPD = os.environ["APPD"]
HOME = os.environ["CLIENT_HOME"]
RPC = os.environ.get("RPC", "http://127.0.0.1:26657")
CHAIN_ID = os.environ.get("CHAIN_ID", "simplex-devnet-1")
INTERVAL = float(os.environ.get("INTERVAL", "4"))
MAX_BLOB = int(os.environ.get("MAX_BLOB", "400000"))
NODE = "tcp://" + RPC.split("://", 1)[1]


def committed(h, timeout=60):
    end = time.time() + timeout
    while time.time() < end:
        try:
            r = json.load(urllib.request.urlopen(f"{RPC}/tx?hash=0x{h}", timeout=10))
            if "result" in r:
                return int(r["result"]["height"])
        except Exception:
            pass
        time.sleep(1)
    return None


def main():
    n = 0
    while True:
        blobs = []
        for _ in range(random.choice([1, 1, 2, 3])):
            size = int(random.paretovariate(1.2) * 2_000)
            ns = b"cw" + random.randbytes(8)  # 10-byte namespace id, outside reserved ranges
            blobs.append({"namespaceID": "0x" + ns.hex(), "blob": "0x" + random.randbytes(min(size, MAX_BLOB)).hex()})
        size = sum(len(b["blob"]) // 2 - 1 for b in blobs)
        gas = 200_000 + 12 * size
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
            json.dump({"Blobs": blobs}, f)
        r = subprocess.run([APPD, "tx", "blob", "pay-for-blob", "--input-file", f.name, "--from", "alice",
                            "--chain-id", CHAIN_ID, "--keyring-backend", "test", "--home", HOME, "--node", NODE,
                            "--gas", str(gas), "--fees", f"{gas * 4 // 1000 + 1}utia", "--yes", "-o", "json"],
                           capture_output=True, text=True)
        os.unlink(f.name)
        try:
            out = json.loads(r.stdout)
        except Exception:
            print("submit failed:", (r.stderr or r.stdout)[-300:], flush=True)
            time.sleep(10)
            continue
        if out.get("code") != 0:
            print("rejected:", out.get("raw_log", "")[:300], flush=True)
            time.sleep(5)
            continue
        h = committed(out["txhash"])
        n += 1
        print(f"#{n}: {len(blobs)} blob(s), {size} bytes -> height {h}", flush=True)
        time.sleep(INTERVAL)


if __name__ == "__main__":
    sys.exit(main())
