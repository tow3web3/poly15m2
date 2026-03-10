#!/usr/bin/env python3
"""Emergency sell/redeem ALL positions. Run: python3 sell_all.py"""
import sys, os, json, requests, glob
sys.path.insert(0, "/root/obly/oblytrader")
os.chdir("/root/obly/oblytrader")
from config import PRIVATE_KEY, WALLET, CLOB_API_KEY, CLOB_API_SECRET, CLOB_PASSPHRASE
from clob_executor import ClobExecutor
from web3 import Web3

w3 = Web3(Web3.HTTPProvider("https://polygon-bor-rpc.publicnode.com"))
CTF = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"
ABI = [{"inputs":[{"name":"account","type":"address"},{"name":"id","type":"uint256"}],"name":"balanceOf","outputs":[{"name":"","type":"uint256"}],"stateMutability":"view","type":"function"}]
ctf = w3.eth.contract(address=Web3.to_checksum_address(CTF), abi=ABI)
ex = ClobExecutor(PRIVATE_KEY, WALLET, CLOB_API_KEY, CLOB_API_SECRET, CLOB_PASSPHRASE)

tokens = set()

# === SOURCE 1 (PRIMARY): data-api positions — THE source of truth ===
try:
    resp = requests.get(
        f"https://data-api.polymarket.com/positions?sizeThreshold=0&user={WALLET.lower()}",
        timeout=15
    )
    for p in resp.json():
        size = float(p.get("size", 0))
        asset = p.get("asset", "")
        if size > 0.001 and asset:
            tokens.add(asset)
            title = p.get("title", "?")
            outcome = p.get("outcome", "?")
            print(f"  [data-api] {outcome} {size:.1f}sh | {title}")
except Exception as e:
    print(f"  data-api failed: {e}")

# === SOURCE 2: Gamma API (active BTC markets) ===
try:
    resp = requests.get("https://gamma-api.polymarket.com/events",
                        params={"tag": "btc-updown"}, timeout=10)
    for ev in resp.json():
        for m in ev.get("markets", []):
            raw = m.get("clobTokenIds", "[]")
            tids = json.loads(raw) if raw.startswith("[") else raw.split(",")
            for tid in tids:
                tid = tid.strip()
                if tid:
                    tokens.add(tid)
except Exception as e:
    print(f"  Gamma API failed: {e}")

# === SOURCE 3: CLOB sampling markets ===
try:
    resp = requests.get("https://clob.polymarket.com/sampling-markets", timeout=10)
    for m in resp.json().get("data", []):
        for tok in m.get("tokens", []):
            tid = tok.get("token_id", "")
            if tid:
                tokens.add(tid)
except:
    pass

# === SOURCE 4: position_history.json ===
try:
    with open("position_history.json") as f:
        ph = json.load(f)
    for t in ph.get("trades", []):
        tc = t.get("trade_context", {})
        if tc.get("token_id"):
            tokens.add(tc["token_id"])
        if t.get("token_id"):
            tokens.add(t["token_id"])
    op = ph.get("open_position")
    if op and op.get("token_id"):
        tokens.add(op["token_id"])
except:
    pass

# === SOURCE 5: Archive session files ===
for arc in glob.glob("trade_archives/session_*.json"):
    try:
        with open(arc) as f:
            data = json.load(f)
        trades = data.get("trades", []) if isinstance(data, dict) else (data if isinstance(data, list) else [])
        for t in trades:
            if isinstance(t, dict):
                tc = t.get("trade_context", {})
                if tc.get("token_id"):
                    tokens.add(tc["token_id"])
                if t.get("token_id"):
                    tokens.add(t["token_id"])
    except:
        pass

print(f"\nScanning {len(tokens)} tokens for on-chain balances...")
sold = 0
failed_sells = []

for tid in tokens:
    try:
        bal = ctf.functions.balanceOf(WALLET, int(tid)).call() / 1e6
        if bal >= 0.01:
            print(f"\n  FOUND {bal:.2f} shares ({tid[:30]}...)")
            print(f"  Attempting sell on orderbook...")
            result = ex.sell(tid, bal, "")
            if result.get("success"):
                n = result.get("shares_sold", 0)
                rev = result.get("revenue", 0)
                print(f"  ✅ SOLD: {n:.1f} shares (${rev:.2f})")
                sold += 1
            else:
                err = result.get("error", "unknown")
                print(f"  ❌ Sell failed: {err}")
                failed_sells.append((tid, bal, err))
    except Exception as e:
        pass

# If any sells failed (orderbook closed), try redeem
if failed_sells:
    print(f"\n⚠️ {len(failed_sells)} position(s) couldn't be sold. Running redeem...")
    os.system("python3 redeem.py --all")

if sold:
    print(f"\n✅ Sold {sold} position(s).")
elif not failed_sells:
    print("\n✅ No positions to sell.")
