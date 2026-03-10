#!/usr/bin/env python3
"""
🌑 OBLY — Redeem resolved Polymarket positions

Usage:
    python3 redeem.py          # Scan + redeem all winning positions
    python3 redeem.py --dry    # Scan only, don't redeem
    python3 redeem.py --all    # Redeem ALL (including $0 losers, to clean wallet)
"""
import os
import sys
import time
import argparse
import requests
from web3 import Web3

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from config import WALLET, PRIVATE_KEY, CHAIN_ID

# ─── Constants ───
RPC_URLS = [
    "https://polygon-bor-rpc.publicnode.com",
    "https://rpc.ankr.com/polygon",
    "https://1rpc.io/matic",
]
CTF_ADDRESS = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"
USDC_ADDRESS = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"
NEG_RISK_ADAPTER = "0xC5d563A36AE78145C45a50134d48A1215220f80a"

CTF_REDEEM_ABI = [{
    "inputs": [
        {"name": "collateralToken", "type": "address"},
        {"name": "parentCollectionId", "type": "bytes32"},
        {"name": "conditionId", "type": "bytes32"},
        {"name": "indexSets", "type": "uint256[]"}
    ],
    "name": "redeemPositions",
    "outputs": [],
    "stateMutability": "nonpayable",
    "type": "function"
}]

NEG_RISK_REDEEM_ABI = [{
    "inputs": [
        {"name": "conditionId", "type": "bytes32"},
        {"name": "amounts", "type": "uint256[]"}
    ],
    "name": "redeemPositions",
    "outputs": [],
    "stateMutability": "nonpayable",
    "type": "function"
}]

USDC_BALANCE_ABI = [{
    "inputs": [{"name": "account", "type": "address"}],
    "name": "balanceOf",
    "outputs": [{"name": "", "type": "uint256"}],
    "stateMutability": "view",
    "type": "function"
}]


def get_web3():
    """Connect to Polygon via rotating RPCs."""
    for rpc in RPC_URLS:
        try:
            w3 = Web3(Web3.HTTPProvider(rpc, request_kwargs={"timeout": 10}))
            if w3.is_connected():
                return w3
        except Exception:
            continue
    raise ConnectionError("All RPCs failed")


def get_usdc_balance(w3):
    """Get USDC balance in dollars."""
    usdc = w3.eth.contract(address=Web3.to_checksum_address(USDC_ADDRESS), abi=USDC_BALANCE_ABI)
    raw = usdc.functions.balanceOf(Web3.to_checksum_address(WALLET)).call()
    return raw / 1e6


def get_positions():
    """Fetch all positions from Polymarket data API."""
    r = requests.get(
        f"https://data-api.polymarket.com/positions?sizeThreshold=0&user={WALLET.lower()}",
        timeout=15
    )
    r.raise_for_status()
    return r.json()


def classify_positions(positions):
    """Split positions into winners ($1), losers ($0), and active (still trading)."""
    winners = []
    losers = []
    active = []

    for p in positions:
        size = float(p.get("size", 0))
        if size < 0.001:
            continue

        cur_price = float(p.get("curPrice", -1))
        if cur_price == 1:
            winners.append(p)
        elif cur_price == 0:
            losers.append(p)
        else:
            active.append(p)

    return winners, losers, active


def redeem_via_ctf(w3, condition_id, nonce, gas_price):
    """Redeem via CTF contract (standard markets)."""
    ctf = w3.eth.contract(
        address=Web3.to_checksum_address(CTF_ADDRESS),
        abi=CTF_REDEEM_ABI
    )
    tx = ctf.functions.redeemPositions(
        Web3.to_checksum_address(USDC_ADDRESS),
        b"\x00" * 32,  # parentCollectionId = 0
        condition_id,
        [1, 2]  # Both outcomes for binary market
    ).build_transaction({
        "from": Web3.to_checksum_address(WALLET),
        "nonce": nonce,
        "gas": 300000,
        "gasPrice": int(gas_price * 1.2),
        "chainId": CHAIN_ID,
    })
    signed = w3.eth.account.sign_transaction(tx, PRIVATE_KEY)
    tx_hash = w3.eth.send_raw_transaction(signed.raw_transaction)
    return tx_hash


def redeem_via_neg_risk(w3, condition_id, nonce, gas_price):
    """Redeem via NegRiskAdapter (neg_risk markets)."""
    adapter = w3.eth.contract(
        address=Web3.to_checksum_address(NEG_RISK_ADAPTER),
        abi=NEG_RISK_REDEEM_ABI
    )
    max_uint = 2**256 - 1
    tx = adapter.functions.redeemPositions(
        condition_id,
        [max_uint, max_uint]
    ).build_transaction({
        "from": Web3.to_checksum_address(WALLET),
        "nonce": nonce,
        "gas": 400000,
        "gasPrice": int(gas_price * 1.2),
        "chainId": CHAIN_ID,
    })
    signed = w3.eth.account.sign_transaction(tx, PRIVATE_KEY)
    tx_hash = w3.eth.send_raw_transaction(signed.raw_transaction)
    return tx_hash


def redeem_position(w3, condition_id, nonce, gas_price):
    """Try CTF first, fall back to NegRiskAdapter if it fails."""
    try:
        tx_hash = redeem_via_ctf(w3, condition_id, nonce, gas_price)
        receipt = w3.eth.wait_for_transaction_receipt(tx_hash, timeout=60)
        if receipt["status"] == 1:
            return True, tx_hash.hex(), "CTF"
        # CTF tx reverted — try NegRiskAdapter
        raise Exception("CTF revert")
    except Exception:
        pass

    try:
        tx_hash = redeem_via_neg_risk(w3, condition_id, nonce, gas_price)
        receipt = w3.eth.wait_for_transaction_receipt(tx_hash, timeout=60)
        if receipt["status"] == 1:
            return True, tx_hash.hex(), "NegRisk"
        return False, tx_hash.hex(), "NegRisk (reverted)"
    except Exception as e:
        return False, "", str(e)[:100]


def main():
    parser = argparse.ArgumentParser(description="Redeem Polymarket positions")
    parser.add_argument("--dry", action="store_true", help="Scan only, don't redeem")
    parser.add_argument("--all", action="store_true", help="Also redeem $0 losers (cleanup)")
    args = parser.parse_args()

    print("🔍 Scanning positions...")
    w3 = get_web3()
    usdc_before = get_usdc_balance(w3)
    pol_balance = w3.eth.get_balance(Web3.to_checksum_address(WALLET))
    pol_eth = w3.from_wei(pol_balance, "ether")

    print(f"   USDC:  ${usdc_before:.2f}")
    print(f"   POL:   {pol_eth:.4f}")

    positions = get_positions()
    winners, losers, active = classify_positions(positions)

    print(f"\n📊 Positions found:")
    print(f"   🟢 Winners (curPrice=1): {len(winners)}")
    print(f"   🔴 Losers  (curPrice=0): {len(losers)}")
    print(f"   🟡 Active  (trading):    {len(active)}")

    # Show winners
    total_value = 0
    for p in winners:
        sz = float(p.get("size", 0))
        total_value += sz
        outcome = p.get("outcome", "?")
        title = p.get("title", "?")[:55]
        print(f"   💰 {outcome} {sz:.1f} shares (${sz:.2f}) | {title}")

    if not winners and not (args.all and losers):
        print("\n✅ Nothing to redeem!")
        return

    if winners:
        print(f"\n   Total to recover: ${total_value:.2f}")

    # Show losers if --all
    if args.all and losers:
        print(f"\n   🧹 Will also clean {len(losers)} losing positions (gas only)")

    if args.dry:
        print("\n🏁 Dry run — no transactions sent.")
        return

    # Build redeem list
    to_redeem = []
    for p in winners:
        to_redeem.append((p, "winner"))
    if args.all:
        for p in losers:
            to_redeem.append((p, "cleanup"))

    # Deduplicate by conditionId (multiple tokens same condition)
    seen_conditions = set()
    unique_redeems = []
    for p, label in to_redeem:
        cond = p.get("conditionId", "")
        if cond and cond not in seen_conditions:
            seen_conditions.add(cond)
            unique_redeems.append((p, label, cond))

    print(f"\n🚀 Redeeming {len(unique_redeems)} condition(s)...\n")

    nonce = w3.eth.get_transaction_count(Web3.to_checksum_address(WALLET))
    gas_price = w3.eth.gas_price
    success_count = 0

    for i, (p, label, cond_id) in enumerate(unique_redeems):
        outcome = p.get("outcome", "?")
        sz = float(p.get("size", 0))
        title = p.get("title", "?")[:45]
        tag = "💰" if label == "winner" else "🧹"

        print(f"  {tag} [{i+1}/{len(unique_redeems)}] {outcome} {sz:.1f}sh | {title}")

        ok, tx_or_err, method = redeem_position(w3, cond_id, nonce + i, gas_price)
        if ok:
            print(f"     ✅ {method} | tx: {tx_or_err[:16]}...")
            success_count += 1
        else:
            print(f"     ❌ Failed: {method} | {tx_or_err[:60]}")

        time.sleep(0.5)  # Avoid RPC rate limits

    # Final balance
    time.sleep(2)
    usdc_after = get_usdc_balance(w3)
    recovered = usdc_after - usdc_before

    print(f"\n{'='*50}")
    print(f"  Redeemed:  {success_count}/{len(unique_redeems)}")
    print(f"  USDC before: ${usdc_before:.2f}")
    print(f"  USDC after:  ${usdc_after:.2f}")
    print(f"  Recovered:   ${recovered:+.2f}")
    print(f"{'='*50}")


if __name__ == "__main__":
    main()
