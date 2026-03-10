"""
OBLY CLOB Executor — Direct Polymarket CLOB Trading
Minimal, fast, reliable.
"""
import time
import math
import requests
from concurrent.futures import ThreadPoolExecutor
from web3 import Web3
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import ApiCreds, OrderArgs, MarketOrderArgs, OrderType, PartialCreateOrderOptions, TradeParams

CTF_ADDRESS = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"
USDC_ADDRESS = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"
RPC_URLS = [
    "https://1rpc.io/matic",
    "https://polygon-bor-rpc.publicnode.com",
    "https://rpc.ankr.com/polygon",
]

CTF_BALANCE_ABI = [{"inputs":[{"internalType":"address","name":"owner","type":"address"},{"internalType":"uint256","name":"id","type":"uint256"}],"name":"balanceOf","outputs":[{"internalType":"uint256","name":"","type":"uint256"}],"stateMutability":"view","type":"function"}]
USDC_BALANCE_ABI = [{"inputs":[{"internalType":"address","name":"account","type":"address"}],"name":"balanceOf","outputs":[{"internalType":"uint256","name":"","type":"uint256"}],"stateMutability":"view","type":"function"}]


class ClobExecutor:
    def __init__(self, private_key: str, wallet: str, api_key: str, api_secret: str, api_passphrase: str):
        self.wallet = Web3.to_checksum_address(wallet)
        self.private_key = private_key
        self.clob = ClobClient(
            host="https://clob.polymarket.com",
            key=private_key,
            chain_id=137,
            creds=ApiCreds(api_key=api_key, api_secret=api_secret, api_passphrase=api_passphrase),
        )
        self._w3 = None
        self._rpc_idx = 0
        self._token_cache = {}
        self._tick_size_cache = {}
        self._neg_risk_cache = {}

    def _get_w3(self) -> Web3:
        if self._w3 and self._w3.is_connected():
            return self._w3
        for i in range(len(RPC_URLS)):
            idx = (self._rpc_idx + i) % len(RPC_URLS)
            try:
                w3 = Web3(Web3.HTTPProvider(RPC_URLS[idx], request_kwargs={"timeout": 5}))
                if w3.is_connected():
                    self._w3 = w3
                    self._rpc_idx = idx
                    return w3
            except:
                continue
        raise ConnectionError("All RPCs failed")

    def get_token_ids(self, condition_id: str) -> dict:
        if condition_id in self._token_cache:
            return self._token_cache[condition_id]
        resp = requests.get(f"https://clob.polymarket.com/markets/{condition_id}", timeout=5)
        resp.raise_for_status()
        data = resp.json()
        tokens = {}
        neg_risk = data.get("neg_risk", False)
        for t in data.get("tokens", []):
            tokens[t["outcome"]] = t["token_id"]
            self._neg_risk_cache[t["token_id"]] = neg_risk
        if "Up" in tokens and "Down" in tokens:
            self._token_cache[condition_id] = tokens
        return tokens

    def get_neg_risk(self, token_id: str, condition_id: str = "") -> bool:
        if token_id in self._neg_risk_cache:
            return self._neg_risk_cache[token_id]
        try:
            if condition_id:
                resp = requests.get(f"https://clob.polymarket.com/markets/{condition_id}", timeout=5)
                if resp.ok:
                    data = resp.json()
                    nr = data.get("neg_risk", False)
                    for t in data.get("tokens", []):
                        self._neg_risk_cache[t["token_id"]] = nr
                    return self._neg_risk_cache.get(token_id, False)
        except:
            pass
        return False

    def get_tick_size(self, token_id: str) -> str:
        if token_id in self._tick_size_cache:
            return self._tick_size_cache[token_id]
        try:
            ts = self.clob.get_tick_size(token_id)
            if ts:
                self._tick_size_cache[token_id] = str(ts)
                return str(ts)
        except:
            pass
        try:
            resp = requests.get(f"https://clob.polymarket.com/tick-size?token_id={token_id}", timeout=3)
            resp.raise_for_status()
            ts = str(resp.json().get("minimum_tick_size", "0.01"))
            self._tick_size_cache[token_id] = ts
            return ts
        except:
            pass
        return "0.01"

    def get_fill_data(self, order_id: str, token_id: str) -> dict:
        """Query CLOB for real fill size and average price after a FAK order."""
        fill = {"size_matched": 0, "avg_price": 0, "total_cost": 0}
        try:
            order_data = self.clob.get_order(order_id)
            if order_data:
                fill["size_matched"] = float(order_data.get("size_matched", 0))
                # Get actual trade prices
                assoc = order_data.get("associate_trades", [])
                if assoc:
                    trades = self.clob.get_trades(TradeParams(asset_id=token_id, after=int(time.time()) - 120))
                    my_fills = [t for t in trades if t.get("id") in assoc] if trades else []
                    if my_fills:
                        total_cost = sum(float(t.get("price", 0)) * float(t.get("size", 0)) for t in my_fills)
                        total_size = sum(float(t.get("size", 0)) for t in my_fills)
                        if total_size > 0:
                            fill["avg_price"] = total_cost / total_size
                            fill["total_cost"] = total_cost
                            fill["size_matched"] = total_size
        except:
            pass
        return fill

    def get_orderbook(self, token_id: str) -> dict:
        try:
            resp = requests.get(f"https://clob.polymarket.com/book?token_id={token_id}", timeout=3)
            resp.raise_for_status()
            book = resp.json()
            bids = book.get("bids", [])
            asks = book.get("asks", [])
            return {
                "best_bid": float(bids[0]["price"]) if bids else 0,
                "best_ask": float(asks[0]["price"]) if asks else 1,
                "bid_size": float(bids[0]["size"]) if bids else 0,
                "ask_size": float(asks[0]["size"]) if asks else 0,
            }
        except:
            return {"best_bid": 0, "best_ask": 1, "bid_size": 0, "ask_size": 0}

    def get_onchain_balance(self, token_id: str) -> float:
        try:
            w3 = self._get_w3()
            ctf = w3.eth.contract(address=Web3.to_checksum_address(CTF_ADDRESS), abi=CTF_BALANCE_ABI)
            raw = ctf.functions.balanceOf(self.wallet, int(token_id)).call()
            return raw / 1e6
        except:
            return -1

    def get_usdc_balance(self) -> float:
        try:
            w3 = self._get_w3()
            usdc = w3.eth.contract(address=Web3.to_checksum_address(USDC_ADDRESS), abi=USDC_BALANCE_ABI)
            raw = usdc.functions.balanceOf(self.wallet).call()
            return raw / 1e6
        except:
            return -1

    def buy(self, token_id: str, amount_usd: float, price: float, max_price: float = 0.70) -> dict:
        """Buy using SDK MarketOrderArgs - proper market order path.
        amount_usd = USDC to spend. price = signal price (used as order price).
        SDK handles share calculation internally."""
        result = {"success": False, "shares": 0, "cost": 0, "order_id": "", "error": None}

        if amount_usd < 1:
            result["error"] = "Amount too small"
            return result

        try:
            # Use create_market_order - the SDK proper market order path
            # amount = USDC to spend for BUY orders
            # price must be >= ask price. Add 5c buffer above signal price.
            # Higher price = fewer shares requested = easier to fill on thin books.
            # FAK fills at actual ask, not our limit - so no overpay.
            buy_price = 0.95  # Must be 0.95 on neg_risk=False markets (tested: only this works)
            order = self.clob.create_market_order(
                MarketOrderArgs(
                    token_id=token_id,
                    amount=amount_usd,
                    price=buy_price,
                    side="BUY",
                ),
            )
            order_resp = self.clob.post_order(order, OrderType.FAK)
            order_id = order_resp.get("orderID", "") if isinstance(order_resp, dict) else ""
            result["order_id"] = order_id

            # Log raw response for debugging
            print(f"[BUY] post_order response: {order_resp}")

            # MUST have orderID — otherwise order was rejected
            if not order_id:
                result["error"] = f"No orderID returned: {str(order_resp)[:200]}"
                return result

            result["success"] = True

            # Expected shares from our order
            expected_shares = math.floor(amount_usd / price) if price > 0.05 else 0

            # Get real fill data - essential for accurate P&L
            fill = self.get_fill_data(order_id, token_id)
            if fill["size_matched"] > 0:
                result["shares"] = fill["size_matched"]
                result["cost"] = fill["total_cost"] if fill["avg_price"] > 0 else amount_usd
            else:
                # Fill data not ready yet - estimate from signal price
                result["shares"] = expected_shares
                result["cost"] = amount_usd
            return result

        except Exception as e:
            result["error"] = str(e)[:200]
            return result

    def sell(self, token_id: str, shares: float, direction: str = "") -> dict:
        """Sell shares using OrderArgs + create_order (FAK).
        MarketOrderArgs SELL is broken (balance/allowance errors).
        OrderArgs SELL with price=0.01 works correctly — proven by testing."""
        result = {"success": False, "shares_sold": 0, "revenue": 0, "avg_price": 0, "error": None}

        # Floor first try to avoid overshooting on-chain balance.
        # Retry path reads exact on-chain balance for remaining shares.
        sell_size = math.floor(float(shares)) if shares >= 1 else round(float(shares), 2)
        if sell_size < 0.01:
            result["error"] = "Nothing to sell"
            return result

        last_err = None
        sell_order_id = ""

        # Get market params (cached by SDK)
        try:
            tick_size = self.get_tick_size(token_id)
            neg_risk = self.get_neg_risk(token_id)
        except Exception:
            tick_size = "0.01"
            neg_risk = False

        try:
            order = self.clob.create_order(
                OrderArgs(
                    token_id=token_id,
                    price=0.01,
                    size=float(sell_size),
                    side="SELL",
                ),
                PartialCreateOrderOptions(tick_size=tick_size, neg_risk=neg_risk),
            )
            sell_resp = self.clob.post_order(order, OrderType.FAK)
            sell_order_id = sell_resp.get("orderID", "") if isinstance(sell_resp, dict) else ""
        except Exception as e:
            last_err = str(e)

        # If balance mismatch, read on-chain and retry with correct size
        if last_err and ("not enough balance" in last_err.lower() or "allowance" in last_err.lower()):
            last_err = None
            on_chain = self.get_onchain_balance(token_id)
            sell_size = round(on_chain, 2) if on_chain >= 0.01 else 0
            for attempt in range(4):
                if sell_size < 0.01:
                    break
                try:
                    order = self.clob.create_order(
                        OrderArgs(
                            token_id=token_id,
                            price=0.01,
                            size=float(sell_size),
                            side="SELL",
                        ),
                        PartialCreateOrderOptions(tick_size=tick_size, neg_risk=neg_risk),
                    )
                    sell_resp = self.clob.post_order(order, OrderType.FAK)
                    sell_order_id = sell_resp.get("orderID", "") if isinstance(sell_resp, dict) else ""
                    last_err = None
                    break
                except Exception as e:
                    last_err = str(e)
                    sell_size -= 1
                    continue

        if last_err:
            result["error"] = last_err[:200]
            return result
        if not sell_order_id:
            result["error"] = "No sell order ID returned"
            return result

        # Return immediately - fast path done
        result["success"] = True
        result["order_id"] = sell_order_id
        result["shares_sold"] = sell_size
        result["_token_id"] = token_id
        result["_sell_size"] = sell_size
        return result

    def verify_sell(self, sell_result: dict) -> dict:
        """Background verification: get fill data and verify on-chain. Call AFTER sell() returns."""
        order_id = sell_result.get("order_id", "")
        token_id = sell_result.get("_token_id", "")
        sell_size = sell_result.get("_sell_size", 0)

        if not order_id or not token_id:
            return sell_result

        # Try get_fill_data for accurate revenue/price
        try:
            fill = self.get_fill_data(order_id, token_id)
            if fill["size_matched"] > 0:
                sell_result["shares_sold"] = fill["size_matched"]
                if fill["avg_price"] > 0:
                    sell_result["avg_price"] = fill["avg_price"]
                    sell_result["revenue"] = fill["total_cost"]
                return sell_result
        except:
            pass

        # Fill data failed — check on-chain
        try:
            remaining = self.get_onchain_balance(token_id)
            if remaining >= 1:
                # Shares still there — sell didn't fill! Retry.
                sell_result["success"] = False
                sell_result["error"] = f"Sell not filled, {remaining:.0f} shares remaining on-chain"
                # Attempt emergency re-sell
                for retry in range(3):
                    retry_size = math.floor(remaining)
                    if retry_size < 1:
                        break
                    try:
                        neg_risk = self.get_neg_risk(token_id)
                        sell_tick = self.get_tick_size(token_id)
                        tick_decimal = len(sell_tick.rstrip("0").split(".")[-1]) if "." in sell_tick else 2
                        fak_price = round(0.01, tick_decimal)
                        order = self.clob.create_order(
                            OrderArgs(token_id=token_id, price=fak_price, size=retry_size, side="SELL"),
                            PartialCreateOrderOptions(tick_size=sell_tick, neg_risk=neg_risk),
                        )
                        self.clob.post_order(order, OrderType.FAK)
                        time.sleep(1)
                        remaining = self.get_onchain_balance(token_id)
                        if remaining < 1:
                            sell_result["success"] = True
                            sell_result["error"] = None
                            break
                        retry_size -= 1
                    except:
                        break
        except:
            pass

        return sell_result

