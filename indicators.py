"""
Binance-based indicators for Obly Trader.
Inspired by st1ne/polymarket-assistant.

Provides: OBI, CVD, RSI, EMA crossover, VWAP — all from Binance data.
These confirm/deny our speed scalp signals.
"""

import time
import asyncio
import json
import threading
from collections import deque

import requests
import websockets


class BinanceIndicators:
    """Streams Binance orderbook + trades + klines and computes indicators in real-time."""
    
    def __init__(self, symbol="BTCUSDT"):
        self.symbol = symbol
        
        # Orderbook
        self.bids = []  # [(price, qty), ...]
        self.asks = []
        self.mid = 0.0
        
        # Trades (keep 10 min)
        self.trades = deque(maxlen=10000)
        
        # Klines (1-min candles)
        self.klines = deque(maxlen=150)
        self.cur_kline = None
        
        # Computed indicators (updated every tick)
        self.obi = 0.0           # Order Book Imbalance (-1 to +1)
        self.cvd_1m = 0.0        # Cumulative Volume Delta (1 min)
        self.cvd_3m = 0.0        # CVD 3 min
        self.cvd_5m = 0.0        # CVD 5 min
        self.rsi = None          # RSI(14)
        self.ema_fast = None     # EMA(5)
        self.ema_slow = None     # EMA(20)
        self.vwap = None         # VWAP
        self.trend_score = 0     # -3 to +3 (aggregate)
        self.trend_label = "NEUTRAL"
        
        self._running = False
        self._thread = None
    
    def start(self):
        """Start background thread for Binance feeds."""
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()
    
    def stop(self):
        self._running = False
    
    def _run_loop(self):
        """Run async feeds in a new event loop."""
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(self._run_feeds())
    
    async def _run_feeds(self):
        """Run orderbook poller + websocket feed concurrently."""
        # Bootstrap: fetch historical klines
        await self._bootstrap_klines()
        
        # Run feeds
        await asyncio.gather(
            self._ob_poller(),
            self._ws_feed(),
            self._indicator_loop(),
        )
    
    async def _bootstrap_klines(self):
        """Fetch historical 1-min klines on startup."""
        try:
            resp = requests.get(
                "https://api.binance.com/api/v3/klines",
                params={"symbol": self.symbol, "interval": "1m", "limit": 100},
                timeout=5
            ).json()
            for r in resp:
                self.klines.append({
                    "t": r[0] / 1e3,
                    "o": float(r[1]), "h": float(r[2]),
                    "l": float(r[3]), "c": float(r[4]),
                    "v": float(r[5]),
                })
        except Exception as e:
            print(f"[Indicators] kline bootstrap failed: {e}")
    
    async def _ob_poller(self):
        """Poll orderbook every 2 seconds."""
        while self._running:
            try:
                resp = requests.get(
                    "https://api.binance.com/api/v3/depth",
                    params={"symbol": self.symbol, "limit": 20},
                    timeout=3
                ).json()
                self.bids = [(float(p), float(q)) for p, q in resp["bids"]]
                self.asks = [(float(p), float(q)) for p, q in resp["asks"]]
                if self.bids and self.asks:
                    self.mid = (self.bids[0][0] + self.asks[0][0]) / 2
            except:
                pass
            await asyncio.sleep(2)
    
    async def _ws_feed(self):
        """Binance WebSocket for trades + klines."""
        sym = self.symbol.lower()
        streams = f"{sym}@trade/{sym}@kline_1m"
        url = f"wss://stream.binance.com/stream?streams={streams}"
        
        while self._running:
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=60) as ws:
                    while self._running:
                        try:
                            data = json.loads(await asyncio.wait_for(ws.recv(), timeout=30))
                            stream = data.get("stream", "")
                            pay = data["data"]
                            
                            if "@trade" in stream:
                                self.trades.append({
                                    "t": pay["T"] / 1000.0,
                                    "price": float(pay["p"]),
                                    "qty": float(pay["q"]),
                                    "is_buy": not pay["m"],
                                })
                                # Trim old trades
                                if len(self.trades) > 8000:
                                    cut = time.time() - 600
                                    while self.trades and self.trades[0]["t"] < cut:
                                        self.trades.popleft()
                            
                            elif "@kline" in stream:
                                k = pay["k"]
                                candle = {
                                    "t": k["t"] / 1000.0,
                                    "o": float(k["o"]), "h": float(k["h"]),
                                    "l": float(k["l"]), "c": float(k["c"]),
                                    "v": float(k["v"]),
                                }
                                self.cur_kline = candle
                                if k["x"]:  # Candle closed
                                    self.klines.append(candle)
                        
                        except asyncio.TimeoutError:
                            continue
                        except websockets.exceptions.ConnectionClosed:
                            break
            except Exception as e:
                print(f"[Indicators] WS error: {e}")
                await asyncio.sleep(5)
    
    async def _indicator_loop(self):
        """Recompute indicators every 2 seconds."""
        while self._running:
            self._compute_indicators()
            await asyncio.sleep(2)
    
    def _compute_indicators(self):
        """Compute all indicators from current data."""
        # OBI — Order Book Imbalance
        if self.mid > 0 and self.bids and self.asks:
            band = self.mid * 0.01  # 1% band
            bv = sum(q for p, q in self.bids if p >= self.mid - band)
            av = sum(q for p, q in self.asks if p <= self.mid + band)
            tot = bv + av
            self.obi = (bv - av) / tot if tot else 0.0
        
        # CVD — Cumulative Volume Delta
        now = time.time()
        for window, attr in [(60, 'cvd_1m'), (180, 'cvd_3m'), (300, 'cvd_5m')]:
            cut = now - window
            val = sum(
                t["qty"] * t["price"] * (1 if t["is_buy"] else -1)
                for t in self.trades if t["t"] >= cut
            )
            setattr(self, attr, val)
        
        # RSI(14)
        klines = list(self.klines)
        closes = [k["c"] for k in klines]
        n = 14
        if len(closes) >= n + 1:
            ch = [closes[i] - closes[i-1] for i in range(1, len(closes))]
            ag = sum(max(c, 0) for c in ch[:n]) / n
            al = sum(max(-c, 0) for c in ch[:n]) / n
            for c in ch[n:]:
                ag = (ag * (n-1) + max(c, 0)) / n
                al = (al * (n-1) + max(-c, 0)) / n
            self.rsi = 100.0 if al == 0 else 100.0 - 100.0 / (1 + ag / al)
        
        # EMA(5) and EMA(20)
        if len(closes) >= 20:
            self.ema_fast = self._ema(closes, 5)
            self.ema_slow = self._ema(closes, 20)
        
        # VWAP
        if klines:
            tp_v = sum((k["h"] + k["l"] + k["c"]) / 3 * k["v"] for k in klines)
            v = sum(k["v"] for k in klines)
            self.vwap = tp_v / v if v else 0.0
        
        # Aggregate trend score (-3 to +3)
        score = 0
        
        # OBI signal
        if self.obi > 0.10:
            score += 1
        elif self.obi < -0.10:
            score -= 1
        
        # CVD signal (5-min)
        if self.cvd_5m > 0:
            score += 1
        elif self.cvd_5m < 0:
            score -= 1
        
        # RSI signal
        if self.rsi is not None:
            if self.rsi > 70:
                score -= 1  # Overbought = bearish
            elif self.rsi < 30:
                score += 1  # Oversold = bullish
        
        self.trend_score = score
        if score >= 2:
            self.trend_label = "BULLISH"
        elif score <= -2:
            self.trend_label = "BEARISH"
        else:
            self.trend_label = "NEUTRAL"
    
    @staticmethod
    def _ema(values, period):
        """Calculate EMA for a series."""
        if len(values) < period:
            return None
        mult = 2.0 / (period + 1)
        ema = sum(values[:period]) / period
        for v in values[period:]:
            ema = v * mult + ema * (1 - mult)
        return ema
    
    def get_summary(self):
        """Get a dict of all current indicator values."""
        return {
            "obi": round(self.obi, 3),
            "cvd_1m": round(self.cvd_1m, 2),
            "cvd_3m": round(self.cvd_3m, 2),
            "cvd_5m": round(self.cvd_5m, 2),
            "rsi": round(self.rsi, 1) if self.rsi else None,
            "ema_fast": round(self.ema_fast, 2) if self.ema_fast else None,
            "ema_slow": round(self.ema_slow, 2) if self.ema_slow else None,
            "vwap": round(self.vwap, 2) if self.vwap else None,
            "trend_score": self.trend_score,
            "trend_label": self.trend_label,
        }
