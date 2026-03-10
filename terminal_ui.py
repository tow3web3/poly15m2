"""
🌑 OBLY TRADER - Terminal UI
Beautiful real-time console with reflections
"""
import asyncio
import math
import json
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from collections import deque
import threading

import websockets
import requests
from indicators import BinanceIndicators
from rich.console import Console
from rich.live import Live
from rich.table import Table
from rich.panel import Panel
from rich.layout import Layout
from rich.text import Text
from rich import box

from config import WALLET, get_clob_client
from brain import get_brain
from poly_scraper import get_reference_price_sync
from chainlink_feed import get_chainlink_btc
from data_logger import get_logger
from clob_executor import ClobExecutor
from config import PRIVATE_KEY, CLOB_API_KEY, CLOB_API_SECRET, CLOB_PASSPHRASE

console = Console()

# Constants
TRADER_DIR = Path(__file__).parent
CONFIG_FILE = TRADER_DIR / 'config.json'
JOURNAL_FILE = TRADER_DIR / 'trade_journal.json'
SIGNAL_LOG_FILE = TRADER_DIR / 'signal_log.jsonl'
WINDOW_OUTCOMES_FILE = TRADER_DIR / 'window_outcomes.jsonl'
USDC_CONTRACT = '0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174'
RPC = 'https://1rpc.io/matic'


class OblyTerminalUI:
    def __init__(self):
        # Config
        self.config = self.load_json(CONFIG_FILE, {
            "mode": "paper",
            "max_position_usd": 5,
            "min_momentum_pct": 0.10,
            "cooldown_seconds": 0,  # No cooldown - trade freely
            "volume_spike_multiplier": 2.0,
        })
        self.journal = self.load_json(JOURNAL_FILE, {'trades': [], 'stats': {}})
        
        # Price data
        self.btc_price = 0
        self.btc_prices = deque(maxlen=600)
        self.price_timestamps = deque(maxlen=600)
        
        # Volume tracking
        self.volumes = deque(maxlen=60)
        self.avg_volume = 0
        self.current_volume = 0
        self.volume_spike = False
        
        # Multi-source prices
        self.binance_price = 0
        self.bybit_price = 0
        self.chainlink_price = 0
        self.price_spread = 0  # max - min across sources
        
        # Liquidity & volatility filters
        self.poly_spread = 0.0  # Polymarket bid-ask spread (cents)
        self.poly_bid_depth = 0.0  # Total bid liquidity ($)
        self.poly_ask_depth = 0.0  # Total ask liquidity ($)
        self.btc_volatility_5m = 0.0  # BTC price range % over last 5 min
        self.liquidity_ok = True  # Whether liquidity filter passes
        self.volatility_ok = True  # Whether volatility filter passes
        
        # State
        self.running = True
        self.connected = False
        self.last_trade_time = 0
        self.balance = 0
        self.current_market = None
        self.market_end_time = None
        
        # Reflections log (the thinking)
        self.reflections = deque(maxlen=20)
        self.trades_log = deque(maxlen=10)
        
        # Stats
        self.total_pnl = 0
        self.win_count = 0
        self.loss_count = 0
        
        # Session tracking
        self.session_id = self._get_next_session_id()
        self.session_start = datetime.now(timezone.utc).isoformat()
        self._session_start_time = time.time()
        
        # Emergency stop system
        self.consecutive_losses = 0
        self.emergency_stop = False
        self.emergency_cooldown_until = None
        # ⛔ PROTECTED CONFIG — loaded from file, not hardcoded
        _pcfg_path = Path(__file__).parent / "protected_config.json"
        try:
            with open(_pcfg_path) as f:
                self._protected = json.load(f)
        except Exception:
            self._protected = {}
        
        self.EMERGENCY_LOSS_THRESHOLD = self._protected.get('emergency_loss_streak', 3)
        self.paper_mode = self._protected.get('paper_mode', True)
        
        # Anti-cascade: block same-direction re-entry after loss in same window
        self._blocked_direction = None  # Direction blocked after a loss
        self._min_edge_multiplier = 1.0  # Adaptive edge requirement (scales up after losses)
        self._blocked_window_id = None  # Which window the block applies to
        
        # Adaptive strategy thresholds (load from persistent state if available)
        adaptive_file = Path(__file__).parent / "adaptive_state.json"
        adaptive = {}
        if adaptive_file.exists():
            try:
                with open(adaptive_file) as f:
                    adaptive = json.load(f)
            except Exception:
                pass
        self.contrarian_max_btc = adaptive.get('contrarian_max_btc', 0.05)
        self.contrarian_disabled = True  # HARD DISABLED — contrarian causes most emergencies
        self.stop_loss_pct = adaptive.get('stop_loss_pct', 0.35)  # Default 35% — binary options are volatile
        self.min_btc_delta_for_entry = adaptive.get('min_btc_delta_for_entry', 0.25)
        
        # Persistent trade history
        self.history_file = Path(__file__).parent / "position_history.json"
        self.position_history = self.load_position_history()
        self.load_open_position()  # Restore open position if exists
        
        # Starting balance (captured once at startup)
        self.starting_balance = None
        
        # Client
        self.client = None
        
        # CLOB executor initialized in __init__
        self.executor = ClobExecutor(
            private_key=PRIVATE_KEY,
            wallet=WALLET,
            api_key=CLOB_API_KEY,
            api_secret=CLOB_API_SECRET,
            api_passphrase=CLOB_PASSPHRASE,
        )
        self._current_token_ids = {}  # {'Up': token_id, 'Down': token_id} for current market
        
        # Brain (self-learning)
        self.brain = get_brain()
        
        # Polymarket prices
        self.up_price = 0
        self.down_price = 0
        self.up_token = None
        self.down_token = None
        self.market_title = None
        self.condition_id = None  # For WebSocket subscription
        self.poly_prices_history = {'up': deque(maxlen=60), 'down': deque(maxlen=60)}
        
        # WebSocket for real-time prices
        self.ws_connected = False
        self.ws_thread = None
        
        # Window starting prices (captured at window open)
        self.window_start_up = None
        self.window_start_down = None
        self.window_start_ts = None  # Timestamp of current window
        self.window_start_btc = None  # BTC price at window start
        
        # Position tracking for exit strategy
        self.open_position = None  # {'direction': 'UP'/'DOWN', 'entry_price': 0.xx, 'size': n, 'entry_time': ts}
        self._trade_lock = False  # Prevents concurrent buy attempts
        self._position_peak_pnl = 0.0   # highest P&L % seen during this trade
        self._position_trough_pnl = 0.0 # lowest P&L % seen during this trade
        self._position_price_path = []  # [(timestamp, token_price, btc_price)] sampled every 5s
        self._position_last_sample = 0
        self._pending_sell_verification = None
        self._pending_sell_token = None  # last time we sampled price path

        # Live signal scores (updated each loop — shown in brain panel)
        self.up_score = 0
        self.dn_score = 0
        
        # Data logger for strategy review
        self._tick_log = []  # Accumulated ticks for current window
        self._last_tick_log_time = 0
        
        # Binance indicators (OBI, CVD, RSI, EMA, VWAP)
        self.indicators = BinanceIndicators("BTCUSDT")
        self.indicators.start()
        
    def _get_next_session_id(self):
        """Get next session ID from index"""
        index_file = Path(__file__).parent / 'trade_archives' / 'sessions_index.json'
        try:
            if index_file.exists():
                idx = json.load(open(index_file))
                return idx.get('next_id', 1)
        except: pass
        return 1
    
    def save_session(self):
        """Save current session to archive with stats"""
        archive_dir = Path(__file__).parent / 'trade_archives'
        archive_dir.mkdir(exist_ok=True)
        index_file = archive_dir / 'sessions_index.json'
        
        trades = self.position_history.get('trades', [])
        wins = sum(1 for t in trades if t.get('pnl_usd', 0) > 0)
        losses = len(trades) - wins
        pnl = sum(t.get('pnl_usd', 0) for t in trades)
        fees = sum(t.get('fees', 0) for t in trades)
        wr = (wins / len(trades) * 100) if trades else 0
        
        # Save session file
        session_data = {
            'session_id': self.session_id,
            'start': self.session_start,
            'end': datetime.now(timezone.utc).isoformat(),
            'trades': trades,
            'stats': {
                'total_trades': len(trades),
                'wins': wins,
                'losses': losses,
                'win_rate': round(wr, 1),
                'pnl': round(pnl, 2),
                'fees': round(fees, 2),
            }
        }
        session_file = archive_dir / f'session_{self.session_id:04d}.json'
        json.dump(session_data, open(session_file, 'w'), indent=2)
        
        # Update index
        try:
            idx = json.load(open(index_file)) if index_file.exists() else {'sessions': [], 'next_id': 1}
        except:
            idx = {'sessions': [], 'next_id': 1}
        
        idx['sessions'].append({
            'session_id': self.session_id,
            'file': session_file.name,
            'start': self.session_start,
            'end': session_data['end'],
            'trades': len(trades),
            'wins': wins,
            'losses': losses,
            'win_rate': round(wr, 1),
            'pnl': round(pnl, 2),
            'fees': round(fees, 2),
        })
        idx['next_id'] = self.session_id + 1
        json.dump(idx, open(index_file, 'w'), indent=2)
    
    def load_json(self, path, default):
        try:
            if path.exists():
                with open(path) as f:
                    return json.load(f)
        except: pass
        return default
    
    def save_json(self, path, data):
        with open(path, 'w') as f:
            json.dump(data, f, indent=2)
    
    def load_position_history(self) -> dict:
        """Load position history from file"""
        try:
            if self.history_file.exists():
                with open(self.history_file) as f:
                    return json.load(f)
        except: pass
        return {'trades': [], 'total_pnl': 0, 'wins': 0, 'losses': 0, 'open_position': None}
    
    def save_position_history(self):
        """Save position history to file"""
        data = {
            'trades': self.position_history.get('trades', []),  # No truncation — auto-archives at 50
            'total_pnl': self.position_history.get('total_pnl', 0),
            'wins': self.position_history.get('wins', 0),
            'losses': self.position_history.get('losses', 0),
            'open_position': self.open_position
        }
        with open(self.history_file, 'w') as f:
            json.dump(data, f, indent=2)
    
    def load_open_position(self):
        """Restore open position from history file"""
        if self.position_history.get('open_position'):
            self.open_position = self.position_history['open_position']
            self.reflect(f"📂 Restored position: {self.open_position['direction']} @ {self.open_position['entry_price']:.2f}", "yellow")
    
    def record_trade_history(self, trade_type: str, direction: str, entry: float, exit_price: float, size: int, pnl_usd: float, trade_context: dict = None):
        """Record a completed trade to history and teach the brain"""
        # Polymarket fees (Jan 2026+): Makers=0%, Takers=dynamic
        # Taker fee = price × (p × (1-p))^2 × 0.25, max ~1.56% at p=0.50
        # We use limit orders (maker) for entry → 0% fee
        # Exit may be taker → apply dynamic fee
        def pm_taker_fee(p, amount):
            """Polymarket dynamic taker fee"""
            return amount * 0.25 * (p * (1 - p)) ** 2
        entry_fee = 0  # maker (limit order)
        exit_fee = pm_taker_fee(exit_price, exit_price * size)  # taker on exit
        fees = entry_fee + exit_fee
        pnl_after_fees = pnl_usd  # Already fee-adjusted in execute_exit
        
        signal_type = (trade_context or {}).get('signal_type', 'unknown')
        if signal_type == 'unknown' and self.open_position:
            signal_type = self.open_position.get('signal_type', 'unknown')
        tc = trade_context or (self.open_position or {}).get('trade_context', {})
        duration_s = int(time.time() - self.open_position.get('entry_time', time.time())) if self.open_position else 0
        # Gather enriched analytics data
        pos = self.open_position or {}
        prev_trades = self.position_history.get('trades', [])
        prev_result = prev_trades[-1].get('type', 'none') if prev_trades else 'none'
        window_trades = sum(1 for t in prev_trades if t.get('trade_context', {}).get('btc_window_ref') == tc.get('btc_window_ref', -1))

        trade = {
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'type': trade_type,
            'direction': direction,
            'entry_price': entry,
            'exit_price': exit_price,
            'size': size,
            'pnl_gross': pnl_usd,
            'fees': fees,
            'pnl_usd': pnl_after_fees,
            'signal_type': signal_type,
            'confidence': tc.get('confidence', None),
            'btc_delta': tc.get('delta_from_start', None),
            'duration_s': duration_s,
            'btc_at_exit': self.btc_price,
            'trade_context': tc,
            # === NEW ANALYTICS FIELDS ===
            'actual_buy_cost': pos.get('actual_buy_cost', entry * size),
            'actual_sell_revenue': pos.get('real_revenue', exit_price * size),
            'ttl_at_entry': pos.get('ttl_at_entry', tc.get('ttl', 0)),
            'ttl_at_exit': self.get_ttl() if hasattr(self, 'get_ttl') else 0,
            'up_price_at_exit': self.up_price,
            'down_price_at_exit': self.down_price,
            'peak_pnl_pct': round(self._position_peak_pnl, 4),
            'trough_pnl_pct': round(self._position_trough_pnl, 4),
            'price_path': self._position_price_path[-60:],  # last 60 samples (5min max)
            'exit_detail': pos.get('_exit_detail', ''),
            'prev_trade_result': prev_result,
            'num_trades_this_window': window_trades,
        }
        self.position_history.setdefault('trades', []).append(trade)
        self.position_history['total_pnl'] = self.position_history.get('total_pnl', 0) + pnl_after_fees
        self.position_history['fees_paid'] = self.position_history.get('fees_paid', 0) + fees
        
        # Auto-archive every 50 trades to prevent data loss (truncation bug fix)
        if len(self.position_history.get('trades', [])) >= 50:
            self.save_session()
            _def = 1000.0 if self.paper_mode else 0
            # Keep running totals but clear trade list
            running_pnl = self.position_history.get('total_pnl', 0)
            running_wins = self.position_history.get('wins', 0)
            running_losses = self.position_history.get('losses', 0)
            running_fees = self.position_history.get('fees_paid', 0)
            self.position_history = {
                'trades': [], 'total_pnl': running_pnl, 'wins': running_wins,
                'losses': running_losses, 'fees_paid': running_fees,
                'open_position': self.open_position,
                'first_balance': self.position_history.get('first_balance', _def)
            }
            self.session_id = self._get_next_session_id()
            self.reflect(f"📦 Auto-archived 50 trades. Continuing as #{self.session_id}", "cyan")
        
        if pnl_usd > 0:
            self.position_history['wins'] = self.position_history.get('wins', 0) + 1
            self._last_trade_was_loss = False
            self._tp_cooldown_until = time.time() + 20  # 20s cooldown after TP
            self._tp_cooldown_dir = trade.get('direction', None)
            # Only reset loss streak on REAL wins (>$0.50 profit)
            # Breakeven exits shouldn't reset the emergency counter
            if pnl_usd > 0.50:
                self.consecutive_losses = 0
                self._min_edge_multiplier = 1.0
            else:
                self.reflect(f"📊 Minor win (${pnl_usd:.2f}) — not resetting loss streak ({self.consecutive_losses})", "dim")
            self._last_win_entry_price = trade.get('entry_price', None)
            self._last_win_direction = trade.get('direction', None)
        elif pnl_usd < 0:
            self.position_history['losses'] = self.position_history.get('losses', 0) + 1
            # Only count significant losses (>10%) for emergency streak
            # Small losses (breakeven stops, wrong-side exits) shouldn't trigger emergency
            loss_pct = abs((trade.get('exit_price', 0) - trade.get('entry_price', 1)) / trade.get('entry_price', 1))
            if loss_pct > 0.10:
                self.consecutive_losses += 1
            else:
                self.reflect(f"📊 Minor loss ({loss_pct:.0%}) — not counting for emergency streak", "dim")
            self._last_loss_time = time.time()
            self._last_loss_direction = trade.get('direction', None)
            self._last_trade_was_loss = True
            self._last_loss_entry_price = trade.get('entry_price', None)
            # Scale up edge multiplier after each loss (anti-cascade via quality, not blocking)
            pass  # Edge multiplier removed — min_score=4 + anti-cascade is enough
            
            # 🚨 EMERGENCY STOP — DISABLED (Sans: trust per-trade SL, let volume work)
            # if self.consecutive_losses >= self.EMERGENCY_LOSS_THRESHOLD:
            #     self.trigger_emergency_stop(trade)
        self.save_position_history()
        
        # 🧠 TEACH THE BRAIN - Record outcome for learning!
        won = pnl_usd > 0
        ctx = trade_context or {}
        signal_type = ctx.get('signal_type', None) or (self.open_position or {}).get('signal_type', 'unknown')
        self.brain.record_outcome(
            trade_id=trade['timestamp'],
            won=won,
            pnl=pnl_usd,
            volume_ratio=ctx.get('volume_ratio', 1.0),
            had_spike=ctx.get('had_spike', False),
            momentum=ctx.get('momentum', 0),
            ttl=ctx.get('ttl', 0),
            hour=ctx.get('hour', datetime.now(timezone.utc).hour),
            delta_from_start=ctx.get('delta_from_start', 0),
            signal_type=signal_type,
            entry_price=entry
        )
        
        # Track signal type performance locally too
        sig_stats = getattr(self, '_signal_stats', {})
        if signal_type not in sig_stats:
            sig_stats[signal_type] = {'wins': 0, 'losses': 0, 'pnl': 0}
        sig_stats[signal_type]['wins' if won else 'losses'] += 1
        sig_stats[signal_type]['pnl'] += pnl_usd
        self._signal_stats = sig_stats
        
        # Show signal-specific learning
        st = sig_stats[signal_type]
        total = st['wins'] + st['losses']
        wr = (st['wins'] / total * 100) if total else 0
        self.reflect(f"🧠 Brain: {signal_type} {'WIN' if won else 'LOSS'} ${pnl_usd:+.2f} | {st['wins']}W/{st['losses']}L ({wr:.0f}%) total ${st['pnl']:+.2f}", "magenta")
        
        # 📊 Append to daily CSV trade log (for backtesting + review)
        self._log_trade_csv(trade)

        # 📱 Send trade report to Telegram
        self.send_telegram_trade_report(trade, trade_context or {})
    
    def _log_trade_csv(self, trade: dict):
        """
        Append one completed trade to trades_log/YYYY-MM-DD.csv.
        Append-only, never truncated — full history for backtesting.
        Fields: date, time_utc, session, mode, direction, signal_type, confidence,
                entry_c, exit_c, size, position_usd, pnl_usd, pnl_pct, exit_reason,
                duration_s, btc_entry, btc_exit, btc_window_ref, btc_delta_pct,
                momentum_30s, trend_score, obi, cvd_3m_k, rsi, ema_cross,
                ttl_at_entry, up_price_c, dn_price_c
        """
        import csv
        log_dir = Path(__file__).parent / 'trades_log'
        log_dir.mkdir(exist_ok=True)
        today = datetime.now(timezone.utc).strftime('%Y-%m-%d')
        csv_path = log_dir / f'{today}.csv'

        tc = trade.get('trade_context', {})
        ind = tc.get('indicators', {})
        entry = trade.get('entry_price', 0)
        exit_p = trade.get('exit_price', 0)
        pnl_pct = round((exit_p - entry) / entry * 100, 2) if entry > 0 else 0

        ema_fast = ind.get('ema_fast') or 0
        ema_slow = ind.get('ema_slow') or 0
        ema_cross = 'UP' if ema_fast > ema_slow and ema_fast > 0 else ('DN' if ema_fast < ema_slow and ema_fast > 0 else '')

        row = {
            'date':          today,
            'time_utc':      datetime.now(timezone.utc).strftime('%H:%M:%S'),
            'session_id':    self.session_id,
            'mode':          'live' if not self.paper_mode else 'paper',
            'direction':     trade.get('direction', ''),
            'signal_type':   trade.get('signal_type', ''),
            'confidence':    tc.get('confidence', ''),
            'entry_c':       round(entry * 100, 1),
            'exit_c':        round(exit_p * 100, 1),
            'size':          trade.get('size', 0),
            'position_usd':  round(entry * (trade.get('size', 0) or 0), 2),
            'pnl_usd':       round(trade.get('pnl_usd', 0), 4),
            'pnl_pct':       pnl_pct,
            'exit_reason':   trade.get('type', ''),
            'duration_s':    trade.get('duration_s', 0),
            'btc_entry':     round(tc.get('btc_at_entry', 0), 2),
            'btc_exit':      round(trade.get('btc_at_exit', 0), 2),
            'btc_window_ref':round(tc.get('btc_window_ref', 0), 2),
            'btc_delta_pct': round(tc.get('delta_from_start', 0), 4),
            'momentum_30s':  round(tc.get('momentum', 0), 5),
            'trend_score':   ind.get('trend_score', ''),
            'obi':           round(float(ind['obi']), 3) if ind.get('obi') is not None else '',
            'cvd_3m_k':      round(float(ind['cvd_3m']) / 1000, 1) if ind.get('cvd_3m') is not None else '',
            'rsi':           round(float(ind['rsi']), 1) if ind.get('rsi') is not None else '',
            'ema_cross':     ema_cross,
            'ttl_at_entry':  tc.get('ttl', ''),
            'up_price_c':    round(tc.get('up_price_at_entry', 0) * 100, 1),
            'dn_price_c':    round(tc.get('down_price_at_entry', 0) * 100, 1),
        }

        write_header = not csv_path.exists()
        try:
            with open(csv_path, 'a', newline='', encoding='utf-8') as f:
                writer = csv.DictWriter(f, fieldnames=list(row.keys()))
                if write_header:
                    writer.writeheader()
                writer.writerow(row)
        except Exception as e:
            self.reflect(f"⚠️ CSV log failed: {e}", "dim")

    def send_telegram_trade_report(self, trade, context):
        """Send trade report to Telegram"""
        try:
            # Telegram config - Sans DM
            bot_token = "7929789108:AAGQUuOBaqrh6C-Un75gUfYd_3GXUIF-9nM"
            chat_id = "1279350354"  # Sans DM
            
            emoji = "🟢" if trade['pnl_usd'] > 0 else "🔴"
            pnl_pct = ((trade['exit_price'] - trade['entry_price']) / trade['entry_price']) * 100
            signal_type = context.get('signal_type', self.open_position.get('signal_type', 'unknown') if self.open_position else 'unknown')
            
            msg = (f"{emoji} {trade['direction']} {trade['type']}\n"
                   f"{trade['entry_price']*100:.0f}c > {trade['exit_price']*100:.0f}c | ${trade['pnl_usd']:+.2f} ({pnl_pct:+.0f}%)\n"
                   f"Signal: {signal_type}\n"
                   f"Session: W{self.position_history.get('wins',0)}/L{self.position_history.get('losses',0)} | ${self.position_history.get('total_pnl',0):+.2f}")
            
            url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
            requests.post(url, json={'chat_id': chat_id, 'text': msg}, timeout=5)
            
        except Exception as e:
            self.reflect(f"⚠️ Telegram send failed: {e}", "yellow")
    
    def trigger_emergency_stop(self, last_trade):
        """🚨 EMERGENCY STOP - 3 consecutive losses triggers analysis, learning and pause"""
        import subprocess
        import os
        
        self.emergency_stop = True
        self.reflect("🚨 EMERGENCY STOP: 3 consecutive losses!", "red bold")
        self.reflect("⏸️ Trading paused - analyzing mistakes...", "yellow")
        
        # Get recent losing trades for analysis
        recent_trades = self.position_history.get('trades', [])[-6:]
        losses = [t for t in recent_trades if t.get('pnl_usd', 0) < 0][-3:]
        
        # Analyze patterns
        total_lost = sum(t.get('pnl_usd', 0) for t in losses)
        directions = [t.get('direction', '?') for t in losses]
        entry_prices = [t.get('entry_price', 0) for t in losses]
        
        # Identify what went wrong (analysis only — NO auto-tweaks)
        # Obly agent in main session handles all parameter changes
        issues = []
        
        # Check if all losses were same direction
        avg_entry = sum(entry_prices) / len(entry_prices) if entry_prices else 0
        if len(set(directions)) == 1:
            losing_dir = directions[0]
            btc_direction = "UP" if self.btc_price > self.window_start_btc else "DOWN" if self.window_start_btc else None
            if btc_direction and losing_dir != btc_direction:
                issues.append(f"🔴 Bet {losing_dir} while BTC went {btc_direction}")
            else:
                issues.append(f"🔴 {losing_dir} trend follow failed — stopped out {len(losses)}x")
        
        if avg_entry > 0.70:
            issues.append(f"Avg entry {avg_entry*100:.0f}¢ too high")
        if avg_entry < 0.15:
            issues.append(f"Avg entry {avg_entry*100:.0f}¢ very low — falling knife territory")
        
        # Build analysis message
        analysis = f"""🚨 EMERGENCY STOP

📊 Last 3 losses: ${total_lost:.2f}
📍 Directions: {' → '.join(directions)}
💰 Avg entry: {avg_entry*100:.0f}¢

🔍 Issues: {', '.join(issues) if issues else 'Analyzing...'}

⏸️ STOPPED — Obly agent will analyze, fix, and restart.
"""
        
        self.reflect("📱 Sending analysis to Telegram...", "cyan")
        
        # Send to Telegram
        try:
            bot_token = "7929789108:AAGQUuOBaqrh6C-Un75gUfYd_3GXUIF-9nM"
            chat_id = "1279350354"  # Sans DM
            
            url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
            requests.post(url, json={
                'chat_id': chat_id,
                'text': analysis,
                'parse_mode': 'Markdown'
            }, timeout=5)
            self.reflect("✅ Analysis sent to Telegram", "green")
        except Exception as e:
            self.reflect(f"⚠️ Telegram failed: {e}", "yellow")
        
        # Save emergency state
        emergency_file = Path(__file__).parent / "emergency_state.json"
        emergency_data = {
            'triggered_at': datetime.now(timezone.utc).isoformat(),
            'consecutive_losses': self.consecutive_losses,
            'total_lost': total_lost,
            'last_trades': losses,
            'issues': issues,
            'analysis': analysis
        }
        with open(emergency_file, 'w') as f:
            json.dump(emergency_data, f, indent=2, default=str)
        
        # Stay stopped until external review (Obly agent reviews and creates resume signal)
        self.emergency_cooldown_until = None  # No auto-resume timer
        self.brain.save_config()
        
        # Persist adaptive thresholds so they survive restarts
        adaptive_file = Path(__file__).parent / "adaptive_state.json"
        with open(adaptive_file, 'w') as f:
            json.dump({
                'contrarian_max_btc': self.contrarian_max_btc,
                'contrarian_disabled': getattr(self, 'contrarian_disabled', False),
                'stop_loss_pct': getattr(self, 'stop_loss_pct', 0.20),
                'min_btc_delta_for_entry': getattr(self, 'min_btc_delta_for_entry', 0.25),
                'updated_at': datetime.now(timezone.utc).isoformat()
            }, f, indent=2)
        
        # Wake Obly main session via gateway API
        try:
            hook_token = 'obly-wake-secret-2026'
            requests.post('http://127.0.0.1:18789/hooks/wake', 
                json={'text': f'🚨 EMERGENCY STOP: 3 losses (${total_lost:.2f}). Review emergency_state.json, fix via protected_config.json ONLY, create resume_trading.json, restart bot. NEVER edit terminal_ui.py signal logic.', 'mode': 'now'},
                headers={'Authorization': f'Bearer {hook_token}'},
                timeout=5)
            self.reflect("🔔 Woke Obly agent for review", "cyan")
        except Exception as e:
            self.reflect(f"⚠️ Couldn't wake agent: {e}", "yellow")
    
    def _log_tick(self):
        """Log a data tick every 5 seconds for strategy review"""
        now = time.time()
        if now - self._last_tick_log_time < 5:
            return
        self._last_tick_log_time = now
        
        if not self.btc_price or not self.window_start_btc or self.up_price <= 0:
            return
        
        btc_delta = ((self.btc_price - self.window_start_btc) / self.window_start_btc) * 100
        ttl = self.get_ttl()
        fv = self.calculate_expected_odds(btc_delta, ttl) if ttl > 0 else 0
        mom_10 = self.get_momentum(10)
        mom_30 = self.get_momentum(30)
        
        tick = {
            't': round(now),
            'ttl': ttl,
            'btc': round(self.btc_price, 2),
            'btc_d': round(btc_delta, 4),
            'up': round(self.up_price, 4),
            'dn': round(self.down_price, 4),
            'fv_up': round(fv, 4),
            'gap': round(abs(self.up_price - fv), 4),
            'mom10': round(mom_10, 4),
            'mom30': round(mom_30, 4),
            'vol': len(self.btc_prices),
            'pos': self.open_position['direction'] if self.open_position else None,
            'edge_mult': round(self._min_edge_multiplier, 2),
            'obi': round(self.indicators.obi, 3),
            'cvd_5m': round(self.indicators.cvd_5m, 2),
            'rsi': round(self.indicators.rsi, 1) if self.indicators.rsi else None,
            'trend': self.indicators.trend_score,
        }
        self._tick_log.append(tick)
    
    def _flush_tick_log(self):
        """Save tick data to file at end of window"""
        if not self._tick_log or not self.window_start_ts:
            return
        try:
            data_dir = Path(__file__).parent / "session_data"
            data_dir.mkdir(exist_ok=True)
            
            # Include trades from this window
            trades = self.position_history.get('trades', [])
            window_trades = [t for t in trades if t.get('window_ts') == self.window_start_ts]
            
            window_data = {
                'window_ts': self.window_start_ts,
                'ref_price': self.window_start_btc,
                'ticks': self._tick_log,
                'trades': window_trades,
                'summary': {
                    'total_ticks': len(self._tick_log),
                    'trades_taken': len(window_trades),
                    'pnl': sum(t.get('pnl_usd', 0) for t in window_trades),
                    'max_gap': max((t['gap'] for t in self._tick_log), default=0),
                    'avg_gap': sum(t['gap'] for t in self._tick_log) / len(self._tick_log) if self._tick_log else 0,
                    'btc_range': round(max(t['btc_d'] for t in self._tick_log) - min(t['btc_d'] for t in self._tick_log), 4) if self._tick_log else 0,
                }
            }
            
            filename = f"window_{self.window_start_ts}.json"
            with open(data_dir / filename, 'w') as f:
                json.dump(window_data, f)
            pass  # tick save is silent
        except Exception as e:
            self.reflect(f"⚠️ Tick log save failed: {e}", "yellow")
        self._tick_log = []
    
    def _send_window_report(self):
        """Send end-of-window report to Obly agent via gateway wake"""
        try:
            trades = self.position_history.get('trades', [])
            # Filter trades from this window only
            window_trades = [t for t in trades if t.get('window_ts') == self.window_start_ts]
            
            if not window_trades:
                report = f"📊 Window ended — 0 trades taken"
            else:
                wins = sum(1 for t in window_trades if t.get('pnl_usd', 0) > 0)
                losses = len(window_trades) - wins
                pnl = sum(t.get('pnl_usd', 0) for t in window_trades)
                
                trade_details = []
                for t in window_trades:
                    emoji = "🟢" if t.get('pnl_usd', 0) > 0 else "🔴"
                    trade_details.append(
                        f"{emoji} {t.get('direction','?')} {t.get('signal_type','?')} "
                        f"{t.get('entry_price',0)*100:.0f}¢→{t.get('exit_price',0)*100:.0f}¢ "
                        f"${t.get('pnl_usd',0):+.2f} ({t.get('exit_type','?')})"
                    )
                
                wr = (wins / len(window_trades) * 100) if window_trades else 0
                report = (
                    f"📊 15-MIN WINDOW REPORT\n"
                    f"{'🟢' if pnl >= 0 else '🔴'} P&L: ${pnl:+.2f} | {wins}W/{losses}L ({wr:.0f}%)\n"
                    f"💰 Balance: ${self.balance:.2f}\n"
                    f"📈 Session total: ${self.total_pnl:+.2f} ({self.win_count}W/{self.loss_count}L)\n\n"
                    f"Trades:\n" + "\n".join(trade_details)
                )
            
            # Wake agent with report for review + potential tweaks
            hook_token = 'obly-wake-secret-2026'
            requests.post('http://127.0.0.1:18789/hooks/wake',
                json={'text': f'WINDOW REPORT — forward to Sans on Telegram:\n\n{report}', 'mode': 'next-heartbeat'},
                headers={'Authorization': f'Bearer {hook_token}'},
                timeout=5)
            self.reflect("📨 Window report sent to agent", "cyan")
        except Exception as e:
            self.reflect(f"⚠️ Report failed: {e}", "yellow")
    
    def check_emergency_cooldown(self):
        """Check if emergency stop should be lifted - requires external resume signal"""
        if self.emergency_stop:
            # Check for resume signal file (created by Obly agent after strategy review)
            resume_file = Path(__file__).parent / "resume_trading.json"
            if resume_file.exists():
                try:
                    with open(resume_file) as f:
                        resume_data = json.load(f)
                    resume_file.unlink()  # Delete signal file
                    self.emergency_stop = False
                    self.consecutive_losses = 0
                    self.emergency_cooldown_until = None
                    reason = resume_data.get('reason', 'Strategy reviewed')
                    self.reflect(f"✅ Resume approved: {reason}", "green")
                    self.reflect("🔄 Strategy updated - back to trading", "cyan")
                    return False  # Resumed
                except Exception:
                    resume_file.unlink(missing_ok=True)
            return True  # Still stopped - waiting for review
        return False  # Not in emergency stop
    
    def reflect(self, msg, style="cyan"):
        """Add a reflection/thought to the log"""
        ts = datetime.now().strftime('%H:%M:%S')
        self.reflections.append((ts, msg, style))
    

    def _log_signal(self, signal_data: dict, action: str, reason: str = ""):
        """Log every signal (traded or not) for strategy analysis."""
        try:
            entry = {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'window_ts': self.window_start_ts,
                'action': action,
                'reason': reason,
                'direction': signal_data.get('direction', ''),
                'signal_type': signal_data.get('signal_type', ''),
                'confidence': signal_data.get('confidence', 0),
                'signal_price': signal_data.get('signal_price', 0),
                'max_price': signal_data.get('max_price', 0),
                'ttl': signal_data.get('ttl', 0),
                'btc_price': self.btc_price,
                'btc_delta': signal_data.get('delta_from_start', 0),
                'momentum': signal_data.get('momentum', 0),
                'up_price': self.up_price,
                'down_price': self.down_price,
                'indicators': signal_data.get('indicators', {}),
            }
            with open(SIGNAL_LOG_FILE, 'a') as f:
                f.write(json.dumps(entry) + '\n')
        except Exception:
            pass  # Never let logging break trading

    def _log_window_outcome(self, window_ts: int, btc_start: float, btc_end: float):
        """Record market outcome at window end for backtesting."""
        try:
            if not btc_start or not btc_end or not window_ts:
                return
            delta_pct = ((btc_end - btc_start) / btc_start) * 100
            outcome = 'UP' if btc_end > btc_start else 'DOWN' if btc_end < btc_start else 'FLAT'
            entry = {
                'window_ts': window_ts,
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'btc_start': btc_start,
                'btc_end': btc_end,
                'delta_pct': round(delta_pct, 4),
                'outcome': outcome,
                'up_price_start': getattr(self, 'window_start_up', None),
                'down_price_start': getattr(self, 'window_start_down', None),
                'up_price_end': self.up_price,
                'down_price_end': self.down_price,
            }
            with open(WINDOW_OUTCOMES_FILE, 'a') as f:
                f.write(json.dumps(entry) + '\n')
        except Exception:
            pass

    def sparkline(self, data, width=30):
        """Generate sparkline chart from data"""
        chars = '▁▂▃▄▅▆▇█'
        if not data or len(data) < 2:
            return '─' * width
        data = list(data)[-width:]  # Take last 'width' points
        mn, mx = min(data), max(data)
        if mx == mn:
            return '▄' * len(data)
        return ''.join(chars[min(7, int((v - mn) / (mx - mn) * 7.99))] for v in data)
    
    def log_trade(self, side, amount, price, reasoning):
        """Log a trade"""
        ts = datetime.now().strftime('%H:%M:%S')
        self.trades_log.append({
            'time': ts,
            'side': side,
            'amount': amount,
            'price': price,
            'reasoning': reasoning
        })
        
    def get_momentum(self, seconds):
        """Calculate momentum over N seconds"""
        if len(self.btc_prices) < seconds:
            return 0
        old = list(self.btc_prices)[-seconds]
        new = self.btc_prices[-1]
        if old == 0:
            return 0
        return ((new - old) / old) * 100
    
    def get_usdc_balance(self):
        """Fetch USDC balance with RPC fallback"""
        rpcs = ['https://1rpc.io/matic', 'https://polygon-bor-rpc.publicnode.com', 'https://rpc.ankr.com/polygon']
        data = f'0x70a08231000000000000000000000000{WALLET[2:].lower()}'
        for rpc in rpcs:
            try:
                resp = requests.post(rpc, json={'jsonrpc': '2.0', 'method': 'eth_call',
                    'params': [{'to': USDC_CONTRACT, 'data': data}, 'latest'], 'id': 1}, timeout=3)
                result = int(resp.json().get('result', '0x0'), 16) / 1e6
                if result > 0:
                    return result
            except:
                continue
        return self.balance
    
    def _auto_redeem(self):
        """Redeem any resolved positions in background. Runs every window change."""
        try:
            import subprocess
            result = subprocess.run(
                ['python3', '/root/obly/oblytrader/redeem.py', '--all'],
                capture_output=True, text=True, timeout=60
            )
            if 'Recovered' in result.stdout:
                for line in result.stdout.split('\n'):
                    if 'Recovered' in line or 'Redeemed' in line:
                        self.reflect(f"   💰 Auto-redeem: {line.strip()}", "green")
        except Exception:
            pass

    def _background_verify_sell(self, sell_result: dict, token_id: str, direction: str):
        """Background: verify sell filled and update P&L with real data."""
        try:
            verified = self.executor.verify_sell(sell_result)
            if verified.get('revenue', 0) > 0:
                # Update the last trade in history with real revenue
                if self.position_history:
                    last = self.position_history[-1]
                    last['actual_sell_revenue'] = verified['revenue']
                    if verified.get('avg_price', 0) > 0:
                        last['real_exit_price'] = verified['avg_price']
                        # Recalculate P&L with real fill data
                        entry = last.get('entry_price', 0)
                        size = last.get('size', 0)
                        if entry > 0 and size > 0:
                            real_pnl = verified['revenue'] - last.get('actual_buy_cost', entry * size)
                            old_pnl = last.get('pnl_usd', 0)
                            if abs(real_pnl - old_pnl) > 0.01:
                                last['pnl_usd'] = real_pnl
                                self.total_pnl += (real_pnl - old_pnl)
                    self.save_position_history()
            if not verified.get('success', True):
                self.reflect(f"   ⚠️ Background verify: sell may not have filled! {verified.get('error', '')}", "red")
        except Exception as e:
            pass

    def get_15m_timestamp(self, offset=0):
        """Get timestamp for 15-min window"""
        now = datetime.now(timezone.utc)
        minute = (now.minute // 15) * 15
        window = now.replace(minute=minute, second=0, microsecond=0)
        return int(window.timestamp()) + (offset * 900)
    
    def fetch_btc_candle_open(self):
        """Fetch BTC opening price from Coinbase (more reliable than Binance)"""
        try:
            # Use Coinbase instead of Binance (matches Polymarket better)
            resp = requests.get('https://api.coinbase.com/v2/prices/BTC-USD/spot', timeout=3)
            if resp.ok:
                price = float(resp.json()['data']['amount'])
                return int(time.time()), price
        except Exception as e:
            pass  # Silent fail - Polymarket scrape is primary
        return None, None
    
    def fetch_binance_start_price(self):
        """Fetch BTC open price at the exact window start time.
        1. Get eventStartTime from Polymarket gamma API
        2. Fetch Binance 1m candle open at that timestamp
        Same method as polyassist bot."""
        try:
            ts = self.get_15m_timestamp(0)
            slug = f'btc-updown-15m-{ts}'
            
            # Step 1: Get eventStartTime from Poly API
            r = requests.get(f'https://gamma-api.polymarket.com/events?slug={slug}', timeout=5).json()
            if not r:
                return None
            market = r[0]['markets'][0]
            evt_start = market.get('eventStartTime', '')
            if evt_start:
                from datetime import datetime as dt
                start_ts = dt.fromisoformat(evt_start.replace('Z', '+00:00')).timestamp()
            else:
                start_ts = ts  # fallback to our calculated ts
            
            # Step 2: Fetch Binance candle at that exact moment
            resp = requests.get(
                "https://api.binance.com/api/v3/klines",
                params={"symbol": "BTCUSDT", "interval": "1m", "startTime": int(start_ts * 1000), "limit": 1},
                timeout=5,
            ).json()
            if resp:
                price = float(resp[0][1])  # candle open price
                self.reflect(f"✅ Base price: ${price:,.2f} (Binance @ eventStart)", "green bold")
                return price
        except Exception as e:
            self.reflect(f"⚠️ Binance start price error: {e}", "yellow")
        return None

    def fetch_polymarket_reference(self, slug: str):
        """Fetch reference price — Binance instant, Polymarket scrape in parallel for exact price"""
        # Try Binance candle first (fast, reliable) — use as interim ref
        binance_price = self.fetch_binance_start_price()
        
        # Always try Polymarket scrape for the EXACT resolution price
        poly_price = None
        try:
            poly_price = get_reference_price_sync(slug, btc_now=self.btc_price)
        except Exception as e:
            pass  # Silent — we have Binance as fallback
        
        if poly_price:
            if binance_price:
                diff = abs(poly_price - binance_price)
                self.reflect(f"📌 Ref: ${poly_price:,.2f} (Polymarket exact, Δ${diff:.2f} from Binance)", "green bold")
            else:
                self.reflect(f"📌 Ref: ${poly_price:,.2f} (Polymarket exact)", "green bold")
            self._ref_source = "polymarket"
            return poly_price
        elif binance_price:
            self.reflect(f"⚡ Ref: ${binance_price:,.2f} (Binance interim — scraping Polymarket...)", "yellow")
            self._ref_source = "binance"
            self._needs_poly_ref = True  # Flag: keep trying Polymarket in background
            return binance_price
        
        return None
    
    def get_ttl(self):
        """Get time remaining in current 15-min window"""
        if not self.market_end_time:
            return 0
        remaining = self.market_end_time - time.time()
        return max(0, int(remaining))
    
    def refresh_polymarket(self):
        """Fetch current 15-min market from Polymarket"""
        ts = self.get_15m_timestamp(0)
        slug = f'btc-updown-15m-{ts}'
        
        try:
            resp = requests.get(f'https://gamma-api.polymarket.com/events?slug={slug}', timeout=3)
            if resp.ok and resp.json():
                event = resp.json()[0]
                if event.get('active') and not event.get('closed'):
                    market = event.get('markets', [{}])[0]
                    tokens = json.loads(market.get('clobTokenIds', '[]'))
                    outcomes = json.loads(market.get('outcomes', '[]'))
                    
                    self.market_title = event.get('title', slug)
                    self.current_market = slug
                    self.condition_id = market.get('conditionId')
                    
                    # Map tokens
                    for i, outcome in enumerate(outcomes):
                        if outcome.lower() == 'up':
                            self.up_token = tokens[i]
                        elif outcome.lower() == 'down':
                            self.down_token = tokens[i]
                    
                    # Seed initial prices from REST /midpoint — gives real price
                    # immediately, before WebSocket delivers first event.
                    # (WebSocket mid at window open = 99¢ bid/100¢ ask = useless)
                    up_mid = self.fetch_clob_midpoint(self.up_token)
                    dn_mid = self.fetch_clob_midpoint(self.down_token)
                    if up_mid and 0.01 < up_mid < 0.99:
                        self.up_price = up_mid
                        if not dn_mid:
                            self.down_price = round(1.0 - up_mid, 4)
                    if dn_mid and 0.01 < dn_mid < 0.99:
                        self.down_price = dn_mid
                        if not up_mid:
                            self.up_price = round(1.0 - dn_mid, 4)

                    # Populate executor neg_risk/tick_size cache for this market
                    if self.condition_id:
                        try:
                            self.executor.get_token_ids(self.condition_id)
                        except Exception:
                            pass

                    # Start WebSocket for real-time prices
                    self.start_price_websocket()

                    # Parse end time
                    end_str = event.get('endDate', '')
                    if end_str:
                        self.market_end_time = datetime.fromisoformat(
                            end_str.replace('Z', '+00:00')
                        ).timestamp()
                    
                    return True
        except Exception as e:
            self.reflect(f"❌ Market fetch error: {e}", "red")
        return False
    
    def fetch_poly_price(self, token_id):
        """Fetch current price for a token from CLOB orderbook"""
        if not token_id:
            return None
        try:
            # Use orderbook midpoint for accurate price
            resp = requests.get(
                f'https://clob.polymarket.com/book?token_id={token_id}',
                timeout=2
            )
            if resp.ok:
                book = resp.json()
                bids = book.get('bids', [])
                asks = book.get('asks', [])
                if bids and asks:
                    best_bid = float(bids[0]['price'])
                    best_ask = float(asks[0]['price'])
                    return (best_bid + best_ask) / 2  # Midpoint
                elif bids:
                    return float(bids[0]['price'])
                elif asks:
                    return float(asks[0]['price'])
        except:
            pass
        return None
    
    def fetch_clob_midpoint(self, token_id):
        """Fetch midpoint price from CLOB API"""
        if not token_id:
            return None
        try:
            resp = requests.get(f'https://clob.polymarket.com/midpoint?token_id={token_id}', timeout=2)
            if resp.ok:
                return float(resp.json().get('mid', 0))
        except:
            pass
        return None
    
    def _update_market_quality(self):
        """Check Polymarket liquidity and BTC volatility before trading"""
        # 1. Polymarket bid-ask spread
        try:
            up_token = self.up_token
            if up_token:
                resp = requests.get(f'https://clob.polymarket.com/book?token_id={up_token}', timeout=2)
                if resp.ok:
                    book = resp.json()
                    bids = book.get('bids', [])
                    asks = book.get('asks', [])
                    if bids and asks:
                        best_bid = float(bids[0]['price'])
                        best_ask = float(asks[0]['price'])
                        # For binary markets, use spread around midpoint (not full book width)
                        # Find tightest spread near the midpoint price
                        mid = self.up_price if self.up_price > 0 else (best_bid + best_ask) / 2
                        # Find best bid near mid and best ask near mid
                        near_bids = [float(b['price']) for b in bids if float(b['price']) > mid - 0.15]
                        near_asks = [float(a['price']) for a in asks if float(a['price']) < mid + 0.15]
                        if near_bids and near_asks:
                            self.poly_spread = (min(near_asks) - max(near_bids)) * 100
                        else:
                            # No liquidity near midpoint — use full spread but cap at 10¢
                            # Binary markets often have bids at 1¢ and asks at 99¢
                            self.poly_spread = min((best_ask - best_bid) * 100, 10)
                        self.poly_bid_depth = sum(float(b['size']) * float(b['price']) for b in bids[:5])
                        self.poly_ask_depth = sum(float(a['size']) * float(a['price']) for a in asks[:5])
                    else:
                        self.poly_spread = 99  # No book = max spread
        except:
            pass  # Keep last known value
        
        # 2. BTC volatility over last 5 min
        if len(self.btc_prices) >= 10 and len(self.price_timestamps) >= 10:
            now = time.time()
            recent_prices = []
            for i in range(len(self.btc_prices) - 1, -1, -1):
                if now - self.price_timestamps[i] <= 300:  # 5 min
                    recent_prices.append(self.btc_prices[i])
                else:
                    break
            if len(recent_prices) >= 5:
                hi = max(recent_prices)
                lo = min(recent_prices)
                mid = (hi + lo) / 2
                self.btc_volatility_5m = ((hi - lo) / mid) * 100 if mid > 0 else 0
        
        # Apply filters
        max_spread = 5  # cents — wider than this = thin book
        min_vol = 0.005  # % — less than this = no edge (BTC flat)
        max_vol = 1.0   # % — more than this = too choppy
        
        self.liquidity_ok = self.poly_spread <= max_spread
        self.volatility_ok = min_vol <= self.btc_volatility_5m <= max_vol
    
    def start_price_websocket(self):
        """Start WebSocket for real-time price updates.
        If already running, the loop detects token changes and resubscribes automatically.
        Only start a new thread if the current one is dead.
        """
        if self.ws_thread and self.ws_thread.is_alive():
            return  # Running — token change detected inside the loop, no restart needed

        def ws_runner():
            asyncio.run(self._ws_price_loop())

        self.ws_thread = threading.Thread(target=ws_runner, daemon=True)
        self.ws_thread.start()
        self.reflect("🔌 WebSocket price feed starting...", "cyan")
    
    async def _ws_price_loop(self):
        """WebSocket loop for real-time Polymarket prices"""
        ws_url = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

        while True:
            try:
                async with websockets.connect(ws_url) as ws:
                    self.ws_connected = True
                    self.reflect("✅ WebSocket connected", "green")

                    # Subscribe to current tokens
                    subscribed_up = None
                    subscribed_dn = None
                    if self.up_token and self.down_token:
                        subscribe_msg = {
                            "type": "MARKET",
                            "assets_ids": [self.up_token, self.down_token]
                        }
                        await ws.send(json.dumps(subscribe_msg))
                        subscribed_up = self.up_token
                        subscribed_dn = self.down_token
                        self.reflect(f"📡 Subscribed to price feed", "dim")

                    # Listen for updates
                    async for message in ws:
                        try:
                            # Detect token change (new window) — resubscribe without reconnect
                            if self.up_token and self.down_token:
                                if self.up_token != subscribed_up or self.down_token != subscribed_dn:
                                    subscribe_msg = {
                                        "type": "MARKET",
                                        "assets_ids": [self.up_token, self.down_token]
                                    }
                                    await ws.send(json.dumps(subscribe_msg))
                                    subscribed_up = self.up_token
                                    subscribed_dn = self.down_token
                                    self.reflect("🔄 WS resubscribed to new window tokens", "cyan")

                            data = json.loads(message)

                            # IGNORE initial snapshot — it returns stale 50/50 orderbooks
                            if isinstance(data, list):
                                continue

                            # ONLY use price_changes with best_bid/best_ask — the real quotes
                            if 'price_changes' in data:
                                for change in data['price_changes']:
                                    asset_id = change.get('asset_id')
                                    best_bid = change.get('best_bid')
                                    best_ask = change.get('best_ask')

                                    if best_bid and best_ask:
                                        mid = (float(best_bid) + float(best_ask)) / 2
                                        # Only update price if this asset matches CURRENT token
                                        if asset_id == self.up_token:
                                            self.up_price = mid
                                            self._last_ws_price_change = time.time()
                                            # neg_risk: UP + DOWN = 1 — infer DOWN when WebSocket
                                            # hasn't sent its own event (inactive side gets no events)
                                            if self.down_price == 0 and self.down_token:
                                                self.down_price = round(1.0 - mid, 4)
                                        elif asset_id == self.down_token:
                                            self.down_price = mid
                                            self._last_ws_price_change = time.time()
                                            if self.up_price == 0 and self.up_token:
                                                self.up_price = round(1.0 - mid, 4)

                            # Ignore other message types (trades, partial orderbook updates)
                            # They don't have reliable best_bid/best_ask

                        except Exception as e:
                            pass  # Ignore parse errors
                            
            except Exception as e:
                self.ws_connected = False
                self.reflect(f"⚠️ WebSocket disconnected, reconnecting...", "yellow")
                await asyncio.sleep(2)  # Wait before reconnect
    
    def update_poly_prices(self):
        """Update UP/DOWN prices from Polymarket"""
        current_window_ts = self.get_15m_timestamp(0)
        
        # Check if new window started
        if self.window_start_ts != current_window_ts:
            # === END OF WINDOW: SAVE DATA + REPORT ===
            if self.window_start_ts is not None and self._tick_log:
                self._flush_tick_log()
                self._send_window_report()
            elif self.window_start_ts is not None:
                # No tick data but window existed — still report trades
                self._send_window_report()
            # Log market outcome for ending window
            if self.window_start_ts and self.window_start_btc and self.btc_price:
                self._log_window_outcome(self.window_start_ts, self.window_start_btc, self.btc_price)

            self.window_start_ts = current_window_ts
            self.window_start_up = None
            self.window_start_down = None
            self.up_price = 0  # Reset — wait for real data from new window
            self.down_price = 0
            self.poly_prices_history = {'up': deque(maxlen=60), 'down': deque(maxlen=60)}
            self.window_start_btc = None  # Reset for new window
            # Reset liquidity — new tokens have no book yet, block trading until verified
            self.poly_spread = 99
            self.liquidity_ok = False

            # Auto-redeem resolved positions every window change (background, non-blocking)
            if not self.paper_mode:
                try:
                    asyncio.get_event_loop().run_in_executor(None, self._auto_redeem)
                except:
                    pass
            
            # Capture Chainlink price NOW as our live reference baseline
            # Same source as Polymarket resolution → no exchange offset
            # NON-BLOCKING: run in background thread
            def _bg_chainlink():
                try:
                    chainlink_ref, _ = get_chainlink_btc()
                    if not chainlink_ref:
                        _, chainlink_ref = self.fetch_btc_candle_open()
                    self.coinbase_ref = chainlink_ref
                except Exception:
                    pass
            try:
                import concurrent.futures
                executor = getattr(self, '_thread_pool', None)
                if not executor:
                    self._thread_pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)
                    executor = self._thread_pool
                executor.submit(_bg_chainlink)
            except Exception:
                pass
            
            # Also fetch Polymarket/Chainlink ref (for display + knowing resolution target)
            slug = f'btc-updown-15m-{current_window_ts}'
            self._trades_this_window = 0  # Reset trade counter for new window
            self._losses_this_window = 0  # Reset loss counter for new window
            self._last_entry_price = None  # Reset smart re-entry tracking
            self._last_trade_direction = None
            self._last_loss_direction = None
            self._last_trade_was_loss = False  # Fresh window, fresh start
            self._blocked_direction = None  # Fresh window, unblock directions
            self._last_win_entry_price = None  # Fresh window, reset win tracking
            self._last_win_direction = None
            self._last_loss_entry_price = None
            self._blocked_window_id = None
            self.reflect(f"🎮 ═══ NEW 15-MIN GAME ═══", "cyan bold")
            # Non-blocking: set a timer, will scrape when ready
            self._ref_fetch_after = time.time() + 5  # Try immediately (every 5s)
            self._ref_fetch_attempts = 0
            pass  # polling ref price silently
            
            # Refresh market data and restart WebSocket for new tokens
            self.refresh_polymarket()
        
        # Deferred ref price fetch — non-blocking retry loop
        ref_fetch_after = getattr(self, '_ref_fetch_after', 0)
        ref_attempts = getattr(self, '_ref_fetch_attempts', 0)
        needs_poly = getattr(self, '_needs_poly_ref', False)
        
        # Case 1: No ref at all — keep trying (NON-BLOCKING)
        if not self.window_start_btc and ref_fetch_after > 0 and time.time() >= ref_fetch_after and not getattr(self, '_ref_fetching', False):
            self._ref_fetching = True
            slug = f'btc-updown-15m-{self.window_start_ts}'
            def _bg_ref_fetch(s=slug):
                try:
                    ref_price = self.fetch_polymarket_reference(s)
                    if ref_price:
                        self.window_start_btc = ref_price
                        self._ref_fetch_after = 0
                        self._needs_poly_ref = getattr(self, '_ref_source', '') == 'binance'
                    else:
                        self._ref_fetch_attempts = getattr(self, '_ref_fetch_attempts', 0) + 1
                        self._ref_fetch_after = time.time() + 5
                except Exception:
                    self._ref_fetch_after = time.time() + 5
                finally:
                    self._ref_fetching = False
            try:
                import concurrent.futures
                executor = getattr(self, '_thread_pool', None)
                if not executor:
                    self._thread_pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)
                    executor = self._thread_pool
                executor.submit(_bg_ref_fetch)
            except Exception:
                self._ref_fetching = False
        
        # Case 2: Have Binance ref but want exact Polymarket price — keep scraping (NON-BLOCKING)
        elif self.window_start_btc and needs_poly and ref_fetch_after > 0 and time.time() >= ref_fetch_after and not getattr(self, '_ref_fetching', False):
            self._ref_fetching = True
            slug = f'btc-updown-15m-{self.window_start_ts}'
            def _bg_ref_upgrade(s=slug, btc=self.btc_price, old_ref_val=self.window_start_btc):
                try:
                    poly_price = get_reference_price_sync(s, btc_now=btc)
                    if poly_price:
                        self.window_start_btc = poly_price
                        self._needs_poly_ref = False
                        self._ref_fetch_after = 0
                        self._ref_source = "polymarket"
                        diff = abs(poly_price - old_ref_val)
                        self.reflect(f"🎯 Ref upgraded: ${poly_price:,.2f} (exact Polymarket, Δ${diff:.2f})", "green bold")
                    else:
                        self._ref_fetch_attempts = getattr(self, '_ref_fetch_attempts', 0) + 1
                        self._ref_fetch_after = time.time() + 5
                except Exception:
                    self._ref_fetch_after = time.time() + 10
                finally:
                    self._ref_fetching = False
            try:
                import concurrent.futures
                executor = getattr(self, '_thread_pool', None)
                if not executor:
                    self._thread_pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)
                    executor = self._thread_pool
                executor.submit(_bg_ref_upgrade)
            except Exception:
                self._ref_fetching = False
        
        # REST fallback: if WebSocket goes stale (no price_changes >2s),
        # poll CLOB /midpoint to keep dashboard + TP/SL checks fresh.
        # Always active — not just when we have a position.
        # BLOCKING: midpoint call is fast (~200ms), keeps prices responsive.
        last_ws = getattr(self, "_last_ws_price_change", 0)
        now_t = time.time()
        if now_t - last_ws > 2 and self.up_token:
            try:
                fresh = self.fetch_clob_midpoint(self.up_token)
                if fresh and 0.01 < fresh < 0.99:
                    self.up_price = fresh
                    self.down_price = round(1.0 - fresh, 4)
                    self._last_ws_price_change = now_t
            except Exception:
                pass
        if self.up_price > 0:
            self.poly_prices_history['up'].append(self.up_price)
            if self.window_start_up is None:
                self.window_start_up = self.up_price

        if self.down_price > 0:
            self.poly_prices_history['down'].append(self.down_price)
            if self.window_start_down is None:
                self.window_start_down = self.down_price
        
    def get_poly_momentum(self, side, seconds=10):
        """Calculate Polymarket price momentum"""
        history = self.poly_prices_history.get(side, [])
        if len(history) < seconds:
            return 0
        old = list(history)[-seconds]
        new = list(history)[-1]
        if old == 0:
            return 0
        return ((new - old) / old) * 100
    
    # Calibrated from real Polymarket data (4149 ticks, 33 windows)
    # Maps BTC delta % → observed average UP odds
    ODDS_CALIBRATION = [
        (-1.3, 0.11), (-1.2, 0.13), (-1.1, 0.39), (-1.0, 0.44),
        (-0.9, 0.52), (-0.8, 0.60), (-0.7, 0.64), (-0.6, 0.60),
        (-0.5, 0.57), (-0.4, 0.21), (-0.3, 0.20), (-0.2, 0.17),
        (-0.1, 0.43), (0.0, 0.51), (0.1, 0.62), (0.2, 0.71),
        (0.3, 0.71), (0.4, 0.70), (0.5, 0.67), (0.6, 0.73),
        (0.7, 0.66), (0.8, 0.50), (0.9, 0.46), (1.0, 0.49),
        (1.1, 0.75), (1.2, 0.87), (1.3, 0.89),
    ]
    
    def calculate_expected_odds(self, btc_vs_ref_pct: float, ttl: int) -> float:
        """
        Calculate expected UP odds using calibrated data from real Polymarket observations.
        Interpolates between known data points. Time factor shifts toward 50% with more time left.
        """
        if ttl <= 0:
            return 0.5
        
        # Interpolate from calibration table
        cal = self.ODDS_CALIBRATION
        delta = btc_vs_ref_pct
        
        # Clamp to calibration range
        if delta <= cal[0][0]:
            base_odds = cal[0][1]
        elif delta >= cal[-1][0]:
            base_odds = cal[-1][1]
        else:
            # Find surrounding points and interpolate
            for i in range(len(cal) - 1):
                if cal[i][0] <= delta <= cal[i+1][0]:
                    t = (delta - cal[i][0]) / (cal[i+1][0] - cal[i][0]) if cal[i+1][0] != cal[i][0] else 0
                    base_odds = cal[i][1] + t * (cal[i+1][1] - cal[i][1])
                    break
            else:
                base_odds = 0.5
        
        # Time factor: with lots of time left, regress toward 50% (uncertainty)
        # At 15 min left: 30% of calibrated odds + 70% of 0.5
        # At 1 min left: 100% of calibrated odds
        time_factor = min(1.0, max(0.3, (900 - ttl) / 600))
        expected = base_odds * time_factor + 0.5 * (1 - time_factor)
        
        return max(0.02, min(0.98, expected))
    
    def detect_mispricing(self) -> dict | None:
        """
        Detect if current odds are mispriced vs BTC position.
        Returns trade signal if significant mispricing found.
        """
        if not self.window_start_btc or not self.btc_price or not self.up_price:
            return None
        
        ttl = self.get_ttl()
        if ttl < 10:  # Don't trade in last 10s
            return None
        
        # Use Polymarket ref — what resolution actually compares against
        signal_ref = self.window_start_btc
        btc_vs_ref_pct = ((self.btc_price - signal_ref) / signal_ref) * 100
        expected_up = self.calculate_expected_odds(btc_vs_ref_pct, ttl)
        actual_up = self.up_price
        
        mispricing = actual_up - expected_up
        
        # === CONTRARIAN MISPRICING: DISABLED — keeps fading trend and losing ===
        # === CONTRARIAN MISPRICING: DISABLED ===
        # Every cascade has been contrarian. Speed scalp + late entry are the profitable signals.
        # TODO: Re-enable with much stricter filters if data shows an edge
        
        return None
    
    def analyze_signals(self):
        """Analyze current market conditions and decide action"""
        mom_10s = self.get_momentum(10)
        mom_30s = self.get_momentum(30)
        
        ttl = self.get_ttl()
        hour_utc = datetime.now(timezone.utc).hour
        
        # Quiet hours — data shows these hours are consistently unprofitable:
        # 03-05 UTC: -$2.27 to -$4.29/trade, 10 UTC: -$5.19, 16 UTC: -$2.62
        QUIET_HOURS = set()  # Disabled — Sans says trade all hours
        if hour_utc in QUIET_HOURS:
            if int(time.time()) % 120 == 0:  # Log every 2 min
                self.reflect(f"💤 Quiet hour ({hour_utc}:00 UTC) — data shows negative EV, sitting out", "dim")
            return None
        
        # Adaptive edge: require higher quality signal after consecutive losses
        # Not a time cooldown — just a quality filter. Resets on any win.
        self._min_edge_multiplier = getattr(self, '_min_edge_multiplier', 1.0)
        
        # Volume spike check
        if self.avg_volume > 0:
            volume_ratio = self.current_volume / self.avg_volume
            self.volume_spike = volume_ratio >= self.config['volume_spike_multiplier']
        else:
            volume_ratio = 1.0
            self.volume_spike = False
        
        # ═══════════════════════════════════════════════════════════════════
        # ⚡ EDGE 0: SPEED SCALP (highest priority)
        # We see BTC move on Binance BEFORE Polymarket odds update.
        # When odds are stale vs our fair value → instant entry on cheap side.
        # ═══════════════════════════════════════════════════════════════════
        
        # 🚫 SPEED SCALP DISABLED — caused ALL 4 emergencies on 2026-02-13
        # Every emergency was speed_scalp. Late entry is profitable. Speed scalp is not.
        # DO NOT RE-ENABLE without backtesting data proving edge exists.
        speed_scalp_enabled = False
        if speed_scalp_enabled and self.window_start_btc and self.btc_price and self.up_price > 0 and ttl > 15:
            signal_ref = self.window_start_btc
            btc_delta_pct = ((self.btc_price - signal_ref) / signal_ref) * 100
            fair_up = self.calculate_expected_odds(btc_delta_pct, ttl)
            actual_up = self.up_price
            
            # Lag = how far behind market odds are from fair value
            lag = fair_up - actual_up  # Positive = UP is underpriced, Negative = DOWN is underpriced
            
            # Need at least 5¢ lag to cover fees (~2% each way ≈ 4¢ round trip)
            # TTL-aware lag: less time = gap is more "locked in" = lower bar
            # 10+ min left: need 6¢ (could reverse)
            # 5 min left: need 4¢
            # 2 min left: need 3¢ (almost locked)
            ttl_factor = max(0.5, min(1.0, ttl / 600))  # 1.0 at 10min, 0.5 at <2min
            MIN_LAG = 0.10 * ttl_factor  # 10¢ base (was 6¢ — too loose, 0/6 losses)
            
            if abs(lag) >= MIN_LAG:
                # Get Binance indicator confirmation
                ind = self.indicators
                ind_score = ind.trend_score  # -3 to +3
                ind_label = ind.trend_label
                
                # Speed scalp requires ACTIVE momentum — BTC is moving and odds are lagging
                if lag > 0 and actual_up < 0.45 and mom_30s >= -0.05:  # Don't enter UP if BTC falling hard
                    # Check indicator confirmation — don't buy UP if indicators say BEARISH
                    if ind_score <= -2:
                        if int(time.time()) % 30 == 0:
                            self.reflect(f"⚡ Lag {lag*100:.0f}¢ UP but indicators {ind_label} ({ind_score}) — skip", "dim")
                    else:
                        # UP is underpriced AND BTC actively rising — odds haven't caught up
                        self.reflect(f"⚡ SPEED SCALP: UP stale @ {actual_up*100:.0f}¢, fair value {fair_up*100:.0f}¢ (lag: {lag*100:+.0f}¢)", "yellow bold")
                        self.reflect(f"   BTC {btc_delta_pct:+.3f}% | Mom: {mom_10s:+.3f}% | {ind_label}({ind_score}) OBI:{ind.obi:+.2f} RSI:{ind.rsi:.0f}" if ind.rsi else f"   BTC {btc_delta_pct:+.3f}% | Mom: {mom_10s:+.3f}%", "yellow")
                        return {
                            'direction': 'UP',
                            'momentum': mom_10s,
                            'volume_ratio': volume_ratio,
                            'ttl': ttl,
                            'hour': hour_utc,
                            'delta_from_start': btc_delta_pct,
                            'had_spike': self.volume_spike,
                            'signal_type': 'speed_scalp',
                            'lag': lag,
                            'fair_value': fair_up,
                            'indicators': self.indicators.get_summary(),
                        }
                elif lag < 0 and self.down_price < 0.45 and mom_30s <= 0.05:  # Don't enter DOWN if BTC rising hard
                    # Check indicator confirmation — don't buy DOWN if indicators say BULLISH
                    if ind_score >= 2:
                        if int(time.time()) % 30 == 0:
                            self.reflect(f"⚡ Lag {-lag*100:.0f}¢ DN but indicators {ind_label} ({ind_score}) — skip", "dim")
                    else:
                        # DOWN is underpriced — BTC dropping, odds haven't caught up
                        self.reflect(f"⚡ SPEED SCALP: DOWN stale @ {self.down_price*100:.0f}¢, fair value {(1-fair_up)*100:.0f}¢ (lag: {-lag*100:+.0f}¢)", "yellow bold")
                        self.reflect(f"   BTC {btc_delta_pct:+.3f}% | Mom: {mom_10s:+.3f}% | {ind_label}({ind_score}) OBI:{ind.obi:+.2f} RSI:{ind.rsi:.0f}" if ind.rsi else f"   BTC {btc_delta_pct:+.3f}% | Mom: {mom_10s:+.3f}%", "yellow")
                        return {
                            'direction': 'DOWN',
                            'momentum': mom_10s,
                            'volume_ratio': volume_ratio,
                            'ttl': ttl,
                            'hour': hour_utc,
                            'delta_from_start': btc_delta_pct,
                            'had_spike': self.volume_spike,
                            'signal_type': 'speed_scalp',
                            'lag': -lag,
                            'fair_value': 1 - fair_up,
                            'indicators': self.indicators.get_summary(),
                        }
                elif int(time.time()) % 30 == 0:
                    side = "UP" if lag > 0 else "DOWN"
                    price = actual_up if lag > 0 else self.down_price
                    reason = f"price {price*100:.0f}¢>45¢" if price >= 0.45 else f"mom {mom_30s:+.2f}% wrong"
                    self.reflect(f"⚡ Lag {abs(lag)*100:.0f}¢ ({side}) — skip: {reason}", "dim")
        
        # Calculate BTC delta from window start
        # Use Polymarket ref (window_start_btc) — this is what resolution compares against
        # coinbase_ref is Chainlink live which tracks current price (delta always ~0%)
        btc_delta_pct = 0
        signal_ref = self.window_start_btc
        if signal_ref and self.btc_price:
            btc_delta_pct = ((self.btc_price - signal_ref) / signal_ref) * 100
        
        # ═══════════════════════════════════════════════════════════════════
        # 🔥 EDGE 1: CONTRARIAN STRATEGY (Early window - first 10 minutes)
        # Bet AGAINST panic when crowd overreacts but BTC doesn't justify it
        # From OpenClaw: 11,000% ROI, 67% win rate
        # ═══════════════════════════════════════════════════════════════════
        
        CONTRARIAN_MIN_TTL = 120  # Need at least 2 min for mean reversion to play out
        CONTRARIAN_ODDS_PANIC = 0.12  # Odds moved 12%+ from 50/50 = real panic (was 8%)
        
        # Skip contrarian if disabled after repeated failures
        if self.contrarian_disabled:
            pass  # silently skip — contrarian is permanently off
        elif ttl >= CONTRARIAN_MIN_TTL:
            # Early window - look for contrarian opportunities
            
            # Calculate how far odds have moved from 50/50
            odds_deviation = abs(self.up_price - 0.5)  # 0 = balanced, 0.5 = extreme
            
            # Check for panic: odds moved significantly but BTC hasn't
            # Use dynamic threshold that tightens after failures
            # Contrarian triggers when odds overreact vs BTC move
            # Wider BTC threshold (0.30%) — real panics happen on real moves
            contrarian_btc_limit = max(self.contrarian_max_btc, 0.30)
            if odds_deviation >= CONTRARIAN_ODDS_PANIC and abs(btc_delta_pct) < contrarian_btc_limit:
                # PANIC DETECTED - odds overreacted vs BTC reality
                
                # Bet AGAINST the panic (fade the crowd)
                # BUT check momentum — don't fade INTO a strong move
                direction = None
                entry_price = 0
                if self.up_price > 0.5 and mom_30s <= 0.01:
                    direction = "DOWN"
                    entry_price = self.down_price
                elif self.up_price <= 0.5 and mom_30s >= -0.01:
                    direction = "UP"
                    entry_price = self.up_price
                
                if direction is None:
                    pass  # momentum blocked contrarian — silent
                
                # Only enter if direction set and good odds
                if direction and entry_price < 0.38:  # Tighter cap — need cheap entry for good R:R
                    self.reflect(f"🔥 CONTRARIAN SIGNAL!", "magenta bold")
                    self.reflect(f"   Panic detected: UP @ {self.up_price*100:.0f}¢ vs BTC {btc_delta_pct:+.2f}%", "magenta")
                    self.reflect(f"   Crowd wrong → Fade to {direction} @ {entry_price*100:.0f}¢", "magenta")
                    self.reflect(f"   Strategy: Bet against panic, mean reversion", "cyan")
                    
                    return {
                        'direction': direction,
                        'momentum': mom_10s,
                        'volume_ratio': volume_ratio,
                        'ttl': ttl,
                        'hour': hour_utc,
                        'delta_from_start': btc_delta_pct,
                        'had_spike': self.volume_spike,
                        'signal_type': 'contrarian',
                        'odds_deviation': odds_deviation,
                        'btc_delta': btc_delta_pct,
                    }
                # else: price too high for contrarian — silent
        
        # ═══════════════════════════════════════════════════════════════════
        # 📡 EDGE 1.5: INDICATOR DIVERGENCE (Binance flow vs Polymarket odds)
        # If Binance says BULLISH (OBI + CVD + RSI) but DOWN is winning on Poly → buy UP
        # If Binance says BEARISH but UP is winning on Poly → buy DOWN
        # Real order flow data > Polymarket crowd pricing
        # ═══════════════════════════════════════════════════════════════════
        
        # 📡 INDICATOR SIGNALS — re-enabled with data-backed entry range
        # Bought DOWN at 5.5¢ and 10.5¢ (falling knife). No floor enforcement.
        # DO NOT RE-ENABLE without adding 20¢ floor and backtesting.
        # ═══════════════════════════════════════════════════════════
        # LIQUIDITY & VOLATILITY FILTER — skip low-quality conditions
        # ═══════════════════════════════════════════════════════════
        self._update_market_quality()
        if False and not self.liquidity_ok:  # DISABLED — Polymarket always has liquidity
            return None
        if False and not self.volatility_ok:  # DISABLED by Sans request
            self.reflect(f"⏸️ Skipping — BTC volatility out of range ({self.btc_volatility_5m:.3f}%)", "yellow")
            return None
        
        indicator_enabled = True
        ind = self.indicators
        if indicator_enabled and ttl > 60 and self.up_price > 0 and ind.rsi is not None and self.window_start_btc:
            btc_d_ind = ((self.btc_price - self.window_start_btc) / self.window_start_btc) * 100 if self.btc_price else 0
            # ═══════════════════════════════════════════════════════════
            # CONFIDENCE SCORING — each indicator adds points
            # Higher confidence = allows more expensive entries
            # No flat price cap. Indicators decide if it's worth it.
            # ═══════════════════════════════════════════════════════════
            
            # Score UP direction (positive = bullish confidence)
            up_score = 0
            dn_score = 0
            
            # 1. Trend score (-3 to +3) — strongest signal
            up_score += ind.trend_score  # +1 to +3 for bullish
            dn_score -= ind.trend_score  # +1 to +3 for bearish
            
            # 2. OBI (order book imbalance) — who's stacking orders
            if ind.obi > 0.5: up_score += 2
            elif ind.obi > 0.2: up_score += 1
            if ind.obi < -0.5: dn_score += 2
            elif ind.obi < -0.2: dn_score += 1
            
            # 3. CVD (cumulative volume delta) — who's actually buying
            if ind.cvd_3m > 50000: up_score += 1
            if ind.cvd_3m > 150000: up_score += 1
            if ind.cvd_3m < -50000: dn_score += 1
            if ind.cvd_3m < -150000: dn_score += 1
            
            # 4. RSI — momentum confirmation
            if ind.rsi > 55: up_score += 1
            if ind.rsi > 65: up_score += 1
            if ind.rsi < 45: dn_score += 1
            if ind.rsi < 35: dn_score += 1
            
            # 5. BTC direction — is price actually moving our way?
            if btc_d_ind > 0.05: up_score += 1
            if btc_d_ind > 0.15: up_score += 1
            if btc_d_ind < -0.05: dn_score += 1
            if btc_d_ind < -0.15: dn_score += 1
            
            # 6. EMA cross
            if ind.ema_fast and ind.ema_slow:
                if ind.ema_fast > ind.ema_slow: up_score += 1
                else: dn_score += 1
            
            # Confidence → max entry price (higher confidence = accept pricier entries)
            # Score 2-3: only cheap entries (< 25¢)
            # Score 4-5: medium entries (< 35¢) 
            # Tiered caps based on 1068-trade analysis:
            # 25-29¢: $1.93/trade, 30-34¢: $0.43, 35-39¢: $1.26 (65% WR!)
            # 40-44¢: -$0.28 (marginal). Above 45¢: not worth it.
            def _max_price_for_score(score):
                if score >= 10: return 0.50  # all indicators aligned
                elif score >= 8: return 0.45  # very strong
                elif score >= 6: return 0.40  # STRONG
                elif score >= 4: return 0.38  # GOOD
                return 0  # below 4: no entry (min_score handles this)
            
            up_max = _max_price_for_score(up_score)
            dn_max = _max_price_for_score(dn_score)
            
            # ⛔ BTC DIRECTION VETO — never bet AGAINST actual BTC direction
            # This was the root cause of 3 emergencies on Feb 14-15:
            # indicators said BEARISH but BTC was going UP → lost every time
            if btc_d_ind > 0.03:   # Tightened from 0.10 — catch smaller moves
                dn_score = 0  # BTC clearly UP → block DOWN entries
                dn_max = 0
            elif btc_d_ind < -0.03:
                up_score = 0  # BTC clearly DOWN → block UP entries
                up_max = 0
            
            # ⛔ MOMENTUM VETO — don't enter if price is moving AGAINST our direction
            # This was the missing check that caused UP bets while BTC was falling
            if mom_30s < -0.02:  # BTC falling in last 30s
                up_score = max(0, up_score - 2)  # Heavily penalize UP
                if mom_30s < -0.05:
                    up_score = 0; up_max = 0  # Hard block UP on strong downward momentum
            elif mom_30s > 0.02:  # BTC rising in last 30s
                dn_score = max(0, dn_score - 2)  # Heavily penalize DOWN
                if mom_30s > 0.05:
                    dn_score = 0; dn_max = 0  # Hard block DOWN on strong upward momentum

            # Update live display scores
            self.up_score = up_score
            self.dn_score = dn_score

            # Apply edge multiplier to min score
            min_score = 5
            
            # Floor from config
            _pmin = self._protected.get('entry_price_min', 0.25)
            
            # BULLISH entry — require momentum confirmation
            if up_score >= min_score and _pmin < self.up_price < up_max and mom_30s >= -0.03 and (up_score >= 6 or btc_d_ind >= -0.01):
                grade = "🔥STRONG" if up_score >= 6 else "✅GOOD" if up_score >= 4 else "⚡WEAK"
                self.reflect(f"📡 {grade} BULLISH ({up_score}pts) → buy UP @ {self.up_price*100:.0f}¢ (max:{up_max*100:.0f}¢)", "cyan bold")
                self.reflect(f"   Trend:{ind.trend_score:+d} OBI:{ind.obi:+.2f} CVD:${ind.cvd_3m/1000:+.0f}K RSI:{ind.rsi:.0f} BTC:{btc_d_ind:+.2f}%", "cyan")
                return {
                    'direction': 'UP',
                    'token_id': self.up_token,       # Snapshot at signal time
                    'window_ts': self.window_start_ts,
                    'signal_price': self.up_price,
                    'momentum': mom_10s,
                    'volume_ratio': volume_ratio,
                    'ttl': ttl,
                    'hour': hour_utc,
                    'delta_from_start': btc_delta_pct,
                    'had_spike': self.volume_spike,
                    'signal_type': 'indicator',
                    'confidence': up_score,
                    'indicators': ind.get_summary(),
                    'max_price': up_max,
                }

            # BEARISH entry — require momentum confirmation
            elif dn_score >= min_score and _pmin < self.down_price < dn_max and mom_30s <= 0.03 and (dn_score >= 6 or btc_d_ind <= 0.01):
                grade = "🔥STRONG" if dn_score >= 6 else "✅GOOD" if dn_score >= 4 else "⚡WEAK"
                self.reflect(f"📡 {grade} BEARISH ({dn_score}pts) → buy DOWN @ {self.down_price*100:.0f}¢ (max:{dn_max*100:.0f}¢)", "cyan bold")
                self.reflect(f"   Trend:{ind.trend_score:+d} OBI:{ind.obi:+.2f} CVD:${ind.cvd_3m/1000:+.0f}K RSI:{ind.rsi:.0f} BTC:{btc_d_ind:+.2f}%", "cyan")
                return {
                    'direction': 'DOWN',
                    'token_id': self.down_token,     # Snapshot at signal time
                    'window_ts': self.window_start_ts,
                    'signal_price': self.down_price,
                    'momentum': mom_10s,
                    'volume_ratio': volume_ratio,
                    'ttl': ttl,
                    'hour': hour_utc,
                    'delta_from_start': btc_delta_pct,
                    'had_spike': self.volume_spike,
                    'signal_type': 'indicator',
                    'confidence': dn_score,
                    'indicators': ind.get_summary(),
                    'max_price': dn_max,
                }
            
            # Show scoring (every 60s — scores visible live in brain panel)
            elif int(time.time()) % 60 == 0:
                best = "UP" if up_score > dn_score else "DOWN"
                best_score = max(up_score, dn_score)
                best_price = self.up_price if best == "UP" else self.down_price
                best_max = up_max if best == "UP" else dn_max
                if best_score < min_score:
                    self.reflect(f"📡 {best} {best_score}pts / need {min_score} — watching", "dim")
                elif best_price >= best_max:
                    self.reflect(f"📡 {best} {best_score}pts — {best_price*100:.0f}¢ ≥ cap {best_max*100:.0f}¢", "dim")
        
        # ═══════════════════════════════════════════════════════════════════
        # 🎯 EDGE 2: LATE ENTRY STRATEGY (Last 5 minutes)
        # Wait for confirmation, enter when winner is clear (81% win rate)
        # ═══════════════════════════════════════════════════════════════════
        
        LATE_ENTRY_TTL = 120  # Late entry in last 2 min only
        LATE_ENTRY_MIN_TTL = 10  # Can enter up to last 10s
        # DISABLED — 0/4 wins overnight, -$32.64. Pure bleed.
        LATE_ENTRY_MIN_DELTA = getattr(self, 'min_btc_delta_for_entry', 0.15)
        
        if False:  # DISABLED — late entry removed  # Re-enabled: +$73 on 36 trades (50% WR)
            # We're in the late entry window
            
            if abs(btc_delta_pct) >= LATE_ENTRY_MIN_DELTA:
                # Clear direction established - bet WITH the trend
                direction = "UP" if btc_delta_pct > 0 else "DOWN"
                current_price = self.up_price if direction == "UP" else self.down_price
                
                # MOMENTUM CHECK: BTC must be moving WITH our direction
                mom_ok = True
                if direction == "UP" and mom_30s < -0.03:
                    mom_ok = False  # momentum diverging — skip silently
                elif direction == "DOWN" and mom_30s > 0.03:
                    mom_ok = False  # momentum diverging — skip silently
                
                # PRICE RANGE CHECK: late entry gets wider cap (avg winner at 40¢)
                _late_max = 0.95  # Late entry: near-certain outcome, buy up to 95¢ to collect $1
                _late_min = 0.60  # At least 60¢ = direction is clear
                price_ok = _late_min < current_price < _late_max
                
                if mom_ok and price_ok:
                    self.reflect(f"🎯 LATE ENTRY SIGNAL!", "green bold")
                    self.reflect(f"   BTC {btc_delta_pct:+.2f}% from start → {direction}", "green")
                    self.reflect(f"   TTL: {ttl//60}m {ttl%60}s | Price: {current_price*100:.0f}¢", "green")
                    
                    _tok = self.up_token if direction == 'UP' else self.down_token
                    return {
                        'direction': direction,
                        'token_id': _tok,
                        'window_ts': self.window_start_ts,
                        'signal_price': current_price,
                        'momentum': mom_10s,
                        'volume_ratio': volume_ratio,
                        'ttl': ttl,
                        'hour': hour_utc,
                        'delta_from_start': btc_delta_pct,
                        'had_spike': self.volume_spike,
                        'signal_type': 'late_entry',
                        'btc_delta': btc_delta_pct,
                        'max_price': _late_max,
                    }
                # else: price outside range for late entry — silent
        
        # ═══════════════════════════════════════════════════════════════════
        # 🎯 EDGE 2: MISPRICING DETECTION (backup edge for early opportunities)
        # Only triggers if late entry didn't fire and significant mispricing exists
        # ═══════════════════════════════════════════════════════════════════
        
        mispricing_signal = self.detect_mispricing() if not self.contrarian_disabled else None
        if mispricing_signal and mispricing_signal['edge'] >= 0.08:  # Require 8%+ edge for early entry
            # MAX ENTRY PRICE CHECK — never buy above 60¢ (risk/reward too bad)
            actual_price = mispricing_signal['actual_odds']
            if actual_price > 0.35:
                return None  # Price too high for mispricing edge — silent
            self.reflect(f"🎯 MISPRICING DETECTED (early entry)!", "green bold")
            self.reflect(f"   {mispricing_signal['direction']}: {mispricing_signal['actual_odds']:.0%} vs expected {mispricing_signal['expected_odds']:.0%}", "green")
            self.reflect(f"   Edge: {mispricing_signal['edge']:.1%} | BTC vs Ref: {mispricing_signal['btc_vs_ref_pct']:+.2f}%", "green")
            
            return {
                'direction': mispricing_signal['direction'],
                'momentum': mom_10s,
                'volume_ratio': volume_ratio,
                'ttl': ttl,
                'hour': hour_utc,
                'delta_from_start': btc_delta_pct,
                'had_spike': self.volume_spike,
                'signal_type': 'mispricing',
                'edge': mispricing_signal['edge'],
            }
            
        return None
    
    async def execute_trade(self, signal):
        """Execute a trade based on signal (with latency tracking)"""
        # HARD BLOCK: one position at a time
        if self.open_position:
            return
        # COOLDOWN: skip if recent buy failed (no liquidity / error)
        if hasattr(self, "_buy_cooldown_until") and time.time() < self._buy_cooldown_until:
            remaining = self._buy_cooldown_until - time.time()
            self.reflect(f"⏳ Buy cooldown: {remaining:.0f}s left", "dim")
            return
        # LOCK: prevent concurrent executions
        if self._trade_lock:
            self.reflect("🔒 Trade lock active — skipping", "dim")
            return
        self._trade_lock = True
        try:
            return await self._execute_trade_inner(signal)
        finally:
            self._trade_lock = False
    
    async def _execute_trade_inner(self, signal):
        """Inner trade execution (called with lock held)"""
        
        start_time = time.time()
        
        # $25 position size (reduced from $50 — too many stop losses bleeding capital)
        position_size = self._protected.get('position_size_usd', 50.0)  # From protected_config.json
        
        trade_data = {
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'direction': signal['direction'],
            'btc_price': self.btc_price,
            'up_price': self.up_price,
            'down_price': self.down_price,
            'momentum': signal['momentum'],
            'volume_ratio': signal['volume_ratio'],
            'had_spike': signal.get('had_spike', False),
            'ttl': signal['ttl'],
            'hour': signal.get('hour', 0),
            'delta_from_start': signal.get('delta_from_start', 0),
            'position_usd': position_size,
            'mode': self.config['mode'],
        }
        
        if self.paper_mode:
            # Simulate realistic execution delay (200-500ms for order placement + fill)
            import random
            delay_ms = random.randint(200, 500)
            await asyncio.sleep(delay_ms / 1000.0)
            latency_ms = delay_ms
            
            trade_data['latency_ms'] = latency_ms
            trade_data['status'] = 'paper'
            
            # Re-read price AFTER delay (price moved during execution)
            price = self.up_price if signal['direction'] == 'UP' else self.down_price
            
            # 🛡️ NO ENTRY IN LAST 60s — direction is clear, just let it resolve
            ttl = self.get_ttl()
            if ttl < 60:
                return  # too close to resolution
            
            # 🛡️ HARD CAP: NEVER enter above 65¢ — risk/reward is terrible
            if price > 0.65:
                self.reflect(f"🚫 BLOCKED: Entry at {price*100:.0f}¢ > 65¢ cap. Skipping.", "red")
                return
            
            # 🛡️ FLOOR: NEVER enter below 5¢ — nearly worthless contracts
            if price < 0.05:
                self.reflect(f"🚫 BLOCKED: Entry at {price*100:.1f}¢ < 5¢ floor. Skipping.", "red")
                return
            
            # 🛡️ SANITY CHECK: Don't enter at suspicious 50/50 price
            if 0.48 <= price <= 0.52 and signal.get('ttl', 0) > 60:
                # Price is ~50¢ mid-window - verify with CLOB
                token_id = self.up_token if signal['direction'] == 'UP' else self.down_token
                fresh_price = self.fetch_clob_midpoint(token_id)
                if fresh_price and abs(fresh_price - price) > 0.10:
                    self.reflect(f"⚠️ Entry price noise ({price*100:.0f}¢→{fresh_price*100:.0f}¢), using CLOB", "yellow")
                    price = fresh_price
                    if signal['direction'] == 'UP':
                        self.up_price = fresh_price
                    else:
                        self.down_price = fresh_price
            
            # 🛡️ FINAL SAFETY CHECK: Re-read price and block if too high
            fresh_entry = self.up_price if signal['direction'] == 'UP' else self.down_price
            if fresh_entry > 0.65:
                self.reflect(f"🚫 BLOCKED (final check): Price moved to {fresh_entry*100:.0f}¢ > 65¢. Aborting.", "red")
                return
            # Use the freshest price for entry
            price = fresh_entry if fresh_entry > 0 else price
            
            shares = round(position_size / price, 2) if price > 0 else 0  # Fractional shares (matches FOK fills)
            
            self._trades_this_window = getattr(self, '_trades_this_window', 0) + 1
            self.reflect(f"🟢 POSITION OPENED: {signal['direction']}", "green bold")
            self.reflect(f"   {shares} shares @ {price*100:.0f}¢ (${position_size:.2f})", "green")
            
            # Reset analytics trackers
            self._position_peak_pnl = 0.0
            self._position_trough_pnl = 0.0
            self._position_price_path = []
            self._position_last_sample = time.time()

            # Track paper position for P&L simulation
            self.open_position = {
                'direction': signal['direction'],
                'entry_price': price,
                'size': shares,
                'entry_time': time.time(),
                'entry_btc': self.btc_price,  # BTC price at trade entry for wrong-side exit
                'window_ts': self.window_start_ts,
                'paper': True,
                'signal_type': signal.get('signal_type', 'unknown'),
                'trade_context': {
                    'momentum': signal.get('momentum', 0),
                    'volume_ratio': signal.get('volume_ratio', 1.0),
                    'had_spike': signal.get('had_spike', False),
                    'ttl': signal.get('ttl', 0),
                    'hour': signal.get('hour', datetime.now(timezone.utc).hour),
                    'delta_from_start': signal.get('delta_from_start', 0),
                    'confidence': signal.get('confidence', 0),
                    'signal_type': signal.get('signal_type', 'unknown'),
                    'indicators': signal.get('indicators', {}),   # full indicator snapshot at entry
                    'btc_at_entry': self.btc_price,
                    'btc_window_ref': self.window_start_btc or 0,
                    'up_price_at_entry': self.up_price,
                    'down_price_at_entry': self.down_price,
                }
            }
            self.save_position_history()
            
        else:
            # LIVE TRADE (direct CLOB)
            try:
                # Guard: no entry in last 60s (same rule as paper)
                ttl = self.get_ttl()
                if ttl < 60:
                    self.reflect(f"⏰ {ttl}s left — too close to resolution, skipping", "dim")
                    self._log_signal(signal, 'ttl_skip', f'{ttl}s left')
                    return

                # Guard: abort if window changed since signal was generated
                sig_window = signal.get('window_ts')
                if sig_window and sig_window != self.window_start_ts:
                    self.reflect("⏩ Signal from previous window — skipping (window rolled over)", "yellow")
                    return

                # Use token_id captured at signal time (not current self.up_token which may have changed)
                token_id = signal.get('token_id') or (self.up_token if signal['direction'] == 'UP' else self.down_token)
                if not token_id:
                    raise Exception(f"No token ID for {signal['direction']} — market not loaded")

                # Get current price for tracking
                price = self.up_price if signal['direction'] == 'UP' else self.down_price
                if price <= 0:
                    raise Exception(f"Invalid price: {price}")

                # Guard: never buy at extreme prices (same as paper)
                if price > 0.65:
                    raise Exception(f"Price {price:.2f} > 65¢ hard cap — risk/reward too bad")
                if price < 0.25:
                    raise Exception(f"Price {price:.2f} < 25¢ floor — below minimum entry")

                max_entry = signal.get('max_price', self._protected.get('entry_price_max', 0.35))
                if price > max_entry:
                    self._log_signal(signal, 'price_cap', f'{price:.2f} > cap {max_entry:.2f}')
                    raise Exception(f"Price {price:.2f} exceeds cap {max_entry:.2f} — skipping")

                # BTC RE-CHECK at execution time (BTC can move between signal and now)
                btc_now = ((self.btc_price - self.window_start_btc) / self.window_start_btc) * 100 if self.window_start_btc else 0
                if signal['direction'] == 'UP' and btc_now < -0.05:
                    self._log_signal(signal, 'btc_flipped', f'UP but BTC {btc_now:+.2f}%')
                    raise Exception(f"BTC flipped against UP ({btc_now:+.2f}%) — aborting")
                elif signal['direction'] == 'DOWN' and btc_now > 0.05:
                    self._log_signal(signal, 'btc_flipped', f'DOWN but BTC {btc_now:+.2f}%')
                    raise Exception(f"BTC flipped against DOWN ({btc_now:+.2f}%) — aborting")
                
                # === DIRECT CLOB BUY ===
                self.reflect(f"📤 Buying {signal['direction']} @ {price:.2f} (${position_size:.0f})...", "cyan")
                result = await asyncio.get_event_loop().run_in_executor(None, self.executor.buy, token_id, position_size, price, max_entry)
                
                if not result['success']:
                    # Check for orphan recovery
                    if result.get('shares', 0) >= 5.0 and 'orphan' in (result.get('error') or '').lower():
                        shares = math.floor(result['shares'])  # whole shares only
                        _orp = price if price > 0.05 else (self.up_price if signal['direction'] == 'UP' else self.down_price)
                        _orp = _orp if _orp > 0.05 else 0.35  # fallback
                        result['cost'] = shares * _orp  # best estimate (real cost unknown for orphan)
                        self.reflect(f"♻️ Orphan recovered: {shares} shares @ ~{_orp:.3f}", "yellow")
                    else:
                        raise Exception(f"BUY failed: {result['error']}")
                else:
                    shares = result['shares']
                
                usdc_spent = result.get('cost', shares * price)
                
                latency_ms = (time.time() - start_time) * 1000
                trade_data['latency_ms'] = latency_ms
                trade_data['status'] = 'live'
                trade_data['order_id'] = result.get('order_id', '')
                trade_data['order_status'] = 'filled'
                trade_data['shares'] = shares
                actual_entry = round(usdc_spent / shares, 4) if shares > 0 else price
                trade_data['entry_price'] = actual_entry
                trade_data['usdc_spent'] = usdc_spent
                
                # Post-fill floor guard: reject nearly worthless fills
                max_entry = signal.get('max_price', self._protected.get('entry_price_max', 0.35))
                if actual_entry < 0.10:
                    self.reflect(f"🚫 FILL TOO LOW: {actual_entry:.3f} < 10¢ — nearly worthless, selling back", "red bold")
                    sell_result = await asyncio.get_event_loop().run_in_executor(None, self.executor.sell, token_id, shares, signal['direction'])
                    if sell_result.get('success'):
                        loss = usdc_spent - sell_result.get('revenue', 0)
                        self.reflect(f"   ↩️ Sold back: ${sell_result.get('revenue', 0):.2f} (slippage loss: ${loss:.2f})", "yellow")
                    return
                
#                # OVERFILL guard REMOVED — sweep at 0.95 makes cost fallback unreliable








                self.reflect(f"🔥 LIVE: {signal['direction']} {shares:.0f} shares @ {actual_entry:.3f} (\) | {latency_ms:.0f}ms | CLOB", "green bold")
                
                # Reset analytics trackers
                self._position_peak_pnl = 0.0
                self._position_trough_pnl = 0.0
                self._position_price_path = []
                self._position_last_sample = time.time()

                # Track open position for exit strategy
                self.open_position = {
                    'direction': signal['direction'],
                    'entry_price': actual_entry,
                    'size': shares,
                    'cost': usdc_spent,
                    'entry_time': time.time(),
                    'entry_btc': self.btc_price,
                    'window_ts': self.window_start_ts,
                    'token_id': token_id,
                    'signal_type': signal.get('signal_type', 'unknown'),
                    'ttl_at_entry': self.get_ttl(),
                    'actual_buy_cost': usdc_spent,
                    'trade_context': {
                        'momentum': signal.get('momentum', 0),
                        'volume_ratio': signal.get('volume_ratio', 1.0),
                        'had_spike': signal.get('had_spike', False),
                        'ttl': signal.get('ttl', 0),
                        'hour': signal.get('hour', datetime.now(timezone.utc).hour),
                        'delta_from_start': signal.get('delta_from_start', 0),
                        'confidence': signal.get('confidence', 0),
                        'indicators': signal.get('indicators', {}),
                        'btc_at_entry': self.btc_price,
                        'btc_window_ref': self.window_start_btc or 0,
                        'up_price_at_entry': self.up_price,
                        'down_price_at_entry': self.down_price,
                    }
                }
                self.save_position_history()
                
            except Exception as e:
                latency_ms = (time.time() - start_time) * 1000
                trade_data['latency_ms'] = latency_ms
                trade_data['status'] = 'error'
                trade_data['error'] = str(e)
                self.reflect(f"❌ Trade error: {e}", "red")
                # Cooldown after failed buy — prevent retrying same signal in a loop
                err_str_check = str(e).lower()
                if "no orders found" in err_str_check or "no match" in err_str_check:
                    self._buy_cooldown_until = time.time() + 30  # 30s cooldown on no liquidity
                else:
                    self._buy_cooldown_until = time.time() + 10  # 10s cooldown on other errors
                # Only reset token on genuine stale token (window mismatch), not price moves
                err_str = str(e).lower()
                if 'stale token' in err_str or 'window mismatch' in err_str:
                    self.reflect("🔄 Stale token — refreshing market data", "yellow")
                    self.up_token = None
                    self.down_token = None
                    self.up_price = 0
                    self.down_price = 0
                    self.refresh_polymarket()
        
        # Record with brain for learning
        self.brain.record_trade(trade_data)
        
        # Record latency
        if 'latency_ms' in trade_data:
            speed_info = self.brain.record_latency(trade_data['latency_ms'])
            self.reflect(f"⚡ Speed: {speed_info['avg_ms']:.0f}ms avg | {self.brain.get_speed_grade()}", "cyan")
        
        # Log for UI
        self.log_trade(
            signal['direction'], 
            position_size, 
            self.btc_price,
            f"Mom: {signal['momentum']:+.2f}% | Vol: {signal['volume_ratio']:.1f}x | TTL: {signal['ttl']}s"
        )
        
        self.last_trade_time = time.time()
    
    def check_exit_conditions(self) -> dict | None:
        """
        Check if we should exit an open position.
        
        Exit rules:
        - Take profit: Position value up 60%+ from entry
        - Stop loss: Position value down 50%+ from entry
        - Window changed: Close position (new window started)
        """
        if not self.open_position:
            return None
        
        # Check if window changed — MUST SELL before resolution, never just clear
        if self.open_position.get('window_ts') != self.window_start_ts:
            # Get price from the old token's orderbook (up_price/down_price are reset to 0)
            token_id = self.open_position.get('token_id')
            old_price = entry_price  # Fallback: exit at entry
            if token_id:
                try:
                    book = self.executor.get_orderbook(token_id)
                    if book['best_bid'] > 0.01:
                        old_price = book['best_bid']  # Sell at best bid
                except Exception:
                    pass
            pnl_pct = (old_price - entry_price) / entry_price if entry_price > 0 else 0
            self.reflect("⏰ Window ended — forcing exit to avoid resolution gap", "red bold")
            return {
                'action': 'STOP_LOSS',
                'direction': direction,
                'entry_price': entry_price,
                'current_price': old_price,
                'pnl_pct': pnl_pct,
                'reason': f'⏰ Window ended — forced exit at {old_price*100:.0f}¢ ({pnl_pct:+.0%})'
            }
        
        direction = self.open_position['direction']
        entry_price = self.open_position['entry_price']
        
        # Get current price of our position
        current_price = self.up_price if direction == 'UP' else self.down_price

        # If price is 0 (window reset or feed gap), try fetching from CLOB directly
        if current_price <= 0:
            token_id = self.open_position.get('token_id')
            if token_id:
                try:
                    book = self.executor.get_orderbook(token_id)
                    current_price = book['best_bid'] if book['best_bid'] > 0.01 else 0
                except Exception:
                    pass

        if current_price <= 0 or entry_price <= 0:
            return None
        
        # ⏰ TTL-BASED FORCED EXIT: Close before window end to avoid resolution gap risk
        ttl = self.get_ttl()
        if ttl < 15:  # Less than 15s left — GET OUT (absolute minimum)
            pnl_pct_ttl = (current_price - entry_price) / entry_price
            return {
                'action': 'STOP_LOSS',
                'direction': direction,
                'entry_price': entry_price,
                'current_price': current_price,
                'pnl_pct': pnl_pct_ttl,
                'reason': f'⏰ TTL exit: {ttl}s left, closing at {current_price*100:.0f}¢ ({pnl_pct_ttl:+.0%}) to avoid resolution gap'
            }
        
        # 📐 FV GAP CLOSE EXIT: If we entered on a lag/mispricing, exit when gap closes
        signal_type = self.open_position.get('signal_type', '')
        if signal_type in ('speed_scalp', 'contrarian_mispricing', 'mispricing', 'indicator'):
            if self.window_start_btc and self.btc_price and self.window_start_btc > 0:
                btc_d = ((self.btc_price - self.window_start_btc) / self.window_start_btc) * 100
                ttl_now = self.get_ttl()
                if ttl_now > 0:
                    fv = self.calculate_expected_odds(btc_d, ttl_now)
                    current_gap = abs(self.up_price - fv)
                    gap_pnl_pct = (current_price - entry_price) / entry_price if entry_price > 0 else 0
                    if False:  # DISABLED — FV gap close exit removed (too eager)
                        return {
                            'action': 'TAKE_PROFIT',
                            'direction': direction,
                            'entry_price': entry_price,
                            'current_price': current_price,
                            'pnl_pct': gap_pnl_pct,
                            'reason': f'📐 FV gap closed ({current_gap*100:.0f}¢ < 5¢) — mean reversion complete at {current_price*100:.0f}¢ ({gap_pnl_pct:+.0%})'
                        }
        
        # 🛡️ SANITY CHECK: Ignore suspicious 50/50 prices mid-window
        # If price suddenly jumps to ~50¢ when we had a real position, it's likely noise
        ttl = self.get_ttl()
        if 60 < ttl < 840:  # Mid-window (not first/last minute)
            # Check if price is suspiciously close to 50¢
            if 0.48 <= current_price <= 0.52:
                # Check if this is a big jump from our entry (>15% jump TO 50)
                price_change = abs(current_price - entry_price)
                if price_change > 0.15:
                    # Suspicious - price jumped to 50¢, likely WebSocket noise
                    # Fetch fresh price from CLOB API instead
                    token_id = self.up_token if direction == 'UP' else self.down_token
                    fresh_price = self.fetch_clob_midpoint(token_id)
                    if fresh_price and fresh_price > 0:
                        if abs(fresh_price - current_price) > 0.10:
                            # CLOB price differs significantly - use it instead
                            self.reflect(f"⚠️ Price noise detected ({current_price*100:.0f}¢→{fresh_price*100:.0f}¢), using CLOB", "yellow")
                            current_price = fresh_price
                            # Also fix our tracked price
                            if direction == 'UP':
                                self.up_price = fresh_price
                            else:
                                self.down_price = fresh_price
        
        # Calculate P&L percentage
        pnl_pct = (current_price - entry_price) / entry_price

        # Track peak/trough P&L and price path for analytics
        if pnl_pct > self._position_peak_pnl:
            self._position_peak_pnl = pnl_pct
        if pnl_pct < self._position_trough_pnl:
            self._position_trough_pnl = pnl_pct
        now_ts = time.time()
        if now_ts - self._position_last_sample >= 5:
            self._position_price_path.append((round(now_ts, 1), round(current_price, 4), round(self.btc_price, 2) if self.btc_price else 0))
            self._position_last_sample = now_ts

        # ═══ INDICATOR-AWARE EXIT SCORING ═══
        # Check if indicators still support our position
        ind = self.indicators
        ind_support = 0  # positive = indicators support our trade
        if ind.rsi is not None:
            if direction == 'UP':
                ind_support += ind.trend_score  # bullish trend supports UP
                if ind.obi > 0.2: ind_support += 1
                if ind.cvd_3m > 50000: ind_support += 1
                if ind.rsi > 50: ind_support += 1
            else:
                ind_support -= ind.trend_score  # bearish trend supports DOWN
                if ind.obi < -0.2: ind_support += 1
                if ind.cvd_3m < -50000: ind_support += 1
                if ind.rsi < 50: ind_support += 1
        
        # ind_support > 3: indicators strongly WITH us → hold longer
        # ind_support 1-3: neutral-ish → normal exits
        # ind_support <= 0: indicators AGAINST us → exit faster
        
        # ⚡ WRONG-SIDE EXIT: BTC moves against us after entry
        # If indicators still support us, give more room (indicators may lead BTC)
        entry_btc = self.open_position.get('entry_btc', None)
        if entry_btc and self.btc_price:
            btc_since_entry = ((self.btc_price - entry_btc) / entry_btc) * 100
            # Dynamic threshold: indicators supporting = more patience
            if ind_support >= 3:
                WRONG_SIDE_THRESHOLD = 0.25  # Strong support → let it breathe
            elif ind_support <= 0:
                WRONG_SIDE_THRESHOLD = 0.15  # Indicators against → still give room
            else:
                WRONG_SIDE_THRESHOLD = 0.18  # Normal — moderate room
            
            wrong_side = False
            if direction == 'UP' and btc_since_entry < -WRONG_SIDE_THRESHOLD:
                wrong_side = True
            elif direction == 'DOWN' and btc_since_entry > WRONG_SIDE_THRESHOLD:
                wrong_side = True
            
            if wrong_side:
                return {
                    'action': 'STOP_LOSS',
                    'direction': direction,
                    'entry_price': entry_price,
                    'current_price': current_price,
                    'pnl_pct': pnl_pct,
                    'reason': f'⚡ Wrong-side exit: BTC {btc_since_entry:+.2f}% since entry vs our {direction}. Closing at {current_price*100:.0f}¢.'
                }
        
        # ═══ FAIR VALUE GAP CLOSURE ═══
        # If we entered on a FV gap, exit when the gap closes (edge complete)
        if self.window_start_btc and self.btc_price and pnl_pct > 0:
            btc_d = ((self.btc_price - self.window_start_btc) / self.window_start_btc) * 100
            ttl_now = self.get_ttl()
            if ttl_now > 0:
                fv = self.calculate_expected_odds(btc_d, ttl_now)
                if direction == 'UP':
                    gap_now = fv - current_price  # Positive = still underpriced
                else:
                    gap_now = (1 - fv) - current_price
                # Gap closed (≤1¢) and we're in profit → take it
                # Near end of window, take profit even with small remaining gap
                # 10min left: close at 1¢ gap. 2min left: close at 3¢ gap
                gap_exit_threshold = 0.01 + max(0, 0.02 * (1 - ttl_now / 600))
                if False:  # DISABLED — FV gap exit removed (let positions breathe)
                    return {
                        'action': 'TAKE_PROFIT',
                        'direction': direction,
                        'entry_price': entry_price,
                        'current_price': current_price,
                        'pnl_pct': pnl_pct,
                        'reason': f'📊 FV gap closed: edge complete. Exit @ {current_price*100:.0f}¢ ({pnl_pct:+.0%})'
                    }
        
        # ═══ TRAILING STOP LOSS ═══
        # Track the highest price seen since entry, trail SL behind it
        high_key = 'highest_price'
        if high_key not in self.open_position:
            self.open_position[high_key] = entry_price
        
        if current_price > self.open_position[high_key]:
            self.open_position[high_key] = current_price
        
        highest = self.open_position[high_key]
        drawdown_from_high = (current_price - highest) / highest if highest > 0 else 0
        
        # Trailing SL: if we were up but dropped 15% from the high, exit
        # Only activates once we've been at least 10% up (don't trail from entry)
        gain_from_entry = (highest - entry_price) / entry_price if entry_price > 0 else 0
        # Detect spike: price still climbing + indicators aligned
        side = direction.lower()
        poly_mom = self.get_poly_momentum(side, 5)  # 5s momentum
        spike_active = (
            poly_mom > 0  # price still rising
            and ind_support >= 2  # indicators support
            and gain_from_entry >= 0.15  # meaningful profit
        )

        # Dynamic trailing stop — wider during spikes OR when all indicators still support
        # 3 tiers: spike (momentum+indicators), strong hold (indicators only), normal, against
        strong_hold = ind_support >= 3 and not spike_active  # all indicators align, just no momentum yet
        if gain_from_entry >= 0.40:
            trailing_sl_pct = 0.15 if spike_active else 0.12 if strong_hold else 0.08 if ind_support >= 1 else 0.05
        elif gain_from_entry >= 0.20:
            trailing_sl_pct = 0.20 if spike_active else 0.15 if strong_hold else 0.10 if ind_support >= 1 else 0.05
        elif gain_from_entry >= 0.10:
            trailing_sl_pct = 0.25 if spike_active else 0.20 if strong_hold else 0.12 if ind_support >= 1 else 0.08
        else:
            trailing_sl_pct = 0.30 if ind_support >= 2 else 0.20 if ind_support >= 0 else 0.15
        
        # 🛡️ BREAKEVEN STOP: Once we.ve been +15% up, never let it go red
        # If we hit +15% at any point, never allow P&L to go negative
        if gain_from_entry >= 0.15 and pnl_pct <= 0:
            return {
                'action': 'TRAILING_STOP',
                'direction': direction,
                'entry_price': entry_price,
                'current_price': current_price,
                'pnl_pct': pnl_pct,
                'reason': f'🛡️ Breakeven stop: was +{gain_from_entry:.0%}, now back to {pnl_pct:+.0%} → exit at {current_price*100:.0f}¢ (protected)'
            }
        
        # 💰 STALE SPIKE TP: peaked at +15%+, momentum dead, still in profit → take it
        if gain_from_entry >= 0.15 and pnl_pct > 0 and poly_mom <= 0 and ind_support <= 1:
            # Spike is over (no momentum, indicators fading) — lock the gain
            hold_time = time.time() - self.open_position.get("entry_time", time.time())
            if hold_time >= 10:  # held at least 10s (not a fresh entry)
                return {
                    "action": "TAKE_PROFIT",
                    "direction": direction,
                    "entry_price": entry_price,
                    "current_price": current_price,
                    "pnl_pct": pnl_pct,
                    "reason": f"💰 Stale spike TP: peaked +{gain_from_entry:.0%}, momentum dead → lock +{pnl_pct:.0%} at {current_price*100:.0f}¢"
                }

        if gain_from_entry >= 0.15 and drawdown_from_high <= -trailing_sl_pct:
            locked_gain = (current_price - entry_price) / entry_price
            return {
                'action': 'TRAILING_STOP',
                'direction': direction,
                'entry_price': entry_price,
                'current_price': current_price,
                'pnl_pct': locked_gain,
                'reason': f'📈 Trailing stop: peaked at {highest*100:.0f}¢, dropped {drawdown_from_high:.0%} → exit at {current_price*100:.0f}¢ (locked {locked_gain:+.0%})'
            }
        
        # Hard take profit: dynamic based on indicator support
        # Strong support → hold for bigger gains. Weak → take what you can.
        tp_threshold = 0.40  # Take profit at 40% — lock gains fast
        if pnl_pct >= tp_threshold:
            return {
                'action': 'TAKE_PROFIT',
                'direction': direction,
                'entry_price': entry_price,
                'current_price': current_price,
                'pnl_pct': pnl_pct,
                'reason': f'🚀 Take profit: +{pnl_pct:.0%}'
            }
        
        # FORCED EXIT: never hold until resolution
        ttl = self.get_ttl()
        if ttl < 30 and ttl > 0:
            return {
                'action': 'TIME_EXIT',
                'direction': direction,
                'entry_price': entry_price,
                'current_price': current_price,
                'pnl_pct': pnl_pct,
                'reason': f'Time exit: {ttl}s left — never hold to resolution ({pnl_pct:+.0%})'
            }

        # Stop loss: dynamic based on indicator support
        # Indicators still with us → wider SL (might recover). Against → cut fast.
        if ind_support >= 3:
            sl_threshold = 0.20  # Strong support → max room (tightened)
        elif ind_support >= 1:
            sl_threshold = 0.15  # Some support → moderate room (tightened)
        else:
            sl_threshold = 0.12  # Indicators against → cut fast (tightened)
        
        if pnl_pct <= -sl_threshold:
            return {
                'action': 'STOP_LOSS',
                'direction': direction,
                'entry_price': entry_price,
                'current_price': current_price,
                'pnl_pct': pnl_pct,
                'reason': f'Stop loss: {pnl_pct:.0%} (threshold={sl_threshold:.0%}, ind_support={ind_support}, peak={self._position_peak_pnl:+.0%})'
            }
        
        return None
    
    async def execute_exit(self, exit_signal: dict):
        """Execute an exit (sell) order"""
        if not self.open_position:
            return

        # Store exit detail for analytics (includes thresholds and reason)
        self.open_position['_exit_detail'] = exit_signal.get('reason', '')

        direction = self.open_position['direction']
        size = self.open_position['size']
        entry_price = exit_signal['entry_price']
        exit_price = exit_signal['current_price']
        
        action_emoji = "🟢" if exit_signal['pnl_pct'] > 0 else "🔴"
        action_map = {'TAKE_PROFIT': 'TAKE PROFIT', 'STOP_LOSS': 'STOP LOSS', 'TRAILING_STOP': 'TRAILING STOP'}
        action_text = action_map.get(exit_signal['action'], exit_signal['action'])
        self.reflect(f"{action_emoji} POSITION CLOSED: {action_text}", "yellow bold")
        self.reflect(f"   {direction}: {entry_price*100:.0f}¢ → {exit_price*100:.0f}¢ ({exit_signal['pnl_pct']:+.0%})", "yellow")
        
        exit_success = False
        
        if not self.paper_mode:
            try:
                # === DIRECT CLOB SELL ===
                token_id = self.open_position.get('token_id') if self.open_position else None
                if not token_id:
                    # Fallback: get token from current market
                    token_id = self.up_token if direction == 'UP' else self.down_token
                
                if not token_id:
                    raise Exception("No token ID for sell")
                
                self.reflect(f"   📤 Selling {size:.1f} shares via CLOB...", "cyan")
                result = await asyncio.get_event_loop().run_in_executor(None, self.executor.sell, token_id, size, direction)
                
                if result['success']:
                    exit_success = True
                    # Use WebSocket price immediately (fill data comes later in background)
                    market_exit = self.up_price if direction == 'UP' else self.down_price
                    if market_exit > 0:
                        exit_price = market_exit
                    self.reflect(f"   ✅ SOLD: {result['shares_sold']:.0f} shares @ {exit_price:.2f}", "green")
                    # Fire background verification for accurate fill data + on-chain check
                    self._pending_sell_verification = result.copy()
                    self._pending_sell_token = token_id
                    try:
                        asyncio.get_event_loop().run_in_executor(None, self._background_verify_sell, result, token_id, direction)
                    except:
                        pass
                else:
                    self.reflect(f"   ❌ SELL failed: {result['error']}", "red")
                    fail_count = self.open_position.get('_sell_failures', 0) + 1
                    self.open_position['_sell_failures'] = fail_count
                    if fail_count >= 3:
                        self.reflect(f"   🚨 SELL failed {fail_count}x — position may need manual recovery!", "red bold")
                        self.reflect(f"   🚨 Token: {token_id[:20] if token_id else 'unknown'} | Shares: {size:.1f}", "red")
                        exit_success = True
                        exit_price = (self.up_price if direction == 'UP' else self.down_price) or entry_price
                    else:
                        self.reflect(f"   🔄 Will retry sell on next loop (attempt {fail_count}/3)", "yellow")
                        exit_success = False
            except Exception as e:
                self.reflect(f"❌ Exit error: {str(e)[:120]}", "red")
                self.reflect("   ⚠️ Position may still be open!", "red bold")
                # Log as unknown exit so trade is never silently lost
                try:
                    _err_exit = (self.up_price if direction == 'UP' else self.down_price) or entry_price
                    _err_pnl = (_err_exit - entry_price) * size if entry_price > 0 else 0
                    self.record_trade_history(
                        trade_type='error_exit',
                        direction=direction,
                        entry=entry_price,
                        exit_price=_err_exit,
                        size=size,
                        pnl_usd=_err_pnl,
                        trade_context=(self.open_position or {}).get('trade_context', {})
                    )
                    self.open_position = None
                except Exception:
                    pass
        else:
            # Paper mode: simulate realistic exit delay (150-400ms)
            import random
            exit_delay_ms = random.randint(150, 400)
            await asyncio.sleep(exit_delay_ms / 1000.0)
            # Re-read price after delay (slippage simulation)
            fresh_exit = self.up_price if direction == 'UP' else self.down_price
            if fresh_exit > 0:
                exit_price = fresh_exit
                exit_signal['current_price'] = fresh_exit
                exit_signal['pnl_pct'] = (fresh_exit - entry_price) / entry_price
            exit_success = True  # Paper mode always succeeds
        
        if exit_success:
            # P&L: use real USDC flow when available (most accurate)
            real_revenue = self.open_position.get('real_revenue', 0) if self.open_position else 0
            real_cost = self.open_position.get('cost', 0) if self.open_position else 0
            if real_revenue > 0 and real_cost > 0:
                pnl_usd = real_revenue - real_cost  # True P&L from USDC balances
            else:
                # Fallback: estimate from prices
                def _pm_taker_fee(p, amount):
                    return amount * 0.25 * (p * (1 - p)) ** 2
                entry_fee = _pm_taker_fee(entry_price, entry_price * size)
                exit_fee = _pm_taker_fee(exit_price, exit_price * size)
                gross_pnl = (exit_price - entry_price) * size
                pnl_usd = gross_pnl - entry_fee - exit_fee
            trade_context = self.open_position.get('trade_context', {})
            self.record_trade_history(
                trade_type=exit_signal['action'].lower(),
                direction=direction,
                entry=entry_price,
                exit_price=exit_price,
                size=size,
                pnl_usd=pnl_usd,
                trade_context=trade_context
            )
            
            # Update session stats
            self.total_pnl += pnl_usd
            if pnl_usd > 0:
                self.win_count += 1
            else:
                self.loss_count += 1
        
        # Refetch balance for exact PnL tracking
        if not self.paper_mode:
            try:
                new_bal = self.get_usdc_balance()
                if new_bal > 0:
                    old_bal = self.balance
                    self.balance = new_bal
                    real_pnl = new_bal - old_bal
                    self.reflect(f"   💰 Balance: ${new_bal:.2f} (Δ ${real_pnl:+.2f})", "cyan")
            except Exception as e:
                self.reflect(f"   ⚠️ Balance fetch failed: {str(e)[:40]}", "yellow")
        
        # Dust sweep: sell any leftover shares from this position
        if not self.paper_mode and exit_success:
            try:
                token_id = (self.open_position or {}).get('token_id')
                if token_id:
                    dust = self.executor.get_onchain_balance(token_id)
                    if dust >= 1.0:
                        self.reflect(f"   🧹 Dust sweep: {dust:.1f} shares remaining...", "yellow")
                        dust_result = await asyncio.get_event_loop().run_in_executor(None, self.executor.sell, token_id, dust, "")
                        if dust_result.get('success'):
                            rev = dust_result.get('revenue', 0)
                            self.reflect(f"   🧹 Swept {dust_result['shares_sold']:.0f} shares (${rev:.2f})", "green")
                            # Add revenue to balance
                            self.balance += rev
            except Exception:
                pass  # Don't block exit on dust sweep failure

        # Clear position
        self.open_position = None
        self.save_position_history()
    
    def build_layout(self) -> Layout:
        """Build the terminal layout"""
        layout = Layout()

        layout.split_column(
            Layout(name="header", size=4),   # Combined session + status bar
            Layout(name="main", ratio=1),
            Layout(name="footer", size=3),
        )

        layout["main"].split_row(
            Layout(name="left", ratio=1),
            Layout(name="center", ratio=1),
            Layout(name="right", ratio=1),
        )

        layout["left"].split_column(
            Layout(name="stats", size=15),
            Layout(name="active_trade", size=11),
            Layout(name="history", ratio=1),
        )

        layout["center"].split_column(
            Layout(name="quotes", size=9),
            Layout(name="reflections", ratio=1),
        )

        layout["right"].split_column(
            Layout(name="brain", size=18),
            Layout(name="trades", ratio=1),
        )

        return layout
    
    def render_session(self) -> Panel:
        """Render session bar with market link"""
        text = Text()
        
        # Market title and link
        if self.market_title:
            text.append("📈 ", style="bold")
            text.append(self.market_title, style="bold cyan")
            url = self.get_polymarket_url()
            if url:
                text.append("\n🔗 ", style="dim")
                text.append(url, style="blue underline")
        else:
            text.append("🔍 Searching for market...", style="yellow")
        
        # P&L from actual balance change
        paper_start = self.position_history.get('first_balance', 1000.0)
        start_bal = self.position_history.get('session_start_balance', paper_start)
        if self.paper_mode:
            display_balance = paper_start + self.position_history.get('total_pnl', 0)
        else:
            display_balance = self.balance
        real_pnl = display_balance - start_bal
        pnl_pct = (real_pnl / start_bal * 100) if start_bal > 0 else 0
        pnl_sign = "+" if real_pnl >= 0 else ""
        return Panel(text, title=f"Session #{self.session_id} | 💰 ${display_balance:.2f} ({pnl_sign}{pnl_pct:.1f}%)", border_style="cyan")
    
    def get_next_window_countdown(self):
        """Get seconds until NEXT 15-min window opens"""
        now = datetime.now(timezone.utc)
        minute = (now.minute // 15 + 1) * 15
        if minute >= 60:
            next_window = now.replace(hour=(now.hour + 1) % 24, minute=0, second=0, microsecond=0)
        else:
            next_window = now.replace(minute=minute, second=0, microsecond=0)
        return int((next_window - now).total_seconds())
    
    def get_polymarket_url(self):
        """Get Polymarket URL for current market"""
        if self.current_market:
            return f"https://polymarket.com/event/{self.current_market}"
        return None
    
    def render_header(self) -> Panel:
        """Render combined header: market title + status bar"""
        mode_color = "yellow" if self.paper_mode else "green"
        mode_label = "PAPER" if self.paper_mode else "🔥 LIVE"
        conn_color = "green" if self.connected else "red"

        ttl = self.get_ttl()
        ttl_color = "red bold" if ttl < 60 else "yellow" if ttl < 180 else "green"
        next_ttl = self.get_next_window_countdown()

        # TTL progress bar (10 blocks, drains as window ends)
        ttl_pct = max(0, ttl / (15 * 60))
        filled = int(ttl_pct * 10)
        ttl_bar = "█" * filled + "░" * (10 - filled)

        # Session P&L (trade-by-trade, not balance delta)
        total_pnl = self.position_history.get("total_pnl", 0)
        display_balance = (self.position_history.get("first_balance", 1000.0) + total_pnl) if self.paper_mode else self.balance
        real_pnl = total_pnl
        pnl_sign = "+" if real_pnl >= 0 else ""
        pnl_sign = "+" if real_pnl >= 0 else ""
        pnl_color = "green bold" if real_pnl >= 0 else "red bold"

        text = Text()

        # Row 1: market title + balance
        text.append("📈 ", style="bold")
        if self.market_title:
            text.append(self.market_title, style="bold cyan")
        else:
            text.append("Searching for market...", style="yellow")
        text.append("   💰 ", style="dim")
        text.append(f"${display_balance:.2f}", style="bold white")
        text.append(f" ({pnl_sign}{real_pnl:.2f})", style=pnl_color)
        text.append("\n")

        # Row 2: mode · conn · status · TTL bar · next window
        text.append("● ", style=f"{mode_color} bold")
        text.append(f"{mode_label}  ", style=mode_color)
        text.append("● ", style=conn_color)
        text.append(f"{'CONN' if self.connected else 'DISC'}  ", style=conn_color)
        if self.emergency_stop:
            text.append("🚨 STOPPED  ", style="bold red")
        else:
            text.append("✅ TRADING  ", style="green")
        text.append("⏱ ", style="dim")
        text.append(f"{ttl//60}:{ttl%60:02d}", style=ttl_color)
        text.append(f" [{ttl_bar}]", style=ttl_color)
        text.append("   ⏭ ", style="dim")
        text.append(f"{next_ttl//60}:{next_ttl%60:02d}", style="cyan")
        text.append(" next", style="dim")

        return Panel(text, title=f"🌑 OBLY #{self.session_id}", border_style="cyan bold")
    
    def render_stats(self) -> Panel:
        """Render stats panel"""
        table = Table(box=box.SIMPLE, show_header=False, padding=(0,1))
        table.add_column("Label", style="dim")
        table.add_column("Value", style="bold")
        
        # Reference price (from Polymarket scrape)
        if self.window_start_btc:
            table.add_row("[cyan]Ref Price[/]", f"[bold yellow]${self.window_start_btc:,.2f}[/]")
        else:
            table.add_row("[cyan]Ref Price[/]", "[dim]Loading...[/]")
        
        # Multi-source BTC prices
        table.add_row("[cyan]Binance[/]", f"[bold]${self.binance_price:,.0f}[/]" if self.binance_price else "[dim]---[/]")
        table.add_row("[cyan]Bybit[/]", f"[bold]${self.bybit_price:,.0f}[/]" if self.bybit_price else "[dim]---[/]")
        table.add_row("[cyan]Chainlink[/]", f"[bold]${self.chainlink_price:,.0f}[/]" if self.chainlink_price else "[dim]---[/]")
        if self.price_spread > 0:
            sp_color = "yellow" if self.price_spread > 20 else "dim"
            table.add_row("[dim]Spread[/]", f"[{sp_color}]${self.price_spread:,.0f}[/]")
        
        if self.window_start_btc and self.btc_price:
            diff = self.btc_price - self.window_start_btc
            diff_color = "green" if diff > 0 else "red" if diff < 0 else "dim"
            table.add_row("vs Ref", f"[{diff_color} bold]${diff:+,.0f}[/]")
        
        # Fair Value Gap
        if self.window_start_btc and self.btc_price and self.up_price > 0:
            btc_d = ((self.btc_price - self.window_start_btc) / self.window_start_btc) * 100
            ttl_now = self.get_ttl()
            if ttl_now > 0:
                fv = self.calculate_expected_odds(btc_d, ttl_now)
                gap = abs(self.up_price - fv)
                gap_color = "magenta bold" if gap >= 0.06 else "yellow" if gap >= 0.03 else "dim"
                if fv > self.up_price:
                    side = "UP cheap" if btc_d > 0 else "UP cheap ⚠️"
                else:
                    side = "DN cheap" if btc_d < 0 else "DN cheap ⚠️"
                table.add_row("[dim]FV Gap[/]", f"[{gap_color}]{gap*100:.0f}¢ ({side})[/]")
                # Show active signals status
                edge_mult = getattr(self, '_min_edge_multiplier', 1.0)
                min_lag = 0.06 * max(0.5, min(1.0, ttl_now / 600)) * edge_mult
                tradeable = "✅" if gap >= min_lag else "❌"
                table.add_row("[dim]Signal[/]", f"{tradeable} need {min_lag*100:.0f}¢ lag ({edge_mult:.1f}x)")
            
            # Liquidity & volatility status
            liq_icon = "✅" if self.liquidity_ok else "🚫"
            vol_icon = "✅" if self.volatility_ok else "🚫"
            table.add_row("[dim]Poly Sprd[/]", f"{liq_icon} {self.poly_spread:.0f}¢ (max 5¢)")
            table.add_row("[dim]BTC Vol5m[/]", f"{vol_icon} {self.btc_volatility_5m:.3f}% (0.005-1.0%)")
        
        # Momentum
        mom_10s = self.get_momentum(10)
        mom_30s = self.get_momentum(30)
        mom_color = "green" if mom_10s > 0.05 else "red" if mom_10s < -0.05 else "dim"
        table.add_row("Mom", f"[{mom_color}]{mom_10s:+.2f}%[/]")
        
        # BTC Price Sparkline (last 60 samples)
        if len(self.btc_prices) > 5:
            spark = self.sparkline(list(self.btc_prices)[-60:], width=20)
            spark_color = "green" if mom_10s > 0 else "red" if mom_10s < 0 else "cyan"
            table.add_row("[dim]Chart[/]", f"[{spark_color}]{spark}[/]")
        
        table.add_row("", "")

        # === POLYMARKET - Visual UP/DOWN bar ===
        up_now = self.up_price or 0
        down_now = self.down_price or 0

        if up_now > 0 and down_now > 0:
            bar_width = 12
            up_pct = up_now / (up_now + down_now)
            up_blocks = max(1, int(up_pct * bar_width))
            dn_blocks = max(1, bar_width - up_blocks)
            up_bar = "█" * up_blocks
            dn_bar = "█" * dn_blocks
            up_label = f"{up_now*100:.0f}¢"
            dn_label = f"{down_now*100:.0f}¢"
            bar_text = Text()
            bar_text.append(f"{up_label} ", style="green bold")
            bar_text.append(up_bar, style="green")
            bar_text.append(dn_bar, style="red")
            bar_text.append(f" {dn_label}", style="red bold")
            table.add_row("[dim]Poly[/]", bar_text)
        elif up_now > 0:
            table.add_row("[dim]Poly[/]", f"[dim]UP {up_now*100:.0f}¢[/]")

        # Volume
        vol_color = "green bold" if self.volume_spike else "dim"
        vol_text = f"[{vol_color}]{self.current_volume:,.0f}[/]"
        if self.avg_volume > 0:
            vol_text += f" ([{vol_color}]{self.current_volume/self.avg_volume:.1f}x[/])"
        table.add_row("[dim]Vol[/]", vol_text)

        return Panel(table, title="📊 Stats", border_style="blue")
    
    def render_market(self) -> Panel:
        """Render market info"""
        table = Table(box=box.SIMPLE, show_header=False, padding=(0,1))
        table.add_column("Label", style="dim")
        table.add_column("Value")
        
        # Market info
        table.add_row("Market", self.market_title or "Searching...")
        table.add_row("UP Token", f"[dim]{(self.up_token or 'N/A')[:16]}...[/]" if self.up_token else "N/A")
        table.add_row("DOWN Token", f"[dim]{(self.down_token or 'N/A')[:16]}...[/]" if self.down_token else "N/A")
        
        table.add_row("", "")  # Spacer
        
        # Config
        table.add_row("Max Position", f"${self.config['max_position_usd']}")
        table.add_row("Min Momentum", f"{self.config['min_momentum_pct']}%")
        
        return Panel(table, title="⚙️ Market & Config", border_style="cyan")
    
    def render_quotes(self) -> Panel:
        """Live market quotes — UP/DOWN prices, BTC, window ref, TTL."""
        up   = self.up_price
        dn   = self.down_price
        su   = self.window_start_up   or up
        sd   = self.window_start_down or dn
        btc  = self.btc_price
        ref  = self.window_start_btc  or btc
        ttl  = self.get_ttl()
        sprd = self.poly_spread

        def price_bar(p, lo=0.0, hi=1.0, width=10):
            filled = int(max(0, min(1, (p - lo) / (hi - lo))) * width) if hi > lo else 5
            return "█" * filled + "░" * (width - filled)

        def delta_str(cur, start):
            if start <= 0: return ""
            d = (cur - start) * 100
            pct = (cur - start) / start * 100
            arrow = "▲" if d >= 0 else "▼"
            col = "green" if d >= 0 else "red"
            return f"[{col}]{arrow}{abs(d):.0f}¢ ({pct:+.1f}%)[/{col}]"

        def ttl_bar(t, total=900, width=12):
            filled = int(max(0, min(1, t / total)) * width)
            col = "green" if t > 300 else "yellow" if t > 60 else "red"
            m, s = divmod(t, 60)
            return f"[{col}]{'█'*filled}{'░'*(width-filled)}[/{col}] [{col}]{m}m{s:02d}s[/{col}]"

        btc_delta = ((btc - ref) / ref * 100) if ref > 0 else 0
        btc_col = "green" if btc_delta >= 0 else "red"

        table = Table(box=None, show_header=False, padding=(0, 1), expand=True)
        table.add_column("L", style="dim", width=4)
        table.add_column("Bar", width=12)
        table.add_column("Price", width=6)
        table.add_column("Δ Open", ratio=1)

        up_col = "green" if up >= su else "red"
        dn_col = "green" if dn <= sd else "red"

        table.add_row(
            "[green bold]UP[/]",
            f"[green]{price_bar(up)}[/]",
            f"[{up_col} bold]{up*100:.0f}¢[/{up_col} bold]",
            delta_str(up, su) if su > 0 else "[dim]—[/]",
        )
        table.add_row(
            "[red bold]DN[/]",
            f"[red]{price_bar(dn)}[/]",
            f"[{dn_col} bold]{dn*100:.0f}¢[/{dn_col} bold]",
            delta_str(dn, sd) if sd > 0 else "[dim]—[/]",
        )
        table.add_row("", "", "", "")  # spacer
        table.add_row(
            "[yellow]BTC[/]",
            f"[yellow]${btc:,.0f}[/]",
            f"[{btc_col}]{btc_delta:+.2f}%[/{btc_col}]",
            f"[dim]ref ${ref:,.0f}  sprd {sprd:.0f}¢[/]",
        )
        table.add_row(
            "[dim]TTL[/]",
            ttl_bar(ttl) if ttl > 0 else "[dim]—[/]",
            "", "",
        )

        # WS freshness indicator
        ws_age = time.time() - getattr(self, "_last_ws_price_change", 0)
        if ws_age < 2:
            ws_label = "[green]WS live[/]"
        elif ws_age < 10:
            ws_label = f"[yellow]WS {ws_age:.0f}s ago[/]"
        else:
            ws_label = f"[red]WS {ws_age:.0f}s stale![/]"
        table.add_row("", ws_label, "", "")
        return Panel(table, title="📊 Live Quotes", border_style="blue")

    def render_reflections(self) -> Panel:
        """Render reflections/thinking log"""
        text = Text()
        for ts, msg, style in list(self.reflections)[-15:]:
            text.append(ts, style="dim")
            text.append(" ")
            text.append(msg, style=style)
            text.append("\n")
        
        if not self.reflections:
            text.append("Waiting for data...", style="dim")
            
        return Panel(text, title="🧠 Reflections", border_style="magenta")
    
    def render_trades(self) -> Panel:
        """Render completed trades with P&L"""
        trades = self.position_history.get('trades', [])
        
        if not trades:
            return Panel("[dim]No completed trades yet[/]", title="💰 Completed Trades", border_style="green")
        
        table = Table(box=box.SIMPLE, show_header=True, padding=(0,0))
        table.add_column("Time", style="dim", width=5)
        table.add_column("Dir", width=3)
        table.add_column("Entry", width=4)
        table.add_column("Exit", width=4)
        table.add_column("P&L", width=6)
        table.add_column("%", width=5)
        
        for trade in reversed(trades):
            ts = trade.get('timestamp', '')
            time_str = ts[11:16] if len(ts) > 16 else ''  # HH:MM
            direction = trade.get('direction', '?')
            entry = trade.get('entry_price', 0)
            exit_p = trade.get('exit_price', 0)
            pnl = trade.get('pnl_usd', 0)
            trade_type = trade.get('type', '?')[:2].upper()  # TP, SL, etc
            
            # Calculate % P&L from real dollar P&L / cost (not from prices which may be wrong)
            cost = entry * trade.get('size', 0)
            pnl_pct = (pnl / cost * 100) if cost > 0 else ((exit_p - entry) / entry * 100 if entry > 0 else 0)
            
            dir_color = "green" if direction == "UP" else "red"
            pnl_color = "green bold" if pnl > 0 else "red bold"
            pct_color = "green" if pnl_pct > 0 else "red"
            
            table.add_row(
                time_str,
                f"[{dir_color}]{direction[:2]}[/]",
                f"{entry*100:.0f}¢",
                f"{exit_p*100:.0f}¢",
                f"[{pnl_color}]${pnl:+.2f}[/]",
                f"[{pct_color}]{pnl_pct:+.0f}%[/]",
            )
        
        return Panel(table, title="💰 Completed Trades", border_style="green")
    
    def render_brain(self) -> Panel:
        """Render Binance indicators panel with signal score bar"""
        ind = self.indicators

        table = Table(box=box.SIMPLE, show_header=False, padding=(0,1))
        table.add_column("Label", style="dim")
        table.add_column("Value")

        # ── SIGNAL SCORE BAR ─────────────────────────────────────────
        min_needed = 2

        def score_bar(score: int, max_s: int = 10) -> str:
            filled = min(max(score, 0), max_s)
            return "▓" * filled + "░" * (max_s - filled)

        up_s = self.up_score
        dn_s = self.dn_score
        up_col = "green bold" if up_s >= min_needed else "dim"
        dn_col = "red bold" if dn_s >= min_needed else "dim"
        table.add_row(
            f"[{up_col}]UP[/]",
            f"[{up_col}]{score_bar(up_s)} {up_s}/{min_needed}[/]",
        )
        table.add_row(
            f"[{dn_col}]DN[/]",
            f"[{dn_col}]{score_bar(dn_s)} {dn_s}/{min_needed}[/]",
        )
        table.add_row("", "")

        # ── TREND ────────────────────────────────────────────────────
        trend_color = "green bold" if ind.trend_score >= 2 else "red bold" if ind.trend_score <= -2 else "yellow"
        trend_emoji = "🟢" if ind.trend_score >= 2 else "🔴" if ind.trend_score <= -2 else "⚪"
        table.add_row("Trend", f"[{trend_color}]{trend_emoji} {ind.trend_label} ({ind.trend_score:+d})[/]")

        # ── OBI ──────────────────────────────────────────────────────
        obi_emoji = "🟢" if ind.obi > 0.10 else "🔴" if ind.obi < -0.10 else "⚪"
        obi_color = "green" if ind.obi > 0.10 else "red" if ind.obi < -0.10 else "dim"
        table.add_row("OBI", f"[{obi_color}]{obi_emoji} {ind.obi:+.2f}[/]")

        # ── CVD ──────────────────────────────────────────────────────
        for label, val in [("CVD 1m", ind.cvd_1m), ("CVD 3m", ind.cvd_3m), ("CVD 5m", ind.cvd_5m)]:
            cvd_color = "green" if val > 0 else "red" if val < 0 else "dim"
            cvd_emoji = "📈" if val > 0 else "📉" if val < 0 else "➖"
            table.add_row(label, f"[{cvd_color}]{cvd_emoji} ${val/1000:+.0f}K[/]")

        # ── RSI ──────────────────────────────────────────────────────
        if ind.rsi is not None:
            rsi_color = "red bold" if ind.rsi > 70 else "green bold" if ind.rsi < 30 else "dim"
            rsi_label = " OB" if ind.rsi > 70 else " OS" if ind.rsi < 30 else ""
            table.add_row("RSI(14)", f"[{rsi_color}]{ind.rsi:.1f}{rsi_label}[/]")
        else:
            table.add_row("RSI(14)", "[dim]loading...[/]")

        # ── EMAs ─────────────────────────────────────────────────────
        if ind.ema_fast and ind.ema_slow:
            ema_cross = "🟢 BULL" if ind.ema_fast > ind.ema_slow else "🔴 BEAR"
            ema_color = "green" if ind.ema_fast > ind.ema_slow else "red"
            table.add_row("EMA 5/20", f"[{ema_color}]{ema_cross}[/]")

        # ── VWAP ─────────────────────────────────────────────────────
        if ind.vwap and ind.mid:
            vwap_pos = "above" if ind.mid > ind.vwap else "below"
            vwap_color = "green" if ind.mid > ind.vwap else "red"
            table.add_row("VWAP", f"[{vwap_color}]${ind.vwap:,.0f} ({vwap_pos})[/]")

        table.add_row("", "")

        # ── SESSION ──────────────────────────────────────────────────
        table.add_row("[dim]Edge[/]", f"[dim]{self._min_edge_multiplier:.1f}x[/]")
        table.add_row("[dim]Session[/]", f"[dim]${self.total_pnl:+.2f} {self.win_count}W/{self.loss_count}L[/]")

        return Panel(table, title="📡 Indicators", border_style="magenta")
    
    def render_history(self) -> Panel:
        """Render position history and P&L tracker"""
    def render_active_trade(self) -> Panel:
        """Render active/open trade prominently"""
        if not self.open_position:
            return Panel("[dim]No active trade[/]", title="🔥 ACTIVE TRADE", border_style="dim")
        
        direction = self.open_position['direction']
        entry = self.open_position['entry_price']
        size = self.open_position.get('size', 0)
        current = self.up_price if direction == 'UP' else self.down_price
        
        # Calculate P&L
        pnl_pct = ((current - entry) / entry * 100) if entry > 0 else 0
        pnl_usd = (current - entry) * size
        
        # Colors
        dir_color = "green" if direction == 'UP' else "red"
        pnl_color = "green bold" if pnl_pct >= 0 else "red bold"
        
        table = Table(box=box.SIMPLE, show_header=False, padding=(0,0))
        table.add_column("L", style="dim", width=8)
        table.add_column("V", style="bold")

        # Position value
        entry_value = entry * size
        current_value = current * size

        table.add_row("Side", f"[{dir_color} bold]{direction}[/] x{size}")
        table.add_row("Entry", f"[yellow]{entry*100:.0f}¢[/] (${entry_value:.2f})")
        table.add_row("Now", f"[bold]{current*100:.0f}¢[/] (${current_value:.2f})")
        table.add_row("P&L", f"[{pnl_color}]{pnl_pct:+.0f}% (${pnl_usd:+.2f})[/]")

        # Trailing stop status (uses same logic as check_exit_conditions)
        highest = self.open_position.get('highest_price', entry)
        gain_from_entry = (highest - entry) / entry if entry > 0 else 0
        trailing_active = gain_from_entry >= 0.10

        if trailing_active:
            trail_pct = 0.10 if gain_from_entry >= 0.20 else 0.12
            trail_sl_price = highest * (1 - trail_pct)
            table.add_row("[dim]Peak[/]", f"[cyan]{highest*100:.0f}¢[/] ([cyan]{gain_from_entry:+.0%}[/])")
            table.add_row("[dim]Trail SL[/]", f"[yellow]{trail_sl_price*100:.0f}¢[/] (-{trail_pct:.0%})")
        else:
            # Show actual TP/SL thresholds from config
            sl_pct = getattr(self, 'stop_loss_pct', 0.35)
            tp_pct = 0.44  # Default tp_threshold
            tp_price = entry * (1 + tp_pct)
            sl_price = entry * (1 - sl_pct)
            table.add_row("[dim]TP @[/]", f"[green]{tp_price*100:.0f}¢[/] (+{tp_pct:.0%})")
            table.add_row("[dim]SL @[/]", f"[red]{sl_price*100:.0f}¢[/] (-{sl_pct:.0%})")

        # Time in trade
        entry_time = self.open_position.get('entry_time', time.time())
        elapsed_s = int(time.time() - entry_time)
        m, s = divmod(elapsed_s, 60)
        table.add_row("[dim]Open[/]", f"[dim]{m}m{s:02d}s[/]")

        border = "green" if pnl_pct >= 0 else "red"
        return Panel(table, title="🔥 ACTIVE TRADE", border_style=border)
    
    def render_history(self) -> Panel:
        """Render position history and P&L tracker"""
        table = Table(box=box.SIMPLE, show_header=False, padding=(0,1))
        table.add_column("Label", style="dim", width=10)
        table.add_column("Value", style="bold")
        
        _default_bal = 1000.0 if self.paper_mode else self.balance
        first_balance = self.position_history.get('first_balance', _default_bal)
        if 'first_balance' not in self.position_history:
            self.position_history['first_balance'] = _default_bal
            self.save_position_history()
        
        total_pnl = self.position_history.get('total_pnl', 0)
        fees_paid = self.position_history.get('fees_paid', 0)
        wins = self.position_history.get('wins', 0)
        losses = self.position_history.get('losses', 0)
        total_trades = wins + losses
        win_rate = (wins / total_trades * 100) if total_trades > 0 else 0
        
        session_start_bal = self.position_history.get('session_start_balance', first_balance)
        
        if self.paper_mode:
            current_bal = first_balance + total_pnl
        else:
            current_bal = self.balance
        real_pnl = total_pnl  # Always use trade-by-trade P&L (balance delta includes deposits/withdrawals)
        
        pnl_color = "green bold" if real_pnl >= 0 else "red bold"
        pnl_pct = (real_pnl / session_start_bal * 100) if session_start_bal > 0 else 0
        
        table.add_row("[cyan]Start[/]", f"${session_start_bal:.2f}")
        table.add_row("[cyan]Now[/]", f"[bold]${current_bal:.2f}[/]")
        table.add_row("[cyan]P&L[/]", f"[{pnl_color}]${real_pnl:+.2f} ({pnl_pct:+.1f}%)[/]")
        table.add_row("[cyan]W/L[/]", f"[green]{wins}[/]/[red]{losses}[/] ({win_rate:.0f}%)")
        table.add_row("[dim]Fees[/]", f"[dim]${fees_paid:.2f}[/]")
        
        # Elapsed time
        elapsed = time.time() - self._session_start_time
        h, rem = divmod(int(elapsed), 3600)
        m, s = divmod(rem, 60)
        elapsed_str = f"{h}h {m:02d}m" if h > 0 else f"{m}m {s:02d}s"
        table.add_row("[dim]Elapsed[/]", f"[dim]{elapsed_str}[/]")
        
        table.add_row("", "")
        table.add_row("[dim]─ Recent ─[/]", "")
        
        # Recent trades (last 5)
        trades = self.position_history.get('trades', [])[-5:]
        for t in reversed(trades):
            ts = t.get('timestamp', '')[-8:-3] if t.get('timestamp') else ''  # HH:MM
            direction = t.get('direction', '?')
            pnl = t.get('pnl_usd', 0)
            trade_type = t.get('type', '?')[:2].upper()
            
            dir_icon = "🟢" if direction == "UP" else "🔴"
            pnl_color = "green" if pnl >= 0 else "red"
            table.add_row(f"{dir_icon} {trade_type}", f"[{pnl_color}]${pnl:+.2f}[/]")
        
        if not trades:
            table.add_row("[dim]No trades yet[/]", "")
        
        return Panel(table, title=f"📜 Session #{self.session_id}", border_style="yellow")
    
    def render_footer(self) -> Panel:
        """Render footer with session stats"""
        win_rate = (self.win_count / (self.win_count + self.loss_count) * 100) if (self.win_count + self.loss_count) > 0 else 0
        pnl_color = "green bold" if self.total_pnl >= 0 else "red bold"

        elapsed = time.time() - self._session_start_time
        h, rem = divmod(int(elapsed), 3600)
        m, s = divmod(rem, 60)
        elapsed_str = f"{h}h{m:02d}m" if h > 0 else f"{m}m{s:02d}s"

        footer = Text()
        footer.append("P&L ", style="dim")
        footer.append(f"${self.total_pnl:+.2f}", style=pnl_color)
        footer.append(f"  │  Trades {self.win_count + self.loss_count}  │  WR {win_rate:.0f}%  │  ⏱ {elapsed_str}", style="dim")
        footer.append("  │  Ctrl+C to exit", style="dim")

        return Panel(footer)
    
    def render(self) -> Layout:
        """Render full layout"""
        layout = self.build_layout()

        layout["header"].update(self.render_header())
        layout["stats"].update(self.render_stats())
        layout["active_trade"].update(self.render_active_trade())
        layout["history"].update(self.render_history())
        layout["quotes"].update(self.render_quotes())
        layout["reflections"].update(self.render_reflections())
        layout["brain"].update(self.render_brain())
        layout["trades"].update(self.render_trades())
        layout["footer"].update(self.render_footer())

        return layout
    
    def fetch_coinbase_price(self) -> float | None:
        """Fetch BTC price from Coinbase (matches Polymarket/Chainlink better)"""
        try:
            resp = requests.get("https://api.coinbase.com/v2/prices/BTC-USD/spot", timeout=3)
            if resp.ok:
                return float(resp.json()["data"]["amount"])
        except:
            pass
        return None
    
    async def coinbase_price_loop(self):
        """Poll Chainlink on-chain oracle for BTC price (same source as Polymarket resolution)"""
        self.reflect("🔌 Starting Chainlink price feed (on-chain oracle)...", "cyan")
        
        last_chainlink_ts = 0
        
        while self.running:
            try:
                price, updated_ts = get_chainlink_btc()
                if price and price > 0:
                    self.chainlink_price = price
                    self.btc_price = price
                    self.btc_prices.append(price)
                    self.price_timestamps.append(time.time())
                    self.connected = True
                    
                    # Log when Chainlink updates (new round)
                    if updated_ts and updated_ts != last_chainlink_ts:
                        last_chainlink_ts = updated_ts
                else:
                    # Fallback to Coinbase if Chainlink fails
                    fallback = self.fetch_coinbase_price()
                    if fallback:
                        self.btc_price = fallback
                        self.btc_prices.append(fallback)
                        self.price_timestamps.append(time.time())
                        self.connected = True
                    else:
                        self.connected = False
                    
            except Exception as e:
                self.connected = False
                self.reflect(f"❌ Price feed error: {e}", "red")
            
            await asyncio.sleep(10)  # Chainlink as backup only — Binance WS is primary tick source
    
    async def binance_ws(self):
        """Connect to Binance WebSocket for volume data only"""
        uri = "wss://stream.binance.com:9443/ws/btcusdt@trade"
        
        while self.running:
            try:
                async with websockets.connect(uri) as ws:
                    async for msg in ws:
                        if not self.running:
                            break
                        
                        data = json.loads(msg)
                        trade_price = float(data['p'])
                        vol = float(data['q']) * trade_price
                        
                        # Update BTC price tick-by-tick from Binance
                        self.binance_price = trade_price
                        self.btc_price = trade_price
                        self.btc_prices.append(trade_price)
                        self.price_timestamps.append(time.time())
                        self.connected = True
                        
                        # Calculate spread across sources
                        sources = [p for p in [self.binance_price, self.bybit_price, self.chainlink_price] if p > 0]
                        if len(sources) >= 2:
                            self.price_spread = max(sources) - min(sources)
                        
                        self.current_volume = vol
                        self.volumes.append(vol)
                        if len(self.volumes) > 10:
                            self.avg_volume = sum(list(self.volumes)[:-1]) / (len(self.volumes) - 1)
                        
            except Exception as e:
                await asyncio.sleep(5)
    
    async def bybit_ws(self):
        """Connect to Bybit WebSocket for cross-exchange price"""
        uri = "wss://stream.bybit.com/v5/public/spot"
        
        while self.running:
            try:
                async with websockets.connect(uri) as ws:
                    await ws.send(json.dumps({
                        "op": "subscribe",
                        "args": ["tickers.BTCUSDT"]
                    }))
                    async for msg in ws:
                        if not self.running:
                            break
                        data = json.loads(msg)
                        if data.get("topic") == "tickers.BTCUSDT":
                            d = data.get("data", {})
                            lp = d.get("lastPrice")
                            if lp:
                                self.bybit_price = float(lp)
            except Exception as e:
                await asyncio.sleep(5)

    async def trading_loop(self):
        """Main trading logic loop"""
        last_market_refresh = 0
        last_price_update = 0
        
        while self.running:
            try:
                now = time.time()
                
                # Refresh market - fast refresh near window end
                ttl = self.get_ttl()
                refresh_interval = 60  # Normal: every 60s
                if ttl <= 0:
                    refresh_interval = 2  # Window ended: refresh every 2s to catch new one
                elif ttl <= 30:
                    refresh_interval = 5  # Last 30s: refresh every 5s
                elif ttl <= 60:
                    refresh_interval = 10  # Last minute: refresh every 10s
                
                if now - last_market_refresh > refresh_interval or not self.up_token:
                    if self.refresh_polymarket():
                        self.reflect(f"📈 Market: {self.market_title}", "cyan")
                    last_market_refresh = now
                
                # Update Polymarket prices every second
                if now - last_price_update >= 1:
                    self.update_poly_prices()
                    last_price_update = now
                    
                    # Log data for analysis (every 5 seconds to avoid spam)
                    if int(now) % 5 == 0 and self.btc_price > 0 and self.window_start_btc:
                        try:
                            logger = get_logger()
                            logger.log_tick({
                                "window_ts": self.window_start_ts,
                                "ref_price": self.window_start_btc,
                                "btc_price": self.btc_price,
                                "btc_vs_ref": self.btc_price - self.window_start_btc,
                                "btc_vs_ref_pct": ((self.btc_price - self.window_start_btc) / self.window_start_btc) * 100,
                                "up_price": self.up_price,
                                "down_price": self.down_price,
                                "ttl": self.get_ttl(),
                                "mom_10s": self.get_momentum(10),
                                "mom_30s": self.get_momentum(30),
                            })
                        except Exception as e:
                            pass  # Don't crash on logging errors
                
                # Log tick data for strategy review
                self._log_tick()
                
                # Update balance periodically (only when no position — money is on position during trades)
                if int(now) % 30 == 0 and not self.open_position:
                    self.balance = self.get_usdc_balance()
                
                # Check for exit conditions first (if we have an open position)
                if self.open_position:
                    exit_signal = self.check_exit_conditions()
                    if exit_signal:
                        await self.execute_exit(exit_signal)
                
                # 🚨 Check emergency cooldown
                if self.check_emergency_cooldown():
                    # Still stopped - waiting for Obly agent to review and resume
                    if int(now) % 30 == 0:  # Only log every 30s to avoid spam
                        self.reflect("⏸️ Emergency STOP — awaiting strategy review", "yellow")
                    await asyncio.sleep(1)
                    continue
                
                # Analyze and maybe open new trade (only if no open position)
                # 🧠 SMART RE-ENTRY: Quality filters + anti-cascade.
                if not self.open_position and not self.emergency_stop and self.btc_price > 0 and len(self.btc_prices) > 10:
                    signal = self.analyze_signals()
                    if signal:
                        # ANTI-CASCADE: 10s same-dir block after loss, STRONG overrides
                        loss_dir = getattr(self, '_last_loss_direction', None)
                        loss_time = getattr(self, '_last_loss_time', 0)
                        score = signal.get('confidence', 0)
                        cascade_blocked = (loss_dir and signal['direction'] == loss_dir and (time.time() - loss_time) < 10 and score < 6)
                        # TP cooldown: 20s same-dir block after win (spike is over)
                        tp_dir = getattr(self, '_tp_cooldown_dir', None)
                        tp_until = getattr(self, '_tp_cooldown_until', 0)
                        tp_blocked = (tp_dir and signal['direction'] == tp_dir and time.time() < tp_until)
                        if cascade_blocked:
                            self._log_signal(signal, 'cascade_blocked', f'same dir as loss {loss_dir}, {time.time()-loss_time:.0f}s ago')
                        elif tp_blocked:
                            self._log_signal(signal, 'tp_blocked', f'same dir as TP {tp_dir}, {tp_until-time.time():.0f}s left')
                        else:
                            self._log_signal(signal, 'traded')
                            await self.execute_trade(signal)
                
            except Exception as e:
                self.reflect(f"❌ Error: {e}", "red")
            
            await asyncio.sleep(1)
    
    async def run(self):
        """Main run loop"""
        # Save previous session and reset for fresh start
        old_trades = self.position_history.get('trades', [])
        if old_trades:
            self.save_session()  # Archive previous session
            self.position_history = {'trades': [], 'total_pnl': 0, 'wins': 0, 'losses': 0, 'fees_paid': 0, 'open_position': None}
            self.save_position_history()
            self.session_id = self._get_next_session_id()  # Get new ID after save
            self.reflect(f"📦 Previous session archived. Starting fresh #{self.session_id}", "cyan")
        
        # Initial balance — always fetch fresh from RPC
        self.balance = self.get_usdc_balance()
        self.starting_balance = self.balance
        if self.paper_mode:
            session_start_bal = self.position_history.get('first_balance', 1000.0)
        else:
            session_start_bal = self.balance
            self.position_history['first_balance'] = self.balance
        self.position_history['session_start_balance'] = session_start_bal
        self.save_position_history()
        
        if self.paper_mode:
            self.reflect(f"💰 Session #{self.session_id} | Paper balance: ${paper_start:.2f}", "green")
        else:
            self.reflect(f"💰 Session #{self.session_id} | Starting balance: ${self.balance:.2f}", "green")
        
        # Initialize clients
        try:
            self.client = get_clob_client()
            self.reflect("✅ CLOB client ready (price feeds)", "green")
        except Exception as e:
            self.reflect(f"⚠️ CLOB client error (non-critical): {e}", "yellow")
        
        # Verify CLOB executor
        try:
            usdc_bal = self.executor.get_usdc_balance()
            self.reflect(f"✅ CLOB executor ready (${usdc_bal:.2f} USDC)", "green")
        except Exception as e:
            self.reflect(f"❌ CLOB executor error: {e}", "red")
        
        # Initialize current window with reference price
        current_ts = self.get_15m_timestamp(0)
        slug = f'btc-updown-15m-{current_ts}'
        self.window_start_ts = current_ts
        
        # Fast startup: get Binance ref immediately, upgrade to Polymarket in background
        now = datetime.now(timezone.utc)
        ref_price = self.fetch_polymarket_reference(slug)
        if ref_price:
            self.window_start_btc = ref_price
            self.reflect(f"✅ Startup ref: ${ref_price:,.2f} (source: {getattr(self, '_ref_source', '?')})", "green bold")
            # If we got Binance but not Polymarket, set up background polling
            if getattr(self, '_needs_poly_ref', False):
                self._ref_fetch_after = time.time() + 5
                self._ref_fetch_attempts = 0
        else:
            # Rare: both failed. Poll until we get something.
            attempt = 0
            while not ref_price:
                attempt += 1
                # waiting silently for ref price
                await asyncio.sleep(5)
                ref_price = self.fetch_polymarket_reference(slug)
            self.window_start_btc = ref_price
            self.reflect(f"✅ Startup ref: ${ref_price:,.2f} (attempt {attempt})", "green bold")
        self.refresh_polymarket()  # Get tokens for current market
        
        # Start background tasks
        coinbase_task = asyncio.create_task(self.coinbase_price_loop())  # Primary price source
        ws_task = asyncio.create_task(self.binance_ws())  # Volume data only
        bybit_task = asyncio.create_task(self.bybit_ws())  # Cross-exchange price
        trade_task = asyncio.create_task(self.trading_loop())
        
        # Run UI
        with Live(self.render(), refresh_per_second=10, screen=True) as live:
            try:
                while self.running:
                    live.update(self.render())
                    await asyncio.sleep(0.1)
            except KeyboardInterrupt:
                self.running = False
                self.save_session()
                self.reflect(f"👋 Session #{self.session_id} saved. Shutting down...", "yellow")
        
        # Cleanup
        ws_task.cancel()
        trade_task.cancel()


def main():
    console.print("[bold magenta]🌑 OBLY TRADER[/] - Terminal UI")
    console.print("[dim]Starting...[/]\n")
    
    ui = OblyTerminalUI()
    asyncio.run(ui.run())


if __name__ == "__main__":
    main()
