"""
🧠 OBLY BRAIN - Self-Learning Trading Intelligence
Optimizes: Speed → Volume Spike Detection → Profitability
"""
import json
import time
import statistics
from datetime import datetime, timezone, timedelta
from pathlib import Path
from collections import defaultdict
import requests

TRADER_DIR = Path(__file__).parent
CONFIG_FILE = TRADER_DIR / 'config.json'
JOURNAL_FILE = TRADER_DIR / 'trade_journal.json'
BRAIN_FILE = TRADER_DIR / 'brain_state.json'
LEARNINGS_FILE = TRADER_DIR / 'learnings.json'


class OblyBrain:
    """
    Self-learning trading brain that optimizes:
    1. Execution Speed (latency tracking)
    2. Volume Spike Detection (pattern recognition)
    3. Entry/Exit Timing (window optimization)
    4. Position Sizing (risk management)
    """
    
    def __init__(self):
        self.config = self.load_json(CONFIG_FILE, self.default_config())
        self.state = self.load_json(BRAIN_FILE, self.default_state())
        self.journal = self.load_json(JOURNAL_FILE, {'trades': [], 'stats': {}})
        
    def default_config(self):
        return {
            "mode": "paper",
            "max_position_usd": 10,
            "min_momentum_pct": 0.10,
            "cooldown_seconds": 90,
            "volume_spike_multiplier": 2.0,
            "require_volume_confirmation": True,
            "min_ttl_seconds": 60,  # Don't trade if <60s left
            "max_ttl_seconds": 800,  # Don't trade too early
            "target_latency_ms": 500,  # Target execution speed
        }
    
    def default_state(self):
        return {
            "version": 2,
            "last_update": None,
            
            # Speed tracking
            "latency": {
                "samples": [],  # Last 100 execution times
                "avg_ms": 0,
                "best_ms": 9999,
                "worst_ms": 0,
            },
            
            # Volume spike patterns
            "volume_patterns": {
                "spike_wins": 0,
                "spike_losses": 0,
                "no_spike_wins": 0,
                "no_spike_losses": 0,
                "optimal_multiplier": 2.0,
                "multiplier_history": [],  # Track what worked
            },
            
            # Momentum patterns
            "momentum_patterns": {
                "ranges": {},  # {"0.10-0.15": {"wins": 5, "losses": 2}}
                "optimal_min": 0.10,
            },
            
            # Timing patterns
            "timing_patterns": {
                "ttl_ranges": {},  # TTL at entry vs outcome
                "hour_performance": {},  # Hour of day vs outcome
            },
            
            # Price action patterns
            "price_patterns": {
                "start_delta_wins": [],  # Delta from window start when winning
                "start_delta_losses": [],  # Delta from window start when losing
            },
            
            # Evolution tracking
            "generations": 0,
            "total_pnl": 0,
            "evolution_log": [],
        }
    
    def load_json(self, path, default):
        try:
            if path.exists():
                with open(path) as f:
                    return json.load(f)
        except: pass
        return default.copy()
    
    def save_json(self, path, data):
        with open(path, 'w') as f:
            json.dump(data, f, indent=2, default=str)
    
    def save_state(self):
        self.state['last_update'] = datetime.now(timezone.utc).isoformat()
        self.save_json(BRAIN_FILE, self.state)
    
    def save_config(self):
        self.save_json(CONFIG_FILE, self.config)
    
    # ================================================================
    # SPEED OPTIMIZATION
    # ================================================================
    
    def record_latency(self, latency_ms: float):
        """Record execution latency for a trade"""
        samples = self.state['latency']['samples']
        samples.append(latency_ms)
        
        # Keep last 100 samples
        if len(samples) > 100:
            samples.pop(0)
        
        # Update stats
        self.state['latency']['avg_ms'] = statistics.mean(samples)
        self.state['latency']['best_ms'] = min(samples)
        self.state['latency']['worst_ms'] = max(samples)
        
        self.save_state()
        
        return {
            'latency_ms': latency_ms,
            'avg_ms': self.state['latency']['avg_ms'],
            'is_fast': latency_ms < self.config['target_latency_ms']
        }
    
    def get_speed_grade(self) -> str:
        """Grade current execution speed"""
        avg = self.state['latency']['avg_ms']
        if avg == 0:
            return "UNKNOWN"
        if avg < 200:
            return "🚀 EXCELLENT"
        if avg < 500:
            return "✅ GOOD"
        if avg < 1000:
            return "⚠️ SLOW"
        return "❌ TOO SLOW"
    
    # ================================================================
    # VOLUME SPIKE LEARNING
    # ================================================================
    
    def record_volume_outcome(self, had_spike: bool, won: bool, volume_ratio: float):
        """Learn from volume spike correlation"""
        vp = self.state['volume_patterns']
        
        if had_spike:
            if won:
                vp['spike_wins'] += 1
            else:
                vp['spike_losses'] += 1
        else:
            if won:
                vp['no_spike_wins'] += 1
            else:
                vp['no_spike_losses'] += 1
        
        # Track multiplier effectiveness
        vp['multiplier_history'].append({
            'ratio': volume_ratio,
            'won': won,
            'timestamp': datetime.now(timezone.utc).isoformat()
        })
        
        # Keep last 200 samples
        if len(vp['multiplier_history']) > 200:
            vp['multiplier_history'].pop(0)
        
        # Recalculate optimal multiplier
        self._optimize_volume_multiplier()
        
        self.save_state()
    
    def _optimize_volume_multiplier(self):
        """Find optimal volume spike multiplier"""
        history = self.state['volume_patterns']['multiplier_history']
        if len(history) < 20:
            return  # Need more data
        
        # Test different thresholds
        best_threshold = 2.0
        best_win_rate = 0
        
        for threshold in [1.5, 1.8, 2.0, 2.2, 2.5, 3.0]:
            trades_above = [h for h in history if h['ratio'] >= threshold]
            if len(trades_above) >= 5:
                wins = len([t for t in trades_above if t['won']])
                win_rate = wins / len(trades_above)
                
                if win_rate > best_win_rate:
                    best_win_rate = win_rate
                    best_threshold = threshold
        
        # Update if significantly better
        current = self.config['volume_spike_multiplier']
        if best_win_rate > 0.55 and best_threshold != current:
            self.state['volume_patterns']['optimal_multiplier'] = best_threshold
            
            # Auto-apply if win rate is good
            if best_win_rate > 0.6:
                self.config['volume_spike_multiplier'] = best_threshold
                self.save_config()
                self._log_evolution('volume_spike_multiplier', current, best_threshold, 
                                   f"Win rate {best_win_rate*100:.0f}% at {best_threshold}x")
    
    def get_volume_stats(self) -> dict:
        """Get volume spike effectiveness stats"""
        vp = self.state['volume_patterns']
        
        spike_total = vp['spike_wins'] + vp['spike_losses']
        no_spike_total = vp['no_spike_wins'] + vp['no_spike_losses']
        
        return {
            'spike_win_rate': vp['spike_wins'] / spike_total if spike_total else 0,
            'no_spike_win_rate': vp['no_spike_wins'] / no_spike_total if no_spike_total else 0,
            'spike_trades': spike_total,
            'no_spike_trades': no_spike_total,
            'optimal_multiplier': vp['optimal_multiplier'],
            'current_multiplier': self.config['volume_spike_multiplier'],
        }
    
    # ================================================================
    # MOMENTUM LEARNING
    # ================================================================
    
    def record_momentum_outcome(self, momentum_pct: float, won: bool):
        """Learn from momentum strength"""
        # Bucket into ranges
        bucket = f"{abs(momentum_pct):.1f}"
        
        ranges = self.state['momentum_patterns']['ranges']
        if bucket not in ranges:
            ranges[bucket] = {'wins': 0, 'losses': 0}
        
        if won:
            ranges[bucket]['wins'] += 1
        else:
            ranges[bucket]['losses'] += 1
        
        # Optimize minimum momentum
        self._optimize_momentum_threshold()
        
        self.save_state()
    
    def _optimize_momentum_threshold(self):
        """Find optimal minimum momentum"""
        ranges = self.state['momentum_patterns']['ranges']
        if len(ranges) < 3:
            return
        
        # Find lowest momentum with good win rate
        best_min = 0.10
        
        for threshold in [0.08, 0.10, 0.12, 0.15, 0.18, 0.20]:
            # Get all trades at or above threshold
            trades_above = {'wins': 0, 'losses': 0}
            for bucket, stats in ranges.items():
                try:
                    if float(bucket) >= threshold:
                        trades_above['wins'] += stats['wins']
                        trades_above['losses'] += stats['losses']
                except:
                    pass
            
            total = trades_above['wins'] + trades_above['losses']
            if total >= 10:
                win_rate = trades_above['wins'] / total
                if win_rate >= 0.55:
                    best_min = threshold
                    break  # Use lowest threshold with good win rate
        
        current = self.config['min_momentum_pct']
        if best_min != current:
            self.state['momentum_patterns']['optimal_min'] = best_min
            
            # Auto-apply
            self.config['min_momentum_pct'] = best_min
            self.save_config()
            self._log_evolution('min_momentum_pct', current, best_min, "Optimized from trade data")
    
    # ================================================================
    # TIMING LEARNING  
    # ================================================================
    
    def record_timing_outcome(self, ttl_seconds: int, hour_utc: int, won: bool):
        """Learn from entry timing"""
        tp = self.state['timing_patterns']
        
        # TTL bucket (300s = 5min buckets)
        ttl_bucket = f"{(ttl_seconds // 300) * 300}-{(ttl_seconds // 300 + 1) * 300}"
        if ttl_bucket not in tp['ttl_ranges']:
            tp['ttl_ranges'][ttl_bucket] = {'wins': 0, 'losses': 0}
        
        if won:
            tp['ttl_ranges'][ttl_bucket]['wins'] += 1
        else:
            tp['ttl_ranges'][ttl_bucket]['losses'] += 1
        
        # Hour tracking
        hour_key = str(hour_utc)
        if hour_key not in tp['hour_performance']:
            tp['hour_performance'][hour_key] = {'wins': 0, 'losses': 0}
        
        if won:
            tp['hour_performance'][hour_key]['wins'] += 1
        else:
            tp['hour_performance'][hour_key]['losses'] += 1
        
        self.save_state()
    
    def get_best_trading_hours(self) -> list:
        """Get hours with best win rates"""
        hp = self.state['timing_patterns']['hour_performance']
        
        good_hours = []
        for hour, stats in hp.items():
            total = stats['wins'] + stats['losses']
            if total >= 5:
                win_rate = stats['wins'] / total
                if win_rate >= 0.55:
                    good_hours.append((int(hour), win_rate, total))
        
        return sorted(good_hours, key=lambda x: -x[1])
    
    # ================================================================
    # PRICE ACTION LEARNING
    # ================================================================
    
    def record_price_action(self, delta_from_start: float, won: bool):
        """Learn from price delta at entry"""
        pp = self.state['price_patterns']
        
        if won:
            pp['start_delta_wins'].append(delta_from_start)
            if len(pp['start_delta_wins']) > 100:
                pp['start_delta_wins'].pop(0)
        else:
            pp['start_delta_losses'].append(delta_from_start)
            if len(pp['start_delta_losses']) > 100:
                pp['start_delta_losses'].pop(0)
        
        self.save_state()
    
    def get_optimal_entry_delta(self) -> dict:
        """Get optimal price delta from window start for entry"""
        pp = self.state['price_patterns']
        
        if len(pp['start_delta_wins']) < 5:
            return {'optimal_delta': None, 'confidence': 'low'}
        
        avg_win_delta = statistics.mean(pp['start_delta_wins'])
        avg_loss_delta = statistics.mean(pp['start_delta_losses']) if pp['start_delta_losses'] else 0
        
        return {
            'avg_win_delta': avg_win_delta,
            'avg_loss_delta': avg_loss_delta,
            'optimal_delta': avg_win_delta,
            'confidence': 'high' if len(pp['start_delta_wins']) > 20 else 'medium'
        }
    
    # ================================================================
    # TRADE RECORDING (UNIFIED)
    # ================================================================
    
    def record_trade(self, trade_data: dict):
        """Record a trade with all learning dimensions"""
        # Add to journal
        self.journal['trades'].append(trade_data)
        self.save_json(JOURNAL_FILE, self.journal)
        
        # Record latency if available
        if 'latency_ms' in trade_data:
            self.record_latency(trade_data['latency_ms'])
    
    def record_outcome(self, trade_id: str, won: bool, pnl: float, 
                       volume_ratio: float = 1.0, had_spike: bool = False,
                       momentum: float = 0, ttl: int = 0, hour: int = 0,
                       delta_from_start: float = 0, signal_type: str = 'unknown',
                       entry_price: float = 0):
        """Record trade outcome and learn from it"""
        
        # Update total P&L
        self.state['total_pnl'] += pnl
        
        # Learn from each dimension
        self.record_volume_outcome(had_spike, won, volume_ratio)
        self.record_momentum_outcome(momentum, won)
        self.record_timing_outcome(ttl, hour, won)
        self.record_price_action(delta_from_start, won)
        
        # Track signal type performance
        signal_perf = self.state.setdefault('signal_performance', {})
        if signal_type not in signal_perf:
            signal_perf[signal_type] = {'wins': 0, 'losses': 0, 'pnl': 0, 'entries': []}
        sp = signal_perf[signal_type]
        sp['wins' if won else 'losses'] += 1
        sp['pnl'] = round(sp['pnl'] + pnl, 2)
        sp['entries'].append({
            'entry': entry_price, 'won': won, 'pnl': round(pnl, 2),
            'ttl': ttl, 'delta': round(delta_from_start, 4), 'mom': round(momentum, 4)
        })
        # Keep last 50 entries per signal type
        if len(sp['entries']) > 50:
            sp['entries'].pop(0)
        
        self.save_state()
        
        return self.get_learning_summary()
    
    # ================================================================
    # EVOLUTION TRACKING
    # ================================================================
    
    def _log_evolution(self, param: str, old_val, new_val, reason: str):
        """Log a parameter evolution"""
        self.state['generations'] += 1
        self.state['evolution_log'].append({
            'generation': self.state['generations'],
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'param': param,
            'old': old_val,
            'new': new_val,
            'reason': reason
        })
        
        # Keep last 50 evolutions
        if len(self.state['evolution_log']) > 50:
            self.state['evolution_log'].pop(0)
        
        self.save_state()
    
    def get_learning_summary(self) -> dict:
        """Get summary of what brain has learned"""
        vol_stats = self.get_volume_stats()
        
        return {
            'generations': self.state['generations'],
            'total_pnl': self.state['total_pnl'],
            'speed': {
                'avg_ms': self.state['latency']['avg_ms'],
                'grade': self.get_speed_grade(),
            },
            'volume': {
                'spike_win_rate': f"{vol_stats['spike_win_rate']*100:.0f}%",
                'optimal_multiplier': vol_stats['optimal_multiplier'],
            },
            'momentum': {
                'optimal_min': self.state['momentum_patterns']['optimal_min'],
            },
            'best_hours': self.get_best_trading_hours()[:3],
            'recent_evolutions': self.state['evolution_log'][-3:],
        }
    
    # ================================================================
    # DECISION SUPPORT
    # ================================================================
    
    def should_trade(self, momentum: float, volume_ratio: float, ttl: int, 
                     hour: int, delta_from_start: float = 0) -> tuple[bool, str]:
        """Brain decides if we should take this trade"""
        reasons = []
        
        # Check momentum threshold
        if abs(momentum) < self.config['min_momentum_pct']:
            return False, f"Momentum {momentum:.2f}% < min {self.config['min_momentum_pct']}%"
        reasons.append(f"✓ Momentum {momentum:+.2f}%")
        
        # Check volume spike
        if self.config.get('require_volume_confirmation', True):
            if volume_ratio < self.config['volume_spike_multiplier']:
                return False, f"Volume {volume_ratio:.1f}x < required {self.config['volume_spike_multiplier']}x"
        reasons.append(f"✓ Volume {volume_ratio:.1f}x spike")
        
        # Check TTL
        if ttl < self.config.get('min_ttl_seconds', 60):
            return False, f"TTL {ttl}s too short"
        if ttl > self.config.get('max_ttl_seconds', 800):
            return False, f"TTL {ttl}s too long (window just started)"
        reasons.append(f"✓ TTL {ttl}s OK")
        
        # Check hour performance (if we have data)
        hp = self.state['timing_patterns']['hour_performance']
        hour_key = str(hour)
        if hour_key in hp:
            total = hp[hour_key]['wins'] + hp[hour_key]['losses']
            if total >= 10:
                win_rate = hp[hour_key]['wins'] / total
                if win_rate < 0.4:
                    return False, f"Hour {hour} has poor history ({win_rate*100:.0f}% win rate)"
        
        return True, " | ".join(reasons)
    
    def get_position_size(self, confidence: float = 1.0) -> float:
        """Calculate position size based on confidence and history"""
        base = self.config['max_position_usd']
        
        # Adjust based on recent performance
        recent_trades = self.journal['trades'][-10:]
        if len(recent_trades) >= 5:
            recent_wins = len([t for t in recent_trades if t.get('outcome') == 'WIN'])
            recent_rate = recent_wins / len(recent_trades)
            
            if recent_rate > 0.7:
                return min(base * 1.5, 50)  # Scale up if winning
            elif recent_rate < 0.3:
                return base * 0.5  # Scale down if losing
        
        return base * confidence


# Singleton instance
_brain = None

def get_brain() -> OblyBrain:
    global _brain
    if _brain is None:
        _brain = OblyBrain()
    return _brain


if __name__ == '__main__':
    brain = get_brain()
    print(json.dumps(brain.get_learning_summary(), indent=2))
