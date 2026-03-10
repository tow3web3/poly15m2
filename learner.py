"""
OBLY LEARNER - Self-improvement system for the trading bot
Analyzes trades, extracts patterns, and updates strategy
"""
import sys
# Removed Windows-specific path

import json
import requests
from datetime import datetime, timezone, timedelta
from pathlib import Path
from collections import defaultdict
import statistics

TRADER_DIR = Path(__file__).parent
JOURNAL_FILE = TRADER_DIR / 'trade_journal.json'
LEARNINGS_FILE = TRADER_DIR / 'learnings.json'
STRATEGY_FILE = TRADER_DIR / 'strategy.md'
CONFIG_FILE = TRADER_DIR / 'config.json'
ANALYSIS_DIR = TRADER_DIR / 'analysis'

class OblyLearner:
    def __init__(self):
        ANALYSIS_DIR.mkdir(exist_ok=True)
        self.journal = self.load_json(JOURNAL_FILE, {'trades': [], 'stats': {}})
        self.learnings = self.load_json(LEARNINGS_FILE, {
            'version': 1,
            'lessons': [],
            'signal_stats': {},
            'time_stats': {},
            'config_history': []
        })
    
    def load_json(self, path, default):
        try:
            if path.exists():
                with open(path) as f:
                    return json.load(f)
        except: pass
        return default
    
    def save_json(self, path, data):
        with open(path, 'w') as f:
            json.dump(data, f, indent=2, default=str)
    
    def log(self, msg):
        ts = datetime.now().strftime('%H:%M:%S')
        print(f'[{ts}] {msg}', flush=True)
    
    # ============================================================
    # OUTCOME TRACKING
    # ============================================================
    
    def resolve_trade_outcomes(self):
        """Check unresolved trades and mark outcomes"""
        updated = 0
        for trade in self.journal.get('trades', []):
            if trade.get('outcome') is not None:
                continue
            
            # Try to get resolution from market
            market_title = trade.get('market', '')
            trade_time = trade.get('timestamp')
            btc_at_trade = trade.get('btc_price')
            outcome_bet = trade.get('outcome_bet', trade.get('outcome'))  # What we bet on
            
            # For 15-min markets, check if resolved
            if '15m' in market_title.lower() or 'up or down' in market_title.lower():
                # Parse end time from market title or use trade time + 15min
                try:
                    trade_dt = datetime.fromisoformat(trade_time.replace('Z', '+00:00'))
                    expected_end = trade_dt + timedelta(minutes=15)
                    
                    if datetime.now(timezone.utc) > expected_end:
                        # Market should be resolved - get final BTC price
                        final_btc = self.get_btc_price_at(expected_end)
                        if final_btc and btc_at_trade:
                            btc_went_up = final_btc > btc_at_trade
                            bet_was_up = 'up' in str(outcome_bet).lower()
                            
                            won = (btc_went_up and bet_was_up) or (not btc_went_up and not bet_was_up)
                            
                            trade['outcome'] = 'WIN' if won else 'LOSS'
                            trade['btc_final'] = final_btc
                            trade['btc_change_pct'] = ((final_btc - btc_at_trade) / btc_at_trade) * 100
                            trade['resolved_at'] = datetime.now(timezone.utc).isoformat()
                            
                            # Calculate P&L
                            shares = trade.get('shares', 0)
                            price = trade.get('price', 0.5)
                            if won:
                                trade['pnl'] = shares * (1 - price)  # Win pays $1 per share
                            else:
                                trade['pnl'] = -shares * price  # Lose the cost
                            
                            updated += 1
                            self.log(f"Resolved: {trade['outcome']} | BTC {btc_at_trade:.0f} → {final_btc:.0f} | P&L: ${trade['pnl']:.2f}")
                except Exception as ex:
                    self.log(f"Error resolving trade: {ex}")
        
        if updated:
            self.save_json(JOURNAL_FILE, self.journal)
            self.log(f"Updated {updated} trade outcomes")
        
        return updated
    
    def get_btc_price_at(self, dt):
        """Get historical BTC price (approximate)"""
        try:
            # Use CoinGecko for historical (limited precision)
            ts = int(dt.timestamp())
            resp = requests.get(
                f'https://api.coingecko.com/api/v3/coins/bitcoin/market_chart/range',
                params={'vs_currency': 'usd', 'from': ts - 300, 'to': ts + 300},
                timeout=10
            )
            if resp.ok:
                prices = resp.json().get('prices', [])
                if prices:
                    return prices[-1][1]
        except:
            pass
        # Fallback: current price (not ideal but better than nothing)
        try:
            resp = requests.get('https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT', timeout=5)
            if resp.ok:
                return float(resp.json()['price'])
        except:
            pass
        return None
    
    # ============================================================
    # ANALYSIS
    # ============================================================
    
    def analyze_all_trades(self):
        """Deep analysis of all trades"""
        trades = [t for t in self.journal.get('trades', []) if t.get('outcome')]
        
        if not trades:
            self.log("No resolved trades to analyze")
            return {}
        
        analysis = {
            'total_trades': len(trades),
            'wins': len([t for t in trades if t['outcome'] == 'WIN']),
            'losses': len([t for t in trades if t['outcome'] == 'LOSS']),
            'total_pnl': sum(t.get('pnl', 0) for t in trades),
            'by_signal': {},
            'by_hour': {},
            'by_momentum_range': {},
            'by_ttl_range': {},
            'patterns': []
        }
        
        analysis['win_rate'] = analysis['wins'] / analysis['total_trades'] if trades else 0
        
        # Group by signal type (pump/dump)
        for trade in trades:
            reason = trade.get('reason', '')
            signal = 'pump' if 'pump' in reason.lower() else 'dump' if 'dump' in reason.lower() else 'other'
            
            if signal not in analysis['by_signal']:
                analysis['by_signal'][signal] = {'wins': 0, 'losses': 0, 'pnl': 0}
            
            if trade['outcome'] == 'WIN':
                analysis['by_signal'][signal]['wins'] += 1
            else:
                analysis['by_signal'][signal]['losses'] += 1
            analysis['by_signal'][signal]['pnl'] += trade.get('pnl', 0)
        
        # Group by hour
        for trade in trades:
            try:
                hour = datetime.fromisoformat(trade['timestamp'].replace('Z', '+00:00')).hour
                if hour not in analysis['by_hour']:
                    analysis['by_hour'][hour] = {'wins': 0, 'losses': 0, 'pnl': 0}
                
                if trade['outcome'] == 'WIN':
                    analysis['by_hour'][hour]['wins'] += 1
                else:
                    analysis['by_hour'][hour]['losses'] += 1
                analysis['by_hour'][hour]['pnl'] += trade.get('pnl', 0)
            except:
                pass
        
        # Group by momentum strength
        for trade in trades:
            reason = trade.get('reason', '')
            # Extract momentum from reason like "Pump: +0.18%/10s"
            try:
                import re
                match = re.search(r'([+-]?\d+\.?\d*)%', reason)
                if match:
                    mom = abs(float(match.group(1)))
                    range_key = f"{int(mom * 10) / 10:.1f}-{int(mom * 10) / 10 + 0.1:.1f}%"
                    
                    if range_key not in analysis['by_momentum_range']:
                        analysis['by_momentum_range'][range_key] = {'wins': 0, 'losses': 0, 'pnl': 0}
                    
                    if trade['outcome'] == 'WIN':
                        analysis['by_momentum_range'][range_key]['wins'] += 1
                    else:
                        analysis['by_momentum_range'][range_key]['losses'] += 1
                    analysis['by_momentum_range'][range_key]['pnl'] += trade.get('pnl', 0)
            except:
                pass
        
        # Extract patterns
        analysis['patterns'] = self.find_patterns(trades)
        
        return analysis
    
    def find_patterns(self, trades):
        """Find winning and losing patterns"""
        patterns = []
        
        # Check signal effectiveness
        for signal in ['pump', 'dump']:
            signal_trades = [t for t in trades if signal in t.get('reason', '').lower()]
            if len(signal_trades) >= 3:
                wins = len([t for t in signal_trades if t['outcome'] == 'WIN'])
                win_rate = wins / len(signal_trades)
                
                if win_rate >= 0.6:
                    patterns.append({
                        'type': 'positive',
                        'signal': signal,
                        'win_rate': win_rate,
                        'sample_size': len(signal_trades),
                        'insight': f"{signal.title()} signals winning {win_rate*100:.0f}% - keep using"
                    })
                elif win_rate <= 0.4:
                    patterns.append({
                        'type': 'negative',
                        'signal': signal,
                        'win_rate': win_rate,
                        'sample_size': len(signal_trades),
                        'insight': f"{signal.title()} signals only {win_rate*100:.0f}% - consider adjusting threshold"
                    })
        
        # Check time-based patterns
        hour_stats = defaultdict(lambda: {'wins': 0, 'total': 0})
        for trade in trades:
            try:
                hour = datetime.fromisoformat(trade['timestamp'].replace('Z', '+00:00')).hour
                hour_stats[hour]['total'] += 1
                if trade['outcome'] == 'WIN':
                    hour_stats[hour]['wins'] += 1
            except:
                pass
        
        for hour, stats in hour_stats.items():
            if stats['total'] >= 3:
                win_rate = stats['wins'] / stats['total']
                if win_rate >= 0.7:
                    patterns.append({
                        'type': 'time_positive',
                        'hour': hour,
                        'win_rate': win_rate,
                        'insight': f"Hour {hour}:00 UTC has {win_rate*100:.0f}% win rate - favorable trading time"
                    })
                elif win_rate <= 0.3:
                    patterns.append({
                        'type': 'time_negative',
                        'hour': hour,
                        'win_rate': win_rate,
                        'insight': f"Hour {hour}:00 UTC has only {win_rate*100:.0f}% win rate - avoid trading"
                    })
        
        return patterns
    
    # ============================================================
    # STRATEGY UPDATES
    # ============================================================
    
    def generate_recommendations(self, analysis):
        """Generate config recommendations based on analysis"""
        recommendations = []
        current_config = self.load_json(CONFIG_FILE, {})
        
        # Check if we should adjust momentum threshold
        for range_key, stats in analysis.get('by_momentum_range', {}).items():
            total = stats['wins'] + stats['losses']
            if total >= 5:
                win_rate = stats['wins'] / total
                if win_rate < 0.45:
                    recommendations.append({
                        'param': 'min_momentum_pct',
                        'action': 'increase',
                        'reason': f"Momentum range {range_key} has low win rate ({win_rate*100:.0f}%)",
                        'current': current_config.get('min_momentum_pct', 0.15),
                        'suggested': current_config.get('min_momentum_pct', 0.15) + 0.02
                    })
        
        # Check overall win rate
        if analysis.get('win_rate', 0.5) < 0.45 and analysis.get('total_trades', 0) >= 10:
            recommendations.append({
                'param': 'strategy',
                'action': 'conservative',
                'reason': f"Overall win rate {analysis['win_rate']*100:.0f}% is low",
                'suggestions': [
                    'Increase min_momentum_pct',
                    'Reduce max_position_usd',
                    'Increase cooldown_seconds'
                ]
            })
        elif analysis.get('win_rate', 0.5) > 0.6 and analysis.get('total_trades', 0) >= 10:
            recommendations.append({
                'param': 'strategy',
                'action': 'aggressive',
                'reason': f"Win rate {analysis['win_rate']*100:.0f}% is strong",
                'suggestions': [
                    'Can slightly decrease min_momentum_pct',
                    'Can increase max_position_usd',
                    'Strategy is working well'
                ]
            })
        
        return recommendations
    
    def apply_recommendation(self, rec, dry_run=True):
        """Apply a config recommendation"""
        config = self.load_json(CONFIG_FILE, {})
        
        if rec.get('param') == 'min_momentum_pct' and rec.get('action') == 'increase':
            old_val = config.get('min_momentum_pct', 0.15)
            new_val = rec.get('suggested', old_val + 0.02)
            
            if not dry_run:
                config['min_momentum_pct'] = new_val
                self.save_json(CONFIG_FILE, config)
                
                # Log change
                self.learnings['config_history'].append({
                    'timestamp': datetime.now(timezone.utc).isoformat(),
                    'param': 'min_momentum_pct',
                    'old': old_val,
                    'new': new_val,
                    'reason': rec.get('reason')
                })
                self.save_json(LEARNINGS_FILE, self.learnings)
            
            return {'param': 'min_momentum_pct', 'old': old_val, 'new': new_val, 'applied': not dry_run}
        
        return None
    
    def update_strategy_doc(self, analysis, recommendations):
        """Update the human-readable strategy document"""
        content = f"""# Obly Trading Strategy
*Auto-generated on {datetime.now().strftime('%Y-%m-%d %H:%M')}*

## Current Performance
- **Total Trades:** {analysis.get('total_trades', 0)}
- **Win Rate:** {analysis.get('win_rate', 0)*100:.1f}%
- **Total P&L:** ${analysis.get('total_pnl', 0):.2f}

## Signal Performance
"""
        for signal, stats in analysis.get('by_signal', {}).items():
            total = stats['wins'] + stats['losses']
            wr = stats['wins'] / total if total else 0
            content += f"- **{signal.title()}:** {wr*100:.0f}% win rate ({total} trades, ${stats['pnl']:.2f} P&L)\n"
        
        content += "\n## Patterns Discovered\n"
        for pattern in analysis.get('patterns', []):
            emoji = "✅" if 'positive' in pattern['type'] else "⚠️"
            content += f"{emoji} {pattern['insight']}\n"
        
        content += "\n## Recommendations\n"
        for rec in recommendations:
            content += f"- **{rec.get('param')}**: {rec.get('reason')}\n"
            if rec.get('suggestions'):
                for s in rec['suggestions']:
                    content += f"  - {s}\n"
        
        content += f"""
## Current Config
```json
{json.dumps(self.load_json(CONFIG_FILE, {}), indent=2)}
```

## Config History
"""
        for change in self.learnings.get('config_history', [])[-5:]:
            content += f"- {change.get('timestamp', '')[:10]}: {change.get('param')} {change.get('old')} → {change.get('new')}\n"
        
        with open(STRATEGY_FILE, 'w') as f:
            f.write(content)
        
        self.log(f"Updated {STRATEGY_FILE}")
    
    # ============================================================
    # MAIN LEARNING LOOP
    # ============================================================
    
    def run_learning_cycle(self, auto_apply=False):
        """Run a complete learning cycle"""
        self.log("=" * 50)
        self.log("OBLY LEARNER - Starting learning cycle")
        self.log("=" * 50)
        
        # Step 1: Resolve pending trade outcomes
        self.log("\n[1/4] Resolving trade outcomes...")
        resolved = self.resolve_trade_outcomes()
        self.log(f"Resolved {resolved} trades")
        
        # Step 2: Analyze all trades
        self.log("\n[2/4] Analyzing trades...")
        analysis = self.analyze_all_trades()
        self.log(f"Analyzed {analysis.get('total_trades', 0)} trades")
        self.log(f"Win rate: {analysis.get('win_rate', 0)*100:.1f}%")
        self.log(f"Total P&L: ${analysis.get('total_pnl', 0):.2f}")
        
        # Step 3: Generate recommendations
        self.log("\n[3/4] Generating recommendations...")
        recommendations = self.generate_recommendations(analysis)
        for rec in recommendations:
            self.log(f"  → {rec.get('param')}: {rec.get('reason')}")
        
        # Step 4: Update strategy doc and optionally apply changes
        self.log("\n[4/4] Updating strategy document...")
        self.update_strategy_doc(analysis, recommendations)
        
        if auto_apply and recommendations:
            self.log("\nAuto-applying recommendations...")
            for rec in recommendations:
                result = self.apply_recommendation(rec, dry_run=False)
                if result:
                    self.log(f"  Applied: {result}")
        
        # Save analysis snapshot
        snapshot_file = ANALYSIS_DIR / f"analysis_{datetime.now().strftime('%Y%m%d_%H%M')}.json"
        self.save_json(snapshot_file, {
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'analysis': analysis,
            'recommendations': recommendations
        })
        
        self.log("\n" + "=" * 50)
        self.log("Learning cycle complete!")
        self.log("=" * 50)
        
        return {
            'resolved': resolved,
            'analysis': analysis,
            'recommendations': recommendations
        }


def main():
    import argparse
    parser = argparse.ArgumentParser(description='Obly Learner - Self-improvement system')
    parser.add_argument('--auto-apply', action='store_true', help='Auto-apply recommendations')
    parser.add_argument('--resolve-only', action='store_true', help='Only resolve trade outcomes')
    args = parser.parse_args()
    
    learner = OblyLearner()
    
    if args.resolve_only:
        learner.resolve_trade_outcomes()
    else:
        learner.run_learning_cycle(auto_apply=args.auto_apply)


if __name__ == '__main__':
    main()
