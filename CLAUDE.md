# CLAUDE.md — Obly Polymarket Bot

## Ce que tu es
Tu es l'assistant de développement du bot **Obly** — un bot de trading autonome sur Polymarket.
Ton rôle : faire fonctionner ce bot, l'améliorer, le débugger, l'optimiser.
**Objectif unique : gagner de l'argent sur Polymarket.**

---

## Accès VM

```bash
ssh -i ~/.ssh/delta-cr root@65.20.103.177
```

Le bot tourne dans tmux. **NE JAMAIS L'ARRÊTER sans raison.**

---

## Architecture du bot

### Fichier principal
`/root/obly/oblytrader/terminal_ui.py` — **C'est le seul fichier trader. Tout est dedans.**

### Fichiers importants
| Fichier | Rôle |
|---|---|
| `terminal_ui.py` | Bot principal (signaux, exécution, UI) |
| `clob_executor.py` | Achat/vente direct sur Polymarket CLOB |
| `indicators.py` | OBI, CVD, RSI, EMA, VWAP via Binance WebSocket |
| `brain.py` | Moteur d'apprentissage des patterns |
| `learner.py` | Cycle d'auto-amélioration |
| `protected_config.json` | Config LIVE (mode, taille position, seuils) |
| `adaptive_state.json` | Paramètres adaptatifs persistants |
| `position_history.json` | Historique des trades en cours de session |
| `trade_archives/` | Archives de toutes les sessions |

### Wallet
- **Adresse** : `0xf0d856C58D0440e751E122464b147a67e57C7c42`
- **Réseau** : Polygon (USDC.e)
- **Balance actuelle** : ~$94.35 USDC.e + ~9.75 POL (gas)

---

## Commandes essentielles

```bash
# Voir le bot en live
ssh -i ~/.ssh/delta-cr root@65.20.103.177 'tmux capture-pane -t obly -p | tail -40'

# Pousser une modification
scp -i ~/.ssh/delta-cr terminal_ui.py root@65.20.103.177:/root/obly/oblytrader/

# Tester avant restart (OBLIGATOIRE)
ssh -i ~/.ssh/delta-cr root@65.20.103.177 'cd /root/obly/oblytrader && python3 -c "import terminal_ui"'

# Redémarrer le bot
ssh -i ~/.ssh/delta-cr root@65.20.103.177 'cd /root/obly/oblytrader && tmux kill-session -t obly; tmux new-session -d -s obly "python3 -u terminal_ui.py"'

# Voir les logs
ssh -i ~/.ssh/delta-cr root@65.20.103.177 'tail -50 /root/obly/oblytrader/obly.log'
```

---

## Règles absolues

1. **JAMAIS de trade réel sans approbation explicite de Sans**
2. **JAMAIS tenir une position jusqu'à résolution** — vendre avant la fin du marché
3. **TOUJOURS tester les imports avant restart**
4. **TOUJOURS vérifier que le buy est filled** — les limit orders peuvent rester en attente
5. **Vendre 100% de la position** — pas de dust
6. **Documenter chaque changement** dans le memory file du jour (`memory/YYYY-MM-DD.md`)

---

## Config live actuelle (`protected_config.json`)

```json
{
  "paper_mode": false,
  "position_size_usd": 5,
  "entry_price_min": 0.20,
  "entry_price_max": 0.35,
  "late_entry_price_max": 0.40,
  "emergency_loss_streak": 3,
  "hard_tp_pct": 0.44,
  "hard_sl_pct": 0.30,
  "contrarian_enabled": false,
  "speed_scalp_enabled": false
}
```

---

## Stratégie actuelle

- **Indicateurs** : Score basé sur OBI + CVD + RSI + EMA + VWAP + trend
- **Tiers** : STRONG (≥6pts), GOOD (≥4pts), WEAK (≥2pts)
- **Entry max** : 40¢ (STRONG/GOOD), 30¢ (WEAK) — **jamais en dessous de 20¢**
- **Direction** : UP largement plus profitable (+$342 UP vs -$248 DOWN sur 1486 trades)
- **Désactivés** : contrarian, speed_scalp, late_entry, volatility filter

## Leçons trading critiques

- Fees Polymarket : makers=0%, takers=dynamique (~1.5% max à 50¢)
- `neg_risk=False` pour les marchés BTC up/down 15-min — **JAMAIS hardcoder**, toujours `get_neg_risk()`
- `tick_size` : toujours `get_tick_size()` depuis l'API — **JAMAIS hardcoder**
- REST orderbook (`/book?token_id=`) est STALE — **JAMAIS l'utiliser pour le prix d'achat**. Utiliser le prix WebSocket + 5¢ buffer.
- `__pycache__` : **TOUJOURS `rm -rf __pycache__`** après chaque edit de .py sur la VM
- Signal dict utilise `'confidence'` PAS `'score'` pour le score
- Sweet spot prix d'entrée : 25-39¢ (65% WR sur 35-39¢!)
- Anti-cascade : 10s même direction après perte, score ≥6 override
- Sell : FAK rapide (~200ms), vérification en background (verify_sell)
- JAMAIS hold jusqu'à résolution — exit forcé à TTL < 30s
