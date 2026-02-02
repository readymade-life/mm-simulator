# MM Strategy Simulator 🤖

Real-time Market Making strategy simulator with live CEX/DEX price feeds.

## Features

- **Real Exchange Data** - Live prices from 9 exchanges (Binance, Bybit, OKX, Kraken, Gate.io, KuCoin, MEXC, Raydium, Orca)
- **Aggregated Orderbook** - Combined orderbook from all sources
- **Arbitrage Detection** - Real-time cross-exchange arbitrage opportunities
- **MM Strategies** - Multiple market making strategies to compare

## Strategies

| Strategy | Description |
|----------|-------------|
| Cross-Exchange MM | Exploits price differences between exchanges |
| Grid Trading | Places orders at fixed intervals around market price |
| Avellaneda-Stoikov | Optimal spread calculation with inventory risk |
| DEX LP Simulation | AMM liquidity provider slippage simulation |
| Inventory Skew | Asymmetric quotes based on inventory risk |

## Quick Start

```bash
npm install
npm start
```

Open `http://localhost:3848`

## API

- `GET /api/state` - Full state snapshot
- `GET /api/strategies` - Available strategies
- `GET /api/arbitrage` - Current arbitrage opportunities
- `POST /api/bot` - Add new bot
- `DELETE /api/bot/:id` - Remove bot
- `POST /api/reset` - Reset simulation

## License

MIT
