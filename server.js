const express = require('express');
const axios = require('axios');
const cors = require('cors');
const { WebSocketServer } = require('ws');
const http = require('http');
const path = require('path');

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// ============== 실제 거래소 가격 소스 ==============
const exchangeSources = {
  // CEX
  'Binance': {
    type: 'CEX',
    url: 'https://api.binance.com/api/v3/ticker/bookTicker?symbol=SOLUSDC',
    parse: d => ({ bid: +d.bidPrice, ask: +d.askPrice, bidSize: +d.bidQty, askSize: +d.askQty })
  },
  'Bybit': {
    type: 'CEX',
    url: 'https://api.bybit.com/v5/market/tickers?category=spot&symbol=SOLUSDC',
    parse: d => {
      const t = d.result.list[0];
      return { bid: +t.bid1Price, ask: +t.ask1Price, bidSize: +t.bid1Size, askSize: +t.ask1Size };
    }
  },
  'OKX': {
    type: 'CEX',
    url: 'https://www.okx.com/api/v5/market/ticker?instId=SOL-USDC',
    parse: d => {
      const t = d.data[0];
      return { bid: +t.bidPx, ask: +t.askPx, bidSize: +t.bidSz, askSize: +t.askSz };
    }
  },
  'Kraken': {
    type: 'CEX',
    url: 'https://api.kraken.com/0/public/Ticker?pair=SOLUSD',
    parse: d => {
      const k = Object.keys(d.result)[0];
      const t = d.result[k];
      return { bid: +t.b[0], ask: +t.a[0], bidSize: +t.b[2], askSize: +t.a[2] };
    }
  },
  'Gate.io': {
    type: 'CEX',
    url: 'https://api.gateio.ws/api/v4/spot/tickers?currency_pair=SOL_USDC',
    parse: d => ({ bid: +d[0].highest_bid, ask: +d[0].lowest_ask, bidSize: 100, askSize: 100 })
  },
  'KuCoin': {
    type: 'CEX',
    url: 'https://api.kucoin.com/api/v1/market/orderbook/level1?symbol=SOL-USDC',
    parse: d => ({ bid: +d.data.bestBid, ask: +d.data.bestAsk, bidSize: +d.data.bestBidSize, askSize: +d.data.bestAskSize })
  },
  'MEXC': {
    type: 'CEX',
    url: 'https://api.mexc.com/api/v3/ticker/bookTicker?symbol=SOLUSDC',
    parse: d => ({ bid: +d.bidPrice, ask: +d.askPrice, bidSize: +d.bidQty, askSize: +d.askQty })
  },
  // DEX
  'Raydium': {
    type: 'DEX',
    url: 'https://api-v3.raydium.io/pools/info/mint?mint1=So11111111111111111111111111111111111111112&mint2=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&poolType=all&poolSortField=liquidity&sortType=desc&pageSize=1&page=1',
    parse: d => {
      if (d.data?.data?.[0]) {
        const p = +d.data.data[0].price;
        return { bid: p * 0.997, ask: p * 1.003, mid: p, liquidity: d.data.data[0].tvl };
      }
      return null;
    }
  },
  'Jupiter': {
    type: 'DEX',
    url: 'https://api.dexscreener.com/latest/dex/pairs/solana/7qbRF6YsyGuLUVs6Y1sfC93Vd1d63K6CMFf8GZZRPYTD',
    parse: d => {
      if (d.pair) {
        const p = +d.pair.priceUsd;
        return { bid: p * 0.998, ask: p * 1.002, mid: p, liquidity: d.pair.liquidity?.usd };
      }
      return null;
    }
  },
  'Orca': {
    type: 'DEX',
    url: 'https://api.dexscreener.com/latest/dex/pairs/solana/Czfq3xZZDmsdGdUyrNLtRhGc47cXcZtLG4crryfu44zE',
    parse: d => {
      if (d.pair) {
        const p = +d.pair.priceUsd;
        return { bid: p * 0.998, ask: p * 1.002, mid: p, liquidity: d.pair.liquidity?.usd };
      }
      return null;
    }
  }
};

// ============== 상태 ==============
let state = {
  exchanges: {},      // 거래소별 실시간 가격
  aggregatedBook: { bids: [], asks: [] },  // 통합 오더북
  marketPrice: 0,     // 가중평균 시장가
  priceHistory: [],
  bots: {},
  trades: [],
  stats: { totalTrades: 0, totalVolume: 0, startTime: Date.now() },
  config: {
    makerFee: -0.0002,
    takerFee: 0.0005,
  }
};

// ============== 거래소 가격 수집 ==============
async function fetchExchangePrices() {
  const promises = Object.entries(exchangeSources).map(async ([name, src]) => {
    try {
      const res = await axios.get(src.url, { timeout: 5000 });
      const data = src.parse(res.data);
      if (data && data.bid && data.ask) {
        state.exchanges[name] = {
          ...data,
          type: src.type,
          spread: ((data.ask - data.bid) / data.bid * 100).toFixed(4),
          timestamp: Date.now()
        };
      }
    } catch (e) {
      // 에러 무시
    }
  });
  await Promise.all(promises);
}

// ============== 통합 오더북 구성 ==============
function buildAggregatedBook() {
  const bids = [];
  const asks = [];
  
  Object.entries(state.exchanges).forEach(([name, ex]) => {
    if (!ex.bid || !ex.ask) return;
    
    // 거래소의 실제 호가를 오더북에 추가
    bids.push({
      exchange: name,
      type: ex.type,
      price: ex.bid,
      size: ex.bidSize || 100,
      spread: ex.spread
    });
    
    asks.push({
      exchange: name,
      type: ex.type,
      price: ex.ask,
      size: ex.askSize || 100,
      spread: ex.spread
    });
  });
  
  // MM 봇 주문도 추가
  Object.values(state.bots).forEach(bot => {
    if (!bot.isActive) return;
    bot.orders.bids.forEach(o => bids.push({ ...o, exchange: `MM:${bot.id}`, type: 'MM', isBot: true }));
    bot.orders.asks.forEach(o => asks.push({ ...o, exchange: `MM:${bot.id}`, type: 'MM', isBot: true }));
  });
  
  // 정렬
  bids.sort((a, b) => b.price - a.price);
  asks.sort((a, b) => a.price - b.price);
  
  state.aggregatedBook = { 
    bids: bids.slice(0, 25), 
    asks: asks.slice(0, 25) 
  };
  
  // 시장 가격 계산 (최고 bid와 최저 ask의 중간)
  if (bids.length && asks.length) {
    state.marketPrice = (bids[0].price + asks[0].price) / 2;
  }
  
  // 가격 히스토리
  if (state.marketPrice > 0) {
    state.priceHistory.push({ time: Date.now(), price: state.marketPrice });
    if (state.priceHistory.length > 300) state.priceHistory.shift();
  }
}

// ============== 차익거래 기회 탐지 ==============
function findArbitrageOpportunities() {
  const opportunities = [];
  const exchanges = Object.entries(state.exchanges);
  
  for (let i = 0; i < exchanges.length; i++) {
    for (let j = i + 1; j < exchanges.length; j++) {
      const [nameA, exA] = exchanges[i];
      const [nameB, exB] = exchanges[j];
      
      // A에서 사서 B에서 파는 경우
      if (exA.ask < exB.bid) {
        const profit = ((exB.bid - exA.ask) / exA.ask * 100);
        opportunities.push({
          buyAt: nameA, buyPrice: exA.ask,
          sellAt: nameB, sellPrice: exB.bid,
          profit: profit.toFixed(4),
          profitUsd: (exB.bid - exA.ask).toFixed(4)
        });
      }
      
      // B에서 사서 A에서 파는 경우
      if (exB.ask < exA.bid) {
        const profit = ((exA.bid - exB.ask) / exB.ask * 100);
        opportunities.push({
          buyAt: nameB, buyPrice: exB.ask,
          sellAt: nameA, sellPrice: exA.bid,
          profit: profit.toFixed(4),
          profitUsd: (exA.bid - exB.ask).toFixed(4)
        });
      }
    }
  }
  
  return opportunities.sort((a, b) => parseFloat(b.profit) - parseFloat(a.profit));
}

// ============== MM 전략들 ==============
const strategies = {
  // Cross-Exchange Market Making
  crossExchange: {
    name: 'Cross-Exchange MM',
    description: '여러 거래소 간 스프레드를 활용한 차익거래 기반 MM',
    defaultParams: {
      minSpread: 0.05,    // 최소 스프레드 (%)
      orderSize: 1,
      maxExposure: 10
    },
    generateOrders: (bot, state) => {
      const exchanges = Object.entries(state.exchanges);
      if (exchanges.length < 2) return { bids: [], asks: [] };
      
      // 가장 싼 ask와 가장 비싼 bid 찾기
      let bestBuy = null, bestSell = null;
      exchanges.forEach(([name, ex]) => {
        if (!bestBuy || ex.ask < bestBuy.price) bestBuy = { exchange: name, price: ex.ask };
        if (!bestSell || ex.bid > bestSell.price) bestSell = { exchange: name, price: ex.bid };
      });
      
      const spread = (bestSell.price - bestBuy.price) / bestBuy.price * 100;
      
      if (spread > bot.params.minSpread) {
        // 스프레드가 충분하면 양쪽에 주문
        return {
          bids: [{ price: bestBuy.price * 1.001, size: bot.params.orderSize, target: bestBuy.exchange }],
          asks: [{ price: bestSell.price * 0.999, size: bot.params.orderSize, target: bestSell.exchange }],
          metrics: { spread, bestBuy, bestSell }
        };
      }
      return { bids: [], asks: [], metrics: { spread, bestBuy, bestSell } };
    }
  },

  // Grid Trading
  grid: {
    name: 'Grid Trading',
    description: '현재 시장가 기준 그리드 주문 배치',
    defaultParams: {
      gridLevels: 5,
      gridSpacing: 0.1,
      orderSize: 1
    },
    generateOrders: (bot, state) => {
      const mp = state.marketPrice;
      if (!mp) return { bids: [], asks: [] };
      
      const orders = { bids: [], asks: [] };
      const { gridLevels, gridSpacing, orderSize } = bot.params;
      
      for (let i = 1; i <= gridLevels; i++) {
        orders.bids.push({ price: mp * (1 - gridSpacing * i / 100), size: orderSize, level: i });
        orders.asks.push({ price: mp * (1 + gridSpacing * i / 100), size: orderSize, level: i });
      }
      return orders;
    }
  },

  // Avellaneda-Stoikov
  avellanedaStoikov: {
    name: 'Avellaneda-Stoikov',
    description: '최적 스프레드 계산 (재고 기반 가격 조정)',
    defaultParams: {
      gamma: 0.1,
      sigma: 0.02,
      k: 1.5,
      orderSize: 1
    },
    generateOrders: (bot, state) => {
      const mp = state.marketPrice;
      if (!mp) return { bids: [], asks: [] };
      
      const { gamma, sigma, k, orderSize } = bot.params;
      const q = bot.inventory || 0;
      const T = 1, t = 0.5;
      
      const reservation = mp - q * gamma * sigma * sigma * (T - t);
      const spread = gamma * sigma * sigma * (T - t) + (2 / gamma) * Math.log(1 + gamma / k);
      
      return {
        bids: [{ price: reservation - spread / 2, size: orderSize }],
        asks: [{ price: reservation + spread / 2, size: orderSize }],
        metrics: { reservation, spread, inventory: q }
      };
    }
  },

  // DEX Liquidity Provider Simulation
  dexLP: {
    name: 'DEX LP Simulation',
    description: 'AMM 풀 유동성 공급자 시뮬레이션',
    defaultParams: {
      liquidityDepth: 1000,
      feeRate: 0.003,
      orderSize: 5
    },
    generateOrders: (bot, state) => {
      const mp = state.marketPrice;
      if (!mp) return { bids: [], asks: [] };
      
      const { liquidityDepth, feeRate, orderSize } = bot.params;
      const orders = { bids: [], asks: [] };
      
      // AMM 커브 시뮬레이션 (x * y = k)
      for (let i = 1; i <= 5; i++) {
        const slippage = (i * orderSize) / liquidityDepth;
        const bidPrice = mp * (1 - slippage - feeRate);
        const askPrice = mp * (1 + slippage + feeRate);
        
        orders.bids.push({ price: bidPrice, size: orderSize, slippage: (slippage * 100).toFixed(2) + '%' });
        orders.asks.push({ price: askPrice, size: orderSize, slippage: (slippage * 100).toFixed(2) + '%' });
      }
      
      return orders;
    }
  },

  // Inventory Skew
  inventorySkew: {
    name: 'Inventory Skew',
    description: '재고 위험에 따라 호가 비대칭 조정',
    defaultParams: {
      baseSpread: 0.1,
      maxInventory: 10,
      skewFactor: 2,
      orderSize: 1
    },
    generateOrders: (bot, state) => {
      const mp = state.marketPrice;
      if (!mp) return { bids: [], asks: [] };
      
      const { baseSpread, maxInventory, skewFactor, orderSize } = bot.params;
      const inv = bot.inventory || 0;
      const invRatio = inv / maxInventory;
      const skew = invRatio * skewFactor * baseSpread;
      
      return {
        bids: [{ price: mp * (1 - (baseSpread + skew) / 100), size: orderSize }],
        asks: [{ price: mp * (1 - (baseSpread - skew) / 100), size: orderSize }],
        metrics: { invRatio, skew }
      };
    }
  }
};

// ============== MM 봇 클래스 ==============
class MMBot {
  constructor(id, strategyName, params = {}) {
    this.id = id;
    this.strategyName = strategyName;
    this.strategy = strategies[strategyName];
    this.params = { ...this.strategy.defaultParams, ...params };
    this.inventory = 0;
    this.cash = 10000;
    this.initialCash = 10000;
    this.orders = { bids: [], asks: [] };
    this.trades = [];
    this.isActive = true;
  }
  
  updateOrders() {
    if (!this.isActive) return;
    const result = this.strategy.generateOrders(this, state);
    this.orders = { bids: result.bids || [], asks: result.asks || [] };
    this.metrics = result.metrics;
  }
  
  executeTrade(side, price, size) {
    const fee = price * size * state.config.makerFee;
    if (side === 'buy') {
      this.inventory += size;
      this.cash -= price * size + fee;
    } else {
      this.inventory -= size;
      this.cash += price * size - fee;
    }
    const trade = { time: Date.now(), side, price, size, fee };
    this.trades.push(trade);
    return trade;
  }
  
  getPnL() {
    const posValue = this.inventory * state.marketPrice;
    const total = this.cash + posValue;
    const pnl = total - this.initialCash;
    return {
      cash: this.cash,
      inventory: this.inventory,
      positionValue: posValue,
      totalValue: total,
      pnl,
      pnlPercent: (pnl / this.initialCash) * 100,
      trades: this.trades.length,
      volume: this.trades.reduce((s, t) => s + t.size * t.price, 0)
    };
  }
  
  getState() {
    return {
      id: this.id,
      strategy: this.strategyName,
      strategyName: this.strategy.name,
      params: this.params,
      isActive: this.isActive,
      orders: this.orders,
      metrics: this.metrics,
      pnl: this.getPnL(),
      recentTrades: this.trades.slice(-10)
    };
  }
}

// ============== 주문 매칭 시뮬레이션 ==============
function simulateMatching() {
  // 봇 주문이 실제 거래소 가격과 교차하면 체결
  Object.values(state.bots).forEach(bot => {
    if (!bot.isActive) return;
    
    // 봇의 bid가 어떤 거래소의 ask보다 높으면 체결
    bot.orders.bids.forEach(order => {
      Object.entries(state.exchanges).forEach(([name, ex]) => {
        if (order.price >= ex.ask && Math.random() < 0.1) {
          const trade = bot.executeTrade('buy', ex.ask, Math.min(order.size, 0.5));
          state.trades.push({ ...trade, botId: bot.id, exchange: name });
          state.stats.totalTrades++;
          state.stats.totalVolume += trade.size * trade.price;
        }
      });
    });
    
    // 봇의 ask가 어떤 거래소의 bid보다 낮으면 체결
    bot.orders.asks.forEach(order => {
      Object.entries(state.exchanges).forEach(([name, ex]) => {
        if (order.price <= ex.bid && Math.random() < 0.1) {
          const trade = bot.executeTrade('sell', ex.bid, Math.min(order.size, 0.5));
          state.trades.push({ ...trade, botId: bot.id, exchange: name });
          state.stats.totalTrades++;
          state.stats.totalVolume += trade.size * trade.price;
        }
      });
    });
  });
  
  // 거래 기록 제한
  if (state.trades.length > 200) state.trades = state.trades.slice(-200);
}

// ============== 메인 루프 ==============
async function mainLoop() {
  await fetchExchangePrices();
  
  Object.values(state.bots).forEach(bot => bot.updateOrders());
  
  buildAggregatedBook();
  simulateMatching();
  
  const arbitrage = findArbitrageOpportunities();
  
  broadcast({ ...getStateSnapshot(), arbitrage });
}

function getStateSnapshot() {
  return {
    exchanges: state.exchanges,
    aggregatedBook: state.aggregatedBook,
    marketPrice: state.marketPrice,
    priceHistory: state.priceHistory.slice(-120),
    bots: Object.values(state.bots).map(b => b.getState()),
    trades: state.trades.slice(-50),
    stats: state.stats,
    strategies: Object.entries(strategies).map(([k, s]) => ({
      key: k, name: s.name, description: s.description, defaultParams: s.defaultParams
    }))
  };
}

// ============== WebSocket ==============
function broadcast(data) {
  const msg = JSON.stringify(data);
  wss.clients.forEach(c => { if (c.readyState === 1) c.send(msg); });
}

wss.on('connection', ws => {
  console.log('📱 Client connected');
  ws.send(JSON.stringify(getStateSnapshot()));
});

// ============== REST API ==============
app.get('/api/state', (req, res) => res.json(getStateSnapshot()));
app.get('/api/strategies', (req, res) => res.json(
  Object.entries(strategies).map(([k, s]) => ({ key: k, name: s.name, description: s.description, defaultParams: s.defaultParams }))
));
app.get('/api/arbitrage', (req, res) => res.json(findArbitrageOpportunities()));

app.post('/api/bot', (req, res) => {
  const { strategy, params } = req.body;
  if (!strategies[strategy]) return res.status(400).json({ error: 'Unknown strategy' });
  const id = `bot_${Date.now()}`;
  state.bots[id] = new MMBot(id, strategy, params);
  res.json({ id });
});

app.delete('/api/bot/:id', (req, res) => {
  delete state.bots[req.params.id];
  res.json({ ok: true });
});

app.post('/api/reset', (req, res) => {
  state.bots = {};
  state.trades = [];
  state.stats = { totalTrades: 0, totalVolume: 0, startTime: Date.now() };
  res.json({ ok: true });
});

// ============== 서버 시작 ==============
const PORT = process.env.PORT || 3848;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`\n🤖 MM Simulator v2.0 - Real Exchange Data`);
  console.log(`📊 Dashboard: http://localhost:${PORT}`);
  console.log(`⚡ Fetching from ${Object.keys(exchangeSources).length} exchanges\n`);
  
  // 기본 봇 생성
  state.bots['bot_cross'] = new MMBot('bot_cross', 'crossExchange');
  state.bots['bot_grid'] = new MMBot('bot_grid', 'grid');
  state.bots['bot_as'] = new MMBot('bot_as', 'avellanedaStoikov');
  state.bots['bot_dex'] = new MMBot('bot_dex', 'dexLP');
  
  // 메인 루프 (1초마다)
  mainLoop();
  setInterval(mainLoop, 1000);
});
