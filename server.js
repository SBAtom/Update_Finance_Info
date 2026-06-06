import express from 'express';
import path from 'path';
import { fileURLToPath } from 'url';
import https from 'https';
import WebSocket from 'ws';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const app  = express();
const PORT = process.env.PORT || 3000;

const YF_HEADERS = {
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
  'Accept': 'application/json, text/plain, */*',
  'Accept-Language': 'en-US,en;q=0.9',
  'Referer': 'https://finance.yahoo.com/',
};

// ─── Symbol Definitions ──────────────────────────────────────────────────────

const SYMBOL_GROUPS = {
  globalIndices: [
    { symbol: '^GSPC',      displayName: 'S&P 500' },
    { symbol: '^IXIC',      displayName: 'NASDAQ' },
    { symbol: '^DJI',       displayName: 'Dow Jones' },
    { symbol: '^FTSE',      displayName: 'FTSE 100' },
    { symbol: '^GDAXI',     displayName: 'DAX' },
    { symbol: '^FCHI',      displayName: 'CAC 40' },
    { symbol: '^STOXX50E',  displayName: 'Euro Stoxx 50' },
  ],
  commodities: [
    { symbol: 'GC=F',      displayName: '黄金 Gold',   unit: 'USD/oz' },
    { symbol: 'SI=F',      displayName: '白银 Silver',  unit: 'USD/oz' },
    { symbol: 'CL=F',      displayName: 'WTI 原油',    unit: 'USD/bbl' },
    { symbol: 'BTC-USD',   displayName: 'Bitcoin',     unit: 'USD',    isCrypto: true },
    { symbol: 'USDCNY=X',  displayName: 'USD / CNY',   unit: '',       isForex: true },
    { symbol: 'USDTWD=X',  displayName: 'USD / TWD',   unit: '',       isForex: true },
  ],
  usTech: [
    { symbol: 'AAPL',  displayName: 'Apple' },
    { symbol: 'MSFT',  displayName: 'Microsoft' },
    { symbol: 'GOOGL', displayName: 'Alphabet' },
    { symbol: 'AMZN',  displayName: 'Amazon' },
    { symbol: 'NVDA',  displayName: 'NVIDIA' },
    { symbol: 'AMD',   displayName: 'AMD' },
    { symbol: 'INTC',  displayName: 'Intel' },
    { symbol: 'TSM',   displayName: 'TSMC ADR' },
    { symbol: 'QCOM',  displayName: 'Qualcomm' },
    { symbol: 'AVGO',  displayName: 'Broadcom' },
    { symbol: 'MU',    displayName: 'Micron' },
    { symbol: 'ARM',   displayName: 'Arm Holdings' },
  ],
  taiwanADR: [
    { symbol: 'ASX',   displayName: 'ASE Technology' },
    { symbol: 'UMC',   displayName: 'UMC 联电' },
    { symbol: 'CHT',   displayName: 'Chunghwa Telecom' },
    { symbol: 'HIMX',  displayName: 'Himax 奇景' },
    { symbol: 'SIMO',  displayName: 'Silicon Motion' },
    { symbol: 'HNHPF', displayName: '鸿海 Foxconn' },
  ],
  asianIndices: [
    { symbol: '^N225',     displayName: 'Nikkei 225' },
    { symbol: '^HSI',      displayName: 'Hang Seng 恒生' },
    { symbol: '000001.SS', displayName: '上证综指' },
    { symbol: '^KS11',     displayName: 'KOSPI' },
    { symbol: '^TWII',     displayName: 'TAIEX 台股' },
    // TXF=F handled separately via TAIFEX WebSocket
    { symbol: 'TXF=F',    displayName: '台指期', isFutures: true },
  ],
};

const ALL_META    = Object.values(SYMBOL_GROUPS).flat().filter(m => m.symbol !== 'TXF=F' && m.symbol !== 'BTC-USD');
const ALL_SYMBOLS = ALL_META.map(m => m.symbol);

// ─── Cache ────────────────────────────────────────────────────────────────────

let cache     = null;
let cacheTime = 0;
const CACHE_TTL = 60_000;

// ─── Bitcoin real-time price (10s polling) ────────────────────────────────────

let btcQuote = null;
const BTC_META = { symbol: 'BTC-USD', displayName: 'Bitcoin', unit: 'USD', isCrypto: true };

async function fetchBtcPrice() {
  try {
    const url = 'https://api.coingecko.com/api/v3/simple/price' +
                '?ids=bitcoin&vs_currencies=usd&include_24hr_change=true';
    const res  = await fetch(url, { headers: { 'Accept': 'application/json' } });
    if (!res.ok) return;
    const data = await res.json();
    const price = data?.bitcoin?.usd;
    const pct   = data?.bitcoin?.usd_24h_change;
    if (price == null) return;
    const change = (pct != null) ? price / (1 + pct / 100) * (pct / 100) : null;
    btcQuote = {
      ...BTC_META,
      price, change, changePercent: pct,
      previousClose: change != null ? price - change : null,
      marketState: 'REGULAR', currency: 'USD', unavailable: false,
    };
  } catch { /* keep last known value */ }
}

fetchBtcPrice();
setInterval(fetchBtcPrice, 10_000);

// ─── TAIFEX WebSocket (台指期 real-time) ─────────────────────────────────────

// QNameMap field codes from TAIFEX MIS bundle
const QID = {
  LAST_PRICE: '125',  // CLastPrice
  REF_PRICE:  '129',  // CRefPrice  (reference/prev close)
  OPEN_PRICE: '126',  // COpenPrice
  HIGH_PRICE: '130',  // CHighPrice
  LOW_PRICE:  '131',  // CLowPrice
  STATUS:     '145',  // Status
  TIME:       '143',  // CTime
};

let txfQuote     = null;  // live data from TAIFEX WebSocket (market open)
let txfLastClose = null;  // last closing price from TAIFEX OpenAPI (market closed fallback)
let rtWs         = null;
let rtCookies    = '';
let rtReconnect  = null;

// Get session cookie from TAIFEX (required by SockJS server)
async function fetchTaifexCookies() {
  return new Promise((resolve) => {
    const req = https.get('https://mis.taifex.com.tw/futures/', {
      headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)' }
    }, (res) => {
      const cookies = (res.headers['set-cookie'] || [])
        .map(c => c.split(';')[0]).join('; ');
      resolve(cookies);
      res.resume();
    });
    req.on('error', () => resolve(''));
  });
}

// Compute current near-month TXF symbol (e.g., TXFF6 for June 2026)
function currentTxfSymbol() {
  const MONTHS = 'ABCDEFGHIJKL';
  const now    = new Date();
  let month    = now.getMonth();   // 0-indexed
  let year     = now.getFullYear();
  // Settlement = 3rd Wednesday of month; if past it, roll to next month
  const d = new Date(year, month, 1);
  while (d.getDay() !== 3) d.setDate(d.getDate() + 1);
  d.setDate(d.getDate() + 14); // 3rd Wednesday
  if (now > d) { month++; if (month > 11) { month = 0; year++; } }
  return 'TXF' + MONTHS[month] + String(year).slice(-1);
}

// Fetch last known TXF closing price from TAIFEX OpenAPI
async function fetchTxfLastClose() {
  try {
    const res  = await fetch('https://openapi.taifex.com.tw/v1/DailyMarketReportFut', {
      headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)', 'Accept': 'application/json' },
    });
    if (!res.ok) return;
    const data = await res.json();

    // TX = 台指期; find the most recent date's near-month contract
    const txRecs = data.filter(r => r.Contract === 'TX');
    if (!txRecs.length) return;

    // Near-month only (lowest ContractMonth(Week) that looks like YYYYMM)
    const months = [...new Set(txRecs
      .map(r => r['ContractMonth(Week)'])
      .filter(m => /^\d{6}$/.test(m)))].sort();
    const nearMonth = months[0];
    const monthRecs = txRecs.filter(r => r['ContractMonth(Week)'] === nearMonth);

    // Session chronology within TAIFEX reporting:
    //   Date D 盤後 = night session that ENDED on date D morning (D-1 evening → D 05:00)
    //   Date D 一般 = regular session on date D (08:45–13:45)
    //   Date D+1 盤後 = night session after D's regular session (D 15:00 → D+1 05:00)
    //
    // So for records with the same date, 一般 is more recent than 盤後.
    // A 盤後 is only "most recent" if its date is strictly NEWER than the latest 一般 date.
    const latestRegDate  = monthRecs.filter(r => r.TradingSession === '一般').map(r => r.Date).sort().at(-1);
    const latestAHDate   = monthRecs.filter(r => r.TradingSession === '盤後').map(r => r.Date).sort().at(-1);

    let record;
    if (latestAHDate && latestRegDate && latestAHDate > latestRegDate) {
      // After-hours session is from the night AFTER the last regular session → use it
      record = monthRecs.find(r => r.TradingSession === '盤後' && r.Date === latestAHDate);
    } else {
      // Same date or no after-hours → regular session is more recent
      record = monthRecs.find(r => r.TradingSession === '一般' && r.Date === latestRegDate) ||
               monthRecs.find(r => r.TradingSession === '盤後' && r.Date === latestAHDate);
    }
    if (!record || !record.Last || record.Last === 'NULL') return;

    const price  = parseFloat(record.Last);
    const change = parseFloat(record.Change);
    const pct    = parseFloat(record['%']?.replace('%', '') ?? '');

    txfLastClose = {
      symbol:        'TXF=F',
      displayName:   '台指期',
      isFutures:     true,
      price,
      change:        isNaN(change) ? null : change,
      changePercent: isNaN(pct)    ? null : pct,
      previousClose: isNaN(change) ? null : price - change,
      marketState:   'CLOSED',
      currency:      'TWD',
      unavailable:   false,
      rtSource:       'taifex-api',
      lastDate:       record.Date,
      tradingSession: record.TradingSession,
    };
    console.log(`[TAIFEX API] last close ${price} (${record.TradingSession}, ${record.Date})`);
  } catch (e) {
    console.warn('[TAIFEX API] fetchTxfLastClose:', e.message.slice(0, 80));
  }
}

function connectTaifex() {
  if (rtReconnect) { clearTimeout(rtReconnect); rtReconnect = null; }
  if (rtWs && rtWs.readyState <= 1) return;

  const sid    = String(Math.floor(Math.random() * 999)).padStart(3, '0');
  const sessId = Math.random().toString(36).slice(2, 10);
  const wsUrl  = `wss://mis.taifex.com.tw/futures/rt/${sid}/${sessId}/websocket`;

  rtWs = new WebSocket(wsUrl, {
    headers: {
      'Origin':  'https://mis.taifex.com.tw',
      'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
      'Cookie':  rtCookies,
      'Referer': 'https://mis.taifex.com.tw/futures/',
    },
  });

  rtWs.on('open', () => {
    console.log('[TAIFEX] WS connected');
    // Subscribe to near-month TXF (both generic and specific symbol)
    const symbols = ['TXF', currentTxfSymbol()];
    rtWs.send(JSON.stringify([JSON.stringify({ type: 'subscribe', symbols })]));
  });

  rtWs.on('message', (raw) => {
    const data = raw.toString();
    if (data === 'h' || data === 'o') return; // heartbeat / open frame
    if (!data.startsWith('a')) return;
    try {
      const arr = JSON.parse(data.slice(1));
      for (const s of arr) {
        const msg = JSON.parse(s);
        if (msg.type !== 'quote') continue;
        const values = msg.quote?.values;
        if (!values) continue;

        const price   = parseFloat(values[QID.LAST_PRICE]);
        const ref     = parseFloat(values[QID.REF_PRICE]);
        if (isNaN(price)) continue;

        const change  = isNaN(ref) ? null : price - ref;
        const pct     = (change != null && ref !== 0) ? (change / ref) * 100 : null;

        txfQuote = {
          symbol:        'TXF=F',
          displayName:   '台指期',
          isFutures:     true,
          price,
          change,
          changePercent: pct,
          previousClose: isNaN(ref) ? null : ref,
          marketState:   'REGULAR',
          currency:      'TWD',
          unavailable:   false,
          rtSource:      'taifex',
        };
        console.log(`[TAIFEX] TXF ${price} (${pct?.toFixed(2)}%)`);
      }
    } catch { /* ignore parse errors */ }
  });

  rtWs.on('close', () => {
    console.log('[TAIFEX] WS closed — reconnecting in 30s');
    rtWs = null;
    rtReconnect = setTimeout(connectTaifex, 30_000);
  });

  rtWs.on('error', (e) => {
    console.warn('[TAIFEX] WS error:', e.message.slice(0, 80));
  });
}

// Boot TAIFEX connections
fetchTxfLastClose();                               // get last close immediately
setInterval(fetchTxfLastClose, 6 * 3600_000);      // refresh every 6 hours

fetchTaifexCookies().then((c) => {
  rtCookies = c;
  connectTaifex();
  // Refresh cookies + reconnect every 4 hours
  setInterval(async () => {
    rtCookies = await fetchTaifexCookies();
    if (rtWs) { try { rtWs.terminate(); } catch {} }
    connectTaifex();
  }, 4 * 3600_000);
});

// ─── Yahoo Finance v8 chart API ───────────────────────────────────────────────

function marketStateFromMeta(meta) {
  if (!meta?.currentTradingPeriod) return null;
  const now = Math.floor(Date.now() / 1000);
  const { pre, regular, post } = meta.currentTradingPeriod;
  if (regular && now >= regular.start && now < regular.end) return 'REGULAR';
  if (pre     && now >= pre.start     && now < pre.end)     return 'PRE';
  if (post    && now >= post.start    && now < post.end)    return 'POST';
  return 'CLOSED';
}

async function fetchSingleQuote(meta) {
  const url = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(meta.symbol)}?interval=1d&range=1d`;
  try {
    const res = await fetch(url, { headers: YF_HEADERS });
    if (!res.ok) return { ...meta, unavailable: true };
    const data = await res.json();
    const m    = data?.chart?.result?.[0]?.meta;
    if (!m || m.regularMarketPrice == null) return { ...meta, unavailable: true };

    const price  = m.regularMarketPrice;
    const prev   = m.chartPreviousClose;
    const change = prev != null ? price - prev : null;
    const pct    = (change != null && prev !== 0) ? (change / prev) * 100 : null;

    return {
      ...meta,
      price,
      change,
      changePercent: pct,
      previousClose: prev,
      marketState:   marketStateFromMeta(m),
      currency:      m.currency,
      unavailable:   false,
    };
  } catch {
    return { ...meta, unavailable: true };
  }
}

async function fetchAllQuotes() {
  const BATCH = 10;
  const results = [];
  for (let i = 0; i < ALL_META.length; i += BATCH) {
    const chunk = await Promise.all(ALL_META.slice(i, i + BATCH).map(fetchSingleQuote));
    results.push(...chunk);
  }
  const map = {};
  for (const r of results) map[r.symbol] = r;
  return map;
}

// ─── US Most Actives ──────────────────────────────────────────────────────────

async function getMostActives() {
  const url = 'https://query1.finance.yahoo.com/v1/finance/screener/predefined/saved' +
              '?scrIds=most_actives&formatted=false&lang=en-US&region=US&count=18';
  try {
    const res  = await fetch(url, { headers: YF_HEADERS });
    if (!res.ok) return [];
    const data = await res.json();
    const quotes = data?.finance?.result?.[0]?.quotes || [];
    return quotes.map(q => ({
      symbol:        q.symbol,
      displayName:   q.shortName || q.longName || q.symbol,
      price:         q.regularMarketPrice,
      change:        q.regularMarketChange,
      changePercent: q.regularMarketChangePercent,
      volume:        q.regularMarketVolume,
      currency:      q.currency || 'USD',
    })).sort((a, b) => (b.changePercent ?? -Infinity) - (a.changePercent ?? -Infinity));
  } catch (e) {
    console.warn('[MostActives]', e.message);
    return [];
  }
}

// ─── Routes ───────────────────────────────────────────────────────────────────

app.use(express.static(path.join(__dirname, 'public')));

app.get('/api/quotes', async (req, res) => {
  const now = Date.now();
  if (cache && now - cacheTime < CACHE_TTL) {
    return res.json(cache);
  }

  try {
    const [quoteMap, actives] = await Promise.all([fetchAllQuotes(), getMostActives()]);

    // Build each section; inject live data for BTC and TXF
    const build = (defs) => defs.map((meta) => {
      if (meta.symbol === 'BTC-USD') return btcQuote ?? quoteMap[meta.symbol] ?? { ...meta, unavailable: true };
      if (meta.symbol === 'TXF=F')  return txfQuote ?? txfLastClose ?? { ...meta, unavailable: true };
      return quoteMap[meta.symbol] ?? { ...meta, unavailable: true };
    });

    const result = {
      timestamp: now,
      stale: false,
      data: {
        actives,
        globalIndices: build(SYMBOL_GROUPS.globalIndices),
        commodities:   build(SYMBOL_GROUPS.commodities),
        usTech:        build(SYMBOL_GROUPS.usTech),
        taiwanADR:     build(SYMBOL_GROUPS.taiwanADR),
        asianIndices:  build(SYMBOL_GROUPS.asianIndices),
      },
    };

    cache     = result;
    cacheTime = now;
    res.json(result);
  } catch (err) {
    console.error('[API Error]', err.message);
    if (cache) return res.json({ ...cache, stale: true });
    res.status(500).json({ error: err.message });
  }
});

app.listen(PORT, () => {
  console.log(`\n  Financial Dashboard → http://localhost:${PORT}\n`);
});
