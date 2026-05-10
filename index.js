require('dotenv').config();
const { createClient } = require('@supabase/supabase-js');
const axios = require('axios');
const WebSocket = require('ws');
const fs = require('fs');
const path = require('path');

// Only markets with real-time WebSocket data on Twelve Data.
// International equity exchanges (LSE, XETRA, Tokyo, etc.) are typically
// delayed or end-of-day, so they're not worth streaming — fetch via REST instead.
const MARKET_HOURS = {
  us_stocks: { timezone: 'America/New_York', sessions: [['09:30', '16:00']], days: [1,2,3,4,5] },
  forex:     { timezone: 'UTC',              sessions: [['00:00', '24:00']], days: [1,2,3,4,5] },
  crypto:    { timezone: 'UTC',              sessions: [['00:00', '24:00']], days: [0,1,2,3,4,5,6] }
};

const SYMBOLS_CONFIG = [
  { symbol: 'AAPL',    market: 'us_stocks' },
  { symbol: 'TRP',     market: 'us_stocks' },
  { symbol: 'QQQ',     market: 'us_stocks' },
  { symbol: 'EUR/USD', market: 'forex' },
  { symbol: 'NZD/USD', market: 'forex' },
  { symbol: 'BTC/USD', market: 'crypto' },
  { symbol: 'ETH/USD', market: 'crypto' }
];

const ALL_SYMBOLS = SYMBOLS_CONFIG.map(s => s.symbol);

// ---------- EOD (end-of-day) markets — fetched via REST after close ----------
// Each market is polled 4 times after close to capture late EOD adjustments:
//   close, +30 min, +1h30 min, +2h30 min
const EOD_MARKETS = {
  uk:           { timezone: 'Europe/London',       close: '16:30', days: [1,2,3,4,5] },
  germany:      { timezone: 'Europe/Berlin',       close: '17:30', days: [1,2,3,4,5] },
  france:       { timezone: 'Europe/Paris',        close: '17:30', days: [1,2,3,4,5] },
  switzerland:  { timezone: 'Europe/Zurich',       close: '17:30', days: [1,2,3,4,5] },
  italy:        { timezone: 'Europe/Rome',         close: '17:30', days: [1,2,3,4,5] },
  spain:        { timezone: 'Europe/Madrid',       close: '17:30', days: [1,2,3,4,5] },
  japan:        { timezone: 'Asia/Tokyo',          close: '15:00', days: [1,2,3,4,5] },
  hong_kong:    { timezone: 'Asia/Hong_Kong',      close: '16:00', days: [1,2,3,4,5] },
  shanghai:     { timezone: 'Asia/Shanghai',       close: '15:00', days: [1,2,3,4,5] },
  india:        { timezone: 'Asia/Kolkata',        close: '15:30', days: [1,2,3,4,5] },
  korea:        { timezone: 'Asia/Seoul',          close: '15:30', days: [1,2,3,4,5] },
  australia:    { timezone: 'Australia/Sydney',    close: '16:00', days: [1,2,3,4,5] },
  brazil:       { timezone: 'America/Sao_Paulo',   close: '17:00', days: [1,2,3,4,5] },
  canada:       { timezone: 'America/Toronto',     close: '16:00', days: [1,2,3,4,5] }
};

// Add symbols here to start polling them. Format: { symbol: '<TwelveDataSymbol>', market: '<key from EOD_MARKETS>' }
const EOD_SYMBOLS_CONFIG = [
  // examples — uncomment and verify symbols against your Twelve Data plan:
  // { symbol: 'BARC.LSE',  market: 'uk' },
  // { symbol: 'SAP.XETR',  market: 'germany' },
  // { symbol: '7203.JPX',  market: 'japan' },
  // { symbol: '0700.HK',   market: 'hong_kong' },
  // { symbol: 'TCS.NSE',   market: 'india' },
];

const EOD_OFFSETS = [
  { minutes: 0,   label: 'close' },
  { minutes: 30,  label: 'close+30m' },
  { minutes: 90,  label: 'close+1h30m' },
  { minutes: 150, label: 'close+2h30m' }
];

const LOG_DIR = path.join(__dirname, 'logs');
if (!fs.existsSync(LOG_DIR)) fs.mkdirSync(LOG_DIR, { recursive: true });

const supabase = createClient(
  process.env.SUPABASE_URL,
  process.env.SUPABASE_SERVICE_ROLE_KEY,
  { realtime: { transport: WebSocket } }
);

const referencePrice = new Map();
const lastHistorySave = new Map();
const HISTORY_INTERVAL_MS = 60 * 1000;

// ---------- Market open/closed logic ----------

function getDowInTz(date, tz) {
  const map = { Sun:0, Mon:1, Tue:2, Wed:3, Thu:4, Fri:5, Sat:6 };
  return map[new Intl.DateTimeFormat('en-US', { timeZone: tz, weekday: 'short' }).format(date)];
}

function getHmInTz(date, tz) {
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone: tz, hour12: false, hour: '2-digit', minute: '2-digit'
  }).formatToParts(date);
  const h = parseInt(parts.find(p => p.type === 'hour').value, 10);
  const m = parseInt(parts.find(p => p.type === 'minute').value, 10);
  return [h, m];
}

function isMarketOpenAt(marketKey, date) {
  const cfg = MARKET_HOURS[marketKey];
  if (!cfg) return false;

  const dow = getDowInTz(date, cfg.timezone);
  if (!cfg.days.includes(dow)) return false;

  const [h, m] = getHmInTz(date, cfg.timezone);
  const nowMin = h * 60 + m;

  return cfg.sessions.some(([oStr, cStr]) => {
    const [oh, om] = oStr.split(':').map(Number);
    const [ch, cm] = cStr.split(':').map(Number);
    return nowMin >= (oh * 60 + om) && nowMin < (ch * 60 + cm);
  });
}

function isMarketOpen(marketKey) {
  return isMarketOpenAt(marketKey, new Date());
}

function getOpenSymbols() {
  return SYMBOLS_CONFIG
    .filter(s => isMarketOpen(s.market))
    .map(s => s.symbol);
}

// Find the next moment any of our configured markets will open.
// Searches minute-by-minute up to 7 days ahead.
function getNextMarketOpen() {
  const usedMarkets = [...new Set(SYMBOLS_CONFIG.map(s => s.market))];
  const now = new Date();

  for (let mins = 1; mins <= 7 * 24 * 60; mins++) {
    const future = new Date(now.getTime() + mins * 60000);
    for (const key of usedMarkets) {
      if (isMarketOpenAt(key, future)) return future;
    }
  }
  return null;
}

// ---------- Timezone helpers for EOD scheduling ----------

function getYmdInTz(date, tz) {
  return new Intl.DateTimeFormat('en-CA', {
    timeZone: tz, year: 'numeric', month: '2-digit', day: '2-digit'
  }).format(date).split('-').map(Number);
}

function getTzOffset(utcMs, tz) {
  const d = new Date(utcMs);
  const opts = { hour12: false, year:'numeric', month:'2-digit', day:'2-digit', hour:'2-digit', minute:'2-digit', second:'2-digit' };
  const parse = (s) => {
    const [dp, tp] = s.split(', ');
    const [mo, da, yr] = dp.split('/').map(Number);
    const [hh, mm, ss] = tp.split(':').map(Number);
    return Date.UTC(yr, mo-1, da, hh, mm, ss);
  };
  return parse(d.toLocaleString('en-US', { ...opts, timeZone: tz })) -
         parse(d.toLocaleString('en-US', { ...opts, timeZone: 'UTC' }));
}

function utcFromWall(y, m, d, h, min, tz) {
  const guess = Date.UTC(y, m, d, h, min);
  return guess - getTzOffset(guess, tz);
}

// ---------- EOD fetch + log ----------

async function fetchAndLogEod(marketKey, offsetLabel) {
  const symbols = EOD_SYMBOLS_CONFIG
    .filter(s => s.market === marketKey)
    .map(s => s.symbol);
  if (symbols.length === 0) return;

  const fetchedAt = new Date().toISOString();
  let data = {};

  try {
    const res = await axios.get('https://api.twelvedata.com/quote', {
      params: { symbol: symbols.join(','), apikey: process.env.TWELVE_API_KEY }
    });
    data = symbols.length === 1 ? { [symbols[0]]: res.data } : res.data;
  } catch (e) {
    console.log(`EOD fetch error [${marketKey} ${offsetLabel}]:`, e.message);
    appendEodLog({ fetched_at: fetchedAt, market: marketKey, offset: offsetLabel, error: e.message });
    return;
  }

  // Build rows for Supabase + a clean snapshot for the log
  const rows = [];
  const snapshot = {};

  for (const sym of symbols) {
    const q = data[sym] || {};
    const price = parseFloat(q.close ?? q.price);
    if (isNaN(price)) {
      snapshot[sym] = { error: q.message || 'no price' };
      continue;
    }
    const ref = parseFloat(q.previous_close ?? price);
    const change = price - ref;
    const changePct = ref ? (change / ref) * 100 : 0;
    const direction = change > 0 ? 'up' : change < 0 ? 'down' : 'flat';

    rows.push({
      symbol: sym,
      price,
      change,
      change_pct: changePct,
      direction,
      datetime: fetchedAt
    });
    snapshot[sym] = { price, change, change_pct: changePct, previous_close: ref };
  }

  if (rows.length > 0) {
    const { error } = await supabase
      .from('market_data')
      .upsert(rows, { onConflict: 'symbol' });
    if (error) console.log('EOD upsert error:', error);
  }

  appendEodLog({
    fetched_at: fetchedAt,
    market: marketKey,
    offset: offsetLabel,
    symbols: snapshot
  });

  console.log(`EOD [${marketKey} ${offsetLabel}] ${rows.length}/${symbols.length} symbols saved`);
}

function appendEodLog(entry) {
  const date = new Date().toISOString().slice(0, 10);
  const file = path.join(LOG_DIR, `eod-${date}.jsonl`);
  fs.appendFileSync(file, JSON.stringify(entry) + '\n');
}

// ---------- EOD scheduler ----------

function scheduleEodFetchesForMarket(marketKey) {
  const cfg = EOD_MARKETS[marketKey];
  if (!cfg) return;
  if (!EOD_SYMBOLS_CONFIG.some(s => s.market === marketKey)) return;

  const now = new Date();
  const dow = getDowInTz(now, cfg.timezone);
  if (!cfg.days.includes(dow)) return;

  const [y, m, d] = getYmdInTz(now, cfg.timezone);
  const [ch, cm] = cfg.close.split(':').map(Number);
  const closeUtc = utcFromWall(y, m - 1, d, ch, cm, cfg.timezone);

  for (const { minutes, label } of EOD_OFFSETS) {
    const fireAt = closeUtc + minutes * 60000;
    const delayMs = fireAt - now.getTime();
    if (delayMs <= 0) continue;

    setTimeout(() => fetchAndLogEod(marketKey, label), delayMs);
    console.log(`Scheduled EOD [${marketKey} ${label}] @ ${new Date(fireAt).toISOString()}`);
  }
}

function scheduleAllEodFetches() {
  for (const marketKey of Object.keys(EOD_MARKETS)) {
    scheduleEodFetchesForMarket(marketKey);
  }
}

// Re-run scheduler at 00:01 UTC every day so the next day's fetches get queued.
function scheduleDailyReschedule() {
  const now = new Date();
  const next = new Date(now);
  next.setUTCHours(0, 1, 0, 0);
  if (next <= now) next.setUTCDate(next.getUTCDate() + 1);
  setTimeout(() => {
    scheduleAllEodFetches();
    scheduleDailyReschedule();
  }, next - now);
}

// ---------- Reference prices ----------

async function loadReferencePrices() {
  const res = await axios.get('https://api.twelvedata.com/quote', {
    params: { symbol: ALL_SYMBOLS.join(','), apikey: process.env.TWELVE_API_KEY }
  });

  for (const symbol of ALL_SYMBOLS) {
    const quote = res.data[symbol] || res.data;
    const ref = parseFloat(quote.previous_close ?? quote.close);
    if (!isNaN(ref)) {
      referencePrice.set(symbol, ref);
      console.log(`Reference price for ${symbol}: ${ref}`);
    } else {
      console.log(`No reference price for ${symbol}, change will start from first tick`);
    }
  }
}

// ---------- Save price ----------

async function savePrice(symbol, price) {
  const p = parseFloat(price);
  const ref = referencePrice.get(symbol) ?? p;
  if (!referencePrice.has(symbol)) referencePrice.set(symbol, p);

  const change = p - ref;
  const changePct = ref ? (change / ref) * 100 : 0;
  const direction = change > 0 ? 'up' : change < 0 ? 'down' : 'flat';
  const datetime = new Date().toISOString();

  const now = Date.now();
  const shouldSaveHistory =
    now - (lastHistorySave.get(symbol) ?? 0) >= HISTORY_INTERVAL_MS;

  const tasks = [
    supabase
      .from('market_data')
      .upsert(
        [{ symbol, price: p, change, change_pct: changePct, direction, datetime }],
        { onConflict: 'symbol' }
      )
  ];

  if (shouldSaveHistory) {
    lastHistorySave.set(symbol, now);
    tasks.push(
      supabase
        .from('price_history')
        .insert([{ symbol, price: p, datetime }])
    );
  }

  const [latest, history] = await Promise.all(tasks);

  if (latest.error) console.log('Upsert error:', latest.error);
  if (history?.error) console.log('History insert error:', history.error);
  if (!latest.error && !history?.error) {
    const tag = shouldSaveHistory ? ' [history]' : '';
    console.log(`${symbol} @ ${p} (${direction} ${changePct.toFixed(3)}%)${tag}`);
  }
}

// ---------- Markets table sync ----------

async function loadMarketState() {
  try {
    const res = await axios.get('https://api.twelvedata.com/market_state', {
      params: { apikey: process.env.TWELVE_API_KEY }
    });

    const markets = Array.isArray(res.data) ? res.data : [];
    if (markets.length === 0) {
      console.log('No market state data returned');
      return;
    }

    const rows = markets
      .filter(m => m.code)
      .map(m => ({
        code: m.code,
        name: m.name,
        country: m.country ?? null,
        is_market_open: !!m.is_market_open,
        time_after_open: m.time_after_open ?? null,
        time_to_open: m.time_to_open ?? null,
        time_to_close: m.time_to_close ?? null,
        updated_at: new Date().toISOString()
      }));

    const { error } = await supabase
      .from('markets')
      .upsert(rows, { onConflict: 'code' });

    if (error) console.log('Markets upsert error:', error);
    else console.log(`Updated ${rows.length} markets`);
  } catch (err) {
    console.log('Market state fetch error:', err.message);
  }
}

async function cleanupOldHistory() {
  const cutoff = new Date(Date.now() - 7 * 24 * 60 * 60 * 1000).toISOString();
  const { error, count } = await supabase
    .from('price_history')
    .delete({ count: 'exact' })
    .lt('datetime', cutoff);

  if (error) console.log('Cleanup error:', error);
  else console.log(`Cleanup: removed ${count ?? 0} rows older than 7 days`);
}

// ---------- WebSocket ----------

const WS_URL = `wss://ws.twelvedata.com/v1/quotes/price?apikey=${process.env.TWELVE_API_KEY}`;
const HEARTBEAT_TIMEOUT_MS = 30 * 1000;
const MAX_BACKOFF_MS = 30 * 1000;
const SUBSCRIPTION_CHECK_MS = 60 * 1000;

let reconnectAttempts = 0;
let heartbeatTimer = null;
let socket = null;
let idleTimer = null;
let intentionalClose = false;
const subscribed = new Set();

function resetHeartbeatWatchdog() {
  clearTimeout(heartbeatTimer);
  heartbeatTimer = setTimeout(() => {
    console.log(`No heartbeat in ${HEARTBEAT_TIMEOUT_MS / 1000}s — forcing reconnect`);
    if (socket) socket.terminate();
  }, HEARTBEAT_TIMEOUT_MS);
}

function scheduleReconnect() {
  const delay = Math.min(1000 * 2 ** reconnectAttempts, MAX_BACKOFF_MS);
  reconnectAttempts++;
  console.log(`Reconnecting in ${delay / 1000}s (attempt ${reconnectAttempts})`);
  setTimeout(connect, delay);
}

function updateSubscriptions() {
  if (!socket || socket.readyState !== WebSocket.OPEN) return;

  const wanted = new Set(getOpenSymbols());
  const toAdd = [...wanted].filter(s => !subscribed.has(s));
  const toRemove = [...subscribed].filter(s => !wanted.has(s));

  if (toAdd.length) {
    socket.send(JSON.stringify({ action: 'subscribe', params: { symbols: toAdd.join(',') } }));
    toAdd.forEach(s => subscribed.add(s));
    console.log(`Subscribed (market opened): ${toAdd.join(', ')}`);
  }

  if (toRemove.length) {
    socket.send(JSON.stringify({ action: 'unsubscribe', params: { symbols: toRemove.join(',') } }));
    toRemove.forEach(s => subscribed.delete(s));
    console.log(`Unsubscribed (market closed): ${toRemove.join(', ')}`);
  }

  if (!toAdd.length && !toRemove.length) {
    console.log(`Subscriptions unchanged — ${subscribed.size} active: ${[...subscribed].join(', ') || '(none)'}`);
  }

  checkIdle();
}

function checkIdle() {
  if (subscribed.size > 0) return;
  if (idleTimer) return;

  const nextOpen = getNextMarketOpen();
  if (!nextOpen) {
    console.log('No upcoming market sessions — staying connected idle.');
    return;
  }

  // Wake up 30s before the next market opens, so subscribe fires right at the open.
  const delayMs = Math.max(0, nextOpen.getTime() - Date.now() - 30 * 1000);
  const minutes = Math.round(delayMs / 60000);
  console.log(`All markets closed. Next opens at ${nextOpen.toLocaleString()} (${minutes} min) — sleeping WS until then.`);

  intentionalClose = true;
  if (socket && socket.readyState === WebSocket.OPEN) socket.close();

  idleTimer = setTimeout(() => {
    idleTimer = null;
    console.log('Wake-up — market about to open. Reconnecting...');
    connect();
  }, delayMs);
}

function connect() {
  socket = new WebSocket(WS_URL);

  socket.on('open', () => {
    console.log('WebSocket connected');
    reconnectAttempts = 0;
    subscribed.clear();
    updateSubscriptions();
    resetHeartbeatWatchdog();
  });

  socket.on('message', (raw) => {
    resetHeartbeatWatchdog();
    const msg = JSON.parse(raw.toString());
    if (msg.event === 'price') {
      savePrice(msg.symbol, msg.price);
    } else if (msg.event === 'heartbeat') {
      // silent — watchdog already reset above
    } else {
      console.log('Event:', msg);
    }
  });

  socket.on('error', (err) => console.log('WS error:', err.message));

  socket.on('close', (code, reason) => {
    clearTimeout(heartbeatTimer);
    console.log(`WS closed (code=${code}${reason ? `, reason=${reason}` : ''})`);
    if (intentionalClose) {
      intentionalClose = false;
      return;
    }
    scheduleReconnect();
  });
}

// ---------- Startup ----------

(async () => {
  await loadReferencePrices();
  await cleanupOldHistory();
  await loadMarketState();
  setInterval(cleanupOldHistory, 6 * 60 * 60 * 1000);
  setInterval(loadMarketState, 5 * 60 * 1000);
  setInterval(updateSubscriptions, SUBSCRIPTION_CHECK_MS);
  scheduleAllEodFetches();
  scheduleDailyReschedule();
  connect();
})();
