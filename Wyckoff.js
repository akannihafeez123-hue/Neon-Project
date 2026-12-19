#!/usr/bin/env node
// WYCKOFF INSTITUTIONAL STAGE EXECUTION — NEON-OPTIMIZED SINGLE-FILE EDITION
// Node.js 20+. One source file; package.json installs the PostgreSQL driver.
// CommonJS entrypoint for hosts that launch this file with `node Wyckoff.js`.
// This avoids requiring package.json "type": "module" on the hosting panel.
const { createRequire } = require('node:module');
const fs = require('node:fs');
const path = require('node:path');
const http = require('node:http');
const process = require('node:process');
const externalRequire = createRequire(__filename);
// Tiny .env reader so dotenv is not required.
try {
  const envPath = path.resolve(process.cwd(), '.env');
  if (fs.existsSync(envPath)) for (const raw of fs.readFileSync(envPath, 'utf8').split(/\r?\n/)) {
    const line = raw.trim(); if (!line || line.startsWith('#')) continue;
    const i = line.indexOf('='); if (i < 1) continue;
    const key = line.slice(0, i).trim(); let value = line.slice(i + 1).trim();
    if ((value.startsWith('"') && value.endsWith('"')) || (value.startsWith("'") && value.endsWith("'"))) value = value.slice(1, -1);
    if (process.env[key] === undefined) process.env[key] = value;
  }
} catch (e) { console.warn('Could not read .env:', e.message); }
const __modules = Object.create(null), __cache = Object.create(null);
function __define(id, factory) { __modules[id] = factory; }
function __resolve(from, request) {
  if (!request.startsWith('.')) return request;
  const parts = from.split('/'); parts.pop();
  for (const p of request.split('/')) { if (p === '.' || !p) continue; if (p === '..') parts.pop(); else parts.push(p); }
  let id = parts.join('/'); if (!id.endsWith('.js')) id += '.js'; return id;
}
function __require(from, request) {
  const id = __resolve(from, request);
  if (!id.endsWith('.js')) return externalRequire(id);
  if (__cache[id]) return __cache[id].exports;
  const factory = __modules[id]; if (!factory) throw new Error('Bundled module not found: ' + id);
  const module = { exports: {} }; __cache[id] = module;
  factory(module.exports, (r) => __require(id, r)); return module.exports;
}

__define("config.js", (exports, require) => {


const num = (key, fallback) => {
  const n = Number(process.env[key]);
  return Number.isFinite(n) ? n : fallback;
};
const bool = (key, fallback) => process.env[key] == null ? fallback : /^(1|true|yes)$/i.test(process.env[key]);
const list = (key, fallback) => (process.env[key] || fallback).split(',').map(x => x.trim()).filter(Boolean);

const config = {
  port: num('PORT', 3000),
  databaseUrl: process.env.DATABASE_URL || '',
  pgSsl: bool('PG_SSL', true),
  pgPoolMax: Math.max(1, Math.min(2, num('PG_POOL_MAX', 2))),
  pgIdleTimeoutMs: Math.max(1000, num('PG_IDLE_TIMEOUT_MS', 10000)),
  pgConnectionTimeoutMs: Math.max(3000, num('PG_CONNECTION_TIMEOUT_MS', 20000)),
  dbCleanupDays: Math.max(3, num('DB_CLEANUP_DAYS', 14)),
  dbSignalRetentionDays: Math.max(7, num('DB_SIGNAL_RETENTION_DAYS', 90)),
  dbCampaignPersistMs: Math.max(60000, num('DB_CAMPAIGN_PERSIST_MS', 900000)),
  telegramToken: process.env.TELEGRAM_BOT_TOKEN || '',
  telegramChatId: process.env.TELEGRAM_CHAT_ID || '',
  exchanges: list('EXCHANGES', 'bybit,bitget'),
  marketCategory: process.env.MARKET_CATEGORY || 'linear',
  quoteAsset: process.env.QUOTE_ASSET || 'USDT',
  universeLimit: num('UNIVERSE_LIMIT', 0),
  minTurnover: num('MIN_24H_TURNOVER_USDT', 1000000),
  concurrency: Math.max(1, Math.min(2, num('SCAN_CONCURRENCY', 2))),
  batchSize: Math.max(1, num('SCAN_BATCH_SIZE', 40)),
  scanIntervalMs: Math.max(15000, num('SCAN_INTERVAL_MS', 60000)),
  scanItemGapMs: Math.max(0, num('SCAN_ITEM_GAP_MS', 35)),
  batchPauseMs: Math.max(100, num('SCAN_BATCH_PAUSE_MS', 350)),
  cooldownMinutes: num('SYMBOL_COOLDOWN_MINUTES', 240),
  timeframes: list('TIMEFRAMES', '1d,4h,1h'),
  primaryTf: process.env.PRIMARY_TIMEFRAME || '4h',
  entryTf: '1h', // Intraday execution is deliberately fixed to closed 1H candles; no scalp entry timeframe.
  // High-conviction campaign qualification: overall score plus independent institutional, VECTOR, phase and MTF floors.
  minScore: Math.max(70, num('MIN_WYCKOFF_SCORE', 70)),
  minVectorScore: Math.max(65, num('MIN_WYCKOFF_VECTOR_SCORE', 65)),
  minInstitutionalScore: Math.max(60, num('MIN_WYCKOFF_INSTITUTIONAL_SCORE', 60)),
  minPhaseConfidence: Math.max(75, num('MIN_PHASE_CONFIDENCE', 75)),
  minMtfAlignment: Math.max(60, num('MIN_WYCKOFF_MTF_ALIGNMENT', 60)),
  minRR: num('MIN_RISK_REWARD', 1.5),
  // Keep campaign invalidation just beyond the protective stop; 0 means same level.
  structuralInvalidationBufferAtr: Math.max(0, num('STRUCTURAL_INVALIDATION_BUFFER_ATR', 0.05)),
  maxEntryExtensionAtr: num('MAX_ENTRY_EXTENSION_ATR', 1.8),
  // Deprecated compatibility settings. Wyckoff qualification never requires PLVD pools.
  requireSweep: false,
  plvdRequireAll: false,
  minPoolCount: 0,
  requireClosed: bool('REQUIRE_CLOSED_CANDLES', true),
  timeoutMs: num('HTTP_TIMEOUT_MS', 12000),
  retries: num('REQUEST_RETRIES', 2),
  logLevel: process.env.LOG_LEVEL || 'info'
};

exports.config = config;
});

__define("database/store.js", (exports, require) => {
const {config} = require("../config.js");
const {log} = require("../logger.js");
const {buildCampaignState} = require("../wyckoff/campaign-state.js");
const pg = require("pg");




const {Pool}=pg;
let pool=null;
// Avoid repeating identical Neon writes for every one-minute market scan.
const campaignWriteCache=new Map();
const poolWriteCache=new Map();
const memorySignalSent=new Set();
const memorySignalPending=new Map();
function dbEnabled(){return !!config.databaseUrl;}
async function initDb(){
  if(!dbEnabled()){log.warn('DATABASE_URL not set; running without durable persistence');return;}
  pool=new Pool({connectionString:config.databaseUrl,max:config.pgPoolMax,ssl:config.pgSsl?{rejectUnauthorized:false}:false,
    idleTimeoutMillis:config.pgIdleTimeoutMs,connectionTimeoutMillis:config.pgConnectionTimeoutMs,
    keepAlive:true,keepAliveInitialDelayMillis:10000,statement_timeout:20000,query_timeout:25000,
    application_name:'wyckoff-intelligence-wispbyte'});
  pool.on('error',e=>log.warn('Neon idle client error',e.message));
  let connected=false,lastError;
  for(let attempt=0;attempt<5&&!connected;attempt++){
    try{await pool.query('SELECT 1');connected=true;}catch(e){lastError=e;log.warn(`Neon connection attempt ${attempt+1}/5 failed`,e.message);if(attempt<4)await new Promise(r=>setTimeout(r,1500*(attempt+1)));}
  }
  if(!connected)throw lastError||new Error('Could not connect to Neon');
  await pool.query("CREATE TABLE IF NOT EXISTS wyckoff_campaigns (\n  id BIGSERIAL PRIMARY KEY,\n  exchange TEXT NOT NULL, symbol TEXT NOT NULL, timeframe TEXT NOT NULL,\n  phase TEXT NOT NULL, direction TEXT NOT NULL, confidence INTEGER NOT NULL DEFAULT 0,\n  score INTEGER NOT NULL DEFAULT 0, state JSONB NOT NULL,\n  first_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(), last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),\n  invalidated_at TIMESTAMPTZ,\n  UNIQUE(exchange,symbol,timeframe)\n);\nCREATE TABLE IF NOT EXISTS wyckoff_signals (\n  id BIGSERIAL PRIMARY KEY, dedupe_key TEXT NOT NULL UNIQUE,\n  exchange TEXT NOT NULL, symbol TEXT NOT NULL, direction TEXT NOT NULL, timeframe TEXT NOT NULL,\n  score INTEGER NOT NULL, entry NUMERIC, stop NUMERIC, target NUMERIC,\n  payload JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), telegram_sent_at TIMESTAMPTZ\n);\nCREATE TABLE IF NOT EXISTS wyckoff_liquidity_pools (\n  id BIGSERIAL PRIMARY KEY, exchange TEXT NOT NULL, symbol TEXT NOT NULL, timeframe TEXT NOT NULL,\n  pool_id TEXT NOT NULL, side TEXT NOT NULL, level NUMERIC NOT NULL, touches INTEGER NOT NULL DEFAULT 1,\n  status TEXT NOT NULL DEFAULT 'PENDING', source_time BIGINT,\n  detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),\n  swept_at BIGINT, UNIQUE(exchange,symbol,timeframe,pool_id)\n);\nCREATE TABLE IF NOT EXISTS wyckoff_scan_runs (\n  id BIGSERIAL PRIMARY KEY, started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),\n  finished_at TIMESTAMPTZ, exchange TEXT NOT NULL, symbols_seen INTEGER NOT NULL DEFAULT 0,\n  symbols_analyzed INTEGER NOT NULL DEFAULT 0, errors INTEGER NOT NULL DEFAULT 0\n);\nCREATE INDEX IF NOT EXISTS idx_campaign_active ON wyckoff_campaigns(exchange,phase,last_seen DESC);\nCREATE INDEX IF NOT EXISTS idx_signals_recent ON wyckoff_signals(created_at DESC);\nCREATE INDEX IF NOT EXISTS idx_pools_pending ON wyckoff_liquidity_pools(exchange,symbol,status);\n\nALTER TABLE wyckoff_liquidity_pools\n  ADD COLUMN IF NOT EXISTS active BOOLEAN NOT NULL DEFAULT TRUE;\nCREATE INDEX IF NOT EXISTS idx_pools_active_pending\n  ON wyckoff_liquidity_pools(exchange,symbol,timeframe,active,status);\n");
  log.info('Neon/PostgreSQL connection established; schema verified');
}
async function query(sql,params=[]){if(!pool)return null;return pool.query(sql,params);}
function safeDbInt(value, fallback=0){
  const n=Number(value);
  return Number.isFinite(n) ? Math.trunc(n) : fallback;
}
function safeDbBigInt(value){
  if(value===null||value===undefined||value==='')return null;
  const n=Number(value);
  return Number.isFinite(n) ? Math.trunc(n) : null;
}
async function saveCampaign(exchange,symbol,tf,analysis){
  if(!pool)return;
  const p=analysis.primary;
  const key=`${exchange}:${symbol}:${tf}`;
  // Analysis content is stable between closed candles. Exclude volatile
  // campaignMemory timestamps so unchanged candles do not trigger DB traffic.
  const signature=JSON.stringify(analysis);
  const cached=campaignWriteCache.get(key);
  if(cached && cached.signature===signature && Date.now()-cached.at<config.dbCampaignPersistMs)return;
  let previous=cached?.memory||null;
  if(!cached){
    const prior=await query('SELECT state->\'campaignMemory\' AS memory FROM wyckoff_campaigns WHERE exchange=$1 AND symbol=$2 AND timeframe=$3', [exchange,symbol,tf]);
    previous=prior?.rows?.[0]?.memory||null;
  }
  const memory=buildCampaignState(previous,analysis);
  const snapshot={...analysis,campaignMemory:memory};
  p.campaignMemory=memory;
  const safeInt=(v,fallback=0)=>Number.isFinite(Number(v))?Math.round(Number(v)):fallback;
  await query(`INSERT INTO wyckoff_campaigns(exchange,symbol,timeframe,phase,direction,confidence,score,state,last_seen)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8,NOW())
    ON CONFLICT(exchange,symbol,timeframe) DO UPDATE SET phase=EXCLUDED.phase,direction=EXCLUDED.direction,
    confidence=EXCLUDED.confidence,score=EXCLUDED.score,state=EXCLUDED.state,last_seen=NOW(),
    invalidated_at=CASE WHEN EXCLUDED.state->'primary'->'execution'->>'status'='INVALIDATED' THEN NOW() ELSE wyckoff_campaigns.invalidated_at END`,
    [exchange,symbol,tf,String(p.phase||'UNKNOWN'),String(p.direction||'NEUTRAL'),safeInt(p.confidence),safeInt(analysis.score),JSON.stringify(snapshot)]);
  campaignWriteCache.set(key,{signature,memory,at:Date.now()});
}
async function savePools(exchange,symbol,tf,pools){
  if(!pool){const rows=Array.isArray(pools)?pools:[];const swept=rows.filter(x=>String(x?.status||'').toUpperCase()==='SWEPT'||x?.swept).length;return {total:rows.length,swept,pending:Math.max(0,rows.length-swept)};}
  // Collapse duplicate conflict keys before one bulk INSERT; PostgreSQL rejects
  // ON CONFLICT when the same target row occurs twice in a single statement.
  const unique=new Map();
  for(const raw of (Array.isArray(pools)?pools:[])){
    if(!raw || raw.poolId==null || !Number.isFinite(Number(raw.level)))continue;
    const key=String(raw.poolId),prior=unique.get(key);
    if(!prior){unique.set(key,{...raw,poolId:key});continue;}
    const swept=String(prior.status||'').toUpperCase()==='SWEPT'||String(raw.status||'').toUpperCase()==='SWEPT';
    unique.set(key,{...prior,...raw,poolId:key,status:swept?'SWEPT':(raw.status||prior.status||'PENDING'),
      sweptAt:prior.sweptAt??raw.sweptAt??null,touches:Math.max(Number(prior.touches)||1,Number(raw.touches)||1)});
  }
  const rows=[...unique.values()].slice(0,100);
  const cacheKey=`${exchange}:${symbol}:${tf}`;
  const poolSignature=JSON.stringify(rows.map(x=>[x.poolId,x.side,x.level,x.touches,x.status,x.sourceTime,x.sweptAt]));
  if(poolWriteCache.get(cacheKey)===poolSignature){
    const swept=rows.filter(x=>String(x.status||'').toUpperCase()==='SWEPT'||x.swept).length;
    return {total:rows.length,swept,pending:Math.max(0,rows.length-swept)};
  }
  await query(`UPDATE wyckoff_liquidity_pools SET active=FALSE
    WHERE exchange=$1 AND symbol=$2 AND timeframe=$3 AND active=TRUE`,[exchange,symbol,tf]);
  if(!rows.length){
    const counts=await query(`SELECT COUNT(*)::int total,COUNT(*) FILTER(WHERE status='SWEPT')::int swept,COUNT(*) FILTER(WHERE status='PENDING')::int pending FROM wyckoff_liquidity_pools WHERE exchange=$1 AND symbol=$2 AND timeframe=$3 AND active=TRUE`,[exchange,symbol,tf]);
    poolWriteCache.set(cacheKey,poolSignature);
    return counts?.rows?.[0]||{total:0,swept:0,pending:0};
  }
  const values=[],params=[];
  for(let i=0;i<rows.length;i++){
    const p=rows[i],n=params.length;
    const safeBigInt=v=>{if(v==null||v==='')return null;const n=Number(v);return Number.isFinite(n)?Math.trunc(n):null;};
    const level=Number(p.level); if(!Number.isFinite(level))continue;
    params.push(exchange,symbol,tf,p.poolId,String(p.side||'UNKNOWN'),level,Math.max(1,Number.isFinite(Number(p.touches))?Math.trunc(Number(p.touches)):1),String(p.status||'PENDING').toUpperCase(),safeBigInt(p.sourceTime??p.firstSeen),safeBigInt(p.sweptAt));
    values.push(`($${n+1},$${n+2},$${n+3},$${n+4},$${n+5},$${n+6},$${n+7},$${n+8},$${n+9},NOW(),$${n+10},TRUE)`);
  }
  const counts=await query(`WITH upserted AS (
    INSERT INTO wyckoff_liquidity_pools
      (exchange,symbol,timeframe,pool_id,side,level,touches,status,source_time,last_seen,swept_at,active)
      VALUES ${values.join(',')}
      ON CONFLICT(exchange,symbol,timeframe,pool_id) DO UPDATE SET
      level=EXCLUDED.level,touches=GREATEST(wyckoff_liquidity_pools.touches,EXCLUDED.touches),
      status=CASE WHEN wyckoff_liquidity_pools.status='SWEPT' THEN 'SWEPT' ELSE EXCLUDED.status END,
      last_seen=NOW(),swept_at=COALESCE(wyckoff_liquidity_pools.swept_at,EXCLUDED.swept_at),active=TRUE
      RETURNING 1
  )
  SELECT COUNT(*)::int total,COUNT(*) FILTER(WHERE status='SWEPT')::int swept,
    COUNT(*) FILTER(WHERE status='PENDING')::int pending
  FROM wyckoff_liquidity_pools WHERE exchange=$1 AND symbol=$2 AND timeframe=$3 AND active=TRUE`,params);
  poolWriteCache.set(cacheKey,poolSignature);
  return counts?.rows?.[0]||{total:0,swept:0,pending:0};
}
async function cleanupDb(){
  if(!pool)return;
  const days=config.dbCleanupDays;
  await query(`DELETE FROM wyckoff_liquidity_pools WHERE active=FALSE AND last_seen<NOW()-($1::text||' days')::interval`,[String(days)]);
  await query(`DELETE FROM wyckoff_signals WHERE created_at<NOW()-($1::text||' days')::interval`,[String(config.dbSignalRetentionDays)]);
  await query(`DELETE FROM wyckoff_campaigns WHERE last_seen<NOW()-($1::text||' days')::interval`,[String(days)]);
  log.info('Neon retention cleanup completed');
}

async function getPoolCounts(exchange,symbol,tf){
  if(!pool)return {total:0,swept:0,pending:0};
  const r=await query(`SELECT COUNT(*)::int total,COUNT(*) FILTER(WHERE status='SWEPT')::int swept,
    COUNT(*) FILTER(WHERE status='PENDING')::int pending FROM wyckoff_liquidity_pools WHERE exchange=$1 AND symbol=$2 AND timeframe=$3 AND active=TRUE`,[exchange,symbol,tf]);
  return r?.rows?.[0]||{total:0,swept:0,pending:0};
}
async function saveSignal(signal){
  const safe=(v)=>Number.isFinite(Number(v))?Number(v):null;
  if(!Number.isFinite(Number(signal.score))||!Number.isFinite(safe(signal.entry))||!Number.isFinite(safe(signal.stop))||!Number.isFinite(safe(signal.target)))
    throw new Error('Refusing to persist signal with non-finite score/entry/stop/target');
  if(!pool){if(memorySignalSent.has(signal.dedupeKey))return {inserted:false,alreadySent:true};const inserted=!memorySignalPending.has(signal.dedupeKey);memorySignalPending.set(signal.dedupeKey,signal);return {inserted,alreadySent:false};}
  const r=await query(`INSERT INTO wyckoff_signals(dedupe_key,exchange,symbol,direction,timeframe,score,entry,stop,target,payload)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT(dedupe_key) DO NOTHING RETURNING id`,
    [signal.dedupeKey,signal.exchange,signal.symbol,signal.direction,signal.timeframe,Math.round(Number(signal.score)),safe(signal.entry),safe(signal.stop),safe(signal.target),JSON.stringify(signal)]);
  if((r?.rowCount||0)>0)return {inserted:true,alreadySent:false,id:r.rows[0].id};
  const prior=await query('SELECT id,telegram_sent_at FROM wyckoff_signals WHERE dedupe_key=$1',[signal.dedupeKey]);
  return {inserted:false,alreadySent:!!prior?.rows?.[0]?.telegram_sent_at,id:prior?.rows?.[0]?.id};
}
async function markTelegramSent(dedupeKey){memorySignalPending.delete(dedupeKey);memorySignalSent.add(dedupeKey);await query('UPDATE wyckoff_signals SET telegram_sent_at=NOW() WHERE dedupe_key=$1',[dedupeKey]);}
async function getPendingSignals(limit=25){
  if(!pool)return [...memorySignalPending.values()].filter(x=>x?.trapGuard?.passed===true).slice(0,limit);
  const r=await query("SELECT payload FROM wyckoff_signals WHERE telegram_sent_at IS NULL AND payload->'trapGuard'->>'passed'='true' ORDER BY created_at ASC LIMIT $1",[limit]);
  return (r?.rows||[]).map(x=>x.payload).filter(x=>x&&x.dedupeKey);
}
async function getActiveCampaigns(limit=30){
  if(!pool)return [];
  const r=await query(`SELECT exchange,symbol,timeframe,phase,direction,confidence,score,last_seen,state
    FROM wyckoff_campaigns WHERE last_seen>NOW()-INTERVAL '24 hours' ORDER BY last_seen DESC LIMIT $1`,[limit]);
  return r?.rows||[];
}
async function closeDb(){if(pool)await pool.end();}

exports.dbEnabled = dbEnabled;
exports.initDb = initDb;
exports.query = query;
exports.saveCampaign = saveCampaign;
exports.savePools = savePools;
exports.getPoolCounts = getPoolCounts;
exports.cleanupDb = cleanupDb;
exports.saveSignal = saveSignal;
exports.markTelegramSent = markTelegramSent;
exports.getPendingSignals = getPendingSignals;
exports.getActiveCampaigns = getActiveCampaigns;
exports.closeDb = closeDb;
});

__define("exchanges/index.js", (exports, require) => {
const {config} = require("../config.js");
const {getJson} = require("../utils/http.js");



const tfBybit = {'5m':'5','15m':'15','1h':'60','4h':'240','1d':'D'};
const tfBitget = {'5m':'5m','15m':'15m','1h':'1H','4h':'4H','1d':'1D'};
const base = {
  bybit:'https://api.bybit.com',
  bitget:'https://api.bitget.com'
};
const universeCache = new Map();
const UNIVERSE_CACHE_TTL_MS = 120000;

async function bybitUniverse() {
  let cursor='', all=[];
  do {
    const q=new URLSearchParams({category:config.marketCategory, limit:'1000'});
    if(cursor) q.set('cursor',cursor);
    const j=await getJson(`${base.bybit}/v5/market/instruments-info?${q}`);
    if(j.retCode!==0) throw new Error(`Bybit instruments: ${j.retMsg}`);
    all.push(...(j.result?.list||[])); cursor=j.result?.nextPageCursor||'';
  } while(cursor);
  const tick=await getJson(`${base.bybit}/v5/market/tickers?category=${config.marketCategory}`);
  const ticks=new Map((tick.result?.list||[]).map(x=>[x.symbol,x]));
  return all.filter(x=>x.status==='Trading' && x.quoteCoin===config.quoteAsset && x.contractType?.includes('Linear'))
    .map(x=>({symbol:x.symbol, turnover:Number(ticks.get(x.symbol)?.turnover24h||0), exchange:'bybit'}))
    .filter(x=>x.turnover>=config.minTurnover);
}
async function bitgetUniverse() {
  const [inst,tick]=await Promise.all([
    getJson(`${base.bitget}/api/v2/mix/market/contracts?productType=USDT-FUTURES`),
    getJson(`${base.bitget}/api/v2/mix/market/tickers?productType=USDT-FUTURES`)
  ]);
  if(inst.code!=='00000') throw new Error(`Bitget contracts: ${inst.msg}`);
  const ticks=new Map((tick.data||[]).map(x=>[x.symbol,x]));
  return (inst.data||[]).filter(x=>x.symbolStatus==='normal' && x.quoteCoin===config.quoteAsset)
    .map(x=>({symbol:x.symbol,turnover:Number(ticks.get(x.symbol)?.usdtVolume||0),exchange:'bitget'}))
    .filter(x=>x.turnover>=config.minTurnover);
}
async function getUniverse(exchange) {
  const now=Date.now(),cached=universeCache.get(exchange);
  if(cached && now-cached.at<UNIVERSE_CACHE_TTL_MS)return cached.rows;
  const fetched=exchange==='bybit'?await bybitUniverse():exchange==='bitget'?await bitgetUniverse():[];
  // Some exchange pagination responses can repeat a contract. De-duplicate by
  // exchange + symbol so one market is never analysed concurrently twice.
  const unique=new Map();
  for(const row of fetched){const key=String(row.symbol||'').toUpperCase();if(!key)continue;const old=unique.get(key);if(!old||Number(row.turnover)>Number(old.turnover))unique.set(key,row);}
  const rows=[...unique.values()].sort((a,b)=>b.turnover-a.turnover);
  universeCache.set(exchange,{at:now,rows});
  return config.universeLimit>0?rows.slice(0,config.universeLimit):rows;
}
const candleCache = new Map();
const CANDLE_PERIOD_MS = {'15m':900000,'1h':3600000,'4h':14400000,'1d':86400000};
const CANDLE_CACHE_MAX_AGE = {'15m':300000,'1h':600000,'4h':900000,'1d':1800000};
const CANDLE_CACHE_MAX = 1800;
function candleCacheTtl(timeframe,now=Date.now()){
  const period=CANDLE_PERIOD_MS[timeframe]||0,maxAge=CANDLE_CACHE_MAX_AGE[timeframe]||0;
  if(!period||!maxAge)return 0;
  // Expire shortly after the next UTC candle boundary so closed-candle
  // analysis never remains pinned to a prior timeframe close.
  const untilClose=period-(now%period)+2500;
  return Math.max(5000,Math.min(maxAge,untilClose));
}
async function getCandles(exchange,symbol,timeframe,limit=240) {
  const ttl=candleCacheTtl(timeframe);
  const cacheKey=`${exchange}:${symbol}:${timeframe}:${limit}`;
  const now=Date.now(),cached=ttl>0?candleCache.get(cacheKey):null;
  if(cached && now-cached.at<ttl){candleCache.delete(cacheKey);candleCache.set(cacheKey,cached);return cached.rows;}
  try {
    let rows;
    if(exchange==='bybit'){
      const interval=tfBybit[timeframe]; if(!interval) throw new Error(`Unsupported timeframe ${timeframe}`);
      const j=await getJson(`${base.bybit}/v5/market/kline?category=${config.marketCategory}&symbol=${symbol}&interval=${interval}&limit=${limit}`);
      if(j.retCode!==0) throw new Error(j.retMsg);
      rows=(j.result?.list||[]).map(x=>({time:Number(x[0]),open:+x[1],high:+x[2],low:+x[3],close:+x[4],volume:+x[5],turnover:+x[6]})).sort((a,b)=>a.time-b.time);
    } else if(exchange==='bitget'){
      const gran=tfBitget[timeframe]; if(!gran) throw new Error(`Unsupported timeframe ${timeframe}`);
      const j=await getJson(`${base.bitget}/api/v2/mix/market/candles?productType=USDT-FUTURES&symbol=${symbol}&granularity=${gran}&limit=${limit}`);
      if(j.code!=='00000') throw new Error(j.msg);
      rows=(j.data||[]).map(x=>({time:Number(x[0]),open:+x[1],high:+x[2],low:+x[3],close:+x[4],volume:+x[5],turnover:+x[6]})).sort((a,b)=>a.time-b.time);
    } else throw new Error(`Unsupported exchange ${exchange}`);
    if(ttl>0){candleCache.set(cacheKey,{at:Date.now(),rows});while(candleCache.size>CANDLE_CACHE_MAX)candleCache.delete(candleCache.keys().next().value);}
    return rows;
  } catch(error) {
    // A short stale-if-error window keeps the scan resilient during transient
    // exchange/API faults; the 5m entry frame is deliberately never cached.
    if(cached && ttl>0 && now-cached.at<ttl*2){return cached.rows;}
    throw error;
  }
}

exports.getUniverse = getUniverse;
exports.getCandles = getCandles;
});

__define("index.js", (exports, require) => {
const {config} = require("./config.js");
const {initDb,closeDb} = require("./database/store.js");
const {startTelegram,stopTelegram} = require("./telegram/bot.js");
const {startServer,updateHealth} = require("./server.js");
const {runScan} = require("./scanner/scan.js");
const {log} = require("./logger.js");


});

__define("logger.js", (exports, require) => {

const levels = {debug:10,info:20,warn:30,error:40};
const threshold = levels[process.env.LOG_LEVEL || 'info'] ?? 20;
const log = Object.fromEntries(Object.entries(levels).map(([name, n]) => [name, (...args) => {
  if (n >= threshold) console.log(new Date().toISOString(), name.toUpperCase(), ...args);
}]));

exports.log = log;
});

__define("scanner/scan.js", (exports, require) => {
const {config} = require("../config.js");
const {getUniverse,getCandles} = require("../exchanges/index.js");
const {mapLimit} = require("../utils/http.js");
const {analyzeWyckoff} = require("../wyckoff/engine.js");
const {qualify} = require("../validation/qualifier.js");
const {saveCampaign,saveSignal,markTelegramSent,getPendingSignals,savePools,cleanupDb} = require("../database/store.js");
const {sendTelegram} = require("../telegram/bot.js");
const {log} = require("../logger.js");
const {updateHealth} = require("../server.js");










// Do not retain candles for the entire market universe in RAM. Each symbol is
// analysed once per scan; keeping an unbounded cross-scan cache can exhaust 512 MB.
async function candles(exchange,symbol,tf){
  return getCandles(exchange,symbol,tf,240);
}
function escapeTelegramHtml(value){
  return String(value ?? 'N/A').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
}


// Standalone agentCVD: cumulative signed notional over this symbol's validated
// recent executed-trade sample. This is a rolling tape snapshot, not lifetime CVD.
function agentCVD(trades, options={}){
  const minTrades=Math.max(20,Number(options.minTrades||process.env.ORDER_FLOW_MIN_TRADES||20));
  const maxAge=Number(options.maxAgeMs||process.env.ORDER_FLOW_MAX_AGE_MS||20000);
  const now=Number(options.now||Date.now());
  const seen=new Set();
  const valid=(Array.isArray(trades)?trades:[]).map(t=>{
    let time=Number(t?.time??t?.timestamp);if(time>0&&time<1e12)time*=1000;
    return {id:String(t?.id||t?.execId||t?.tradeId||''),side:String(t?.side||'').toLowerCase(),price:Number(t?.price),size:Number(t?.size??t?.qty),time};
  }).filter(t=>{
    if(!t.id||seen.has(t.id)||!['buy','sell'].includes(t.side)||!(t.price>0)||!(t.size>0)||!Number.isFinite(t.time)||t.time>now+5000||now-t.time>maxAge)return false;
    seen.add(t.id);return true;
  }).sort((a,b)=>a.time-b.time);
  if(valid.length<minTrades)return {available:false,tradeCount:valid.length,minTrades,reason:'AGENT_CVD_REQUIRES_20_FRESH_VALID_TRADES',deltaNotional:0,deltaPct:0,series:[]};
  let cumulative=0,buy=0,sell=0;
  const series=valid.map((t,i)=>{
    const notional=Number(t.price)*Number(t.size);
    if(String(t.side).toLowerCase()==='buy'){buy+=notional;cumulative+=notional;}else{sell+=notional;cumulative-=notional;}
    return {index:i+1,time:Number(t.time),price:Number(t.price),signedNotional:String(t.side).toLowerCase()==='buy'?notional:-notional,cvd:cumulative};
  });
  const total=buy+sell,delta=buy-sell;
  return {available:true,tradeCount:valid.length,minTrades,buyNotional:buy,sellNotional:sell,totalNotional:total,deltaNotional:delta,deltaPct:total?delta/total*100:0,buySharePct:total?buy/total*100:0,sellSharePct:total?sell/total*100:0,series,oldestTradeAt:new Date(valid[0].time).toISOString(),newestTradeAt:new Date(valid.at(-1).time).toISOString(),reason:'Rolling executed-trade CVD snapshot'};
}

// Trade-based volume profile. Price bins, POC and 70% value area are calculated
// only from validated executed trades; no candle volume is distributed by guess.
function computeVolumeProfile(trades, options={}){
  const minTrades=Math.max(20,Number(options.minTrades||process.env.ORDER_FLOW_MIN_TRADES||20));
  const now=Number(options.now||Date.now()),maxAge=Number(options.maxAgeMs||process.env.ORDER_FLOW_MAX_AGE_MS||20000),seen=new Set();
  const valid=(Array.isArray(trades)?trades:[]).map(t=>{let time=Number(t?.time??t?.timestamp);if(time>0&&time<1e12)time*=1000;return {...t,id:String(t?.id||t?.execId||t?.tradeId||''),time};}).filter(t=>{
    if(!t.id||seen.has(t.id)||!['buy','sell'].includes(String(t?.side||'').toLowerCase())||!(Number(t?.price)>0)||!(Number(t?.size??t?.qty)>0)||!Number.isFinite(t.time)||t.time>now+5000||now-t.time>maxAge)return false;
    seen.add(t.id);return true;
  });
  if(valid.length<minTrades)return {available:false,tradeCount:valid.length,minTrades,reason:'VOLUME_PROFILE_REQUIRES_20_FRESH_UNIQUE_VALID_TRADES',bins:[]};
  const prices=valid.map(t=>Number(t.price)).sort((a,b)=>a-b);
  const mid=prices[Math.floor(prices.length/2)];
  const step=Math.max(Number(options.priceStep||process.env.ORDER_FLOW_PROFILE_PRICE_STEP||0),mid*0.0005,1e-12);
  const binsMap=new Map();let totalVolume=0,totalNotional=0;
  for(const t of valid){
    const price=Number(t.price),volume=Number(t.size??t.qty),key=Math.round(price/step)*step;
    const bin=binsMap.get(key)||{price:key,volume:0,buyVolume:0,sellVolume:0,notional:0};
    bin.volume+=volume;bin.notional+=price*volume;
    if(String(t.side).toLowerCase()==='buy')bin.buyVolume+=volume;else bin.sellVolume+=volume;
    binsMap.set(key,bin);totalVolume+=volume;totalNotional+=price*volume;
  }
  const bins=[...binsMap.values()].sort((a,b)=>a.price-b.price);
  const pocIndex=bins.reduce((best,b,i)=>b.volume>bins[best].volume?i:best,0),poc=bins[pocIndex];
  const target=totalVolume*Number(options.valueAreaPct||0.70);let accumulated=poc.volume,lo=pocIndex,hi=pocIndex;
  while(accumulated<target&&(lo>0||hi<bins.length-1)){
    const below=lo>0?bins[lo-1].volume:-1,above=hi<bins.length-1?bins[hi+1].volume:-1;
    if(above>below){hi++;accumulated+=bins[hi].volume;}else if(lo>0){lo--;accumulated+=bins[lo].volume;}else{hi++;accumulated+=bins[hi].volume;}
  }
  return {available:true,tradeCount:valid.length,minTrades,priceStep:step,totalVolume,totalNotional,vwap:totalVolume?totalNotional/totalVolume:null,poc:poc.price,pocVolume:poc.volume,valueAreaPct:Number(options.valueAreaPct||0.70),valueAreaLow:bins[lo].price,valueAreaHigh:bins[hi].price,highVolumeNodes:bins.filter(b=>b.volume>=poc.volume*.7).map(b=>b.price),lowVolumeNodes:bins.filter(b=>b.volume<=poc.volume*.2).map(b=>b.price),bins};
}

// Actual exchange taker-side flow. Public recent fills are fetched from the
// SAME venue as the candidate; no cross-exchange substitution or OHLCV proxy.
const PUBLIC_ORDERFLOW_WARM_CACHE = new Map();
async function fetchExchangeAggressorFlow(exchange,symbol,direction){
  const cacheKey = `${String(exchange||'').toLowerCase()}:${String(symbol||'').toUpperCase()}`;
  const cached = PUBLIC_ORDERFLOW_WARM_CACHE.get(cacheKey);
  if (cached && Date.now() - cached.at < 5000) {
    const prior = cached.result;
    const aligned = direction === 'BUY' ? prior.deltaPct >= Number(process.env.ORDER_FLOW_MIN_DELTA_PCT||8) : prior.deltaPct <= -Number(process.env.ORDER_FLOW_MIN_DELTA_PCT||8);
    return { ...prior, approved: !!(prior.available && aligned), reason: aligned ? prior.reason : `Cached same-exchange flow does not confirm ${direction}` };
  }
  const timeout=Number(process.env.ORDER_FLOW_HTTP_TIMEOUT_MS||8000);
  const minTrades=Math.max(20,Number(process.env.ORDER_FLOW_MIN_TRADES||20));
  const limit=Math.max(minTrades,Math.min(100,Number(process.env.ORDER_FLOW_TRADE_LIMIT||100)));
  const url=exchange==='bybit'
    ? `https://api.bybit.com/v5/market/recent-trade?category=linear&symbol=${encodeURIComponent(symbol)}&limit=${limit}`
    : exchange==='bitget'
      ? `https://api.bitget.com/api/v2/mix/market/fills?productType=USDT-FUTURES&symbol=${encodeURIComponent(symbol)}&limit=${limit}`
      : null;
  const reject=(reason,extra={})=>({approved:false,available:false,exchange,symbol,source:'PUBLIC_AGGRESSOR_TRADES',reason,...extra});
  if(!url)return reject('UNSUPPORTED_EXCHANGE_ORDER_FLOW');
  try{
    const response=await fetch(url,{signal:AbortSignal.timeout(timeout),headers:{'accept':'application/json'}});
    if(!response.ok) return reject(`EXCHANGE_HTTP_${response.status}`);
    const payload=await response.json();
    let rows=[];
    if(exchange==='bybit'){
      if(payload.retCode!==0) return reject(`BYBIT_${payload.retCode}_${payload.retMsg||'API_ERROR'}`);
      rows=payload.result?.list||[];
    }else{
      if(payload.code!=='00000') return reject(`BITGET_${payload.code}_${payload.msg||'API_ERROR'}`);
      rows=payload.data||[];
    }
    const seen=new Set();
    const trades=rows.map(t=>{
      let time=Number(t.time||t.ts||t.cTime||t.timestamp);
      if(time>0&&time<1e12)time*=1000;
      return {id:String(t.execId||t.tradeId||t.trade_id||''),side:String(t.side||'').toLowerCase(),price:Number(t.price),size:Number(t.size||t.qty||t.baseVolume),time};
    }).filter(t=>{
      if(!t.id||seen.has(t.id)||!['buy','sell'].includes(t.side)||!(t.price>0)||!(t.size>0)||!Number.isFinite(t.time))return false;
      seen.add(t.id);return true;
    });
    if(trades.length<minTrades)return reject('ORDER_FLOW_TOO_FEW_TRADES',{tradeCount:trades.length,minTrades});
    const newest=Math.max(...trades.map(t=>t.time)),oldest=Math.min(...trades.map(t=>t.time)),ageMs=Date.now()-newest;
    const maxAge=Number(process.env.ORDER_FLOW_MAX_AGE_MS||20000);
    if(ageMs< -5000||ageMs>maxAge)return reject('ORDER_FLOW_STALE',{tradeCount:trades.length,ageMs,maxAge});
    let buy=0,sell=0,buyCount=0,sellCount=0,totalQty=0,priceQty=0;
    const bins=new Map();
    for(const t of trades){
      const qty=t.size,notional=t.price*qty;totalQty+=qty;priceQty+=notional;
      if(t.side==='buy'){buy+=notional;buyCount++;}else{sell+=notional;sellCount++;}
      const tick=Math.max(t.price*0.0005,1e-12),bucket=Math.round(t.price/tick)*tick,key=bucket.toPrecision(12);
      bins.set(key,(bins.get(key)||0)+qty);
    }
    const total=buy+sell;
    const cvd=agentCVD(trades,{minTrades,maxAgeMs:maxAge});
    const volumeProfile=computeVolumeProfile(trades,{minTrades});
    if(!cvd.available||!volumeProfile.available)return reject('ORDER_FLOW_ANALYTICS_UNAVAILABLE',{tradeCount:trades.length,minTrades,cvdReason:cvd.reason,profileReason:volumeProfile.reason});
    const delta=Number(cvd.deltaNotional),deltaPct=Number(cvd.deltaPct);
    const aligned=direction==='BUY'?deltaPct>=Number(process.env.ORDER_FLOW_MIN_DELTA_PCT||8):deltaPct<=-Number(process.env.ORDER_FLOW_MIN_DELTA_PCT||8);
    const poc=volumeProfile.poc;
    const vwap=volumeProfile.vwap;
    const prices=trades.map(t=>t.price),priceRange= Math.max(...prices)-Math.min(...prices);
    const score=Math.min(100,Math.round(Math.abs(deltaPct)*2.5));
    const approved=aligned&&trades.length>=minTrades;
    const result = {approved,available:true,exchange,symbol,source:'PUBLIC_AGGRESSOR_TRADES',tradeCount:trades.length,minTrades,buyTradeCount:buyCount,sellTradeCount:sellCount,buyNotional:+buy.toFixed(2),sellNotional:+sell.toFixed(2),totalNotional:+total.toFixed(2),deltaNotional:+delta.toFixed(2),deltaPct:+deltaPct.toFixed(2),buySharePct:+(total?buy/total*100:0).toFixed(2),sellSharePct:+(total?sell/total*100:0).toFixed(2),score,vwap:+(vwap||0).toPrecision(12),poc,volumeProfile,agentCVD:{...cvd,series:cvd.series.slice(-50)},priceRange:+priceRange.toPrecision(10),ageMs,oldestTradeAt:new Date(oldest).toISOString(),newestTradeAt:new Date(newest).toISOString(),reason:approved?`Same-exchange taker ${direction} flow confirmed (${deltaPct.toFixed(1)}% net delta)`:`Same-exchange aggressor delta does not support ${direction} (${deltaPct.toFixed(1)}% net delta)`};
    PUBLIC_ORDERFLOW_WARM_CACHE.set(cacheKey, { at:Date.now(), result });
    if (PUBLIC_ORDERFLOW_WARM_CACHE.size > 1500) for (const [k,v] of PUBLIC_ORDERFLOW_WARM_CACHE) if (Date.now()-v.at > 60000) PUBLIC_ORDERFLOW_WARM_CACHE.delete(k);
    return result;
  }catch(e){return reject(`ORDER_FLOW_UNAVAILABLE: ${e.message}`);}
}

// [DEEPSCAN-INSTITUTIONAL-GATE] Shared readiness logic adapted from the
// uploaded DeepScan institutional components. Uses CLOSED 1H candles only.
function evaluateDeepScanInstitutionalReadiness(oneHourInput, fourHourInput, direction, alreadyClosed, tradeFlow) {
  const reject = (reason, details = {}) => ({ approved: false, reason, details });
  const normalize = (rows) => (Array.isArray(rows) ? rows : []).map(c => ({
    o: Number(c.o ?? c.open), h: Number(c.h ?? c.high),
    l: Number(c.l ?? c.low), c: Number(c.c ?? c.close),
    v: Math.max(0, Number(c.v ?? c.volume ?? 0)),
    time: Number(c.time ?? c.t ?? 0)
  })).filter(c => [c.o,c.h,c.l,c.c].every(Number.isFinite) && c.h >= c.l);
  let h1 = normalize(oneHourInput);
  const h4 = normalize(fourHourInput);
  if (!alreadyClosed && h1.length) h1 = h1.slice(0, -1); // exchange APIs include live candle
  if (h1.length < 30 || h4.length < 55) return reject('INSTITUTIONAL_DATA_INSUFFICIENT', { oneHourClosed: h1.length, fourHour: h4.length });

  const ema = (values, period) => {
    if (values.length < period) return null;
    let e = values.slice(0, period).reduce((a,b)=>a+b,0) / period;
    const k = 2 / (period + 1);
    for (let i=period;i<values.length;i++) e = values[i]*k + e*(1-k);
    return e;
  };
  const h4c = h4.map(x=>x.c), e20 = ema(h4c.slice(-100),20), e50 = ema(h4c.slice(-130),50);
  const htfAligned = e20 !== null && e50 !== null &&
    (direction === 'BUY' ? h4c.at(-1) > e20 && e20 > e50 : h4c.at(-1) < e20 && e20 < e50);

  // Actual same-exchange aggressor trades replace every candle-derived CVD/delta proxy.
  const minTrades=Math.max(20,Number(process.env.ORDER_FLOW_MIN_TRADES||20));
  if(!tradeFlow?.available || Number(tradeFlow.tradeCount)<minTrades)
    return reject('ORDER_FLOW_REQUIRES_20_VALID_TRADES',{tradeCount:Number(tradeFlow?.tradeCount)||0,minTrades});
  const tradeDeltaRatio=Number(tradeFlow.deltaPct||0)/100;
  const deltaAligned=direction==='BUY'?tradeDeltaRatio>=Number(process.env.ORDER_FLOW_MIN_DELTA_PCT||8)/100:tradeDeltaRatio<=-Number(process.env.ORDER_FLOW_MIN_DELTA_PCT||8)/100;

  // Price structure identifies a hold; executed opposing-aggressor volume confirms participation.
  const atr14 = h1.slice(-14).reduce((a,c)=>a+(c.h-c.l),0)/14;
  const last10 = h1.slice(-10), last5 = h1.slice(-5);
  let extreme=direction==='BUY'?Infinity:-Infinity;
  for (const c of last10) {
    if (direction==='BUY') extreme=Math.min(extreme,c.l);
    else extreme=Math.max(extreme,c.h);
  }
  const opposingShare=direction==='BUY'?Number(tradeFlow.sellSharePct||0):Number(tradeFlow.buySharePct||0);
  const priceHeld=direction==='BUY'?last10.at(-1).c>=last10[0].c-atr14*.25:last10.at(-1).c<=last10[0].c+atr14*.25;
  const absorptionCandles=opposingShare>=35&&priceHeld?1:0;
  const absorptionVol=direction==='BUY'?Number(tradeFlow.sellNotional||0):Number(tradeFlow.buyNotional||0);
  const last5Range=last5.reduce((a,c)=>a+c.h-c.l,0)/5;
  const prior5Range=h1.slice(-10,-5).reduce((a,c)=>a+c.h-c.l,0)/5;
  const rangeCompression=prior5Range>0?1-last5Range/prior5Range:0;
  const priorLow=Math.min(...h1.slice(-20,-10).map(c=>c.l));
  const priorHigh=Math.max(...h1.slice(-20,-10).map(c=>c.h));
  const held=direction==='BUY'?extreme>=priorLow*0.995:extreme<=priorHigh*1.005;
  const absorptionDeltaAligned=deltaAligned;
  const absorbing=absorptionCandles>=1 && held && priceHeld && rangeCompression>0.1;
  const absorptionScore=Math.min(100,Math.round((opposingShare>=35?30:0)+(held?25:0)+(rangeCompression>0?Math.min(25,rangeCompression*50):0)+(absorptionDeltaAligned?20:0)));
  const absorptionAligned=absorbing && absorptionScore>=55 && absorptionDeltaAligned;

  // DeepScan institutional tranche / TWAP-VWAP volume-sequencing component.
  const recent=h1.slice(-9), vols=recent.map(c=>c.v), avgVol=vols.reduce((a,b)=>a+b,0)/vols.length;
  let trancheState='UNAVAILABLE', trancheAlignment=0, trancheScore=0;
  if (avgVol>=1) {
    const diffs=vols.slice(1).map((v,i)=>v-vols[i]), avgDiff=diffs.reduce((a,b)=>a+b,0)/diffs.length;
    const apStd=Math.sqrt(diffs.reduce((a,d)=>a+(d-avgDiff)**2,0)/diffs.length);
    const apCV=avgVol>0?apStd/avgVol:1, apR2=Math.max(0,Math.min(1,1-apCV*1.8));
    const ratios=[]; for(let i=1;i<vols.length;i++) if(vols[i-1]>0) ratios.push(vols[i]/vols[i-1]);
    const avgRatio=ratios.reduce((a,b)=>a+b,0)/(ratios.length||1);
    const gpStd=Math.sqrt(ratios.reduce((a,r)=>a+(r-avgRatio)**2,0)/(ratios.length||1));
    const gpCV=avgRatio>0?gpStd/avgRatio:1, gpR2=Math.max(0,Math.min(1,1-gpCV*1.5));
    const bestR2=Math.max(apR2,gpR2);
    trancheAlignment=recent.filter(c=>(c.c>c.o)===(direction==='BUY')).length/recent.length*100;
    if(bestR2>=0.78 && trancheAlignment>=60){trancheState='TRANCHE_CONFIRMED';trancheScore=15;}
    else if(bestR2>=0.60){trancheState='TRANCHE_PARTIAL';trancheScore=7;}
    else trancheState='NONE';
  }
  const trancheAligned=trancheState==='TRANCHE_CONFIRMED' && trancheAlignment>=60;

  // DeepScan Displacement Confirmation Protocol (DCP).
  const n=h1.length; let dispStart=-1,dispEnd=-1,dispSize=0;
  for(let i=n-12;i<n-3;i++){
    if(i<0) continue;
    const win=h1.slice(i,i+4), total=win.reduce((a,c)=>a+Math.abs(c.c-c.o),0);
    const net=Math.abs(win[win.length-1].c-win[0].o), ratio=total>0?net/total:0;
    if(net>atr14*1.8 && ratio>0.6 && net>dispSize){dispSize=net;dispStart=i;dispEnd=i+3;}
  }
  let dcpConfirmed=false, dcpReason='No recent displacement found';
  if(dispStart>=0){
    const origin=h1[dispStart].o;
    const extremeMove=direction==='BUY'?Math.max(...h1.slice(dispStart,dispEnd+1).map(c=>c.h)):Math.min(...h1.slice(dispStart,dispEnd+1).map(c=>c.l));
    const span=Math.abs(extremeMove-origin);
    const retrace=span>0?(direction==='BUY'?(extremeMove-h1[n-1].c)/span:(h1[n-1].c-extremeMove)/span):0;
    const inZone=retrace>=0.382 && retrace<=0.65;
    const last=h1[n-1], prev=h1[n-2], range=last.h-last.l, bodyPct=range>0?Math.abs(last.c-last.o)/range:0;
    const avgVol=h1.slice(-10).reduce((a,c)=>a+c.v,0)/10;
    const confirm=direction==='BUY'
      ? last.c>last.o && bodyPct>=0.50 && last.c>prev.o && last.v>avgVol*1.1
      : last.c<last.o && bodyPct>=0.50 && last.c<prev.o && last.v>avgVol*1.1;
    dcpConfirmed=inZone && confirm;
    dcpReason=dcpConfirmed?'DCP displacement, retracement and directional confirmation passed':`DCP not confirmed (zone=${inZone}, candle=${confirm}, retrace=${(retrace*100).toFixed(1)}%)`;
  }

  const components={higherTimeframe:htfAligned,tradeDelta:deltaAligned,absorption:absorptionAligned,tranche:trancheAligned,displacement:dcpConfirmed};
  const score=(htfAligned?15:0)+(deltaAligned?25:0)+(absorptionAligned?25:0)+(trancheAligned?15:0)+(dcpConfirmed?20:0);
  const votes=Object.values(components).filter(Boolean).length;
  const approved=htfAligned && deltaAligned && (absorptionAligned||trancheAligned||dcpConfirmed) && votes>=2 && score>=60;
  return {
    approved, score, votes, components,
    tradeDeltaPct:Number((tradeDeltaRatio*100).toFixed(1)),tradeCount:tradeFlow.tradeCount,
    absorptionScore, absorptionReason:absorbing?'Opposing executed-trade aggression absorbed while price held':'No qualifying trade-confirmed absorption/hold',
    trancheState, trancheAlignmentPct:Math.round(trancheAlignment),
    dcpConfirmed, dcpReason,
    reason:approved?'Institutional readiness confirmed':`Institutional readiness rejected: score ${score}/100; HTF=${htfAligned}; delta=${deltaAligned}; absorption=${absorptionAligned}; tranche=${trancheAligned}; DCP=${dcpConfirmed}`
  };
}

function buildWyckoffAlert(s){
  const direction=String(s.direction||'').toUpperCase();
  const bullish=direction==='BUY' || direction==='BULLISH';
  const side=bullish?'🟢 BULLISH CAMPAIGN':'🔴 BEARISH CAMPAIGN';
  const observations=(s.footprint?.observations||[]).slice(0,4);
  const events=(s.events||[]).slice(0,8);
  const evidence=observations.length ? observations.map(x=>`• ${escapeTelegramHtml(x)}`).join('\n') : '• Structural and effort/result evidence passed';
  const eventText=events.length?events.map(escapeTelegramHtml).join('  ·  '):'Confirmed campaign sequence';
  const fmt=(v)=>escapeTelegramHtml(v);
  return [
    '🏛 <b>WYCKOFF | INSTITUTIONAL ALERT</b>',
    '━━━━━━━━━━━━━━━━━━━━',
    `<b>${fmt(s.symbol)}</b>  |  ${fmt(s.exchange)}`,
    `<b>${side}</b>`,
    '',
    '📊 <b>CAMPAIGN INTELLIGENCE</b>',
    `Model: <b>${fmt(s.phase)}</b>`,
    `Wyckoff phase: <b>${fmt(s.phaseStage)}</b>  |  Timeframe: <b>${fmt(s.timeframe)}</b>`,
    `Signal quality: <b>${fmt(s.score)}/100</b>`,
    `Campaign confidence: <b>${fmt(s.confidence)}%</b>`,
    `Macro Trap Guard: <b>${fmt(s.trapGuard?.macro||'NOT VERIFIED')}</b> — ${fmt(s.trapGuard?.reason||'Guard verification missing')}`,
    `VECTOR: <b>${fmt(s.vectorScore)}/100</b>  |  Institutional: <b>${fmt(s.institutionalScore)}/100</b>`,
    `DeepScan readiness: <b>${fmt(s.institutionalReadiness?.score ?? 'N/A')}/100</b> — ${fmt(s.institutionalReadiness?.reason || 'Not evaluated')}`,
    `Actual ${fmt(s.exchangeAggressorFlow?.exchange || s.exchange)} taker flow: <b>${fmt(s.exchangeAggressorFlow?.deltaPct ?? 'N/A')}%</b> | ${fmt(s.exchangeAggressorFlow?.tradeCount ?? 0)} trades — ${fmt(s.exchangeAggressorFlow?.reason || 'Not evaluated')}`,
    `Trade VWAP: <code>${fmt(s.exchangeAggressorFlow?.vwap ?? 'N/A')}</code> | Trade POC: <code>${fmt(s.exchangeAggressorFlow?.poc ?? 'N/A')}</code>`,
    `Agent CVD: <b>${fmt(s.exchangeAggressorFlow?.agentCVD?.deltaPct ?? s.exchangeAggressorFlow?.deltaPct ?? 'N/A')}%</b> | Value Area: <code>${fmt(s.exchangeAggressorFlow?.volumeProfile?.valueAreaLow ?? 'N/A')}–${fmt(s.exchangeAggressorFlow?.volumeProfile?.valueAreaHigh ?? 'N/A')}</code>`,
    `Liquidity sweep: <b>${fmt(s.liquiditySweep?.type||'Confirmed')}</b>  |  ${fmt(s.liquiditySweep?.source||'Directional sweep and reclaim')}`,
    '',
    '🎯 <b>TRADE PLAN</b>',
    `Entry: <code>${fmt(s.entry)}</code>`,
    `Stop loss (1H structure): <code>${fmt(s.stopLoss ?? s.stop)}</code>`,
    `1H trigger-candle boundary: <code>${fmt(s.stopStructure?.level ?? 'N/A')}</code> (${fmt(s.stopStructure?.type ?? '1H candle')})`,
    `Structural invalidation: <code>${fmt(s.invalidation ?? s.stopLoss ?? s.stop)}</code>`,
    `Target (${fmt(s.targetSource||'structural context')}): <code>${fmt(s.target)}</code>`,
    `Risk / Reward: <b>${fmt(s.rr)}R</b>`,
    '',
    '🔬 <b>STRUCTURAL CONFIRMATION</b>',
    `Execution: <b>${fmt(s.execution?.status||'READY')}</b> — ${fmt(s.execution?.reason||'All campaign gates passed')}`,
    `Events: ${eventText}`,
    '',
    '🏦 <b>INSTITUTIONAL FOOTPRINT</b>',
    evidence,
    '',
    '━━━━━━━━━━━━━━━━━━━━',
    '<i>Executed-trade order flow plus candle-based market structure; not proof of institutional identity or a performance guarantee.</i>'
  ].join('\n');
}

async function retryPendingTelegram(){
  let pending=[];
  try{pending=await getPendingSignals(25);}catch(e){log.warn('Pending Telegram queue lookup failed',e.message);return;}
  for(const signal of pending){
    try{
      if(signal.institutionalReadiness?.approved !== true || signal.exchangeAggressorFlow?.approved !== true){log.warn('PENDING SIGNAL BLOCKED: missing/failed DeepScan or exchange aggressor readiness',signal.exchange,signal.symbol,signal.direction);continue;}
      const delivered=await sendTelegram(buildWyckoffAlert(signal));
      if(!delivered){log.warn('Pending Telegram signals retained: TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID missing');break;}
      await markTelegramSent(signal.dedupeKey);
      log.info('TELEGRAM RETRY DELIVERED',signal.exchange,signal.symbol,signal.direction,signal.score);
    }catch(e){log.warn('Pending Telegram retry failed; retained for next scan',signal.symbol,e.message);break;}
  }
}

async function analyzeSymbol(item){
  const frames={};
  // Intraday engine: always load closed 1H execution/stop structure plus daily context
  // and 4H target fallback, even when TIMEFRAMES is customised. No 5m/15m trigger path.
  const requiredFrames=[...new Set([...config.timeframes,'1d','4h','1h'])];
  for(const tf of requiredFrames)frames[tf]=await candles(item.exchange,item.symbol,tf);
  let result=analyzeWyckoff(frames,config.primaryTf);
  const p=result.primary;
  if(!p || typeof p!=='object')throw new Error('Wyckoff analysis returned no primary timeframe result');
  if(!Array.isArray(p.pools))p.pools=[];
  if(!p.liquidity || typeof p.liquidity!=='object')p.liquidity={total:p.pools.length,swept:0,pending:p.pools.length,completion:0};
  // Persist the candle-only campaign first, then enrich every promising directional
  // hypothesis with same-exchange trades BEFORE applying the final signal gates.
  // This prevents WATCH candidates from being permanently logged with placeholder
  // VECTOR/institutional zeros merely because a later entry gate has not passed.
  await saveCampaign(item.exchange,item.symbol,config.primaryTf,result);
  const candidateDirection=p.direction==='BULLISH'?'BUY':p.direction==='BEARISH'?'SELL':null;
  const orderFlowCandidate=!!(
    result.eligibleHypothesis && candidateDirection &&
    Number(result.score)>=config.minScore &&
    Number(result.phaseConfidence)>=config.minPhaseConfidence
  );
  let exchangeAggressorFlow=null;
  let q={ok:false,reason:'Campaign is not yet an order-flow candidate'};
  if(orderFlowCandidate){
    exchangeAggressorFlow=await fetchExchangeAggressorFlow(item.exchange,item.symbol,candidateDirection);
    // Calculate scores whenever the tape is available, even if its delta opposes
    // the setup. Opposing flow remains a hard rejection below; it is not discarded.
    result=analyzeWyckoff(frames,config.primaryTf,exchangeAggressorFlow);
    await saveCampaign(item.exchange,item.symbol,config.primaryTf,result);
    q=qualify(item.exchange,item.symbol,frames,result);
    log.info('ORDER FLOW DIAGNOSTIC',item.exchange,item.symbol,candidateDirection,
      `available=${!!exchangeAggressorFlow.available}`,
      `trades=${exchangeAggressorFlow.tradeCount??0}/${exchangeAggressorFlow.minTrades??Math.max(20,Number(process.env.ORDER_FLOW_MIN_TRADES||20))}`,
      `delta=${exchangeAggressorFlow.deltaPct??'N/A'}%`,
      `vector=${result.footprint?.vectorScore??0}`,
      `institutional=${result.footprint?.institutionalScore??0}`,
      `approved=${!!exchangeAggressorFlow.approved}`,
      `flowReason=${exchangeAggressorFlow.reason||'N/A'}`);
    if(!exchangeAggressorFlow.approved){
      log.info('EXCHANGE AGGRESSOR FLOW REJECTED',item.exchange,item.symbol,candidateDirection,exchangeAggressorFlow.reason);
      return {ok:true,phase:result.primary.phase,phaseStage:result.primary.phaseStage,score:result.score,qualified:false,reason:exchangeAggressorFlow.reason,exchangeAggressorFlow,vectorScore:result.footprint?.vectorScore??0,institutionalScore:result.footprint?.institutionalScore??0};
    }
    if(!q.ok){log.info('TRADE-CONFIRMED WYCKOFF QUALIFICATION REJECTED',item.exchange,item.symbol,q.reason);return {ok:true,phase:result.primary.phase,phaseStage:result.primary.phaseStage,score:result.score,qualified:false,reason:q.reason,exchangeAggressorFlow,vectorScore:result.footprint?.vectorScore??0,institutionalScore:result.footprint?.institutionalScore??0};}
    const readiness=evaluateDeepScanInstitutionalReadiness(frames['1h'],frames['4h'],String(q.signal.direction||'').toUpperCase(),false,exchangeAggressorFlow);
    if(!readiness.approved){log.info('DEEPSCAN INSTITUTIONAL GATE REJECTED',item.exchange,item.symbol,q.signal.direction,readiness.reason);return {ok:true,phase:result.primary.phase,phaseStage:result.primary.phaseStage,score:result.score,qualified:false,reason:readiness.reason,institutionalReadiness:readiness};}
    q.signal.institutionalReadiness=readiness;
    q.signal.exchangeAggressorFlow=exchangeAggressorFlow;
    q.signal.exchange=item.exchange;
    const saved=await saveSignal(q.signal);
    log.info('CAMPAIGN QUALIFIED',item.exchange,item.symbol,q.signal.direction,`score=${q.signal.score}`,`phase=${q.signal.phase} ${q.signal.phaseStage}`,`sweep=${q.signal.liquiditySweep?.type||'confirmed'}`);
    if(saved.inserted || !saved.alreadySent){
      const s=q.signal;
      const message=buildWyckoffAlert(s);
      try{const delivered=await sendTelegram(message);if(!delivered)throw new Error('Telegram not configured (token/chat ID missing); signal remains pending for retry');await markTelegramSent(s.dedupeKey);log.info('TELEGRAM DELIVERED',item.exchange,item.symbol,s.direction,s.score);}
      catch(e){log.error('Telegram delivery failed; will retry while signal remains unsent',s.symbol,e.message);}
      log.info('QUALIFIED',item.exchange,item.symbol,s.direction,s.score,saved.inserted?'new signal':'retry pending delivery');
    } else {
      log.info('TELEGRAM SKIPPED',item.exchange,item.symbol,'dedupe key already marked delivered');
    }
  } else if(p.phase!=='UNKNOWN' && p.phase!=='UNCONFIRMED'){
    log.info('CAMPAIGN WATCH',item.exchange,item.symbol,p.phase,`Phase ${p.phaseStage}`,`score=${result.score}`,`phaseConfidence=${result.phaseConfidence}`,`vector=${result.footprint?.available?result.footprint.vectorScore:'UNAVAILABLE'}`,`institutional=${result.footprint?.available?result.footprint.institutionalScore:'UNAVAILABLE'}`,`flowTrades=${exchangeAggressorFlow?.tradeCount??'NOT_FETCHED'}`,`flowStatus=${exchangeAggressorFlow?(exchangeAggressorFlow.approved?'APPROVED':exchangeAggressorFlow.reason):'NOT_CANDIDATE'}`,`stage=${p.execution?.status||'WATCH'}`,`gate=${q.reason}`);
  }
  return {ok:true,phase:p.phase,phaseStage:p.phaseStage,score:result.score,qualified:q.ok,reason:q.reason};
}
let scanning=false,lastCleanupAt=0;
async function runScan(){
  if(scanning){log.warn('Scan skipped: previous scan still running');return;}
  scanning=true;let universeCount=0,analyzed=0,errors=0;
  const started=Date.now(),cpuStarted=process.cpuUsage();
  let activeConcurrency=config.concurrency;
  try{
    await retryPendingTelegram();
    if(Date.now()-lastCleanupAt>24*60*60*1000){try{await cleanupDb();lastCleanupAt=Date.now();}catch(e){log.warn('Neon retention cleanup skipped',e.message);}}
    for(const exchange of config.exchanges){
      const universe=await getUniverse(exchange);universeCount+=universe.length;
      log.info(`${exchange}: ${universe.length} eligible contracts`);
      for(let i=0;i<universe.length;i+=config.batchSize){
        const batch=universe.slice(i,i+config.batchSize);
        const batchStarted=Date.now(),batchCpu=process.cpuUsage();
        const results=await mapLimit(batch,activeConcurrency,async item=>{
          try{const r=await analyzeSymbol(item);analyzed++;if(!r.ok)errors++;return r;}catch(error){analyzed++;errors++;return {ok:false,error:error?.message||String(error)};}
        });
        for(let j=0;j<results.length;j++)if(results[j]?.error){errors++;log.warn('Symbol analysis failed',batch[j]?.exchange,batch[j]?.symbol,results[j].error);}
        const used=process.cpuUsage(batchCpu),wall=Math.max(1,Date.now()-batchStarted);
        const cpuPct=Math.round(((used.user+used.system)/1000)/wall*1000)/10;
        if(cpuPct>=12)activeConcurrency=1;
        else if(cpuPct<8)activeConcurrency=config.concurrency;
        const pause=cpuPct>=14?1500:cpuPct>=11?900:config.batchPauseMs;
        log.debug(`${exchange} batch ${Math.floor(i/config.batchSize)+1}: ${batch.length} symbols; process CPU ${cpuPct}% over batch; workers=${activeConcurrency}; yielding ${pause}ms`);
        await new Promise(resolve=>setTimeout(resolve,pause));
      }
    }
    updateHealth({lastScan:new Date().toISOString(),universeCount,analyzed,errors});
    const cpu=process.cpuUsage(cpuStarted),cpuPct=Math.round(((cpu.user+cpu.system)/1000)/Math.max(1,Date.now()-started)*1000)/10;
    const mem=process.memoryUsage();
    log.info(`Scan complete in ${Date.now()-started}ms; universe=${universeCount}, analyzed=${analyzed}, errors=${errors}; process CPU avg=${cpuPct}%; RSS=${Math.round(mem.rss/1048576)}MB; heap=${Math.round(mem.heapUsed/1048576)}MB`);
  }catch(e){errors++;log.error('Scan cycle failed',e.stack||e.message);updateHealth({errors});}
  finally{scanning=false;}
}

exports.agentCVD = agentCVD;
exports.computeVolumeProfile = computeVolumeProfile;
exports.fetchExchangeAggressorFlow = fetchExchangeAggressorFlow;
exports.runScan = runScan;
});

__define("server.js", (exports, require) => {
const {config} = require("./config.js");
const http = require("node:http");


let health={running:false,lastScan:null,universeCount:0,analyzed:0,errors:0};
function updateHealth(patch){health={...health,...patch};}
function getHealth(){return {...health};}
function startServer(){
  const server=http.createServer((req,res)=>{
    if(req.url==='/health'||req.url==='/'){
      res.writeHead(200,{'content-type':'application/json'});res.end(JSON.stringify({service:'wyckoff-intelligence',status:'ok',...health}));
    }else{res.writeHead(404);res.end('Not found');}
  });
  server.listen(config.port,'0.0.0.0',()=>console.log(`Health server listening on ${config.port}`));
  return server;
}

exports.updateHealth = updateHealth;
exports.getHealth = getHealth;
exports.startServer = startServer;
});

__define("telegram/bot.js", (exports, require) => {
const {config} = require("../config.js");
const {log} = require("../logger.js");
const {getActiveCampaigns} = require("../database/store.js");
const {getHealth} = require("../server.js");




let offset=0, running=false;
async function api(method,body={}){
  // Telegram getUpdates long-poll waits up to 25 seconds; keep its client
  // timeout above that window so polling is not aborted on every idle cycle.
  const timeoutMs=method==='getUpdates'?35000:15000;
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),timeoutMs);
  try{const r=await fetch(`https://api.telegram.org/bot${config.telegramToken}/${method}`,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body),signal:controller.signal});
    const j=await r.json(); if(!r.ok||!j.ok)throw new Error(j.description||`Telegram HTTP ${r.status}`); return j.result;
  } finally {clearTimeout(timer);}
}
async function sendTelegram(text,chatId=config.telegramChatId){
  if(!config.telegramToken||!chatId)return false;
  await api('sendMessage',{chat_id:chatId,text,parse_mode:'HTML',disable_web_page_preview:true});return true;
}
async function handle(msg){
  const chat=String(msg.chat?.id||''), text=msg.text||'';
  if(config.telegramChatId&&chat!==String(config.telegramChatId))return;
  const parts=text.trim().split(/\s+/);
  const cmd=parts[0].split('@')[0];
  const sub=parts[1]?.toLowerCase();
  if(cmd==='/wyckoff'&&sub==='status')return sendTelegram(`🏛 <b>WYCKOFF INSTITUTIONAL ENGINE STATUS</b>\\nRunning: ${getHealth().running}\\nLast scan: ${getHealth().lastScan||'not yet'}\\nUniverse: ${getHealth().universeCount}\\nAnalyzed: ${getHealth().analyzed}\\nErrors: ${getHealth().errors}\\nMinimum score: ${config.minScore}/100\\nVECTOR minimum: ${config.minVectorScore}/100\\nInstitutional minimum: ${config.minInstitutionalScore}/100\\nEvidence model: candle market structure + same-exchange executed aggressor trades; minimum 20 valid trades; PLVD pools are not required.`,chat);
  if(cmd==='/start'||cmd==='/help')return sendTelegram('🏛 <b>WYCKOFF INTELLIGENCE</b>\\n/wyckoff status — engine health and evidence thresholds\\n/status — engine health\\n/campaigns — active campaigns\\n/report SYMBOL — campaign summary\\n/stages — stage execution guide',chat);
  if(cmd==='/status'){const h=getHealth();return sendTelegram(`🏛 <b>WYCKOFF STATUS</b>\\nRunning: ${h.running}\\nLast scan: ${h.lastScan||'not yet'}\\nUniverse: ${h.universeCount}\\nAnalyzed: ${h.analyzed}\\nErrors: ${h.errors}\\nMinimum score: ${config.minScore}/100\\nVECTOR minimum: ${config.minVectorScore}/100\\nInstitutional minimum: ${config.minInstitutionalScore}/100`,chat);}
  if(cmd==='/stages')return sendTelegram('🏛 <b>WYCKOFF STAGE EXECUTION</b>\nA — Observe preliminary stopping action and automatic reaction.\nB — Build range and map liquidity.\nC — Require Spring/UTAD followed by a subsequent test.\nD — Require SOS/SOW followed by a later LPS/LPSY hold.\nE — Require accepted breakout plus the same directional SOS/SOW → LPS/LPSY sequence.\n\nOnly structurally confirmed campaigns can alert: tested Spring/UTAD (Phase C) or SOS/SOW followed by a later LPS/LPSY hold (Phase D/E). Developing/absorption-only candidates and INVALIDATED campaigns are blocked. Alerts only; no exchange orders.',chat);
  if(cmd==='/campaigns'){
    const rows=await getActiveCampaigns(20);
    return sendTelegram(rows.length?'<b>ACTIVE CAMPAIGNS</b>\\n'+rows.map(x=>`${x.exchange} ${x.symbol} · ${x.phase} · Stage ${x.state?.primary?.phaseStage||'?'} · ${x.direction} · ${x.score}/100 · ${x.state?.primary?.execution?.status||'WATCH'}`).join('\\n'):'No persisted campaigns available.',chat);
  }
  if(cmd==='/report'){
    const symbol=parts[1]?.toUpperCase();
    const rows=await getActiveCampaigns(100);
    const found=symbol?rows.filter(x=>x.symbol===symbol):[];
    return sendTelegram(found.length?found.map(x=>`${x.symbol} ${x.exchange}\\n${x.phase} · Stage ${x.state?.primary?.phaseStage}\\nScore ${x.score}/100 · Confidence ${x.confidence}\\\nStage execution: ${x.state?.primary?.execution?.status||'WATCH'} — ${x.state?.primary?.execution?.reason||'No stage decision'}\nEvents: ${(x.state?.primary?.events||[]).slice(-8).map(e=>e.type).join(', ')}`).join('\\n\\n'):'No matching campaign found in the last 24 hours.',chat);
  }
  return sendTelegram('Unknown command. Send /help for available commands.',chat);
}
async function startTelegram(){
  if(!config.telegramToken||!config.telegramChatId){log.warn('Telegram notifications disabled: TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID are both required');return;}
  if(running)return;running=true;
  (async()=>{while(running){try{
    const updates=await api('getUpdates',{offset,timeout:25,allowed_updates:['message']});
    for(const u of updates){offset=u.update_id+1;if(u.message)await handle(u.message).catch(e=>log.warn('Telegram command failed',e.message));}
  }catch(e){log.warn('Telegram polling error',e.message);await new Promise(r=>setTimeout(r,2500));}}})();
}
function stopTelegram(){running=false;}

exports.sendTelegram = sendTelegram;
exports.startTelegram = startTelegram;
exports.stopTelegram = stopTelegram;
});

__define("utils/http.js", (exports, require) => {
const {config} = require("../config.js");

async function getJson(url) {
  let last;
  for (let attempt=0; attempt<=config.retries; attempt++) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), config.timeoutMs);
    try {
      const res = await fetch(url, {signal: controller.signal, headers:{'user-agent':'WyckoffIntelligence/1.0'}});
      if (!res.ok) throw new Error(`HTTP ${res.status} ${url}`);
      return await res.json();
    } catch (e) {
      last=e;
      if (attempt < config.retries) await new Promise(r=>setTimeout(r, 350*(attempt+1)));
    } finally { clearTimeout(timer); }
  }
  throw last;
}
async function mapLimit(items, limit, fn) {
  const out = new Array(items.length); let cursor=0;
  const workers=Array.from({length:Math.min(limit,items.length)}, async()=>{
    while(true){const i=cursor++; if(i>=items.length) return;
      try {out[i]=await fn(items[i],i);} catch(e){out[i]={error:e.message};}
      // Cooperative yield prevents a long sequence of completed symbols from
      // monopolising the event loop on small shared CPU allocations.
      await new Promise(resolve=>setTimeout(resolve,config.scanItemGapMs));
    }
  });
  await Promise.all(workers); return out;
}

exports.getJson = getJson;
exports.mapLimit = mapLimit;
});

__define("validation/qualifier.js", (exports, require) => {
const {config} = require("../config.js");
const {atr, pivots} = require("../wyckoff/indicators.js");



function detectDirectionalSweepReclaim(candles,direction,lookback=60,rangeBars=20){
  const closed=(candles||[]).slice(0,-1);
  const start=Math.max(rangeBars,closed.length-lookback);
  for(let i=start;i<closed.length;i++){
    const prior=closed.slice(Math.max(0,i-rangeBars),i);
    if(prior.length<rangeBars)continue;
    const c=closed[i];
    if(direction==='BUY'){
      const level=Math.min(...prior.map(x=>Number(x.low)));
      if(Number(c.low)<level&&Number(c.close)>level)return {type:'SELL-SIDE SWEEP + RECLAIM',source:`closed candle ${i+1}`,level:+level.toPrecision(10),time:c.time};
    }else{
      const level=Math.max(...prior.map(x=>Number(x.high)));
      if(Number(c.high)>level&&Number(c.close)<level)return {type:'BUY-SIDE SWEEP + RECLAIM',source:`closed candle ${i+1}`,level:+level.toPrecision(10),time:c.time};
    }
  }
  return null;
}


// Macro Trap Guard: only release campaign signals when both the daily and 4H
// context show an active, same-direction markup/markdown. A failed breakout
// or breakdown on either macro timeframe blocks the corresponding trapped side.
function emaSeries(values, period){
  if(!values.length)return [];
  const k=2/(period+1), out=[Number(values[0])];
  for(let i=1;i<values.length;i++)out.push(Number(values[i])*k+out[i-1]*(1-k));
  return out;
}
function assessMacroFrame(rawCandles, timeframe){
  const closed=(rawCandles||[]).slice(0,-1).filter(c=>
    Number.isFinite(Number(c.open))&&Number.isFinite(Number(c.high))&&
    Number.isFinite(Number(c.low))&&Number.isFinite(Number(c.close)));
  if(closed.length<60)return {timeframe,state:'UNCONFIRMED',reason:'insufficient closed candles'};
  const closes=closed.map(c=>Number(c.close));
  const e20=emaSeries(closes,20),e50=emaSeries(closes,50);
  const last=closes.at(-1), fast=e20.at(-1), slow=e50.at(-1);
  const slopeBase=e20.at(-6)??e20[0];
  const slopePct=slopeBase?((fast-slopeBase)/slopeBase)*100:0;
  const pp=pivots(closed.slice(-100),2,2);
  const highs=pp.highs.slice(-2),lows=pp.lows.slice(-2);
  const higherHighs=highs.length===2&&highs[1].price>highs[0].price;
  const higherLows=lows.length===2&&lows[1].price>lows[0].price;
  const lowerHighs=highs.length===2&&highs[1].price<highs[0].price;
  const lowerLows=lows.length===2&&lows[1].price<lows[0].price;
  const markup=(last>fast?1:0)+(fast>slow?1:0)+(slopePct>0.08?1:0)+(higherHighs&&higherLows?1:0);
  const markdown=(last<fast?1:0)+(fast<slow?1:0)+(slopePct< -0.08?1:0)+(lowerHighs&&lowerLows?1:0);
  let state='RANGE';
  // Three independent confirmations required; EMA structure and slope are
  // deliberately weighted alongside price location and confirmed swing structure.
  if(markup>=3&&markup>markdown)state='MARKUP';
  else if(markdown>=3&&markdown>markup)state='MARKDOWN';

  let bullTrap=null,bearTrap=null;
  // Inspect only the latest three closed candles against the preceding 20 bars.
  // Wick through + close back inside is a failed breakout/breakdown.
  for(let i=Math.max(20,closed.length-3);i<closed.length;i++){
    const prior=closed.slice(Math.max(0,i-20),i);
    if(prior.length<15)continue;
    const c=closed[i], priorHigh=Math.max(...prior.map(x=>Number(x.high)));
    const priorLow=Math.min(...prior.map(x=>Number(x.low)));
    if(Number(c.high)>priorHigh&&Number(c.close)<priorHigh)
      bullTrap={time:c.time,level:priorHigh,close:Number(c.close)};
    if(Number(c.low)<priorLow&&Number(c.close)>priorLow)
      bearTrap={time:c.time,level:priorLow,close:Number(c.close)};
  }
  return {timeframe,state,slopePct:+slopePct.toFixed(3),close:last,ema20:fast,ema50:slow,
    structure:{higherHighs,higherLows,lowerHighs,lowerLows},bullTrap,bearTrap,
    markupEvidence:markup,markdownEvidence:markdown};
}
function evaluateMacroTrapGuard(frames,direction){
  const daily=assessMacroFrame(frames?.['1d'],'1d');
  const fourHour=assessMacroFrame(frames?.['4h'],'4h');
  const expected=direction==='BUY'?'MARKUP':'MARKDOWN';
  const oppositeTrap=direction==='BUY'?'bullTrap':'bearTrap';
  const wrongMacro=direction==='BUY'?'MARKDOWN':'MARKUP';
  const trapFrames=[daily,fourHour].filter(x=>x[oppositeTrap]);
  if(daily.state==='UNCONFIRMED'||fourHour.state==='UNCONFIRMED')
    return {passed:false,macro:'UNCONFIRMED',reason:'Daily or 4H macro history is insufficient',daily,fourHour};
  if(daily.state!==expected||fourHour.state!==expected)
    return {passed:false,macro:`1D ${daily.state} / 4H ${fourHour.state}`,
      reason:`${direction} blocked: requires active ${expected} on both 1D and 4H; counter-macro setups are treated as ${direction==='BUY'?'bull-trap':'bear-trap'} risk`,
      daily,fourHour};
  if(trapFrames.length)
    return {passed:false,macro:expected,reason:`${direction==='BUY'?'Bullish trap':'Bearish trap'} detected on ${trapFrames.map(x=>x.timeframe).join(' + ')}: failed ${direction==='BUY'?'upside breakout':'downside breakdown'} reclaimed back inside range`,
      trap:direction==='BUY'?'BULL_TRAP':'BEAR_TRAP',daily,fourHour};
  return {passed:true,macro:expected,reason:`1D and 4H confirm active ${expected}; no recent matching failed-break trap detected`,
    trap:null,daily,fourHour};
}

function qualify(exchange,symbol,frames,result,options={}){
  const p=result.primary;
  const entryFrame=frames['1h']||frames[config.primaryTf];
  const candles=frames[config.primaryTf]||[];

  if(!result.eligibleHypothesis)return {ok:false,reason:'No actionable Wyckoff campaign structure'};
  if(result.score<config.minScore)return {ok:false,reason:`Score ${result.score} below minimum ${config.minScore}`};
  if(!Number.isFinite(Number(result.phaseConfidence))||result.phaseConfidence<config.minPhaseConfidence)
    return {ok:false,reason:`Campaign confidence ${Number.isFinite(Number(result.phaseConfidence))?result.phaseConfidence:'unavailable'} below minimum ${config.minPhaseConfidence}`};
  if(options.requireOrderFlow!==false){
    if(!result.footprint?.available)return {ok:false,reason:'Institutional effort/result requires at least 20 valid executed trades'};
    if(result.footprint.vectorScore<config.minVectorScore)return {ok:false,reason:`Market-structure VECTOR ${result.footprint.vectorScore} below minimum ${config.minVectorScore}`};
    if(result.footprint.institutionalScore<config.minInstitutionalScore)return {ok:false,reason:`Institutional footprint ${result.footprint.institutionalScore} below minimum ${config.minInstitutionalScore}`};
  }
  if(!['BULLISH','BEARISH'].includes(p.direction))return {ok:false,reason:'No directional market-structure bias'};
  const signalDirection=p.direction==='BULLISH'?'BUY':'SELL';
  const trapGuard=evaluateMacroTrapGuard(frames,signalDirection);
  if(!trapGuard.passed)return {ok:false,reason:`MACRO TRAP GUARD: ${trapGuard.reason}`,trapGuard};
  if(Number(result.multiTimeframeAlignment||0)<config.minMtfAlignment)
    return {ok:false,reason:`Multi-timeframe alignment ${result.multiTimeframeAlignment||0}% below minimum ${config.minMtfAlignment}%`};

  // Directional Phase D/E entries require a complete, ordered SOS/SOW -> LPS/LPSY
  // sequence. Campaign labels alone are never sufficient to release an entry.
  const events=p.events||[];
  const indexOf=(type)=>events.filter(x=>x.type===type).at(-1)?.index??-1;
  const sc=indexOf('SC'), bc=indexOf('BC'), ar=indexOf('AR');
  const spring=indexOf('SPRING'), utad=indexOf('UTAD');
  const stAfterSpring=spring>=0&&events.some(x=>x.type==='ST'&&x.index>spring);
  const stAfterUtad=utad>=0&&events.some(x=>x.type==='ST'&&x.index>utad);
  const sos=indexOf('SOS'), sow=indexOf('SOW');
  let campaignEvidence=false;
  if(p.direction==='BULLISH'){
    if(['A','B'].includes(p.phaseStage))campaignEvidence=sc>=0&&ar>sc&&(p.phaseStage!=='B'||events.some(x=>x.type==='ST'&&x.index>ar));
    else if(p.phaseStage==='C')campaignEvidence=spring>=0&&stAfterSpring;
    else if(['D','E'].includes(p.phaseStage)){
      const sosEvent=events.filter(x=>x.type==='SOS').at(-1);
      const lpsEvent=events.filter(x=>x.type==='LPS').at(-1);
      const closedCount=candles.slice(0,-1).length;
      campaignEvidence=!!sosEvent&&!!lpsEvent&&lpsEvent.index>sosEvent.index&&
        lpsEvent.index-sosEvent.index<=18&&closedCount-1-lpsEvent.index<=6&&
        Number.isFinite(Number(lpsEvent.level));
    }
  } else {
    if(['A','B'].includes(p.phaseStage))campaignEvidence=bc>=0&&ar>bc&&(p.phaseStage!=='B'||events.some(x=>x.type==='ST'&&x.index>ar));
    else if(p.phaseStage==='C')campaignEvidence=utad>=0&&stAfterUtad;
    else if(['D','E'].includes(p.phaseStage)){
      const sowEvent=events.filter(x=>x.type==='SOW').at(-1);
      const lpsyEvent=events.filter(x=>x.type==='LPSY').at(-1);
      const closedCount=candles.slice(0,-1).length;
      campaignEvidence=!!sowEvent&&!!lpsyEvent&&lpsyEvent.index>sowEvent.index&&
        lpsyEvent.index-sowEvent.index<=18&&closedCount-1-lpsyEvent.index<=6&&
        Number.isFinite(Number(lpsyEvent.level));
    }
  }
  if(!campaignEvidence)return {ok:false,reason:`Phase ${p.phaseStage} requires a fresh, ordered ${p.direction==='BULLISH'?'SOS then held LPS':'SOW then held LPSY'} sequence; old or generic candle events are rejected`};
  if(p.execution?.status==='INVALIDATED')return {ok:false,reason:`CAMPAIGN INVALIDATED: ${p.execution.invalidationReason}`};
  if(p.execution && !p.execution.canAlert && options.requireOrderFlow!==false)return {ok:false,reason:`CAMPAIGN ${p.phaseStage} ${p.execution.status}: ${p.execution.reason}`};

  const last=candles.at(-2), e=entryFrame?.at(-2), prior1h=entryFrame?.slice(-5,-2)||[];
  if(!last||!e||prior1h.length<3)return {ok:false,reason:'Missing closed 1H continuation history'};
  const direction=p.direction==='BULLISH'?'BUY':'SELL';
  const eRange=Math.max(Number(e.high)-Number(e.low),1e-12);
  const eClosePos=(Number(e.close)-Number(e.low))/eRange;
  const eBody=Math.abs(Number(e.close)-Number(e.open))/eRange;
  const priorHigh=Math.max(...prior1h.map(x=>Number(x.high)));
  const priorLow=Math.min(...prior1h.map(x=>Number(x.low)));
  const strong1hContinuation=direction==='BUY'
    ?Number(e.close)>Number(e.open)&&Number(e.close)>priorHigh&&eClosePos>=.72&&eBody>=.45
    :Number(e.close)<Number(e.open)&&Number(e.close)<priorLow&&eClosePos<=.28&&eBody>=.45;
  if(!strong1hContinuation)return {ok:false,reason:`Latest closed 1H candle has not produced strong ${direction} continuation: requires a break of the prior 3-candle range, >=45% body and decisive close`};
  // The sweep must be recent on the execution timeframe; an old campaign Spring/UTAD
  // cannot substitute for a fresh 1H liquidity event.
  const candleSweep=detectDirectionalSweepReclaim(entryFrame,direction,18,12);
  if(!candleSweep)return {ok:false,reason:`No fresh 1H ${direction==='BUY'?'sell-side':'buy-side'} liquidity sweep and reclaim in the recent execution window`};
  const liquiditySweep={...candleSweep,source:`1H ${candleSweep.source}`};
  const a=atr(candles.slice(0,-1))||p.atr||0;
  if(!a)return {ok:false,reason:'ATR unavailable'};
  const entry=e.close;
  // Stop is constrained to the actual closed 1H trigger candle boundary,
  // with a small volatility buffer. It must not fall back to a distant swing.
  const stopTf='1h';
  const stopCandles=(frames[stopTf]||[]).slice(0,-1);
  if(stopCandles.length<20)return {ok:false,reason:'Insufficient closed 1H candles for candle-boundary stop'};
  const stopAtr=atr(stopCandles)||0;
  if(!stopAtr)return {ok:false,reason:'1H ATR unavailable for candle-boundary stop buffer'};
  const stopBuffer=stopAtr*.05;
  const stopStructureLevel=direction==='BUY'?Number(e.low):Number(e.high);
  const stopLoss=direction==='BUY'?stopStructureLevel-stopBuffer:stopStructureLevel+stopBuffer;
  const invalidationBuffer=stopAtr*config.structuralInvalidationBufferAtr;
  const invalidation=direction==='BUY'
    ?stopLoss-invalidationBuffer
    :stopLoss+invalidationBuffer;
  const risk=Math.abs(entry-stopLoss);
  if(!risk||!Number.isFinite(risk))return {ok:false,reason:'Invalid structural stop distance'};
  // Profit target comes from higher-timeframe market structure, not a fixed
  // 2R projection. Prefer the nearest valid 1D opposing swing; if unavailable,
  // fall back to the nearest valid 4H opposing swing. Both use closed candles.
  const findContextTarget=(tf)=>{
    const closed=(frames[tf]||[]).slice(0,-1);
    if(closed.length<12)return null;
    const pp=pivots(closed.slice(-180),2,2);
    const candidates=direction==='BUY'
      ?pp.highs.filter(x=>Number(x.price)>entry)
      :pp.lows.filter(x=>Number(x.price)<entry);
    if(!candidates.length)return null;
    candidates.sort((a,b)=>direction==='BUY'?Number(a.price)-Number(b.price):Number(b.price)-Number(a.price));
    return candidates[0];
  };
  let targetPivot=findContextTarget('1d');
  let targetSource='1D structural context';
  let targetTimeframe='1d';
  if(!targetPivot){
    targetPivot=findContextTarget('4h');
    targetSource='4H structural fallback';
    targetTimeframe='4h';
  }
  if(!targetPivot)return {ok:false,reason:'No valid opposing 1D target or 4H fallback exists beyond entry'};
  const target=Number(targetPivot.price);
  const rr=Math.abs(target-entry)/risk;
  if(rr<config.minRR)return {ok:false,reason:`${targetSource} gives only ${rr.toFixed(2)}R; below minimum ${config.minRR}R`};
  const extension=Math.abs(entry-last.close)/a;
  if(extension>config.maxEntryExtensionAtr)return {ok:false,reason:'Entry too extended from current structure'};

  return {ok:true,signal:{
    exchange,symbol,direction,tradeStyle:'INTRADAY',entryTimeframe:'1h',timeframe:config.primaryTf,score:result.score,
    vectorScore:result.footprint?.vectorScore??0,institutionalScore:result.footprint?.institutionalScore??0,
    footprint:result.footprint||null,
    phase:p.phase,phaseStage:p.phaseStage,confidence:p.confidence,
    trapGuard,
    entry,stop:stopLoss,stopLoss,invalidation,target,targetSource,targetTimeframe,targetStructure:{timeframe:targetTimeframe,level:target,pivotTime:targetPivot.time},rr:+rr.toFixed(2),liquiditySweep,
    stopStructure:{timeframe:stopTf,level:stopStructureLevel,type:direction==='BUY'?'closed 1H trigger-candle low':'closed 1H trigger-candle high',triggerCandleTime:e.time,buffer:stopBuffer},
    events:(p.events||[]).map(x=>x.type),
    execution:p.execution||null,
    dedupeKey:`${exchange}:${symbol}:${direction}:${config.primaryTf}:${Math.floor(last.time/1000)}`,
    explanation:`${p.phase} Phase ${p.phaseStage}; ${p.reason}; MTF ${result.multiTimeframeAlignment}%`
  }};
}

exports.qualify = qualify;
});

__define("wyckoff/campaign-state.js", (exports, require) => {

const rank={UNKNOWN:0,TRANSITION:1,ACCUMULATION_PHASE_A:2,DISTRIBUTION_PHASE_A:2,
  ACCUMULATION_PHASE_C:3,DISTRIBUTION_PHASE_C:3,ACCUMULATION_PHASE_D:4,DISTRIBUTION_PHASE_D:4,
  ACCUMULATION:4,DISTRIBUTION:4,REACCUMULATION:4,REDISTRIBUTION:4,MARKUP:5,MARKDOWN:5};
function buildCampaignState(previous, analysis) {
  const now=Date.now(), phase=analysis.primary.phase;
  const same=previous?.phase===phase;
  const eventKeys=new Set(previous?.eventKeys||[]);
  const fresh=(analysis.primary.events||[]).filter(x=>!eventKeys.has(`${x.type}:${x.time}`));
  for(const e of fresh)eventKeys.add(`${e.type}:${e.time}`);
  const history=[...(previous?.phaseHistory||[])];
  if(!same)history.push({phase,at:now});
  return {
    phase,direction:analysis.primary.direction,phaseConfidence:analysis.phaseConfidence,
    score:analysis.score,phaseAgeMs:same?(previous.phaseAgeMs||0)+(now-(previous.updatedAt||now)):0,
    phaseHistory:history.slice(-30),eventKeys:[...eventKeys].slice(-100),
    events:analysis.primary.events||[],liquidity:analysis.primary.liquidity||{},
    maturity:Math.min(100,Math.round((rank[phase]||1)*16+Math.min(20,(history.length||1)*2))),
    updatedAt:now,previousPhase:previous?.phase||null,
    transition:!same
  };
}

exports.buildCampaignState = buildCampaignState;
});

__define("wyckoff/campaign.js", (exports, require) => {
const {atr, mean, pivots, clamp} = require("./indicators.js");


const EVENT_LABELS = {
  PS:'Preliminary Support candidate', SC:'Selling Climax candidate', BC:'Buying Climax candidate',
  AR:'Automatic Rally/Reaction candidate', ST:'Secondary Test candidate',
  SPRING:'Spring candidate', TEST:'Spring test candidate', UTAD:'Upthrust After Distribution candidate',
  SOS:'Sign of Strength candidate', SOW:'Sign of Weakness candidate',
  LPS:'Last Point of Support candidate', LPSY:'Last Point of Supply candidate',
  ICE:'Range support breakdown', CREEK:'Range resistance breakout'
};

function candleStats(c, previous, avgVol) {
  const spread=Math.max(c.high-c.low, Number.EPSILON);
  return { spread, body:Math.abs(c.close-c.open), closePos:(c.close-c.low)/spread,
    volumeRatio:avgVol>0?c.volume/avgVol:1,
    tr:Math.max(spread,Math.abs(c.high-previous.close),Math.abs(c.low-previous.close)) };
}

function detectEvents(candles, rangeHigh, rangeLow, a) {
  const events=[];
  const start=Math.max(1,candles.length-80);
  for(let i=start;i<candles.length;i++){
    const c=candles[i], prev=candles[i-1];
    const history=candles.slice(Math.max(0,i-20),i);
    if(history.length<8)continue;
    const avgVol=mean(history.slice(-20).map(x=>x.volume))||1;
    const s=candleStats(c,prev,avgVol);
    const localLow=Math.min(...history.map(x=>x.low));
    const localHigh=Math.max(...history.map(x=>x.high));
    const add=(type,quality,detail,level=null)=>events.push({type,time:c.time,index:i,price:c.close,
      extreme:['SPRING','SC'].includes(type)?c.low:['UTAD','BC'].includes(type)?c.high:c.close,
      level:Number.isFinite(Number(level))?Number(level):null,
      volumeRatio:+s.volumeRatio.toFixed(2),quality,detail});

    if(s.volumeRatio>=1.6 && s.spread>=a*.8 && c.closePos<=.35 && c.close<prev.close)
      add('SC',Math.min(95,60+s.volumeRatio*8),'Wide-range high-volume decline; climax candidate');
    if(s.volumeRatio>=1.6 && s.spread>=a*.8 && c.closePos>=.65 && c.close>prev.close)
      add('BC',Math.min(95,60+s.volumeRatio*8),'Wide-range high-volume advance; climax candidate');
    const priorSC=events.filter(e=>e.type==='SC').at(-1);
    const priorBC=events.filter(e=>e.type==='BC').at(-1);
    if(priorSC && i>priorSC.index && i-priorSC.index<=15 &&
       c.close-priorSC.extreme>=a*1.5 && s.closePos>.55)
      add('AR',Math.min(90,62+s.volumeRatio*5),'Automatic rally candidate following selling-climax candidate');
    if(priorBC && i>priorBC.index && i-priorBC.index<=15 &&
       priorBC.extreme-c.close>=a*1.5 && s.closePos<.45)
      add('AR',Math.min(90,62+s.volumeRatio*5),'Automatic reaction candidate following buying-climax candidate');
    if(c.low<localLow && c.close>localLow && c.closePos>.58 && s.volumeRatio>=1.05)
      add('SPRING',Math.min(96,65+s.volumeRatio*7),'Undercut of local support followed by close back above');
    if(c.high>localHigh && c.close<localHigh && c.closePos<.42 && s.volumeRatio>=1.05)
      add('UTAD',Math.min(96,65+s.volumeRatio*7),'Break above local resistance followed by close back below');
    if(c.close>localHigh && s.volumeRatio>1.05 && s.closePos>.62)
      add('SOS',Math.min(94,58+s.volumeRatio*8),'Close above recent range with demand evidence',localHigh);
    if(c.close<localLow && s.volumeRatio>1.05 && s.closePos<.38)
      add('SOW',Math.min(94,58+s.volumeRatio*8),'Close below recent range with supply evidence',localLow);
    if(c.low<=rangeLow+a*.25 && c.close>c.open && s.volumeRatio<.9)
      add('ST',68,'Low-volume retest near range support');
    if(c.high>=rangeHigh-a*.25 && c.close<c.open && s.volumeRatio<.9)
      add('ST',68,'Low-volume retest near range resistance');
    // LPS/LPSY are structural retests, not generic green/red candles. Require a
    // prior SOS/SOW breakout, a later low-volume retest of that exact level, and
    // a decisive close back on the accepted side of the level.
    const priorSOS=[...events].reverse().find(e=>e.type==='SOS'&&e.index<i);
    const priorSOW=[...events].reverse().find(e=>e.type==='SOW'&&e.index<i);
    if(priorSOS && i-priorSOS.index<=18 && priorSOS.level!=null &&
       c.low<=priorSOS.level+a*.25 && c.low>=priorSOS.level-a*.35 &&
       c.close>priorSOS.level && c.close>c.open && s.closePos>=.62 &&
       s.volumeRatio<=Math.max(1.25,priorSOS.volumeRatio*.90))
      add('LPS',72,'Low-volume retest of SOS breakout level held as support',priorSOS.level);
    if(priorSOW && i-priorSOW.index<=18 && priorSOW.level!=null &&
       c.high>=priorSOW.level-a*.25 && c.high<=priorSOW.level+a*.35 &&
       c.close<priorSOW.level && c.close<c.open && s.closePos<=.38 &&
       s.volumeRatio<=Math.max(1.25,priorSOW.volumeRatio*.90))
      add('LPSY',72,'Low-volume retest of SOW breakdown level held as resistance',priorSOW.level);
  }
  const unique=new Map();
  for(const e of events)unique.set(`${e.type}:${e.time}`,e);
  return [...unique.values()].sort((a,b)=>a.time-b.time);
}

function sequenceCampaign(events, candles, rangeHigh, rangeLow, direction) {
  const recent=events.slice(-40);
  const has=t=>recent.some(e=>e.type===t);
  const lastIndex=t=>recent.filter(e=>e.type===t).at(-1)?.index ?? -1;
  const spring=lastIndex('SPRING'), utad=lastIndex('UTAD');
  const sos=lastIndex('SOS'), sow=lastIndex('SOW');
  const sc=lastIndex('SC'), bc=lastIndex('BC');
  const lps=lastIndex('LPS'), lpsy=lastIndex('LPSY');
  const arAfterSC=recent.some(e=>e.type==='AR'&&sc>=0&&e.index>sc);
  const arAfterBC=recent.some(e=>e.type==='AR'&&bc>=0&&e.index>bc);
  const springTest=spring>=0&&recent.some(e=>e.type==='ST'&&e.index>spring&&e.index-spring<=18);
  const utadTest=utad>=0&&recent.some(e=>e.type==='ST'&&e.index>utad&&e.index-utad<=18);
  const last=candles.at(-1);
  let phase='UNCONFIRMED',phaseStage='DEVELOPING',confidence=35,notes=[];
  if(direction==='BULLISH'){
    if(sc>=0&&arAfterSC){phase='ACCUMULATION';phaseStage='A';confidence=66;notes.push('Selling climax followed by automatic rally: stopping action and demand response');}
    if(arAfterSC&&has('ST')){phase='ACCUMULATION';phaseStage='B';confidence=70;notes.push('Trading-range development with secondary-test evidence');}
    if(spring>=0){phase='ACCUMULATION';phaseStage='C';confidence=springTest?82:74;notes.push(springTest?'Spring and subsequent test':'Spring/reclaim within the active range');}
    if(sos>=0&&(spring<0||sos>spring)){phase='ACCUMULATION';phaseStage='D';confidence=80;notes.push('Sign of Strength confirms demand control; Spring is not mandatory');}
    if(phaseStage==='D'&&last.close>rangeHigh){phaseStage='E';confidence=86;notes.push('Acceptance above range resistance confirms markup transition');}
    if(phase==='UNCONFIRMED'&&lps>=0){phase='ACCUMULATION_CANDIDATE';phaseStage='DEVELOPING';confidence=62;notes.push('Higher support and demand response suggest accumulation/reaccumulation');}
  } else if(direction==='BEARISH'){
    if(bc>=0&&arAfterBC){phase='DISTRIBUTION';phaseStage='A';confidence=66;notes.push('Buying climax followed by automatic reaction: stopping action and supply response');}
    if(arAfterBC&&has('ST')){phase='DISTRIBUTION';phaseStage='B';confidence=70;notes.push('Trading-range development with secondary-test evidence');}
    if(utad>=0){phase='DISTRIBUTION';phaseStage='C';confidence=utadTest?82:74;notes.push(utadTest?'UTAD and subsequent test':'UTAD/rejection within the active range');}
    if(sow>=0&&(utad<0||sow>utad)){phase='DISTRIBUTION';phaseStage='D';confidence=80;notes.push('Sign of Weakness confirms supply control; UTAD is not mandatory');}
    if(phaseStage==='D'&&last.close<rangeLow){phaseStage='E';confidence=86;notes.push('Acceptance below range support confirms markdown transition');}
    if(phase==='UNCONFIRMED'&&lpsy>=0){phase='DISTRIBUTION_CANDIDATE';phaseStage='DEVELOPING';confidence=62;notes.push('Lower supply and failed rally suggest distribution/redistribution');}
  }
  if(phase==='UNCONFIRMED'&&phaseStage!=='UNKNOWN')
    phase=direction==='BULLISH'?'ACCUMULATION_CANDIDATE':direction==='BEARISH'?'DISTRIBUTION_CANDIDATE':'UNCONFIRMED';
  return {campaign:phase,phaseStage,confidence,notes,springTestConfirmed:springTest,utadTestConfirmed:utadTest,
    eventIndices:{sc,bc,spring,utad,sos,sow,lps,lpsy},lastEvent:recent.at(-1)||null};
}

function detectLiquidityPools(candles, timeframe, exchange, symbol) {
  if(candles.length<35)return [];
  const a=atr(candles,14)||0, {highs,lows}=pivots(candles,3,3);
  const latest=candles.at(-1).close, tolerance=Math.max(a*.18,latest*.0005);
  const pools=[];
  const addClusters=(points,side)=>{
    const used=new Set();
    for(let i=0;i<points.length;i++){
      if(used.has(i))continue;
      const group=[points[i]];
      for(let j=i+1;j<points.length;j++)if(Math.abs(points[j].price-points[i].price)<=tolerance){group.push(points[j]);used.add(j);}
      const level=group.reduce((s,x)=>s+x.price,0)/group.length;
      if((side==='BUY_SIDE'&&level<=latest)||(side==='SELL_SIDE'&&level>=latest))continue;
      if(group.length<2 && candles.length-points[i].index>25)continue;
      const source=group.at(-1);
      pools.push({poolId:`${side}:${source.time}`,side,level:+level.toPrecision(10),touches:group.length,
        sourceTime:source.time,timeframe,status:'PENDING',sweptAt:null});
    }
  };
  addClusters(highs.slice(-25),'BUY_SIDE');
  addClusters(lows.slice(-25),'SELL_SIDE');
  return pools.sort((a,b)=>a.level-b.level).slice(-20);
}

function analyzeCampaign(candles, timeframe='4h') {
  if(!candles||candles.length<90)return {phase:'UNKNOWN',direction:'NEUTRAL',confidence:0,phaseStage:'UNKNOWN',events:[],pools:[],reason:'At least 90 candles required'};
  const closed=candles.slice(0,-1);
  const recent=closed.slice(-60), prior=closed.slice(-120,-60);
  const a=atr(closed,14), last=closed.at(-1);
  const rangeHigh=Math.max(...recent.map(x=>x.high)), rangeLow=Math.min(...recent.map(x=>x.low));
  const highs=pivots(closed).highs.slice(-8).map(x=>x.price);
  const lows=pivots(closed).lows.slice(-8).map(x=>x.price);
  const trend=(last.close-closed.at(-21).close)/(a||1);
  const avgVol=mean(recent.slice(-21,-1).map(x=>x.volume))||1;
  const volRatio=last.volume/avgVol;
  const events=detectEvents(closed,rangeHigh,rangeLow,a);
  const spring=events.some(e=>e.type==='SPRING'&&e.index>=closed.length-12);
  const utad=events.some(e=>e.type==='UTAD'&&e.index>=closed.length-12);
  const sos=events.some(e=>e.type==='SOS'&&e.index>=closed.length-8);
  const sow=events.some(e=>e.type==='SOW'&&e.index>=closed.length-8);
  let direction='NEUTRAL';
  if(spring||sos||trend>2.2)direction='BULLISH';
  if(utad||sow||trend< -2.2)direction='BEARISH';
  if(spring&&utad)direction='NEUTRAL';
  const sequence=sequenceCampaign(events,closed,rangeHigh,rangeLow,direction);
  // If no textbook Spring/UTAD or climax label appears, recognise a developing
  // Wyckoff campaign from accepted market structure plus participation evidence.
  const rangeMid=(rangeHigh+rangeLow)/2;
  const structureAccepted=direction==='BULLISH'?last.close>rangeMid:direction==='BEARISH'?last.close<rangeMid:false;
  const trendAligned=direction==='BULLISH'?trend>1.0:direction==='BEARISH'?trend< -1.0:false;
  const participationPresent=volRatio>=1.0||events.length>=2;
  if(sequence.confidence<60&&trendAligned&&structureAccepted&&participationPresent){
    sequence.confidence=60;
    sequence.phaseStage='DEVELOPING';
    sequence.campaign=direction==='BULLISH'?'ACCUMULATION_CANDIDATE':'DISTRIBUTION_CANDIDATE';
    sequence.notes.push('Developing campaign: directional acceptance, current structure and participation align; no PLVD pool or mandatory Spring/UTAD label');
  }
  // Distinguish reversal campaigns from pauses within an established trend.
  const priorAnchor=closed.at(-81)||closed.at(-60);
  const priorTrend=priorAnchor?(last.close-priorAnchor.close)/(a||1):0;
  let campaign=sequence.campaign;
  if(direction==='BULLISH'&&priorTrend>1.0&&['ACCUMULATION','ACCUMULATION_CANDIDATE'].includes(campaign)){
    campaign=campaign==='ACCUMULATION'?'REACCUMULATION':'REACCUMULATION_CANDIDATE';
    sequence.notes.push('Prior markup context: classed as reaccumulation');
  } else if(direction==='BEARISH'&&priorTrend< -1.0&&['DISTRIBUTION','DISTRIBUTION_CANDIDATE'].includes(campaign)){
    campaign=campaign==='DISTRIBUTION'?'REDISTRIBUTION':'REDISTRIBUTION_CANDIDATE';
    sequence.notes.push('Prior markdown context: classed as redistribution');
  }
  const structureScore=Math.min(100,40+(sos||sow?30:0)+(spring||utad?15:0)+((direction==='BULLISH'?events.some(e=>e.type==='LPS'):events.some(e=>e.type==='LPSY'))?15:0));
  const effortScore=Math.min(100,42+(volRatio>1.25?20:0)+(Math.abs(trend)>1.4?18:0));
  const eventScore=Math.min(100,40+Math.min(6,events.length)*10);
  const phaseConfidence=sequence.confidence;
  // Pure Wyckoff score: campaign phase, structure, effort/result and event sequence.
  // PLVD pool counts/sweeps are deliberately excluded from both scoring and qualification.
  const score=Math.round(phaseConfidence*.28+structureScore*.27+effortScore*.20+eventScore*.15+Math.min(100,Math.abs(trend)*15)*.10);
  const pools=[];
  const directionalLiquidity={side:null,total:0,swept:0,pending:0,completion:0,pools:[]};
  return {phase:campaign,direction,phaseStage:sequence.phaseStage,confidence:phaseConfidence,score,
    range:{high:rangeHigh,low:rangeLow},atr:a,trendAtr:+trend.toFixed(2),priorTrendAtr:+priorTrend.toFixed(2),volumeRatio:+volRatio.toFixed(2),
    events,sequence,pools,directionalLiquidity,liquidity:{total:0,swept:0,pending:0,completion:0},
    metrics:{structureScore,effortScore,eventScore},timeframe,
    reason:sequence.notes.join('; ')||'No complete Wyckoff event sequence established'};
}

exports.detectLiquidityPools = detectLiquidityPools;
exports.analyzeCampaign = analyzeCampaign;
});

__define("wyckoff/confidence.js", (exports, require) => {
const {clamp} = require("./indicators.js");

function scoreCampaign({phaseConfidence=0,eventSequence=0,effortResult=0,
  volumeQuality=0,liquidityCompletion=0,multiTimeframe=0,structure=0,entryQuality=0}){
  const components={
    phaseIdentification:{weight:15,value:phaseConfidence},
    eventSequence:{weight:15,value:eventSequence},
    effortVersusResult:{weight:12,value:effortResult},
    volumeQuality:{weight:12,value:volumeQuality},
    liquidityCompletion:{weight:15,value:liquidityCompletion},
    multiTimeframe:{weight:12,value:multiTimeframe},
    structure:{weight:10,value:structure},
    entryQuality:{weight:9,value:entryQuality}
  };
  const weighted=Object.values(components).reduce((s,x)=>s+x.weight*x.value/100,0);
  return {score:clamp(Math.round(weighted)),components,
    interpretation:'Heuristic evidence score, not a calibrated probability. Validate by out-of-sample testing.'};
}

exports.scoreCampaign = scoreCampaign;
});


__define("wyckoff/institutional-intelligence.js", (exports, require) => {
const {clamp, mean, atr} = require("./indicators.js");

/**
 * Institutional footprint combines closed-candle price structure with same-exchange executed aggressor trades.
 * All CVD/delta/participation evidence below comes from the trade tape, never candle-direction volume proxies.
 * Participant identity and private intent cannot be established from public fills.
 */
function analyzeInstitutionalFootprint(timeframes, direction, primaryTf='4h', tradeFlow=null) {
  const cs=(timeframes?.[primaryTf]||[]).slice(0,-1);
  const dir=direction==='BULLISH'?1:direction==='BEARISH'?-1:0;
  const minTrades=Math.max(20,Number(process.env.ORDER_FLOW_MIN_TRADES||20));
  if(cs.length<40||!dir||!tradeFlow?.available||Number(tradeFlow.tradeCount)<minTrades) return {
    vectorScore:0,institutionalScore:0,confidence:0,available:false,
    evidenceQuality:'INSUFFICIENT',tradeCVD:null,absorption:'UNKNOWN',
    components:{},observations:['Insufficient closed candles, directional hypothesis, or valid executed-trade sample'],
    limitations:[`At least ${minTrades} fresh same-exchange executed trades with known aggressor side are required; candle-derived CVD is not used.`]
  };
  const recent=cs.slice(-30), last=recent.at(-1), a=atr(cs,14)||Math.max(last.close*.001,1e-12);
  const base=mean(recent.slice(0,-1).map(x=>Number(x.volume)||0))||1;
  const agentCvdEvidence=tradeFlow.agentCVD?.available?tradeFlow.agentCVD:tradeFlow;
  const cvd=Number(agentCvdEvidence.deltaNotional||0);
  const cvdRecent=cvd;
  const agentCvdDeltaPct=Number(agentCvdEvidence.deltaPct||0);
  const cvdAligned=dir>0?agentCvdDeltaPct>0:agentCvdDeltaPct<0;
  const directionalVolume=clamp(50+Math.sign(agentCvdDeltaPct)*Math.min(50,Math.abs(agentCvdDeltaPct)*1.5));
  const volRatio=(Number(last.volume)||0)/base;
  const spread=last.high-last.low, body=Math.abs(last.close-last.open);
  const closePos=spread>0?(last.close-last.low)/spread:.5;
  const displacement=spread/a;
  const displacementAligned=dir>0?(last.close>last.open&&closePos>.68):(last.close<last.open&&closePos<.32);
  const highVol=volRatio>=1.45;
  const lowFollowThrough=body/Math.max(spread,1e-12)<.45;
  const opposingAggressorShare=dir>0?Number(tradeFlow.sellSharePct||0):Number(tradeFlow.buySharePct||0);
  const priceHeld=dir>0?last.close>=recent[0].close-a*.25:last.close<=recent[0].close+a*.25;
  const absorption=opposingAggressorShare>=35&&priceHeld&&lowFollowThrough&&(dir>0?closePos>.45:closePos<.55);
  const prior=cs.slice(-21,-1);
  const priorHigh=Math.max(...prior.map(x=>x.high)), priorLow=Math.min(...prior.map(x=>x.low));
  const sweepReclaim=dir>0?(last.low<priorLow&&last.close>priorLow):(last.high>priorHigh&&last.close<priorHigh);
  const structure=dir>0?(last.close>cs.at(-11).close?75:30):(last.close<cs.at(-11).close?75:30);
  const rangeAcceptance=dir>0?(last.close>(priorHigh+priorLow)/2?75:35):(last.close<(priorHigh+priorLow)/2?75:35);
  const effortResult=highVol?(absorption?90:(displacementAligned?85:55)):(displacementAligned?68:45);
  const absorptionScore=absorption?88:(opposingAggressorShare>=35&&priceHeld&&lowFollowThrough?55:30);
  const displacementScore=displacementAligned?clamp(55+displacement*12):35;
  const sweepScore=sweepReclaim?92:35;
  const mtf=[];
  for(const [tf,rows] of Object.entries(timeframes||{})){
    if(tf===primaryTf)continue;
    const closed=(rows||[]).slice(0,-1);
    if(closed.length<12)continue;
    const change=closed.at(-1).close-closed.at(-Math.min(10,closed.length)).close;
    mtf.push(Math.sign(change)===dir?1:Math.sign(change)===-dir?-1:0);
  }
  const mtfScore=mtf.length?clamp(50+mtf.reduce((s,x)=>s+x,0)/mtf.length*50):50;
  const components={
    marketStructure:Math.round(structure),
    effortVersusResult:Math.round(effortResult),
    tradeAggressorStrength:Math.round(directionalVolume),
    absorption:Math.round(absorptionScore),
    displacement:Math.round(displacementScore),
    liquiditySweepReclaim:Math.round(sweepScore),
    multiTimeframe:Math.round(mtfScore),
    rangeAcceptance:Math.round(rangeAcceptance)
  };
  const vectorScore=clamp(Math.round(
    components.marketStructure*.18+components.effortVersusResult*.18+
    components.tradeAggressorStrength*.18+components.absorption*.14+
    components.displacement*.17+components.multiTimeframe*.10+components.rangeAcceptance*.05
  ));
  const institutionalScore=clamp(Math.round(
    components.absorption*.26+components.effortVersusResult*.22+
    components.tradeAggressorStrength*.20+components.displacement*.16+
    components.marketStructure*.10+components.multiTimeframe*.06
  ));
  const observations=[];
  if(highVol)observations.push(`Elevated candle-volume context: ${volRatio.toFixed(2)}x 20-bar baseline`);
  if(absorption)observations.push(`Trade-confirmed ${dir>0?'buy-side':'sell-side'} absorption: opposing aggressor flow met a price hold`);
  if(sweepReclaim)observations.push('Liquidity sweep and reclaim detected on the latest closed candle');
  if(displacementAligned)observations.push('Directional displacement and close-location support the campaign');
  if(cvdAligned)observations.push(`Same-exchange executed-trade CVD aligns with campaign direction (${agentCvdDeltaPct.toFixed(1)}% net delta across ${tradeFlow.tradeCount} trades)`);
  else observations.push('Same-exchange executed-trade CVD is mixed or counter-directional');
  observations.push(`Multi-timeframe directional agreement proxy: ${Math.round(mtfScore)}%`);
  return {
    available:true,vectorScore,institutionalScore,confidence:Math.round((vectorScore+institutionalScore)/2),
    evidenceQuality:'EXECUTED_TRADES_PLUS_OHLCV_STRUCTURE',tradeCVD:{deltaNotional:+cvd.toFixed(2),deltaPct:agentCvdDeltaPct,tradeCount:tradeFlow.tradeCount,aligned:cvdAligned,vwap:tradeFlow.vwap,poc:tradeFlow.poc,series:agentCvdEvidence.series?.slice(-50)||[]},
    volumeProfile:tradeFlow.volumeProfile||null,
    absorption:absorption?'TRADE_CONFIRMED_PRICE_HOLD':'NOT_CONFIRMED',
    volumeRatio:+volRatio.toFixed(2),components,observations,
    limitations:[
      'Trade CVD is a rolling snapshot of public same-exchange fills, not a complete historical cumulative series.',
      'Absorption combines opposing executed aggressor volume with candle-based price-hold structure; it does not identify a named institution or hidden order.',
      'Open interest, funding and order-book depth are not supplied to this engine; they are not fabricated.'
    ]
  };
}
exports.analyzeInstitutionalFootprint=analyzeInstitutionalFootprint;
});

__define("wyckoff/engine.js", (exports, require) => {
const {analyzeCampaign} = require("./campaign.js");
const {clamp} = require("./indicators.js");
const {evaluateStageExecution} = require("./stage-execution.js");
const {analyzeInstitutionalFootprint} = require("./institutional-intelligence.js");




function analyzeWyckoff(timeframes, primaryTf='4h', tradeFlow=null) {
  const frames={};
  for(const [tf,candles] of Object.entries(timeframes))frames[tf]=analyzeCampaign(candles,tf);
  const primary=frames[primaryTf]||frames['4h']||frames[Object.keys(frames)[0]]||{phase:'UNKNOWN',confidence:0,direction:'NEUTRAL',events:[],pools:[]};
  const all=Object.values(frames).filter(x=>x.direction!=='NEUTRAL');
  const aligned=all.length?all.filter(x=>x.direction===primary.direction).length/all.length:0;
  const entry=frames['1h']||primary;
  const entryCandles=(timeframes?.['1h']||[]).slice(0,-1);
  const lastEntry=entryCandles.at(-1);
  const entryRange=lastEntry?Math.max(lastEntry.high-lastEntry.low,1e-12):0;
  const entryClosePos=lastEntry?(lastEntry.close-lastEntry.low)/entryRange:0.5;
  const entryBody=lastEntry?Math.abs(lastEntry.close-lastEntry.open)/entryRange:0;
  const eventConfirm=primary.direction==='BULLISH'
    ?entry.events.some(x=>['SOS','LPS','SPRING'].includes(x.type))
    :primary.direction==='BEARISH'
      ?entry.events.some(x=>['SOW','LPSY','UTAD'].includes(x.type)):false;
  // A clean closed-candle directional response is valid entry confirmation too;
  // do not require the lower timeframe detector to label a second Wyckoff event.
  const candleConfirm=!!lastEntry && (primary.direction==='BULLISH'
    ?lastEntry.close>lastEntry.open && entryClosePos>=0.60 && entryBody>=0.25
    :primary.direction==='BEARISH'
      ?lastEntry.close<lastEntry.open && entryClosePos<=0.40 && entryBody>=0.25:false);
  const directionalConfirm=eventConfirm||candleConfirm;
  const footprint=analyzeInstitutionalFootprint(timeframes,primary.direction,primaryTf,tradeFlow);
  const legacyScore=clamp(Math.round(primary.score*.75+aligned*100*.25));
  const score=footprint.available
    ?clamp(Math.round(legacyScore*.65+footprint.vectorScore*.20+footprint.institutionalScore*.15))
    :legacyScore;
  primary.institutional=footprint;
  primary.vectorScore=footprint.vectorScore;
  primary.institutionalScore=footprint.institutionalScore;
  primary.execution=evaluateStageExecution(primary,timeframes[primaryTf]||[]);
  return {primary,frames,score,legacyScore,footprint,phaseConfidence:primary.confidence,
    multiTimeframeAlignment:+(aligned*100).toFixed(1),directionalConfirm,
    eligibleHypothesis:['ACCUMULATION','ACCUMULATION_CANDIDATE','DISTRIBUTION','DISTRIBUTION_CANDIDATE','REACCUMULATION','REACCUMULATION_CANDIDATE','REDISTRIBUTION','REDISTRIBUTION_CANDIDATE'].includes(primary.phase)};
}

exports.analyzeWyckoff = analyzeWyckoff;
});

__define("wyckoff/event-sequencer.js", (exports, require) => {
const {mean, atr, pivots, clamp} = require("./indicators.js");


const percentile = (values, p) => {
  if (!values.length) return 0;
  const s=[...values].sort((a,b)=>a-b);
  return s[Math.min(s.length-1, Math.floor((s.length-1)*p))];
};
const candleStats = (c, prevClose) => {
  const spread=Math.max(c.high-c.low, 1e-12);
  return {spread, closePos:(c.close-c.low)/spread, body:Math.abs(c.close-c.open),
    tr:Math.max(spread,Math.abs(c.high-prevClose),Math.abs(c.low-prevClose))};
};

/**
 * Heuristic Wyckoff event catalogue. Events are hypotheses based on OHLCV,
 * not proof of operator identity or institutional intent.
 */
function sequenceWyckoffEvents(candles, lookback=180) {
  const cs=(candles||[]).slice(0,-1).slice(-lookback);
  if(cs.length<50) return {events:[],phase:'UNKNOWN',confidence:0,range:null,diagnostics:['Insufficient closed candles']};
  const a=atr(cs,14)||0;
  const volBase=mean(cs.slice(-31,-1).map(x=>x.volume))||1;
  const recent=cs.slice(-60);
  const rangeHigh=percentile(recent.map(x=>x.high),.95);
  const rangeLow=percentile(recent.map(x=>x.low),.05);
  const rangeWidth=Math.max(rangeHigh-rangeLow,a);
  const pp=pivots(cs,3,3);
  const events=[];
  const add=(type,i,strength,detail)=>events.push({type,index:i,time:cs[i].time,price:cs[i].close,
    strength:clamp(Math.round(strength)),detail});
  for(let i=Math.max(20,cs.length-90);i<cs.length;i++){
    const c=cs[i], prev=cs[i-1], st=candleStats(c,prev.close);
    const avgVol=mean(cs.slice(Math.max(0,i-20),i).map(x=>x.volume))||volBase;
    const vr=c.volume/(avgVol||1);
    const prior=cs.slice(Math.max(0,i-20),i);
    const priorLow=prior.length?Math.min(...prior.map(x=>x.low)):c.low;
    const priorHigh=prior.length?Math.max(...prior.map(x=>x.high)):c.high;
    const nearLow=c.close<=rangeLow+rangeWidth*.30;
    const nearHigh=c.close>=rangeHigh-rangeWidth*.30;
    const downMove=(cs[Math.max(0,i-8)]?.close-c.close)/(a||1);
    const upMove=(c.close-cs[Math.max(0,i-8)]?.close)/(a||1);
    if(vr>1.8 && st.spread>a*.9 && st.closePos>.55 && downMove>1.2 && nearLow)
      add('SELLING_CLIMAX_CANDIDATE',i,65+Math.min(25,vr*5),'High effort after decline with close off the low');
    if(vr>1.8 && st.spread>a*.9 && st.closePos<.45 && upMove>1.2 && nearHigh)
      add('BUYING_CLIMAX_CANDIDATE',i,65+Math.min(25,vr*5),'High effort after advance with close off the high');
    if(c.low<priorLow && c.close>priorLow && st.closePos>.55)
      add('SPRING_CANDIDATE',i,72+Math.min(20,st.closePos*20),'Undercut of local support followed by reclaim');
    if(c.high>priorHigh && c.close<priorHigh && st.closePos<.45)
      add('UPTHRUST_CANDIDATE',i,72+Math.min(20,(1-st.closePos)*20),'Break above local resistance followed by rejection');
    if(vr<.75 && nearLow && c.close>c.open && c.low>=priorLow-a*.15)
      add('SECONDARY_TEST_CANDIDATE',i,60,'Low-volume test near support');
    if(vr<.75 && nearHigh && c.close<c.open && c.high<=priorHigh+a*.15)
      add('SECONDARY_TEST_CANDIDATE',i,60,'Low-volume test near resistance');
    const breakoutHigh=Math.max(...cs.slice(Math.max(0,i-15),i).map(x=>x.high));
    const breakoutLow=Math.min(...cs.slice(Math.max(0,i-15),i).map(x=>x.low));
    if(c.close>breakoutHigh && vr>1.15 && st.closePos>.65)
      add('SIGN_OF_STRENGTH_CANDIDATE',i,70+Math.min(20,vr*4),'Close above local range with expanding participation');
    if(c.close<breakoutLow && vr>1.15 && st.closePos<.35)
      add('SIGN_OF_WEAKNESS_CANDIDATE',i,70+Math.min(20,vr*4),'Close below local range with expanding participation');
    if(vr>1.5 && st.closePos>.60 && c.close>=prev.close && c.close<c.open)
      add('POTENTIAL_BUYING_ABSORPTION',i,62,'High volume with limited downside follow-through');
    if(vr>1.5 && st.closePos<.40 && c.close<=prev.close && c.close>c.open)
      add('POTENTIAL_SELLING_ABSORPTION',i,62,'High volume with limited upside follow-through');
  }
  const unique=[];
  for(const e of events){
    const prev=unique.at(-1);
    if(prev && prev.type===e.type && e.index-prev.index<=2){
      if(e.strength>prev.strength)unique[unique.length-1]=e;
    } else unique.push(e);
  }
  const tail=unique.slice(-20);
  const types=tail.map(x=>x.type);
  const has=(...names)=>names.some(n=>types.includes(n));
  let phase='TRANSITION',confidence=45;
  if(has('SPRING_CANDIDATE')&&has('SIGN_OF_STRENGTH_CANDIDATE')){phase='ACCUMULATION_PHASE_D';confidence=82;}
  else if(has('SPRING_CANDIDATE')){phase='ACCUMULATION_PHASE_C';confidence=73;}
  else if(has('SELLING_CLIMAX_CANDIDATE')){phase='ACCUMULATION_PHASE_A';confidence=65;}
  else if(has('UPTHRUST_CANDIDATE')&&has('SIGN_OF_WEAKNESS_CANDIDATE')){phase='DISTRIBUTION_PHASE_D';confidence=82;}
  else if(has('UPTHRUST_CANDIDATE')){phase='DISTRIBUTION_PHASE_C';confidence=73;}
  else if(has('BUYING_CLIMAX_CANDIDATE')){phase='DISTRIBUTION_PHASE_A';confidence=65;}
  return {events:tail,phase,confidence,range:{high:rangeHigh,low:rangeLow,width:rangeWidth},
    diagnostics:[`Closed bars analysed: ${cs.length}`,`ATR: ${a}`,`Volume baseline: ${volBase}`,
      `Detected event hypotheses: ${tail.length}`,`Pivot highs: ${pp.highs.length}`,`Pivot lows: ${pp.lows.length}`]};
}

exports.sequenceWyckoffEvents = sequenceWyckoffEvents;
});

__define("wyckoff/indicators.js", (exports, require) => {

const mean = a => a.length?a.reduce((s,x)=>s+x,0)/a.length:0;
function atr(candles,n=14){
  if(candles.length<n+1)return 0;
  const tr=candles.slice(-n).map((c,i)=>{const prev=candles[candles.length-n+i-1]?.close??c.close;return Math.max(c.high-c.low,Math.abs(c.high-prev),Math.abs(c.low-prev));});
  return mean(tr);
}
function pivots(candles,left=3,right=3){
  const highs=[],lows=[];
  for(let i=left;i<candles.length-right;i++){
    const c=candles[i], prior=candles.slice(i-left,i), next=candles.slice(i+1,i+right+1);
    if(prior.every(x=>c.high>x.high)&&next.every(x=>c.high>=x.high))highs.push({index:i,price:c.high,time:c.time});
    if(prior.every(x=>c.low<x.low)&&next.every(x=>c.low<=x.low))lows.push({index:i,price:c.low,time:c.time});
  }
  return {highs,lows};
}
function clamp(n,min=0,max=100){return Math.max(min,Math.min(max,n));}

exports.mean = mean;
exports.atr = atr;
exports.pivots = pivots;
exports.clamp = clamp;
});

__define("wyckoff/liquidity-map.js", (exports, require) => {
const {pivots, clamp} = require("./indicators.js");


/**
 * Builds directional liquidity candidates from confirmed pivots and equal-level
 * clusters. Pools are price zones, not guaranteed future destinations.
 */
function mapLiquidityPools(candles, direction, toleranceAtr=0.20, atrValue=0) {
  const cs=(candles||[]).slice(0,-1);
  if(cs.length<30) return {pools:[],swept:[],remaining:[],completion:0};
  const current=cs.at(-1).close, side=direction==='BULLISH'?'SELL_SIDE':'BUY_SIDE';
  const pp=pivots(cs,3,3);
  const recentStart=Math.max(0,cs.length-100);
  const maxDistance=Math.max(atrValue*10,current*.08);
  const raw=(direction==='BULLISH'?pp.lows:pp.highs)
    .map(p=>({price:p.price,time:p.time,index:p.index}))
    .filter(p=>p.index>=recentStart)
    .filter(p=>direction==='BULLISH'?p.price<current&&current-p.price<=maxDistance:
      p.price>current&&p.price-current<=maxDistance)
    .slice(-18);
  const tol=Math.max(atrValue*toleranceAtr,current*.0008);
  const clusters=[];
  for(const p of raw){
    let c=clusters.find(x=>Math.abs(x.price-p.price)<=tol);
    if(!c)clusters.push(c={price:p.price,levels:[],firstTime:p.time});
    c.levels.push(p); c.price=c.levels.reduce((s,x)=>s+x.price,0)/c.levels.length;
  }
  const pools=clusters.map((c,i)=>{
    const later=cs.filter(x=>x.time>Math.max(...c.levels.map(y=>y.time)));
    const swept=direction==='BULLISH'?later.some(x=>x.low<c.price-tol*.15 && x.close>c.price):
      later.some(x=>x.high>c.price+tol*.15 && x.close<c.price);
    return {id:`${side}-${i}-${Math.round(c.price*1e8)}`,side,price:c.price,
      touches:c.levels.length,firstSeen:c.firstTime,swept,
      status:swept?'SWEPT':'PENDING',
      strength:clamp(45+c.levels.length*12+(c.levels.length>=2?10:0))};
  }).sort((a,b)=>direction==='BULLISH'?b.price-a.price:a.price-b.price);
  const swept=pools.filter(x=>x.swept), remaining=pools.filter(x=>!x.swept);
  return {side,pools,swept,remaining,completion:pools.length?Math.round(swept.length/pools.length*100):0,
    policyNote:'Candidate liquidity levels derived from price pivots; not verified resting orders.'};
}

exports.mapLiquidityPools = mapLiquidityPools;
});

__define("wyckoff/stage-execution.js", (exports, require) => {
const {clamp} = require("./indicators.js");


const STAGE_GUIDANCE = {
  A: 'OBSERVE: establish the preliminary stopping action and automatic reaction; do not chase.',
  B: 'BUILD: map the trading range, effort/result and liquidity; wait for a terminal test.',
  C: 'TEST: require a Spring/UTAD and a successful low-effort retest before arming.',
  D: 'CONFIRM: require SOS/SOW followed by a supporting LPS/LPSY hold and directional close.',
  E: 'CONTINUE: manage continuation only while structure and campaign invalidation remain intact.'
};

/** Stage-aware decision support. It does not send orders or claim participant identity. */
function evaluateStageExecution(primary, candles=[]) {
  const direction=primary?.direction||'NEUTRAL';
  const events=primary?.events||[];
  const stage=primary?.phaseStage||'UNKNOWN';
  const closed=(candles||[]).slice(0,-1);
  const last=closed.at(-1);
  const event=(type)=>events.filter(e=>e.type===type).at(-1);
  const spring=event('SPRING'),utad=event('UTAD');
  const test=events.some(e=>e.type==='ST'&&((spring&&e.index>spring.index)||(utad&&e.index>utad.index)));
  const strength=event(direction==='BULLISH'?'SOS':'SOW');
  const continuation=event(direction==='BULLISH'?'LPS':'LPSY');
  const climax=event(direction==='BULLISH'?'SC':'BC');
  const automaticReaction=event('AR');
  let invalidated=false,invalidationReason=null;
  if(last&&direction==='BULLISH'&&spring&&last.close<spring.extreme){invalidated=true;invalidationReason='Closed candle below Spring structural extreme';}
  if(last&&direction==='BEARISH'&&utad&&last.close>utad.extreme){invalidated=true;invalidationReason='Closed candle above UTAD structural extreme';}
  const climaxSequence=!!climax&&!!automaticReaction&&automaticReaction.index>climax.index;
  const strengthSequence=!!strength;
  const orderedRetest=!!strength&&!!continuation&&continuation.index>strength.index&&
    continuation.index-strength.index<=18&&Number.isFinite(Number(continuation.level));
  const retestFresh=!!continuation&&closed.length-1-continuation.index<=6;
  const institutionalAbsorption=Number(primary?.institutional?.components?.absorption)>=65 && Number(primary?.institutional?.components?.marketStructure)>=75;
  const terminalSequence=direction==='BULLISH'?!!spring:!!utad;
  let status='WATCH',reason=STAGE_GUIDANCE[stage]||'Waiting for identifiable campaign structure.';
  if(invalidated){status='INVALIDATED';reason=invalidationReason;}
  else if(['D','E'].includes(stage)&&strengthSequence&&orderedRetest&&retestFresh){
    status='READY';reason=stage==='E'?'Accepted breakout, fresh LPS/LPSY retest and continuation structure are confirmed.':'SOS/SOW followed by a fresh, held LPS/LPSY retest confirms the campaign.';
  } else if(stage==='C'&&terminalSequence){
    status='READY';reason='Spring/UTAD reaction is present and the campaign structure remains intact; a separate PLVD pool or second test is not required.';
  } else if(['A','B'].includes(stage)&&climaxSequence){
    status='READY';reason='Climax and automatic reaction establish stopping action and range development; institutional footprint and entry candle provide confirmation.';
  } else if(stage==='DEVELOPING'&&(strengthSequence||continuation||terminalSequence||climaxSequence||test||institutionalAbsorption)){
    status='READY';reason=strengthSequence?'Directional SOS/SOW confirms the active market structure.':continuation?'LPS/LPSY confirms a held continuation structure.':institutionalAbsorption?'Effort/result and absorption evidence support the developing campaign.':'Current Wyckoff event sequence plus closed-candle directional confirmation supports the developing campaign.';
  }
  const evidence={terminalEvent:direction==='BULLISH'?spring?.type||null:utad?.type||null,
    successfulTest:test,strengthEvent:strength?.type||null,continuationEvent:continuation?.type||null,
    climaxEvent:climax?.type||null,automaticReaction:automaticReaction?.type||null,
    lastClosedCandleTime:last?.time||null};
  return {stage,status,reason,invalidationReason,canAlert:status==='READY',evidence,
    score:clamp((stage==='E'?35:stage==='D'?28:stage==='C'?20:stage==='B'?14:stage==='A'?10:0)+
      (test?10:0)+(strength?25:0)+(continuation?10:0)+(climaxSequence?15:0)+(!invalidated?10:0)),
    executionPolicy:'Alert-only. No exchange order placement.'};
}

exports.evaluateStageExecution = evaluateStageExecution;
});

// Start the same full scanner, health endpoint and Telegram polling loop as the multi-file edition.
const { config } = __require('index.js', './config.js');
const { initDb, closeDb } = __require('index.js', './database/store.js');
const { startTelegram, stopTelegram } = __require('index.js', './telegram/bot.js');
const { startServer, updateHealth } = __require('index.js', './server.js');
const { runScan } = __require('index.js', './scanner/scan.js');
const { log } = __require('index.js', './logger.js');
let scanTimer = null, shuttingDown = false;
async function scheduleScan(){
  if(shuttingDown)return;
  await runScan();
  if(!shuttingDown)scanTimer=setTimeout(scheduleScan,config.scanIntervalMs);
}
async function main() {
  startServer(); updateHealth({ running: true });
  await initDb(); startTelegram();
  log.info('Wyckoff Institutional Stage Execution starting', 'BUILD=2026-12-18-normal-wyckoff-false-entry-filter-1h-candle-stop', `minScore=${config.minScore}`, `minPhaseConfidence=${config.minPhaseConfidence}`, `minVector=${config.minVectorScore}`, `minInstitutional=${config.minInstitutionalScore}`, `minMTF=${config.minMtfAlignment}`, 'macroTrapGuard=1D+4H active markup/markdown; reject counter-macro and failed-break traps', 'liquidityPolicy=fresh 1H directional sweep+reclaim; no stale campaign sweep substitution', 'tradeStyle=INTRADAY; entry=closed 1H continuation after fresh sweep/reclaim; stopPolicy=closed 1H trigger-candle boundary +/- 0.05x 1H ATR', 'targetPolicy=nearest valid 1D opposing swing; 4H structural fallback', `exchanges=${config.exchanges.join(',')}`, `timeframes=${config.timeframes.join(',')}`, `batch=${config.batchSize}`, `workers=${config.concurrency}`, `universeLimit=${config.universeLimit||'uncapped'}`);
  await scheduleScan();
}
async function shutdown(signal) {
  shuttingDown=true;
  log.warn(`Received ${signal}; shutting down`); if (scanTimer) clearTimeout(scanTimer);
  stopTelegram(); updateHealth({ running: false }); await closeDb(); process.exit(0);
}
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
main().catch(e => { log.error('Fatal startup error', e.stack || e.message); process.exit(1); });


/* ===== DUAL ORDER-FLOW INTEGRATION (2026-12-18) ===== */
/* DUAL ORDER-FLOW LAYER
 * OHLCV_PROXY is an estimate derived from candle geometry and volume.
 * EXECUTED_TRADES is exchange-reported aggressor-side trade data.
 * Never merge their quantities or label proxy estimates as real executions.
 */
(function installDualOrderFlowLayer(root) {
  'use strict';
  const MIN_TRADES = Math.max(20, Number(process.env.ORDERFLOW_MIN_TRADES || 20));
  const n = (v, d=0) => Number.isFinite(Number(v)) ? Number(v) : d;
  const pick = (o, keys, d=0) => { for (const k of keys) if (o && o[k] != null && Number.isFinite(Number(o[k]))) return Number(o[k]); return d; };
  function computeOHLCVProxyMetrics(candles, options={}) {
    const rows = Array.isArray(candles) ? candles.filter(c => c &&
      pick(c,['open','o']) > 0 && pick(c,['high','h']) >= pick(c,['low','l']) &&
      pick(c,['volume','v','vol']) >= 0) : [];
    if (!rows.length) return {available:false, source:'OHLCV_PROXY', reason:'No valid OHLCV candles'};
    let cvd=0, total=0, buy=0, sell=0, pv=0, vol=0;
    const series=[], bins=new Map();
    for (const c of rows) {
      const o=pick(c,['open','o']), h=pick(c,['high','h']), l=pick(c,['low','l']), cl=pick(c,['close','c']), v=pick(c,['volume','v','vol']);
      const range=Math.max(h-l, Math.abs(cl)*1e-12, 1e-12);
      const closeLocation=Math.max(-1,Math.min(1,((cl-l)/range)*2-1));
      const estimatedDelta=v*closeLocation;
      const estimatedBuy=(v+estimatedDelta)/2, estimatedSell=(v-estimatedDelta)/2;
      buy+=estimatedBuy; sell+=estimatedSell; total+=v; cvd+=estimatedDelta;
      const typical=(h+l+cl)/3; pv+=typical*v; vol+=v;
      const bin=Number((Math.round(typical/Math.max(n(options.binSize,typical*0.001),1e-12))*Math.max(n(options.binSize,typical*0.001),1e-12)).toPrecision(12));
      bins.set(bin,(bins.get(bin)||0)+v); series.push(cvd);
    }
    const poc=[...bins.entries()].sort((a,b)=>b[1]-a[1])[0]?.[0] || 0;
    const last=rows[rows.length-1], lastOpen=pick(last,['open','o']), lastHigh=pick(last,['high','h']), lastLow=pick(last,['low','l']), lastClose=pick(last,['close','c']);
    const upperWick=lastHigh-Math.max(lastOpen,lastClose), lowerWick=Math.min(lastOpen,lastClose)-lastLow;
    const imbalance=total?(buy-sell)/total:0;
    return {available:true,source:'OHLCV_PROXY',method:'close_location_volume_estimate',candleCount:rows.length,
      estimatedBuyVolume:buy,estimatedSellVolume:sell,estimatedDelta:buy-sell,estimatedDeltaPct:imbalance*100,
      estimatedCVD:cvd,cvdSeries:series.slice(-100),estimatedVWAP:vol?pv/vol:0,estimatedPOC:poc,
      proxyWickContext:{upperWick,lowerWick},warning:'Estimated from candle OHLCV; not aggressor-side executed trade data.'};
  }
  function assessDualOrderFlow(nativeFlow, proxyFlow, direction, minTrades=MIN_TRADES) {
    const dir=String(direction||'').toUpperCase();
    const sign=['BUY','LONG'].includes(dir)?1:['SELL','SHORT'].includes(dir)?-1:0;
    const nativeCount=pick(nativeFlow,['tradeCount','totalTrades','total_trades','count']);
    const nativeDelta=pick(nativeFlow,['delta','netDelta','deltaNotional','cvd']);
    const nativeAvailable=!!(nativeFlow && (nativeFlow.available===true || nativeFlow.sufficient===true || nativeFlow.valid===true) && nativeCount>=minTrades);
    const proxyAvailable=!!(proxyFlow && proxyFlow.available===true);
    const nativePass=!!(sign && nativeAvailable && nativeDelta*sign>0);
    const proxyDelta=pick(proxyFlow,['estimatedDelta']);
    const proxyPass=!!(sign && proxyAvailable && proxyDelta*sign>0);
    const bothAvailable=nativeAvailable&&proxyAvailable;
    const agree=bothAvailable && Math.sign(nativeDelta)===Math.sign(proxyDelta);
    const conflict=bothAvailable && Math.sign(nativeDelta)!==Math.sign(proxyDelta);
    return {available:nativeAvailable||proxyAvailable,qualified:nativePass||proxyPass,policy:'EITHER_SOURCE_OR',direction:dir,
      native:{available:nativeAvailable,source:'EXECUTED_TRADES',tradeCount:nativeCount,minimumTrades:minTrades,delta:nativeDelta,qualifies:nativePass},
      proxy:{available:proxyAvailable,source:'OHLCV_PROXY',estimatedDelta:proxyDelta,qualifies:proxyPass},
      agreement:agree,disagreement:conflict,qualificationSource:nativePass&&proxyPass?'BOTH':nativePass?'EXECUTED_TRADES':proxyPass?'OHLCV_PROXY':'NONE',
      note:'Proxy and executed-trade data are kept separate. Existing strategy-specific native hard gates remain in force.'};
  }
  root.__dualOrderFlow = Object.freeze({computeOHLCVProxyMetrics,assessDualOrderFlow,MIN_TRADES});

})(globalThis);

// These wrappers run in the same lexical scope as each system's existing analytics.
if (typeof computeVolumeProfile === 'function' && !globalThis.__dualOrderFlowWrappedVolumeProfile) {
  const __dualOriginalVolumeProfile = computeVolumeProfile;
  computeVolumeProfile = function(candles, ...args) {
    const native = __dualOriginalVolumeProfile.call(this, candles, ...args);
    if (!Array.isArray(candles)) return native;
    const proxy = globalThis.__dualOrderFlow.computeOHLCVProxyMetrics(candles);
    return native && typeof native === 'object' ? {...native, ohlcvProxy: proxy} : {native, ohlcvProxy: proxy, source:'DUAL_ORDER_FLOW'};
  };
  globalThis.__dualOrderFlowWrappedVolumeProfile = true;
}
if (typeof computeCVD === 'function' && !globalThis.__dualOrderFlowWrappedCVD && !globalThis.__DUAL_ORDERFLOW_TRADE_CVD_ONLY__) {
  const __dualOriginalCVD = computeCVD;
  computeCVD = function(candles, ...args) {
    const native = __dualOriginalCVD.call(this, candles, ...args);
    if (!Array.isArray(candles)) return native;
    const proxy = globalThis.__dualOrderFlow.computeOHLCVProxyMetrics(candles);
    return native && typeof native === 'object' ? {...native, ohlcvProxy: proxy} : native;
  };
  globalThis.__dualOrderFlowWrappedCVD = true;
}

// System 5: preserve native trade-based agentCVD; attach proxy only when caller supplies candle context.
if (typeof agentCVD === 'function' && !globalThis.__dualOrderFlowWrappedAgentCVD) {
  const __dualOriginalAgentCVD = agentCVD;
  agentCVD = function(trades, options={}) {
    const native = __dualOriginalAgentCVD.call(this, trades, options);
    const candles = Array.isArray(options?.candles) ? options.candles : null;
    if (!candles) return native;
    return native && typeof native === 'object' ? {...native, ohlcvProxy: globalThis.__dualOrderFlow.computeOHLCVProxyMetrics(candles)} : native;
  };
  globalThis.__dualOrderFlowWrappedAgentCVD = true;
}
