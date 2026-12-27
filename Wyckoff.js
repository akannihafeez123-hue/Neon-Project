#!/usr/bin/env node
// WYCKOFF INTRADAY BOS + ORDER FLOW + ORDER-BOOK MARKET BEHAVIOUR — BOS ONLY
// Node.js 20+. One source file; package.json installs the PostgreSQL driver.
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
  entryTf: '15m', // BOS entry confirmation uses a completed 15M candle only after the 1H retest holds.
  // Release qualification retains the normal Wyckoff quality floors.
  // VECTOR and institutional scoring are not part of this engine or its gates.
  minScore: num('MIN_SCORE', 70),
  minPhaseConfidence: num('MIN_PHASE_CONFIDENCE', 75),
  minMTF: num('MIN_MTF_ALIGNMENT', 60),
  minRR: num('MIN_RISK_REWARD', 1.5),
  // BOS-only order-book/market-behaviour sizing tiers; adjustable at runtime in Telegram.
  orderBookSizeStrongPct: Math.max(0, Math.min(100, num('ORDER_BOOK_SIZE_STRONG_PCT', 100))),
  orderBookSizeModeratePct: Math.max(0, Math.min(100, num('ORDER_BOOK_SIZE_MODERATE_PCT', 75))),
  orderBookSizeMixedPct: Math.max(0, Math.min(100, num('ORDER_BOOK_SIZE_MIXED_PCT', 50))),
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
  // Create core tables first, then run idempotent column-by-column migrations.
  // Do not combine DDL and dependent DML into one giant multi-statement query:
  // legacy Neon schemas may otherwise fail before the ALTER is reliably applied.
  const ddl = [
    `CREATE TABLE IF NOT EXISTS wyckoff_campaigns (
      id BIGSERIAL PRIMARY KEY, exchange TEXT NOT NULL, symbol TEXT NOT NULL, timeframe TEXT NOT NULL,
      phase TEXT NOT NULL, direction TEXT NOT NULL, confidence INTEGER NOT NULL DEFAULT 0,
      score INTEGER NOT NULL DEFAULT 0, state JSONB NOT NULL,
      first_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(), last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      invalidated_at TIMESTAMPTZ, UNIQUE(exchange,symbol,timeframe))`,
    `CREATE TABLE IF NOT EXISTS wyckoff_asset_once (
      engine TEXT, exchange TEXT, symbol TEXT, first_dedupe_key TEXT,
      claimed_at TIMESTAMPTZ DEFAULT NOW())`,
    `CREATE TABLE IF NOT EXISTS wyckoff_bos_retest_state (
      exchange TEXT NOT NULL, symbol TEXT NOT NULL, direction TEXT NOT NULL,
      state JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), PRIMARY KEY(exchange,symbol))`,
    `CREATE TABLE IF NOT EXISTS wyckoff_signals (
      id BIGSERIAL PRIMARY KEY, dedupe_key TEXT NOT NULL UNIQUE,
      exchange TEXT NOT NULL, symbol TEXT NOT NULL, direction TEXT NOT NULL, timeframe TEXT NOT NULL,
      score INTEGER NOT NULL, entry NUMERIC, stop NUMERIC, target NUMERIC,
      payload JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), telegram_sent_at TIMESTAMPTZ)`,
    `CREATE TABLE IF NOT EXISTS wyckoff_liquidity_pools (
      id BIGSERIAL PRIMARY KEY, exchange TEXT NOT NULL, symbol TEXT NOT NULL, timeframe TEXT NOT NULL,
      pool_id TEXT NOT NULL, side TEXT NOT NULL, level NUMERIC NOT NULL, touches INTEGER NOT NULL DEFAULT 1,
      status TEXT NOT NULL DEFAULT 'PENDING', source_time BIGINT,
      detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      swept_at BIGINT, active BOOLEAN NOT NULL DEFAULT TRUE, UNIQUE(exchange,symbol,timeframe,pool_id))`,
    `CREATE TABLE IF NOT EXISTS wyckoff_scan_runs (
      id BIGSERIAL PRIMARY KEY, started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), finished_at TIMESTAMPTZ,
      exchange TEXT NOT NULL, symbols_seen INTEGER NOT NULL DEFAULT 0,
      symbols_analyzed INTEGER NOT NULL DEFAULT 0, errors INTEGER NOT NULL DEFAULT 0)`
  ];
  for (const statement of ddl) await pool.query(statement);

  // Repair the permanent one-setup-per-asset table regardless of which older
  // engine version originally created it. Every ALTER is committed separately.
  const assetOnceMigrations = [
    `ALTER TABLE wyckoff_asset_once ADD COLUMN IF NOT EXISTS engine TEXT`,
    `ALTER TABLE wyckoff_asset_once ADD COLUMN IF NOT EXISTS exchange TEXT`,
    `ALTER TABLE wyckoff_asset_once ADD COLUMN IF NOT EXISTS symbol TEXT`,
    `ALTER TABLE wyckoff_asset_once ADD COLUMN IF NOT EXISTS first_dedupe_key TEXT`,
    `ALTER TABLE wyckoff_asset_once ADD COLUMN IF NOT EXISTS claimed_at TIMESTAMPTZ DEFAULT NOW()`,
    `UPDATE wyckoff_asset_once SET engine=COALESCE(NULLIF(BTRIM(engine),''),'BOS_WYCKOFF')`,
    `UPDATE wyckoff_asset_once SET exchange=COALESCE(NULLIF(BTRIM(exchange),''),'UNKNOWN')`,
    `UPDATE wyckoff_asset_once SET first_dedupe_key=COALESCE(NULLIF(BTRIM(first_dedupe_key),''),'LEGACY:'||COALESCE(symbol,'UNKNOWN'))`,
    `UPDATE wyckoff_asset_once SET claimed_at=COALESCE(claimed_at,NOW())`,
    `ALTER TABLE wyckoff_asset_once ALTER COLUMN engine SET DEFAULT 'BOS_WYCKOFF'`,
    `ALTER TABLE wyckoff_asset_once ALTER COLUMN engine SET NOT NULL`,
    `ALTER TABLE wyckoff_asset_once ALTER COLUMN exchange SET DEFAULT 'UNKNOWN'`,
    `ALTER TABLE wyckoff_asset_once ALTER COLUMN exchange SET NOT NULL`,
    `ALTER TABLE wyckoff_asset_once ALTER COLUMN symbol SET NOT NULL`,
    `ALTER TABLE wyckoff_asset_once ALTER COLUMN first_dedupe_key SET NOT NULL`,
    `ALTER TABLE wyckoff_asset_once ALTER COLUMN claimed_at SET DEFAULT NOW()`,
    `ALTER TABLE wyckoff_asset_once ALTER COLUMN claimed_at SET NOT NULL`
  ];
  for (const statement of assetOnceMigrations) await pool.query(statement);

  // Preserve the earliest existing claim for each engine+symbol before adding
  // the unique index. This keeps legacy sent-asset protection intact.
  await pool.query(`DELETE FROM wyckoff_asset_once a USING wyckoff_asset_once b
    WHERE a.engine=b.engine AND a.symbol=b.symbol
      AND (a.claimed_at>b.claimed_at OR (a.claimed_at=b.claimed_at AND a.ctid>b.ctid))`);
  await pool.query(`CREATE UNIQUE INDEX IF NOT EXISTS idx_wyckoff_asset_once_engine_symbol
    ON wyckoff_asset_once(engine,symbol)`);

  // Restore permanent BOS claims from historical signals without overwriting
  // any existing claim. Legacy rows with unknown exchange remain protected.
  await pool.query(`INSERT INTO wyckoff_asset_once(engine,exchange,symbol,first_dedupe_key)
    SELECT 'BOS_WYCKOFF',s.exchange,s.symbol,
      (ARRAY_AGG(s.dedupe_key ORDER BY s.created_at ASC))[1]
    FROM wyckoff_signals s
    GROUP BY s.exchange,s.symbol
    ON CONFLICT(engine,symbol) DO NOTHING`);

  await pool.query(`ALTER TABLE wyckoff_liquidity_pools
    ADD COLUMN IF NOT EXISTS active BOOLEAN NOT NULL DEFAULT TRUE`);
  await pool.query(`CREATE INDEX IF NOT EXISTS idx_campaign_active
    ON wyckoff_campaigns(exchange,phase,last_seen DESC)`);
  await pool.query(`CREATE INDEX IF NOT EXISTS idx_signals_recent
    ON wyckoff_signals(created_at DESC)`);
  await pool.query(`CREATE INDEX IF NOT EXISTS idx_pools_pending
    ON wyckoff_liquidity_pools(exchange,symbol,status)`);
  await pool.query(`CREATE INDEX IF NOT EXISTS idx_pools_active_pending
    ON wyckoff_liquidity_pools(exchange,symbol,timeframe,active,status)`);

  // Fail startup with a precise diagnostic if Neon did not apply the migration.
  const schemaCheck = await pool.query(`
    SELECT column_name FROM information_schema.columns
    WHERE table_schema=current_schema() AND table_name='wyckoff_asset_once'
      AND column_name IN ('engine','exchange','symbol','first_dedupe_key','claimed_at')`);
  const requiredAssetColumns = new Set((schemaCheck.rows || []).map(r => r.column_name));
  const missingAssetColumns = ['engine','exchange','symbol','first_dedupe_key','claimed_at']
    .filter(name => !requiredAssetColumns.has(name));
  if (missingAssetColumns.length) {
    throw new Error(`Neon migration incomplete: wyckoff_asset_once missing columns: ${missingAssetColumns.join(', ')}`);
  }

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
async function getBosRetestState(exchange,symbol){
  if(!pool)return null;
  const r=await query('SELECT state FROM wyckoff_bos_retest_state WHERE exchange=$1 AND symbol=$2',[exchange,symbol]);
  return r?.rows?.[0]?.state||null;
}
async function saveBosRetestState(exchange,symbol,state){
  if(!pool)return;
  if(!state){await query('DELETE FROM wyckoff_bos_retest_state WHERE exchange=$1 AND symbol=$2',[exchange,symbol]);return;}
  await query(`INSERT INTO wyckoff_bos_retest_state(exchange,symbol,direction,state,updated_at)
    VALUES($1,$2,$3,$4,NOW()) ON CONFLICT(exchange,symbol) DO UPDATE SET
    direction=EXCLUDED.direction,state=EXCLUDED.state,updated_at=NOW()`,
    [exchange,symbol,String(state.direction||''),JSON.stringify(state)]);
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
  // One permanent BOS alert per exchange + asset, independent of timeframe,
  // direction, candle timestamp, process restart, or later BOS cycles.
  const permanentKey=`BOS_ASSET:${signal.exchange}:${signal.symbol}`;
  if(!pool)throw new Error('DATABASE_URL/Neon is required: permanent one-setup-per-asset protection cannot be guaranteed without durable storage');
  const client=await pool.connect();
  try{
    await client.query('BEGIN');
    const claim=await client.query(`INSERT INTO wyckoff_asset_once(engine,exchange,symbol,first_dedupe_key)
      VALUES('BOS_WYCKOFF',$1,$2,$3) ON CONFLICT(engine,symbol) DO NOTHING RETURNING engine`,
      [signal.exchange,signal.symbol,permanentKey]);
    if((claim.rowCount||0)===0){await client.query('ROLLBACK');return {inserted:false,alreadySent:true};}
    const r=await client.query(`INSERT INTO wyckoff_signals(dedupe_key,exchange,symbol,direction,timeframe,score,entry,stop,target,payload)
      VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT(dedupe_key) DO NOTHING RETURNING id`,
      [permanentKey,signal.exchange,signal.symbol,signal.direction,signal.timeframe,Math.round(Number(signal.score)),safe(signal.entry),safe(signal.stop),safe(signal.target),JSON.stringify({...signal,dedupeKey:permanentKey})]);
    if((r.rowCount||0)===0)throw new Error('Permanent BOS asset claim exists but signal row could not be inserted');
    await client.query('COMMIT');
    return {inserted:true,alreadySent:false,id:r.rows[0].id};
  }catch(e){try{await client.query('ROLLBACK');}catch{}throw e;}finally{client.release();}
}
async function markTelegramSent(dedupeKey){
  // Telegram API success is the only point at which the bulky temporary setup
  // payload may be removed. The permanent wyckoff_asset_once row is retained
  // to preserve one-setup-per-asset deduplication across restarts.
  memorySignalPending.delete(dedupeKey);
  memorySignalSent.add(dedupeKey);
  await query('UPDATE wyckoff_signals SET telegram_sent_at=NOW() WHERE dedupe_key=$1',[dedupeKey]);
  await query('DELETE FROM wyckoff_signals WHERE dedupe_key=$1 AND telegram_sent_at IS NOT NULL',[dedupeKey]);
}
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
exports.getBosRetestState = getBosRetestState;
exports.saveBosRetestState = saveBosRetestState;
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
const {saveCampaign,saveSignal,markTelegramSent,getPendingSignals,savePools,cleanupDb,getBosRetestState,saveBosRetestState} = require("../database/store.js");
const {sendTelegram} = require("../telegram/bot.js");
const {log} = require("../logger.js");
const {updateHealth} = require("../server.js");










// A BOS candle must close AFTER this process first arms the current directional
// Wyckoff campaign. On restart the map starts empty, intentionally forcing a
// fresh post-start 1H close before a BOS alert can be released.
const BOS_CAMPAIGN_ARMED_AT = new Map();
const BOS_RETEST_STATE_MEMORY = new Map();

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
  const maxAge=Number(options.maxAgeMs||process.env.ORDER_FLOW_MAX_AGE_MS||120000);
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
  const now=Number(options.now||Date.now()),maxAge=Number(options.maxAgeMs||process.env.ORDER_FLOW_MAX_AGE_MS||120000),seen=new Set();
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
function normalizeExchangeTradeTimestamp(value){
  let time=Number(value);
  if(!Number.isFinite(time)||time<=0)return NaN;
  // Exchange APIs usually return milliseconds, but some feeds expose seconds
  // or microseconds. Normalize all supported epoch units to milliseconds.
  if(time>=1e14)time=Math.floor(time/1000);
  else if(time<1e12)time=Math.floor(time*1000);
  return time;
}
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
      const time=normalizeExchangeTradeTimestamp(t.time??t.ts??t.cTime??t.timestamp??t.tradeTime??t.createTime);
      return {id:String(t.execId||t.tradeId||t.trade_id||t.id||''),side:String(t.side||t.takerSide||'').toLowerCase(),price:Number(t.price),size:Number(t.size??t.qty??t.baseVolume??t.volume),time};
    }).filter(t=>{
      if(!t.id||seen.has(t.id)||!['buy','sell'].includes(t.side)||!(t.price>0)||!(t.size>0)||!Number.isFinite(t.time))return false;
      seen.add(t.id);return true;
    });
    if(trades.length<minTrades)return reject('ORDER_FLOW_TOO_FEW_TRADES',{tradeCount:trades.length,minTrades});
    const newest=Math.max(...trades.map(t=>t.time)),oldest=Math.min(...trades.map(t=>t.time)),ageMs=Date.now()-newest;
    const maxAge=Number(process.env.ORDER_FLOW_MAX_AGE_MS||120000);
    if(ageMs< -5000||ageMs>maxAge)return reject('ORDER_FLOW_STALE',{tradeCount:trades.length,rawTradeCount:rows.length,ageMs,maxAge});
    // Use one freshness window consistently for CVD, volume profile and delta.
    // The old code checked only the newest fill here, then analytics discarded
    // trades older than 20 seconds. Thin markets therefore failed despite a
    // valid 100-fill response. Default freshness is now 120 seconds and remains
    // configurable; stale/illiquid data is still rejected, never proxied.
    const now=Date.now();
    const freshTrades=trades.filter(t=>t.time<=now+5000&&now-t.time<=maxAge);
    if(freshTrades.length<minTrades)return reject('ORDER_FLOW_TOO_FEW_FRESH_TRADES',{
      tradeCount:freshTrades.length,rawTradeCount:rows.length,validTradeCount:trades.length,
      minTrades,maxAge,newestTradeAt:new Date(newest).toISOString()
    });
    let buy=0,sell=0,buyCount=0,sellCount=0,totalQty=0,priceQty=0;
    const bins=new Map();
    for(const t of freshTrades){
      const qty=t.size,notional=t.price*qty;totalQty+=qty;priceQty+=notional;
      if(t.side==='buy'){buy+=notional;buyCount++;}else{sell+=notional;sellCount++;}
      const tick=Math.max(t.price*0.0005,1e-12),bucket=Math.round(t.price/tick)*tick,key=bucket.toPrecision(12);
      bins.set(key,(bins.get(key)||0)+qty);
    }
    const total=buy+sell;
    const cvd=agentCVD(freshTrades,{minTrades,maxAgeMs:maxAge,now});
    const volumeProfile=computeVolumeProfile(freshTrades,{minTrades,maxAgeMs:maxAge,now});
    if(!cvd.available||!volumeProfile.available)return reject('ORDER_FLOW_ANALYTICS_UNAVAILABLE',{tradeCount:trades.length,minTrades,cvdReason:cvd.reason,profileReason:volumeProfile.reason});
    const delta=Number(cvd.deltaNotional),deltaPct=Number(cvd.deltaPct);
    const aligned=direction==='BUY'?deltaPct>=Number(process.env.ORDER_FLOW_MIN_DELTA_PCT||8):deltaPct<=-Number(process.env.ORDER_FLOW_MIN_DELTA_PCT||8);
    const poc=volumeProfile.poc;
    const vwap=volumeProfile.vwap;
    const prices=freshTrades.map(t=>t.price),priceRange= Math.max(...prices)-Math.min(...prices);
    const score=Math.min(100,Math.round(Math.abs(deltaPct)*2.5));
    const approved=aligned&&freshTrades.length>=minTrades;
    const result = {approved,available:true,exchange,symbol,source:'PUBLIC_AGGRESSOR_TRADES',tradeCount:freshTrades.length,rawTradeCount:rows.length,validTradeCount:trades.length,minTrades,maxAgeMs:maxAge,buyTradeCount:buyCount,sellTradeCount:sellCount,buyNotional:+buy.toFixed(2),sellNotional:+sell.toFixed(2),totalNotional:+total.toFixed(2),deltaNotional:+delta.toFixed(2),deltaPct:+deltaPct.toFixed(2),buySharePct:+(total?buy/total*100:0).toFixed(2),sellSharePct:+(total?sell/total*100:0).toFixed(2),score,vwap:+(vwap||0).toPrecision(12),poc,volumeProfile,agentCVD:{...cvd,series:cvd.series.slice(-50)},priceRange:+priceRange.toPrecision(10),ageMs,oldestTradeAt:new Date(oldest).toISOString(),newestTradeAt:new Date(newest).toISOString(),reason:approved?`Same-exchange taker ${direction} flow confirmed (${deltaPct.toFixed(1)}% net delta)`:`Same-exchange aggressor delta does not support ${direction} (${deltaPct.toFixed(1)}% net delta)`};
    PUBLIC_ORDERFLOW_WARM_CACHE.set(cacheKey, { at:Date.now(), result });
    if (PUBLIC_ORDERFLOW_WARM_CACHE.size > 1500) for (const [k,v] of PUBLIC_ORDERFLOW_WARM_CACHE) if (Date.now()-v.at > 60000) PUBLIC_ORDERFLOW_WARM_CACHE.delete(k);
    return result;
  }catch(e){return reject(`ORDER_FLOW_UNAVAILABLE: ${e.message}`);}
}

const ORDER_BOOK_CACHE = new Map();
async function fetchExchangeOrderBook(exchange,symbol){
  const key=`${String(exchange||'').toLowerCase()}:${String(symbol||'').toUpperCase()}`;
  const cached=ORDER_BOOK_CACHE.get(key);
  const cacheTtl=Math.max(1000,Number(process.env.ORDER_BOOK_CACHE_MS||2500));
  if(cached&&Date.now()-cached.fetchedAt<cacheTtl)return {...cached.result,cacheAgeMs:Date.now()-cached.fetchedAt};
  const timeout=Math.max(1500,Number(process.env.ORDER_BOOK_HTTP_TIMEOUT_MS||6000));
  const limit=Math.max(10,Math.min(100,Number(process.env.ORDER_BOOK_DEPTH_LIMIT||50)));
  const url=exchange==='bybit'
    ?`https://api.bybit.com/v5/market/orderbook?category=linear&symbol=${encodeURIComponent(symbol)}&limit=${limit}`
    :exchange==='bitget'
      ?`https://api.bitget.com/api/v2/mix/market/orderbook?productType=USDT-FUTURES&symbol=${encodeURIComponent(symbol)}&limit=${limit}`
      :null;
  const reject=(reason,extra={})=>({available:false,approved:false,exchange,symbol,source:'SAME_EXCHANGE_ORDER_BOOK',reason,...extra});
  if(!url)return reject('UNSUPPORTED_EXCHANGE_ORDER_BOOK');
  try{
    const response=await fetch(url,{signal:AbortSignal.timeout(timeout),headers:{accept:'application/json'}});
    if(!response.ok)return reject(`ORDER_BOOK_HTTP_${response.status}`);
    const payload=await response.json();
    let data,bids,asks,exchangeTime;
    if(exchange==='bybit'){
      if(payload.retCode!==0)return reject(`BYBIT_ORDER_BOOK_${payload.retCode}_${payload.retMsg||'API_ERROR'}`);
      data=payload.result||{};bids=data.b||[];asks=data.a||[];exchangeTime=Number(data.ts||payload.time||0);
    }else{
      if(payload.code!=='00000')return reject(`BITGET_ORDER_BOOK_${payload.code}_${payload.msg||'API_ERROR'}`);
      data=Array.isArray(payload.data)?payload.data[0]:(payload.data||{});bids=data.bids||[];asks=data.asks||[];exchangeTime=Number(data.ts||payload.requestTime||0);
    }
    if(exchangeTime>0&&exchangeTime<1e12)exchangeTime*=1000;
    if(!(exchangeTime>0))return reject('ORDER_BOOK_TIMESTAMP_MISSING');
    const now=Date.now(),ageMs=now-exchangeTime;
    const maxAge=Math.max(2000,Number(process.env.ORDER_BOOK_MAX_AGE_MS||15000));
    if(!Array.isArray(bids)||!Array.isArray(asks)||bids.length<5||asks.length<5)return reject('ORDER_BOOK_INSUFFICIENT_DEPTH',{bidLevels:bids?.length||0,askLevels:asks?.length||0});
    if(exchangeTime>0&&(ageMs < -5000 || ageMs>maxAge))return reject('ORDER_BOOK_STALE',{ageMs,maxAge});
    const norm=rows=>rows.map(x=>({price:Number(Array.isArray(x)?x[0]:x.price),size:Number(Array.isArray(x)?x[1]:x.size)})).filter(x=>x.price>0&&x.size>0);
    const bid=norm(bids),ask=norm(asks);
    if(bid.length<5||ask.length<5)return reject('ORDER_BOOK_INVALID_LEVELS');
    bid.sort((a,b)=>b.price-a.price);ask.sort((a,b)=>a.price-b.price);
    const bestBid=bid[0].price,bestAsk=ask[0].price,mid=(bestBid+bestAsk)/2;
    if(!(mid>0)||bestAsk<=bestBid)return reject('ORDER_BOOK_CROSSED_OR_INVALID');
    const bandPct=Math.max(0.1,Number(process.env.ORDER_BOOK_BAND_PCT||0.5))/100;
    const bidDepth=bid.filter(x=>x.price>=mid*(1-bandPct)).reduce((a,x)=>a+x.price*x.size,0);
    const askDepth=ask.filter(x=>x.price<=mid*(1+bandPct)).reduce((a,x)=>a+x.price*x.size,0);
    const total=bidDepth+askDepth;
    if(!(total>0))return reject('ORDER_BOOK_ZERO_DEPTH');
    const imbalance=(bidDepth-askDepth)/total;
    const largest=(rows)=>rows.reduce((best,x)=>{const notional=x.price*x.size;return notional>best.notional?{price:x.price,size:x.size,notional}:best;},{price:0,size:0,notional:0});
    const bidWall=largest(bid),askWall=largest(ask);
    const result={available:true,approved:true,exchange,symbol,source:'SAME_EXCHANGE_ORDER_BOOK',exchangeTime:exchangeTime||null,ageMs:exchangeTime?Math.max(0,ageMs):null,bestBid,bestAsk,mid,bandPct:bandPct*100,bidDepthNotional:+bidDepth.toFixed(2),askDepthNotional:+askDepth.toFixed(2),imbalance:+(imbalance*100).toFixed(2),bidSharePct:+(bidDepth/total*100).toFixed(2),askSharePct:+(askDepth/total*100).toFixed(2),bidWall:{price:bidWall.price,notional:+bidWall.notional.toFixed(2)},askWall:{price:askWall.price,notional:+askWall.notional.toFixed(2)},levels:{bids:bid.length,asks:ask.length},reason:`Same-exchange depth snapshot; ${imbalance>=0?'bid':'ask'} side leads by ${Math.abs(imbalance*100).toFixed(1)}%`};
    ORDER_BOOK_CACHE.set(key,{fetchedAt:now,result});
    if(ORDER_BOOK_CACHE.size>1200)for(const [k,v] of ORDER_BOOK_CACHE)if(now-v.fetchedAt>30000)ORDER_BOOK_CACHE.delete(k);
    return result;
  }catch(e){return reject(`ORDER_BOOK_UNAVAILABLE: ${e.message}`);}
}
function evaluateMarketBehaviour(orderBook,tradeFlow,direction){
  const reject=(reason,extra={})=>({approved:false,available:false,classification:'UNAVAILABLE',positionSizePct:0,positionSizeMultiplier:0,reason,...extra});
  if(!orderBook?.available)return reject(orderBook?.reason||'ORDER_BOOK_UNAVAILABLE',{orderBook,tradeFlow});
  if(!tradeFlow?.available||!Number.isFinite(Number(tradeFlow.deltaPct)))return reject('EXECUTED_TRADE_FLOW_UNAVAILABLE',{orderBook,tradeFlow});
  const normalizedDirection=String(direction||'').toUpperCase();
  if(!['BUY','SELL'].includes(normalizedDirection))return reject('INVALID_LIQUIDITY_DIRECTION',{orderBook,tradeFlow,direction});

  // Final directional-liquidity gate. Measure quote-notional displayed depth
  // on the same exchange and within the existing near-mid order-book band.
  // BUY requires bid-side liquidity; SELL requires ask-side liquidity.
  // Moderate or large depth passes; low depth is a hard rejection.
  const directionalDepth=normalizedDirection==='BUY'
    ?Number(orderBook.bidDepthNotional||0)
    :Number(orderBook.askDepthNotional||0);
  const moderateFloor=Math.max(0,Number(process.env.WYCKOFF_MIN_DIRECTIONAL_LIQUIDITY_USDT||25000));
  const strongFloor=Math.max(moderateFloor,Number(process.env.WYCKOFF_STRONG_DIRECTIONAL_LIQUIDITY_USDT||100000));
  const liquidityTier=directionalDepth>=strongFloor?'LARGE':directionalDepth>=moderateFloor?'MODERATE':'LOW';
  const directionalLiquidity={direction:normalizedDirection,side:normalizedDirection==='BUY'?'BID':'ASK',
    depthNotional:+directionalDepth.toFixed(2),moderateMinimum:moderateFloor,strongMinimum:strongFloor,
    tier:liquidityTier,source:'SAME_EXCHANGE_ORDER_BOOK_NEAR_MID_DEPTH'};
  if(liquidityTier==='LOW')return reject(
    `LOW_DIRECTIONAL_LIQUIDITY: ${normalizedDirection} requires at least ${moderateFloor.toFixed(0)} USDT on the ${directionalLiquidity.side} side; observed ${directionalDepth.toFixed(2)} USDT`,
    {orderBook,tradeFlow,direction:normalizedDirection,directionalLiquidity,classification:'LOW_LIQUIDITY'});

  const sign=normalizedDirection==='BUY'?1:-1;
  const bookEdge=Number(orderBook.imbalance||0)*sign;
  const flowEdge=Number(tradeFlow.deltaPct||0)*sign;
  const strongBook=Number(process.env.ORDER_BOOK_STRONG_IMBALANCE_PCT||18);
  const minBook=Number(process.env.ORDER_BOOK_MIN_IMBALANCE_PCT||5);
  const strongFlow=Number(process.env.ORDER_FLOW_STRONG_DELTA_PCT||15);
  const opposingBook=bookEdge<=-strongBook;
  const supportingBook=bookEdge>=minBook;
  const supportingFlow=flowEdge>=Number(process.env.ORDER_FLOW_MIN_DELTA_PCT||8);
  const stronglySupportingFlow=flowEdge>=strongFlow;
  const stronglyOpposingBook=bookEdge<=-Math.max(strongBook,Number(process.env.ORDER_BOOK_HARD_OPPOSING_PCT||25));
  const strongOpposingFlow=flowEdge<=-Number(process.env.ORDER_FLOW_HARD_OPPOSING_DELTA_PCT||12);
  const pct=(key,fallback)=>Math.max(0,Math.min(100,Number(({ORDER_BOOK_SIZE_STRONG_PCT:config.orderBookSizeStrongPct,ORDER_BOOK_SIZE_MODERATE_PCT:config.orderBookSizeModeratePct,ORDER_BOOK_SIZE_MIXED_PCT:config.orderBookSizeMixedPct})[key]??process.env[key]??fallback)));
  let classification,positionSizePct,approved=true,reason;
  if(stronglyOpposingBook&&strongOpposingFlow){classification='STRONG_OPPOSITION';positionSizePct=0;approved=false;reason='Order book and executed trades strongly oppose the Wyckoff direction';}
  else if(opposingBook&&!supportingFlow){classification='OPPOSING_DOMINANCE';positionSizePct=0;approved=false;reason='Displayed liquidity and executed flow both fail to support the intended direction';}
  else if(supportingBook&&stronglySupportingFlow){classification='STRONG_AGREEMENT';positionSizePct=pct('ORDER_BOOK_SIZE_STRONG_PCT',100);reason='Order-book depth and executed trades strongly agree';}
  else if(supportingBook&&supportingFlow){classification='MODERATE_AGREEMENT';positionSizePct=pct('ORDER_BOOK_SIZE_MODERATE_PCT',75);reason='Order-book depth and executed trades support the same direction';}
  else{classification='MIXED_EVIDENCE';positionSizePct=pct('ORDER_BOOK_SIZE_MIXED_PCT',50);reason='Order book and executed flow show mixed strength; exposure reduced';}
  if(positionSizePct<=0){approved=false;reason+= '; configured sizing tier is 0%, so signal is rejected';}
  return {approved,available:true,classification,positionSizePct,positionSizeMultiplier:+(positionSizePct/100).toFixed(2),direction:normalizedDirection,bookEdgePct:+bookEdge.toFixed(2),flowEdgePct:+flowEdge.toFixed(2),directionalLiquidity,orderBook,tradeFlow:{deltaPct:tradeFlow.deltaPct,tradeCount:tradeFlow.tradeCount},reason:`${reason}; ${liquidityTier} ${directionalLiquidity.side}-side liquidity ${directionalDepth.toFixed(2)} USDT`};
}

// [DEEPSCAN-INSTITUTIONAL-GATE] Shared readiness logic adapted from the
// uploaded DeepScan institutional components. Uses CLOSED 1H candles only.

function buildWyckoffAlert(s){
  const direction=String(s.direction||'').toUpperCase();
  const bullish=direction==='BUY' || direction==='BULLISH';
  const side=bullish?'🟢 BULLISH CAMPAIGN':'🔴 BEARISH CAMPAIGN';
  const events=(s.events||[]).slice(0,8);
  const eventText=events.length?events.map(escapeTelegramHtml).join('  ·  '):'Confirmed campaign sequence';
  const fmt=(v)=>escapeTelegramHtml(v);
  return [
    '🔎 <b>WYCKOFF | INTRADAY BOS ALERT</b>',
    '━━━━━━━━━━━━━━━━━━━━',
    `<b>${fmt(s.symbol)}</b>  |  ${fmt(s.exchange)}`,
    `<b>${side}</b>`,
    '',
    '📊 <b>CAMPAIGN INTELLIGENCE</b>',
    `Model: <b>${fmt(s.phase)}</b>`,
    `Wyckoff phase: <b>${fmt(s.phaseStage)}</b>  |  Timeframe: <b>${fmt(s.timeframe)}</b>`,
    `DeepScan-Wyckoff confluence: <b>${fmt(s.deepScanGate?.score??'N/A')}/100</b> — ${fmt(s.deepScanGate?.reason||'Not evaluated')}`,
    `Mandatory campaign: <b>${fmt(s.campaignSequence?.complete?'PHASE A–E COMPLETE':'NOT VERIFIED')}</b> | LPS/LPSY: <b>${fmt(s.campaignSequence?.eventIndices?.continuation!=null?'CONFIRMED':'NOT VERIFIED')}</b>`,
    `Macro Trap Guard: <b>${fmt(s.trapGuard?.macro||'NOT VERIFIED')}</b> — ${fmt(s.trapGuard?.reason||'Guard verification missing')}`,
    `Actual ${fmt(s.exchangeAggressorFlow?.exchange || s.exchange)} taker flow: <b>${fmt(s.exchangeAggressorFlow?.deltaPct ?? 'N/A')}%</b> | ${fmt(s.exchangeAggressorFlow?.tradeCount ?? 0)} trades — ${fmt(s.exchangeAggressorFlow?.reason || 'Not evaluated')}`,
    `Trade VWAP: <code>${fmt(s.exchangeAggressorFlow?.vwap ?? 'N/A')}</code> | Trade POC: <code>${fmt(s.exchangeAggressorFlow?.poc ?? 'N/A')}</code>`,
    `Agent CVD: <b>${fmt(s.exchangeAggressorFlow?.agentCVD?.deltaPct ?? s.exchangeAggressorFlow?.deltaPct ?? 'N/A')}%</b> | Value Area: <code>${fmt(s.exchangeAggressorFlow?.volumeProfile?.valueAreaLow ?? 'N/A')}–${fmt(s.exchangeAggressorFlow?.volumeProfile?.valueAreaHigh ?? 'N/A')}</code>`,
    `Order-book depth: <b>${fmt(s.exchangeOrderBook?.imbalance ?? 'N/A')}%</b> bid/ask imbalance | Bid: <code>${fmt(s.exchangeOrderBook?.bidDepthNotional ?? 'N/A')}</code> | Ask: <code>${fmt(s.exchangeOrderBook?.askDepthNotional ?? 'N/A')}</code>`,
    `Directional liquidity: <b>${fmt(s.marketBehaviour?.directionalLiquidity?.tier || 'NOT VERIFIED')}</b> | ${fmt(s.marketBehaviour?.directionalLiquidity?.side || 'N/A')} depth: <code>${fmt(s.marketBehaviour?.directionalLiquidity?.depthNotional ?? 'N/A')} USDT</code>`,
    `Market behaviour: <b>${fmt(s.marketBehaviour?.classification || 'NOT VERIFIED')}</b> — ${fmt(s.marketBehaviour?.reason || 'No decision')}`,
    `Position sizing guidance: <b>${fmt(s.positionSizing?.approvedSizePct ?? 'N/A')}%</b> of normal size (${fmt(s.positionSizing?.multiplier ?? 'N/A')}x)`, 

    `1H BOS confirmation: <b>${fmt(s.bosConfirmation?.type||'CONFIRMED')}</b>  |  ${fmt(s.bosConfirmation?.source||'Closed 1H directional break of structure')}`,
    `Broken structure level: <code>${fmt(s.bosConfirmation?.level ?? 'N/A')}</code>`,
    `1H retest hold: <b>CONFIRMED</b> | Retest candle: <code>${fmt(s.bosConfirmation?.retestTime ? new Date(Number(s.bosConfirmation.retestTime)).toISOString() : 'N/A')}</code>`,
    `15M directional confirmation: <b>CONFIRMED</b> | Close: <code>${fmt(s.bosConfirmation?.close ?? 'N/A')}</code>`,
    '',
    '🎯 <b>TRADE PLAN</b>',
    'Trade horizon: <b>INTRADAY POSITION</b> — 15M confirmed entry / 1H structural stop / 4H campaign target',
    `Entry: <code>${fmt(s.entry)}</code>`,
    `Stop loss (1H retest structure): <code>${fmt(s.stopLoss ?? s.stop)}</code>`,
    `1H retest-candle boundary: <code>${fmt(s.stopStructure?.level ?? 'N/A')}</code> (${fmt(s.stopStructure?.type ?? '1H retest candle')})`,
    `Structural invalidation: <code>${fmt(s.invalidation ?? s.stopLoss ?? s.stop)}</code>`,
    `Target (${fmt(s.targetSource||'4H intraday campaign structure')}): <code>${fmt(s.target)}</code>`,
    `Target reward: <b>+${fmt(s.rewardDistance ?? Math.abs(Number(s.target)-Number(s.entry)))}</b> price units | <b>${Number(s.targetMovePct ?? ((Number(s.target)-Number(s.entry))/Number(s.entry)*100))>=0?'+':''}${fmt(s.targetMovePct ?? ((Number(s.target)-Number(s.entry))/Number(s.entry)*100))}%</b>`,
    `Risk / Reward: <b>${fmt(s.rr)}R</b>`,
    '',
    '🔬 <b>RELEASE CHECKS</b>',
    'Wyckoff campaign: <b>CONFIRMED</b>',
    '1H BOS retest + hold: <b>CONFIRMED</b>',
    'Post-retest 15M directional confirmation: <b>CONFIRMED</b>',
    'Macro Trap Guard: <b>PASSED</b>',
    'Same-exchange order flow: <b>CONFIRMED</b>',
    `Campaign context: ${eventText}`,
    '',
    '━━━━━━━━━━━━━━━━━━━━',
    '<i>Setup release requires a confirmed directional Wyckoff campaign, a closed 1H BOS, a later 1H retest that holds structure, and a subsequent completed 15M directional confirmation candle after the 1H retest, a passed macro trap guard, same-exchange executed-trade flow and a fresh same-exchange order-book snapshot. Sizing is guidance only; the bot does not place orders. No sweep or reclaim is required.</i>'
  ].join('\n');
}

async function retryPendingTelegram(){
  let pending=[];
  try{pending=await getPendingSignals(25);}catch(e){log.warn('Pending Telegram queue lookup failed',e.message);deliveryBarrier=true;return false;}
  if(!pending.length){deliveryBarrier=false;return true;}
  for(const signal of pending){
    try{
      if(signal.phaseStage!=='E'||signal.campaignSequence?.complete!==true||signal.deepScanGate?.approved!==true){log.warn('PENDING BOS SIGNAL BLOCKED: missing mandatory complete Wyckoff Phase A-E sequence or DeepScan gate',signal.exchange,signal.symbol,signal.direction);continue;}
      if(signal.exchangeAggressorFlow?.approved!==true){log.warn('PENDING BOS SIGNAL BLOCKED: missing/failed same-exchange executed-trade order-flow confirmation',signal.exchange,signal.symbol,signal.direction);continue;}
      if(signal.marketBehaviour?.approved!==true||signal.exchangeOrderBook?.available!==true){log.warn('PENDING BOS SIGNAL BLOCKED: missing/failed same-exchange order-book market-behaviour confirmation',signal.exchange,signal.symbol,signal.direction);continue;}
      if(!signal.bosConfirmation||!Number.isFinite(Number(signal.bosConfirmation.level))||!Number.isFinite(Number(signal.bosConfirmation.retestTime))||!Number.isFinite(Number(signal.bosConfirmation.time))){log.warn('PENDING BOS SIGNAL BLOCKED: missing closed 1H BOS/retest and subsequent 15M confirmation evidence',signal.exchange,signal.symbol,signal.direction);continue;}
      const delivered=await sendTelegram(buildWyckoffAlert(signal));
      if(!delivered)throw new Error('Telegram token/chat ID missing; BOS signal remains pending');
      await markTelegramSent(signal.dedupeKey);
      log.info('BOS TELEGRAM RETRY DELIVERED',signal.exchange,signal.symbol,signal.direction,signal.score);
    }catch(e){deliveryBarrier=true;log.error('Pending BOS Telegram delivery failed; signal retained for retry and scanner paused',signal.symbol,e.message);return false;}
  }
  deliveryBarrier=false;
  return true;
}

async function analyzeSymbol(item){
  if(deliveryBarrier)return {ok:true,qualified:false,reason:'Telegram delivery barrier active; scanner is paused'};
  const frames={};
  // BOS engine: load 1H structure/retest, 15M post-retest directional confirmation,
  // daily macro context and 4H campaign target even when TIMEFRAMES is customised.
  const requiredFrames=[...new Set([...config.timeframes,'1d','4h','1h','15m'])];
  for(const tf of requiredFrames)frames[tf]=await candles(item.exchange,item.symbol,tf);
  let result=analyzeWyckoff(frames,config.primaryTf);
  const p=result.primary;
  if(!p || typeof p!=='object')throw new Error('Wyckoff analysis returned no primary timeframe result');
  if(!Array.isArray(p.pools))p.pools=[];
  if(!p.liquidity || typeof p.liquidity!=='object')p.liquidity={total:p.pools.length,swept:0,pending:p.pools.length,completion:0};
  // Persist the candle-only campaign first, then enrich every promising directional
  // hypothesis with same-exchange trades BEFORE applying the final signal gates.
  // Every directional campaign hypothesis proceeds to the same-exchange order-flow check;
  // there are no VECTOR or institutional score prerequisites.
  await saveCampaign(item.exchange,item.symbol,config.primaryTf,result);
  const candidateDirection=p.direction==='BULLISH'?'BUY':p.direction==='BEARISH'?'SELL':null;
  const armKey=`${item.exchange}:${item.symbol}`;
  if(result.eligibleHypothesis && candidateDirection){
    const priorArm=BOS_CAMPAIGN_ARMED_AT.get(armKey);
    if(!priorArm || priorArm.direction!==candidateDirection){
      BOS_CAMPAIGN_ARMED_AT.set(armKey,{direction:candidateDirection,at:Number(p.sequence?.completedAt||Date.now())});
      log.info('BOS CAMPAIGN ARMED',item.exchange,item.symbol,candidateDirection,'waiting for a later closed 1H BOS candle');
    }
  }else{
    BOS_CAMPAIGN_ARMED_AT.delete(armKey);
  }
  if(BOS_CAMPAIGN_ARMED_AT.size>5000){
    const cutoff=Date.now()-7*24*60*60*1000;
    for(const [key,value] of BOS_CAMPAIGN_ARMED_AT)if(value.at<cutoff)BOS_CAMPAIGN_ARMED_AT.delete(key);
  }
  const campaignArm=BOS_CAMPAIGN_ARMED_AT.get(armKey);
  const orderFlowCandidate=!!(result.eligibleHypothesis && candidateDirection);
  let exchangeAggressorFlow=null;
  let q={ok:false,reason:'Campaign is not yet an order-flow candidate'};
  if(orderFlowCandidate){
    exchangeAggressorFlow=await fetchExchangeAggressorFlow(item.exchange,item.symbol,candidateDirection);
    // Order flow is checked directly; opposing or unavailable flow is a hard rejection.
    result=analyzeWyckoff(frames,config.primaryTf,exchangeAggressorFlow);
    await saveCampaign(item.exchange,item.symbol,config.primaryTf,result);
    const retestKey=`${item.exchange}:${item.symbol}`;
    let bosRetestState=null;
    try{bosRetestState=await getBosRetestState(item.exchange,item.symbol);}catch(e){log.warn('BOS retest state read failed',item.symbol,e.message);}
    if(!bosRetestState)bosRetestState=BOS_RETEST_STATE_MEMORY.get(retestKey)||null;
    q=qualify(item.exchange,item.symbol,frames,result,{tradeFlow:exchangeAggressorFlow,campaignArmedAt:campaignArm?.at,bosRetestState});
    if(q.bosRetestState){
      BOS_RETEST_STATE_MEMORY.set(retestKey,q.bosRetestState);
      try{await saveBosRetestState(item.exchange,item.symbol,q.bosRetestState);}catch(e){log.warn('BOS retest state persistence failed',item.symbol,e.message);}
    }else if(q.bosRetestComplete || q.bosRetestRejected){
      BOS_RETEST_STATE_MEMORY.delete(retestKey);
      try{await saveBosRetestState(item.exchange,item.symbol,null);}catch(e){log.warn('BOS retest state cleanup failed',item.symbol,e.message);}
    }
    log.info('BOS WYCKOFF ORDER FLOW DIAGNOSTIC',item.exchange,item.symbol,candidateDirection,
      `available=${!!exchangeAggressorFlow.available}`,
      `trades=${exchangeAggressorFlow.tradeCount??0}/${exchangeAggressorFlow.minTrades??Math.max(20,Number(process.env.ORDER_FLOW_MIN_TRADES||20))}`,
      `delta=${exchangeAggressorFlow.deltaPct??'N/A'}%`,
      `approved=${!!exchangeAggressorFlow.approved}`,
      `flowReason=${exchangeAggressorFlow.reason||'N/A'}`);
    if(!exchangeAggressorFlow.approved){
      log.info('EXCHANGE AGGRESSOR FLOW REJECTED',item.exchange,item.symbol,candidateDirection,exchangeAggressorFlow.reason);
      return {ok:true,phase:result.primary.phase,phaseStage:result.primary.phaseStage,qualified:false,reason:exchangeAggressorFlow.reason,exchangeAggressorFlow};
    }
    if(!q.ok){log.info('BOS WYCKOFF QUALIFICATION REJECTED',item.exchange,item.symbol,q.reason);return {ok:true,phase:result.primary.phase,phaseStage:result.primary.phaseStage,qualified:false,reason:q.reason,exchangeAggressorFlow};}
    q.signal.exchangeAggressorFlow=exchangeAggressorFlow;
    q.signal.exchange=item.exchange;

    // BOS-only mandatory decision: compare same-exchange displayed depth with
    // actual executed aggressor flow. A stale/unavailable book is a hard reject.
    const exchangeOrderBook=await fetchExchangeOrderBook(item.exchange,item.symbol);
    const marketBehaviour=evaluateMarketBehaviour(exchangeOrderBook,exchangeAggressorFlow,String(q.signal.direction||candidateDirection).toUpperCase());
    log.info('BOS MARKET BEHAVIOUR DECISION',item.exchange,item.symbol,q.signal.direction,
      `class=${marketBehaviour.classification}`,
      `size=${marketBehaviour.positionSizePct}%`,
      `bookImbalance=${exchangeOrderBook.imbalance??'N/A'}%`,
      `tradeDelta=${exchangeAggressorFlow.deltaPct??'N/A'}%`,
      `approved=${marketBehaviour.approved}`,
      marketBehaviour.reason);
    if(!marketBehaviour.approved || !exchangeOrderBook.available){
      log.info('BOS ORDER-BOOK MARKET-BEHAVIOUR REJECTED',item.exchange,item.symbol,q.signal.direction,marketBehaviour.reason);
      return {ok:true,phase:result.primary.phase,phaseStage:result.primary.phaseStage,score:result.score,qualified:false,reason:marketBehaviour.reason,exchangeAggressorFlow,exchangeOrderBook,marketBehaviour};
    }
    q.signal.exchangeOrderBook=exchangeOrderBook;
    q.signal.marketBehaviour=marketBehaviour;
    q.signal.positionSizing={
      mode:'RISK_MULTIPLIER_GUIDANCE',
      baseSizePct:100,
      approvedSizePct:marketBehaviour.positionSizePct,
      multiplier:marketBehaviour.positionSizeMultiplier,
      reason:marketBehaviour.reason
    };
    const saved=await saveSignal(q.signal);
    log.info('BOS CAMPAIGN QUALIFIED',item.exchange,item.symbol,q.signal.direction,`score=${q.signal.score}`,`phase=${q.signal.phase} ${q.signal.phaseStage}`,`bos=${q.signal.bosConfirmation?.type||'confirmed'}`);
    if(saved.inserted || !saved.alreadySent){
      const s=q.signal;
      const message=buildWyckoffAlert(s);
      try{const delivered=await sendTelegram(message);if(!delivered)throw new Error('Telegram not configured (token/chat ID missing); signal remains pending for retry');await markTelegramSent(s.dedupeKey);log.info('TELEGRAM DELIVERED',item.exchange,item.symbol,s.direction,s.score);}
      catch(e){deliveryBarrier=true;log.error('Telegram delivery failed; signal remains unsent and scanner is paused until confirmed delivery',s.symbol,e.message);}
      log.info('QUALIFIED',item.exchange,item.symbol,s.direction,s.score,saved.inserted?'new signal':'retry pending delivery');
    } else {
      log.info('TELEGRAM SKIPPED',item.exchange,item.symbol,'dedupe key already marked delivered');
    }
  } else if(p.phase!=='UNKNOWN' && p.phase!=='UNCONFIRMED'){
    log.info('CAMPAIGN WATCH',item.exchange,item.symbol,p.phase,`Phase ${p.phaseStage}`,`score=${result.score}`,`phaseConfidence=${result.phaseConfidence}`,`flowTrades=${exchangeAggressorFlow?.tradeCount??'NOT_FETCHED'}`,`flowStatus=${exchangeAggressorFlow?(exchangeAggressorFlow.approved?'APPROVED':exchangeAggressorFlow.reason):'NOT_CANDIDATE'}`,`stage=${p.execution?.status||'WATCH'}`,`gate=${q.reason}`);
  }
  return {ok:true,phase:p.phase,phaseStage:p.phaseStage,score:result.score,qualified:q.ok,reason:q.reason};
}
let scanning=false,lastCleanupAt=0,deliveryBarrier=false;
async function runScan(){
  if(scanning){log.warn('Scan skipped: previous scan still running');return;}
  scanning=true;let universeCount=0,analyzed=0,errors=0;
  const started=Date.now(),cpuStarted=process.cpuUsage();
  let activeConcurrency=config.concurrency;
  try{
    if(!(await retryPendingTelegram())){deliveryBarrier=true;log.warn('SCANNER PAUSED: pending Telegram delivery has not been confirmed');}
    while(deliveryBarrier){await new Promise(resolve=>setTimeout(resolve,5000));if(await retryPendingTelegram())break;}
    if(Date.now()-lastCleanupAt>24*60*60*1000){try{await cleanupDb();lastCleanupAt=Date.now();}catch(e){log.warn('Neon retention cleanup skipped',e.message);}}
    for(const exchange of config.exchanges){
      if(deliveryBarrier)break;
      const universe=await getUniverse(exchange);universeCount+=universe.length;
      log.info(`${exchange}: ${universe.length} eligible contracts`);
      for(let i=0;i<universe.length;i+=config.batchSize){
        if(deliveryBarrier)break;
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
        if(deliveryBarrier){log.warn('SCANNER PAUSED after current in-flight batch: waiting for Telegram delivery confirmation');break;}
      }
    }
    while(deliveryBarrier){await new Promise(resolve=>setTimeout(resolve,5000));if(await retryPendingTelegram())break;}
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
  if(cmd==='/wyckoff'&&sub==='status')return sendTelegram(`🔎 <b>INTRADAY BOS WYCKOFF ENGINE STATUS</b>\nRunning: ${getHealth().running}\nLast scan: ${getHealth().lastScan||'not yet'}\nUniverse: ${getHealth().universeCount}\nAnalyzed: ${getHealth().analyzed}\nErrors: ${getHealth().errors}\nRelease gates: confirmed Wyckoff campaign + closed 1H BOS + 1H retest hold + subsequent 15M directional confirmation + 1D/4H Macro Trap Guard + same-exchange executed-trade order flow + score/confidence/MTF floors. No sweep/reclaim gate.\nMinimum score: ${config.minScore}\nMinimum phase confidence: ${config.minPhaseConfidence}\nMinimum MTF alignment: ${config.minMTF}%\nBOS sizing tiers: strong ${config.orderBookSizeStrongPct}% / moderate ${config.orderBookSizeModeratePct}% / mixed ${config.orderBookSizeMixedPct}%\nOrder-book gate: mandatory; stale/unavailable rejected\nVECTOR and institutional gates: REMOVED`,chat);
  if(cmd==='/start'||cmd==='/help')return sendTelegram('🔎 <b>INTRADAY BOS WYCKOFF ENGINE</b>\n/wyckoff status — active release gates\n/status — engine health\n/campaigns — active campaigns\n/report SYMBOL — campaign summary\n/stages — stage execution guide\n/bos sizing — show sizing tiers\n/bos sizing strong 100 — set strong-agreement size %\n/bos sizing moderate 75 — set moderate-agreement size %\n/bos sizing mixed 50 — set mixed-evidence size %',chat);
  if(cmd==='/status'){const h=getHealth();return sendTelegram(`🔎 <b>INTRADAY BOS WYCKOFF STATUS</b>\nRunning: ${h.running}\nLast scan: ${h.lastScan||'not yet'}\nUniverse: ${h.universeCount}\nAnalyzed: ${h.analyzed}\nErrors: ${h.errors}\nRelease gates: complete ordered Wyckoff Phase A–E campaign with LPS/LPSY + DeepScan-Wyckoff confluence + closed 1H BOS + later 1H retest hold + subsequent 15M confirmation + macro trap/order-flow/order-book/liquidity gates; no separate BOS sweep/reclaim requirement.\nMinimum score: ${config.minScore}\nMinimum phase confidence: ${config.minPhaseConfidence}\nMinimum MTF alignment: ${config.minMTF}%\nBOS sizing tiers: strong ${config.orderBookSizeStrongPct}% / moderate ${config.orderBookSizeModeratePct}% / mixed ${config.orderBookSizeMixedPct}%\nOrder-book gate: mandatory; stale/unavailable rejected\nVECTOR and institutional gates: REMOVED`,chat);}
  if(cmd==='/bos' && sub==='sizing'){
    const tier=String(parts[2]||'').toLowerCase();
    const raw=parts[3];
    if(!tier)return sendTelegram(`BOS sizing tiers (runtime only):\nStrong agreement: ${config.orderBookSizeStrongPct}%\nModerate agreement: ${config.orderBookSizeModeratePct}%\nMixed evidence: ${config.orderBookSizeMixedPct}%\n\nSet with /bos sizing strong 100, /bos sizing moderate 75, or /bos sizing mixed 50. Use 0–100.`,chat);
    const keys={strong:'orderBookSizeStrongPct',moderate:'orderBookSizeModeratePct',mixed:'orderBookSizeMixedPct'};
    if(!Object.prototype.hasOwnProperty.call(keys,tier))return sendTelegram('Tier must be strong, moderate, or mixed.',chat);
    const value=Number(raw);
    if(!Number.isFinite(value)||value<0||value>100)return sendTelegram('Sizing percentage must be a number from 0 to 100.',chat);
    config[keys[tier]]=value;
    return sendTelegram(`Updated BOS ${tier} agreement sizing to ${value}%. This applies to future BOS signals in this running process; it resets to environment defaults after a restart.`,chat);
  }
  if(cmd==='/stages')return sendTelegram('🏛 <b>WYCKOFF STAGE + BOS EXECUTION</b>\nThe Wyckoff engine first identifies an actionable directional campaign. The BOS engine then waits for a closed 1H BOS, then a later 1H retest that holds the broken level, then a subsequent completed 15M directional candle that closes beyond the preceding post-retest 15M candle high/low. Entry uses the 15M confirmation close; the stop remains anchored to the 1H retest candle boundary.\n\nNo sweep/reclaim is required. Macro Trap Guard, same-exchange executed-trade flow, score 70, phase confidence 75 and MTF 60 remain mandatory. The trade is intraday: 15M confirmed entry, 1H retest-structure stop and 4H structural target. Alerts only; no exchange orders.',chat);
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
  const normalizedDirection=String(direction||'').toUpperCase();
  if(!['BUY','SELL'].includes(normalizedDirection))
    return {passed:false,macro:'INVALID_DIRECTION',reason:`Macro Trap Guard received invalid direction: ${String(direction)}`,daily,fourHour};

  // A bull trap (failed upside breakout) is bearish; a bear trap
  // (failed downside breakdown) is bullish. Keep those meanings explicit.
  const opposingTrapKey=normalizedDirection==='BUY'?'bullTrap':'bearTrap';
  const supportiveTrapKey=normalizedDirection==='BUY'?'bearTrap':'bullTrap';
  const expected=normalizedDirection==='BUY'?'MARKUP':'MARKDOWN';
  const wrongMacro=normalizedDirection==='BUY'?'MARKDOWN':'MARKUP';
  const framesToCheck=[daily,fourHour];

  if(framesToCheck.some(x=>x.state==='UNCONFIRMED'))
    return {passed:false,macro:'UNCONFIRMED',reason:'Daily or 4H macro history is insufficient; guard remains fail-closed',daily,fourHour};

  // A fresh trap against the proposed direction is an unconditional block.
  const opposingTrapFrames=framesToCheck.filter(x=>x[opposingTrapKey]);
  if(opposingTrapFrames.length){
    const trapName=normalizedDirection==='BUY'?'BULL TRAP':'BEAR TRAP';
    return {passed:false,macro:`1D ${daily.state} / 4H ${fourHour.state}`,
      reason:`${trapName} detected on ${opposingTrapFrames.map(x=>x.timeframe).join(' + ')}: failed ${normalizedDirection==='BUY'?'upside breakout':'downside breakdown'} closed back inside range`,
      trap:normalizedDirection==='BUY'?'BULL_TRAP':'BEAR_TRAP',daily,fourHour};
  }

  // Do not demand both 1D and 4H to have already flipped into the signal trend.
  // A single lagging macro frame is not proof of manipulation. Two confirmed
  // opposing frames block continuation unless a recent supportive trap/sweep
  // demonstrates a genuine reversal attempt in the proposed direction.
  const opposingMacroFrames=framesToCheck.filter(x=>x.state===wrongMacro);
  const supportiveTrapFrames=framesToCheck.filter(x=>x[supportiveTrapKey]);
  if(opposingMacroFrames.length===2 && supportiveTrapFrames.length===0){
    return {passed:false,macro:`1D ${daily.state} / 4H ${fourHour.state}`,
      reason:`Both 1D and 4H remain in ${wrongMacro}; no fresh ${normalizedDirection==='BUY'?'bear-trap/downside-sweep':'bull-trap/upside-sweep'} supports a reversal`,
      daily,fourHour};
  }

  const alignedFrames=framesToCheck.filter(x=>x.state===expected).map(x=>x.timeframe);
  const neutralFrames=framesToCheck.filter(x=>x.state==='RANGE').map(x=>x.timeframe);
  const supportive=supportiveTrapFrames.map(x=>x.timeframe);
  const reasonParts=[];
  if(alignedFrames.length)reasonParts.push(`${alignedFrames.join(' + ')} confirms ${expected}`);
  if(neutralFrames.length)reasonParts.push(`${neutralFrames.join(' + ')} is neutral/ranging`);
  if(opposingMacroFrames.length)reasonParts.push(`${opposingMacroFrames.map(x=>x.timeframe).join(' + ')} is opposing, but reversal evidence/other-frame context prevents a blanket block`);
  if(supportive.length)reasonParts.push(`supportive ${normalizedDirection==='BUY'?'bear-trap':'bull-trap'} on ${supportive.join(' + ')}`);
  return {passed:true,macro:`1D ${daily.state} / 4H ${fourHour.state}`,
    reason:`Macro context is not conclusively hostile: ${reasonParts.join('; ')||'no strong opposing macro trend'}; no fresh trap against ${normalizedDirection}`,
    trap:null,supportiveTrap:supportive.length>0?normalizedDirection==='BUY'?'BEAR_TRAP':'BULL_TRAP':null,daily,fourHour};
}

// Intraday BOS trigger: after the Wyckoff campaign is directionally confirmed,
// wait for a NEW closed 1H candle to close beyond the preceding 20-candle range.
// This is a close-based structure break, not a wick sweep/reclaim condition.
function detectDirectionalBOS(rawCandles,direction,lookback=20){
  const closed=(Array.isArray(rawCandles)?rawCandles:[]).slice(0,-1).filter(c=>
    Number.isFinite(Number(c?.open))&&Number.isFinite(Number(c?.high))&&
    Number.isFinite(Number(c?.low))&&Number.isFinite(Number(c?.close))&&Number.isFinite(Number(c?.time)));
  if(closed.length<lookback+2)return null;
  const trigger=closed.at(-1);
  const prior=closed.slice(-(lookback+1),-1);
  if(prior.length<lookback)return null;
  const level=direction==='BUY'
    ?Math.max(...prior.map(c=>Number(c.high)))
    :Math.min(...prior.map(c=>Number(c.low)));
  const close=Number(trigger.close),open=Number(trigger.open);
  const confirmed=direction==='BUY'
    ?close>level&&close>open
    :close<level&&close<open;
  if(!confirmed)return null;
  return {
    type:direction==='BUY'?'BULLISH 1H BREAK OF STRUCTURE':'BEARISH 1H BREAK OF STRUCTURE',
    direction,level:+level.toPrecision(12),close:+close.toPrecision(12),
    source:`closed 1H candle ${new Date(Number(trigger.time)).toISOString()} closed ${direction==='BUY'?'above prior '+lookback+'-candle high':'below prior '+lookback+'-candle low'}`,
    time:Number(trigger.time),closeTime:Number(trigger.time)+3600000,lookback,confirmation:'CLOSE_BEYOND_STRUCTURE'
  };
}

function evaluateDeepScanWyckoffGate(frames, primary, direction, entryPrice) {
  const clean=(tf)=>((Array.isArray(frames?.[tf])?frames[tf]:[]).slice(0,-1)).filter(c=>
    Number.isFinite(Number(c?.open))&&Number.isFinite(Number(c?.high))&&Number.isFinite(Number(c?.low))&&
    Number.isFinite(Number(c?.close))&&Number.isFinite(Number(c?.volume)));
  const bars=clean('15m');
  const sign=direction==='BUY'?1:-1;
  const reject=(reason,details={})=>({approved:false,score:0,minimumScore:80,reason,components:details});
  if(!['BUY','SELL'].includes(direction)||bars.length<40||!Number.isFinite(Number(entryPrice))||Number(entryPrice)<=0)
    return reject('DeepScan-Wyckoff gate: insufficient completed 15m data or invalid entry');
  const last=bars.at(-1), prior=bars.slice(-21,-1);
  const priorHigh=Math.max(...prior.map(c=>Number(c.high))), priorLow=Math.min(...prior.map(c=>Number(c.low)));
  const falseBreak=direction==='BUY'
    ?Number(last.high)>priorHigh&&Number(last.close)<priorHigh&&Number(last.close)<Number(last.open)
    :Number(last.low)<priorLow&&Number(last.close)>priorLow&&Number(last.close)>Number(last.open);
  if(falseBreak)return reject(`DeepScan fake-breakout gate: opposing ${direction==='BUY'?'upside':'downside'} breakout failed and closed back inside`,{fakeBreakout:false});
  const ranges=bars.slice(-14).map(c=>Math.max(0,Number(c.high)-Number(c.low)));
  const atr15=ranges.reduce((a,b)=>a+b,0)/Math.max(1,ranges.length);
  if(!(atr15>0))return reject('DeepScan displacement gate: 15m ATR unavailable');
  let impulse=null;
  for(let i=Math.max(0,bars.length-18);i<=bars.length-4;i++){
    const w=bars.slice(i,i+4);if(w.length!==4)continue;
    const net=sign*(Number(w.at(-1).close)-Number(w[0].open));
    const totalBody=w.reduce((a,c)=>a+Math.abs(Number(c.close)-Number(c.open)),0);
    const efficiency=totalBody>0?Math.abs(Number(w.at(-1).close)-Number(w[0].open))/totalBody:0;
    if(net>=atr15*1.35&&efficiency>=0.58&&(!impulse||net>impulse.net))
      impulse={bars:w,net,efficiency,high:Math.max(...w.map(c=>Number(c.high))),low:Math.min(...w.map(c=>Number(c.low)))};
  }
  const displacement=!!impulse;
  if(!displacement)return reject('DeepScan displacement gate: no recent directional impulse of at least 1.35× ATR with efficient price progress');
  const impulseRange=Math.max(impulse.high-impulse.low,1e-12);
  const retrace=direction==='BUY'?(impulse.high-Number(entryPrice))/impulseRange:(Number(entryPrice)-impulse.low)/impulseRange;
  const ote=retrace>=0.20&&retrace<=0.82;
  // Confirmed 2-left/2-right pivots avoid using unfinished swing points.
  const highs=[],lows=[];
  for(let i=Math.max(2,bars.length-45);i<bars.length-2;i++){
    const c=bars[i],left=bars.slice(i-2,i),right=bars.slice(i+1,i+3);
    if(left.every(x=>Number(x.high)<=Number(c.high))&&right.every(x=>Number(x.high)<=Number(c.high)))highs.push(Number(c.high));
    if(left.every(x=>Number(x.low)>=Number(c.low))&&right.every(x=>Number(x.low)>=Number(c.low)))lows.push(Number(c.low));
  }
  const fractal=highs.length>=2&&lows.length>=2&&(direction==='BUY'
    ?highs.at(-1)>highs.at(-2)&&lows.at(-1)>lows.at(-2)
    :highs.at(-1)<highs.at(-2)&&lows.at(-1)<lows.at(-2));
  if(!fractal)return reject(`DeepScan fractal gate: last confirmed 15m swing highs/lows do not form ${direction==='BUY'?'higher highs and higher lows':'lower highs and lower lows'}`,{displacement,ote,highs:highs.slice(-2),lows:lows.slice(-2)});
  const recent=bars.slice(-6),baseline=bars.slice(-26,-6);
  const avgRecent=recent.reduce((a,c)=>a+Number(c.volume),0)/recent.length;
  const avgBase=baseline.reduce((a,c)=>a+Number(c.volume),0)/Math.max(1,baseline.length);
  const volumeRatio=avgBase>0?avgRecent/avgBase:0;
  const netDirectional=sign*(Number(recent.at(-1).close)-Number(recent[0].open));
  const opposing=recent.filter(c=>direction==='BUY'?Number(c.close)<Number(c.open):Number(c.close)>Number(c.open)).length;
  const absorptionAgainst=volumeRatio>=1.4&&netDirectional<=atr15*.15&&opposing>=4;
  if(absorptionAgainst)return reject('DeepScan effort-versus-result gate: elevated volume produces little/no directional progress with repeated opposing closes',{displacement,fractal,volumeRatio:+volumeRatio.toFixed(2),netDirectional:+netDirectional.toFixed(6),opposingCandles:opposing});
  const range=Math.max(Number(last.high)-Number(last.low),1e-12);
  const body=Math.abs(Number(last.close)-Number(last.open))/range;
  const closePos=(Number(last.close)-Number(last.low))/range;
  const candleConfirm=direction==='BUY'?Number(last.close)>Number(last.open)&&body>=0.35&&closePos>=0.62
    :Number(last.close)<Number(last.open)&&body>=0.35&&closePos<=0.38;
  if(!candleConfirm)return reject(`DeepScan displacement confirmation: latest completed 15m candle lacks a strong ${direction} body/close`,{displacement,fractal,volumeRatio:+volumeRatio.toFixed(2),body:+body.toFixed(3),closePos:+closePos.toFixed(3)});
  // Additional DeepScan diagnostics: directional path speed, wick absorption,
  // and nearby stop-pool magnets. These explain context but do not replace the
  // hard exchange order-book / executed-trade liquidity gate.
  const recent10=bars.slice(-10);
  const directionalSpeed=sign*(Number(recent10.at(-1).close)-Number(recent10[0].open))/(atr15*10);
  const alignedCount=recent10.filter(c=>direction==='BUY'?Number(c.close)>Number(c.open):Number(c.close)<Number(c.open)).length;
  const frictionPct=1-alignedCount/recent10.length;
  const pathClear=directionalSpeed>=0.35&&frictionPct<0.45;
  const wickBars=bars.slice(-6);
  const supportiveWick=wickBars.reduce((sum,c)=>sum+(direction==='BUY'?Math.max(0,Math.min(Number(c.open),Number(c.close))-Number(c.low)):Math.max(0,Number(c.high)-Math.max(Number(c.open),Number(c.close)))),0);
  const opposingWick=wickBars.reduce((sum,c)=>sum+(direction==='BUY'?Math.max(0,Number(c.high)-Math.max(Number(c.open),Number(c.close))):Math.max(0,Math.min(Number(c.open),Number(c.close))-Number(c.low))),0);
  const wickAbsorptionRatio=(supportiveWick+opposingWick)>0?supportiveWick/(supportiveWick+opposingWick):0.5;
  const magnetSide=direction==='BUY'?'above':'below';
  const magnetCandidates=bars.slice(-40).flatMap(c=>direction==='BUY'?[Number(c.high)]:[Number(c.low)]).filter(v=>direction==='BUY'?v>Number(last.close)&&v-Number(last.close)<=atr15*10:v<Number(last.close)&&Number(last.close)-v<=atr15*10);
  const magnetLevel=magnetCandidates.length?(direction==='BUY'?Math.min(...magnetCandidates):Math.max(...magnetCandidates)):null;
  const score=20+20+20+20+(ote?20:0);
  const minScore=Math.max(60,Math.min(100,Number(process.env.WYCKOFF_DEEPSCAN_MIN_SCORE||80)));
  if(score<minScore)return reject(`DeepScan-Wyckoff confluence ${score}/100 is below ${minScore}/100`,{displacement,fractal,ote,volumeRatio:+volumeRatio.toFixed(2),body:+body.toFixed(3),closePos:+closePos.toFixed(3)});
  return {approved:true,score,minimumScore:minScore,direction,components:{fakeBreakout:{passed:true},powerOf3Manipulation:{status:'WYCKOFF_SWEEP_SEQUENCE_CONFIRMED',reason:'The mandatory Phase-C Spring/UTAD and separate retest are used as the manipulation-and-reversal evidence; session clock is not a hard gate for 24/7 crypto.'},displacement:{passed:displacement,atrMultiple:+(impulse.net/atr15).toFixed(2),efficiency:+impulse.efficiency.toFixed(2)},oteRetracement:{passed:ote,retracementPct:+(retrace*100).toFixed(1),zone:'20–82% of recent directional impulse'},fractalStructure:{passed:fractal,lastSwingHighs:highs.slice(-2),lastSwingLows:lows.slice(-2)},effortVersusResult:{passed:!absorptionAgainst,volumeRatio:+volumeRatio.toFixed(2),directionalProgress:+netDirectional.toFixed(6)},completed15mConfirmation:{passed:candleConfirm,bodyRatio:+body.toFixed(3),closePosition:+closePos.toFixed(3)},liquidityVoid:{directionalSpeed:+directionalSpeed.toFixed(3),frictionPct:+(frictionPct*100).toFixed(1),pathClear},wickAbsorption:{supportiveWickRatio:+wickAbsorptionRatio.toFixed(3)},liquidityMagnetism:{nearestDirectionalPool:magnetLevel,side:magnetSide,method:'recent swing wick levels'}},reason:`DeepScan-Wyckoff gate passed ${score}/100; no fake breakout, directional displacement, aligned 15m fractals, supportive effort/result and completed-candle confirmation`};
}

function qualify(exchange,symbol,frames,result,options={}){
  const p=result.primary;
  const entryFrame=frames['1h']||frames[config.primaryTf];
  const candles=frames[config.primaryTf]||[];

  if(!result.eligibleHypothesis||p.execution?.canAlert!==true||p.phaseStage!=='E'||p.sequence?.complete!==true)
    return {ok:false,reason:`FULL WYCKOFF A–E SEQUENCE INCOMPLETE: ${p.execution?.reason||p.reason||'campaign stages not confirmed'}`,stageExecution:p.execution};
  const tradeFlow=options.tradeFlow;
  if(tradeFlow?.approved!==true || tradeFlow?.available!==true)
    return {ok:false,reason:`Same-exchange order flow is mandatory: ${tradeFlow?.reason||'not confirmed'}`};
  if(!['BULLISH','BEARISH'].includes(p.direction))return {ok:false,reason:'No directional market-structure bias'};
  const signalDirection=p.direction==='BULLISH'?'BUY':'SELL';
  const direction=signalDirection;
  const last=candles.at(-2);
  if(!last)return {ok:false,reason:'Missing closed campaign candle'};
  const trapGuard=evaluateMacroTrapGuard(frames,signalDirection);
  if(!trapGuard.passed)return {ok:false,reason:`MACRO TRAP GUARD: ${trapGuard.reason}`,trapGuard};
  // BOS execution is deliberately staged AFTER the initial 1H BOS:
  // 1) a later completed 1H candle must retest and hold the broken structure;
  // 2) a completed 15M candle after that 1H retest must confirm directionally.
  // A wick touch alone is insufficient. A close back through the 1H level invalidates the setup.
  const campaignArmedAt=Number(options.campaignArmedAt||0);
  const closed1h=(Array.isArray(entryFrame)?entryFrame:[]).slice(0,-1).filter(c=>
    Number.isFinite(Number(c?.open))&&Number.isFinite(Number(c?.high))&&
    Number.isFinite(Number(c?.low))&&Number.isFinite(Number(c?.close))&&Number.isFinite(Number(c?.time)));
  const toleranceAtr=atr(closed1h.slice(-30))||0;
  const retestTolerance=Math.max(toleranceAtr*0.12,Math.abs(Number(closed1h.at(-1)?.close)||0)*0.0002);
  let retestState=options.bosRetestState&&options.bosRetestState.direction===direction?options.bosRetestState:null;
  let bosConfirmation=null;
  if(!retestState){
    const initialBos=detectDirectionalBOS(entryFrame,direction,20);
    if(!initialBos)return {ok:false,reason:`Waiting for a fresh closed 1H ${direction} BOS before retest validation`};
    if(!campaignArmedAt || Number(initialBos.closeTime||0)<=campaignArmedAt)
      return {ok:false,reason:'Initial 1H BOS must close strictly after the directional Wyckoff campaign is armed',bosConfirmation:initialBos};
    retestState={stage:'WAIT_RETEST',direction,bosLevel:initialBos.level,bosTime:initialBos.time,bosCloseTime:initialBos.closeTime,lookback:initialBos.lookback};
    return {ok:false,waiting:true,reason:`1H BOS detected; waiting for a retest that holds ${initialBos.level}`,bosRetestState:retestState};
  }
  if(retestState.stage==='WAIT_RETEST'){
    const afterBos=closed1h.filter(c=>Number(c.time)>Number(retestState.bosTime));
    if(afterBos.length>6)return {ok:false,bosRetestRejected:true,reason:'No valid 1H retest within six completed candles after BOS; setup expired'};
    for(const c of afterBos){
      const o=Number(c.open),h=Number(c.high),l=Number(c.low),cl=Number(c.close),level=Number(retestState.bosLevel);
      const invalid=direction==='BUY'?cl<level-retestTolerance:cl>level+retestTolerance;
      if(invalid)return {ok:false,bosRetestRejected:true,reason:`1H BOS retest failed: candle closed back through the broken structure (${level})`};
      const touched=direction==='BUY'?l<=level+retestTolerance:h>=level-retestTolerance;
      const held=direction==='BUY'?cl>=level:cl<=level;
      if(touched&&held){
        retestState={...retestState,stage:'WAIT_15M_CONFIRMATION',retestTime:Number(c.time),retestCloseTime:Number(c.time)+3600000,retestOpen:o,retestHigh:h,retestLow:l,retestClose:cl};
        return {ok:false,waiting:true,reason:`1H retest held ${level}; waiting for a completed 15M ${direction} confirmation`,bosRetestState:retestState};
      }
    }
    return {ok:false,waiting:true,reason:`Waiting for 1H retest to touch and hold BOS structure ${retestState.bosLevel}`,bosRetestState:retestState};
  }
  if(retestState.stage==='WAIT_15M_CONFIRMATION' || retestState.stage==='WAIT_DIRECTION_CONFIRMATION'){
    // A later 1H close back through the broken level cancels the waiting setup.
    const postRetest1h=closed1h.filter(c=>Number(c.time)>Number(retestState.retestTime));
    const brokenAgain=postRetest1h.some(c=>direction==='BUY'
      ?Number(c.close)<Number(retestState.bosLevel)-retestTolerance
      :Number(c.close)>Number(retestState.bosLevel)+retestTolerance);
    if(brokenAgain)return {ok:false,bosRetestRejected:true,reason:`1H structure invalidated after retest; ${direction} setup cancelled`};

    const closed15m=(Array.isArray(frames['15m'])?frames['15m']:[]).slice(0,-1).filter(c=>
      Number.isFinite(Number(c?.open))&&Number.isFinite(Number(c?.high))&&
      Number.isFinite(Number(c?.low))&&Number.isFinite(Number(c?.close))&&Number.isFinite(Number(c?.time)));
    const retestCompleteAt=Number(retestState.retestCloseTime||Number(retestState.retestTime)+3600000);
    const postRetest15m=closed15m.filter(c=>Number(c.time)>=retestCompleteAt);
    let confirmationCandle=null;
    for(let i=1;i<postRetest15m.length;i++){
      const prior=postRetest15m[i-1],candidate=postRetest15m[i];
      const o=Number(candidate.open),h=Number(candidate.high),l=Number(candidate.low),cl=Number(candidate.close);
      const confirmed=direction==='BUY'?(cl>o&&cl>Number(prior.high)):(cl<o&&cl<Number(prior.low));
      if(confirmed){confirmationCandle=candidate;break;}
    }
    if(!confirmationCandle)return {ok:false,waiting:true,reason:`1H retest held; waiting for a completed 15M ${direction} candle to close beyond the preceding post-retest 15M candle`,bosRetestState:{...retestState,stage:'WAIT_15M_CONFIRMATION'}};
    const cl=Number(confirmationCandle.close);
    bosConfirmation={type:direction==='BUY'?'BULLISH 1H BOS + RETEST HOLD + 15M CONFIRMATION':'BEARISH 1H BOS + RETEST HOLD + 15M CONFIRMATION',direction,level:Number(retestState.bosLevel),close:cl,time:Number(confirmationCandle.time),closeTime:Number(confirmationCandle.time)+900000,retestTime:Number(retestState.retestTime),retestCloseTime:retestCompleteAt,retestHigh:Number(retestState.retestHigh),retestLow:Number(retestState.retestLow),confirmation:'BOS_1H_RETEST_HOLD_THEN_15M_DIRECTIONAL_CLOSE_BEYOND_PRIOR_15M_EXTREME'};
  }else{
    return {ok:false,bosRetestRejected:true,reason:'Unknown persisted BOS retest state; setup rejected safely'};
  }
  const deepScanEntry=Number(bosConfirmation?.close||frames['15m']?.at(-2)?.close||0);
  const deepScanGate=evaluateDeepScanWyckoffGate(frames,p,direction,deepScanEntry);
  if(!deepScanGate.approved)return {ok:false,reason:deepScanGate.reason,deepScanGate,bosConfirmation};
  // Keep the three established quality floors. These are independent of,
  // and must never be replaced by, VECTOR or institutional scores.
  if(Number(result.score)<config.minScore)
    return {ok:false,reason:`Score ${Number(result.score)||0} below minimum ${config.minScore}`};
  if(Number(result.phaseConfidence)<config.minPhaseConfidence)
    return {ok:false,reason:`Phase confidence ${Number(result.phaseConfidence)||0} below minimum ${config.minPhaseConfidence}`};
  if(Number(result.multiTimeframeAlignment)<config.minMTF)
    return {ok:false,reason:`MTF alignment ${Number(result.multiTimeframeAlignment)||0}% below minimum ${config.minMTF}%`};
  const entryFrame15m=frames['15m']||[];
  const closed15mForEntry=entryFrame15m.slice(0,-1);
  const e=closed15mForEntry.find(c=>Number(c.time)===Number(bosConfirmation?.time));
  if(!e)return {ok:false,reason:'Missing completed 15M post-retest confirmation candle'};
  const a=atr(candles.slice(0,-1))||p.atr||0;
  if(!a)return {ok:false,reason:'ATR unavailable'};
  const entry=e.close;
  // Stop remains anchored to the 1H retest candle structure, not the noisier
  // 15M confirmation candle. A small 1H ATR buffer is applied.
  const stopTf='1h';
  const stopCandles=(frames[stopTf]||[]).slice(0,-1);
  if(stopCandles.length<20)return {ok:false,reason:'Insufficient closed 1H candles for candle-boundary stop'};
  const stopAtr=atr(stopCandles)||0;
  if(!stopAtr)return {ok:false,reason:'1H ATR unavailable for candle-boundary stop buffer'};
  const stopBuffer=stopAtr*.05;
  const stopStructureLevel=direction==='BUY'?Number(retestState.retestLow):Number(retestState.retestHigh);
  const stopLoss=direction==='BUY'?stopStructureLevel-stopBuffer:stopStructureLevel+stopBuffer;
  const invalidationBuffer=stopAtr*config.structuralInvalidationBufferAtr;
  const invalidation=direction==='BUY'
    ?stopLoss-invalidationBuffer
    :stopLoss+invalidationBuffer;
  const risk=Math.abs(entry-stopLoss);
  if(!risk||!Number.isFinite(risk))return {ok:false,reason:'Invalid structural stop distance'};
  // Intraday position targets must come from the 4H campaign structure.
  // Do not use a 1D target here: that can turn an intraday setup into a
  // multi-day positional objective. Also do not substitute an arbitrary
  // percentage or fixed-R projection when no valid 4H structure exists.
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
  const targetPivot=findContextTarget('4h');
  const targetSource='4H intraday campaign structure';
  const targetTimeframe='4h';
  if(!targetPivot)return {ok:false,reason:'No valid opposing 4H campaign-structure target exists beyond entry; intraday setup rejected rather than using a 1D or arbitrary target'};
  const target=Number(targetPivot.price);
  const rewardDistance=Math.abs(target-entry);
  const targetMovePct=((target-entry)/entry)*100;
  const rr=rewardDistance/risk;
  if(rr<config.minRR)return {ok:false,reason:`${targetSource} gives only ${rr.toFixed(2)}R; below minimum ${config.minRR}R`};
  const extension=Math.abs(entry-last.close)/a;
  if(extension>config.maxEntryExtensionAtr)return {ok:false,reason:'Entry too extended from current structure'};

  return {ok:true,bosRetestComplete:true,signal:{
    exchange,symbol,direction,strategy:'WYCKOFF_INTRADAY_BOS',tradeStyle:'INTRADAY_POSITION',entryTimeframe:'15m',timeframe:config.primaryTf,score:result.score,
    phase:p.phase,phaseStage:p.phaseStage,confidence:p.confidence,
    trapGuard,deepScanGate,
    entry,stop:stopLoss,stopLoss,invalidation,target,targetSource,targetTimeframe,
    rewardDistance:+rewardDistance.toPrecision(12),targetMovePct:+targetMovePct.toFixed(2),
    targetStructure:{timeframe:targetTimeframe,level:target,pivotTime:targetPivot.time},rr:+rr.toFixed(2),bosConfirmation,retestValidation:{required:true,stage:'1H_RETEST_HELD_AND_15M_DIRECTION_CONFIRMED',retestTime:bosConfirmation.retestTime,confirmationTime:bosConfirmation.time,confirmationTimeframe:'15m'},
    stopStructure:{timeframe:stopTf,level:stopStructureLevel,type:direction==='BUY'?'confirmed 1H retest-candle low':'confirmed 1H retest-candle high',triggerCandleTime:retestState.retestTime,buffer:stopBuffer},
    events:(p.events||[]).map(x=>x.type),
    campaignSequence:p.sequence||null,
    execution:p.execution||null,
    dedupeKey:`BOS_ASSET:${exchange}:${symbol}`,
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
  const start=Math.max(1,candles.length-200);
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

function sequenceCampaign(events, candles, rangeHigh, rangeLow, direction, timeframe='4h') {
  const recent=(Array.isArray(events)?events:[]).slice(-200).sort((a,b)=>Number(a.index)-Number(b.index));
  const findAfter=(type,after,maxGap=Infinity)=>recent.find(e=>e.type===type&&Number(e.index)>Number(after)&&Number(e.index)-Number(after)<=maxGap)||null;
  const last=candles.at(-1);
  const lastTwo=candles.slice(-2);
  const notes=[];
  const base={campaign:'UNCONFIRMED',phaseStage:'DEVELOPING',confidence:35,complete:false,
    stages:{A:false,B:false,C:false,D:false,E:false},missingStages:[],notes,eventIndices:{}};
  if(!['BULLISH','BEARISH'].includes(direction)||!last){base.missingStages=['directional campaign'];return base;}
  const bull=direction==='BULLISH';
  const climaxType=bull?'SC':'BC', terminalType=bull?'SPRING':'UTAD';
  const strengthType=bull?'SOS':'SOW', continuationType=bull?'LPS':'LPSY';
  const testSide=bull?'support':'resistance';
  const findTestAfter=(after,maxGap=Infinity)=>recent.find(e=>e.type==='ST'&&String(e.detail||'').toLowerCase().includes(testSide)&&Number(e.index)>Number(after)&&Number(e.index)-Number(after)<=maxGap)||null;
  let chain=null;
  const climaxes=recent.filter(e=>e.type===climaxType);
  for(const climax of climaxes){
    const ar=findAfter('AR',climax.index,15); if(!ar)continue;
    const stB=findTestAfter(ar.index,35); if(!stB)continue;
    const terminal=findAfter(terminalType,stB.index,60); if(!terminal)continue;
    const stC=findTestAfter(terminal.index,18); if(!stC)continue;
    const strength=findAfter(strengthType,stC.index,30); if(!strength)continue;
    const continuation=findAfter(continuationType,strength.index,18); if(!continuation)continue;
    chain={climax,ar,stB,terminal,stC,strength,continuation};
  }
  const stage=base.stages;
  if(chain){
    stage.A=true;stage.B=true;stage.C=true;stage.D=true;
    const twoClosesAfterRetest=lastTwo.length===2&&lastTwo.every(c=>Number(c.time)>Number(chain.continuation.time));
    const accepted=twoClosesAfterRetest&&(bull
      ?lastTwo.every(c=>Number(c.close)>rangeHigh)
      :lastTwo.every(c=>Number(c.close)<rangeLow));
    stage.E=accepted;
    base.eventIndices={climax:chain.climax.index,automaticReaction:chain.ar.index,secondaryTest:chain.stB.index,
      terminal:chain.terminal.index,terminalTest:chain.stC.index,strength:chain.strength.index,continuation:chain.continuation.index};
    base.confidence=accepted?96:88;
    base.phaseStage=accepted?'E':'D';
    base.campaign=bull?'ACCUMULATION':'DISTRIBUTION';
    base.complete=accepted;
    notes.push(`${climaxType} → AR → secondary test → ${terminalType} → terminal test → ${strengthType} → ${continuationType} confirmed in chronological order`);
    notes.push(accepted?'Two consecutive completed candles after the LPS/LPSY retest accepted beyond the campaign range':'Waiting for two completed closes AFTER the LPS/LPSY retest beyond the campaign range');
    if(!accepted)base.missingStages.push('Phase E range acceptance');
  } else {
    // Report the highest genuinely completed stage; never promote an incomplete
    // campaign from trend/volume heuristics alone.
    const climax=climaxes.at(-1)||null;
    const ar=climax?findAfter('AR',climax.index,15):null;
    const stB=ar?findTestAfter(ar.index,35):null;
    const terminal=stB?findAfter(terminalType,stB.index,60):null;
    const stC=terminal?findTestAfter(terminal.index,18):null;
    const strength=stC?findAfter(strengthType,stC.index,30):null;
    const continuation=strength?findAfter(continuationType,strength.index,18):null;
    if(climax&&ar){stage.A=true;base.phaseStage='A';base.confidence=62;base.campaign=bull?'ACCUMULATION':'DISTRIBUTION';notes.push(`Phase A: ${climaxType} followed by automatic reaction`);}
    if(climax&&ar&&stB){stage.B=true;base.phaseStage='B';base.confidence=68;notes.push('Phase B: secondary test after automatic reaction');}
    if(climax&&ar&&stB&&terminal&&stC){stage.C=true;base.phaseStage='C';base.confidence=76;notes.push(`Phase C: ${terminalType} followed by a separate successful test`);}
    if(climax&&ar&&stB&&terminal&&stC&&strength&&continuation){stage.D=true;base.phaseStage='D';base.confidence=88;notes.push(`Phase D: ${strengthType} followed by a later ${continuationType} hold`);}
    if(!climax)base.missingStages.push(`Phase A ${climaxType} not detected (required before automatic reaction)`);
    else if(!ar)base.missingStages.push(`Phase A automatic reaction (AR) not detected after ${climaxType}`);
    if(ar&&!stB)base.missingStages.push('Phase B secondary test after automatic reaction');
    if(stB&&!terminal)base.missingStages.push(`Phase C ${terminalType}`);
    if(terminal&&!stC)base.missingStages.push('Phase C separate successful low-effort test');
    if(stC&&!strength)base.missingStages.push(`Phase D ${strengthType}`);
    if(strength&&!continuation)base.missingStages.push(`Phase D later ${continuationType} retest/hold`);
    if(continuation)base.missingStages.push('Phase E two completed closes beyond campaign range');
    base.eventIndices={climax:climax?.index??-1,automaticReaction:ar?.index??-1,secondaryTest:stB?.index??-1,
      terminal:terminal?.index??-1,terminalTest:stC?.index??-1,strength:strength?.index??-1,continuation:continuation?.index??-1};
    if(!base.campaign)base.campaign=bull?'ACCUMULATION_CANDIDATE':'DISTRIBUTION_CANDIDATE';
    notes.push('Full Wyckoff campaign is incomplete; this asset remains WATCH and cannot alert');
  }
  base.notes=notes;
  base.lastEvent=recent.at(-1)||null;
  const tfMs=({ '1m':60000,'3m':180000,'5m':300000,'15m':900000,'30m':1800000,'1h':3600000,'2h':7200000,'4h':14400000,'6h':21600000,'8h':28800000,'12h':43200000,'1d':86400000 }[String(timeframe).toLowerCase()]||14400000);
  const rawTime=Number(last?.time||0);
  base.completedAt=rawTime>0?(rawTime<1e12?rawTime*1000:rawTime)+tfMs:0;
  base.requiredSequence=bull?['SC','AR','ST','SPRING','ST','SOS','LPS','PHASE_E_ACCEPTANCE']:
    ['BC','AR','ST','UTAD','ST','SOW','LPSY','PHASE_E_ACCEPTANCE'];
  return base;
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
  const recent=closed.slice(-60);
  // Freeze the trading range before the terminal breakout window so Phase E
  // acceptance can be measured against a stable pre-breakout boundary.
  const rangeWindow=closed.slice(-68,-8);
  if(rangeWindow.length<30)return {phase:'UNKNOWN',direction:'NEUTRAL',confidence:0,phaseStage:'UNKNOWN',events:[],pools:[],reason:'Insufficient established range history'};
  const a=atr(closed,14), last=closed.at(-1);
  const rangeHigh=Math.max(...rangeWindow.map(x=>x.high)), rangeLow=Math.min(...rangeWindow.map(x=>x.low));
  const trend=(last.close-closed.at(-21).close)/(a||1);
  const avgVol=mean(recent.slice(-21,-1).map(x=>x.volume))||1;
  const volRatio=last.volume/avgVol;
  const events=detectEvents(closed,rangeHigh,rangeLow,a);
  const spring=events.some(e=>e.type==='SPRING'&&e.index>=closed.length-40);
  const utad=events.some(e=>e.type==='UTAD'&&e.index>=closed.length-40);
  const sos=events.some(e=>e.type==='SOS'&&e.index>=closed.length-30);
  const sow=events.some(e=>e.type==='SOW'&&e.index>=closed.length-30);
  const sc=events.some(e=>e.type==='SC');
  const bc=events.some(e=>e.type==='BC');
  let direction='NEUTRAL';
  if(spring||sos||(sc&&trend>0.8)||trend>2.2)direction='BULLISH';
  if(utad||sow||(bc&&trend< -0.8)||trend< -2.2)direction='BEARISH';
  if((spring&&utad)||(sos&&sow))direction='NEUTRAL';
  const sequence=sequenceCampaign(events,closed,rangeHigh,rangeLow,direction,timeframe);
  const priorAnchor=closed.at(-81)||closed.at(-60);
  const priorTrend=priorAnchor?(last.close-priorAnchor.close)/(a||1):0;
  let campaign=sequence.campaign;
  if(direction==='BULLISH'&&priorTrend>1.0&&campaign==='ACCUMULATION'){
    campaign='REACCUMULATION';sequence.notes.push('Prior markup context: classed as reaccumulation');
  } else if(direction==='BEARISH'&&priorTrend< -1.0&&campaign==='DISTRIBUTION'){
    campaign='REDISTRIBUTION';sequence.notes.push('Prior markdown context: classed as redistribution');
  }
  const continuationPresent=direction==='BULLISH'?events.some(e=>e.type==='LPS'):direction==='BEARISH'?events.some(e=>e.type==='LPSY'):false;
  const structureScore=Math.min(100,25+(sos||sow?25:0)+(spring||utad?15:0)+(continuationPresent?20:0)+(sequence.complete?15:0));
  const effortScore=Math.min(100,35+(volRatio>1.25?20:0)+(Math.abs(trend)>1.4?15:0));
  const eventScore=Math.min(100,30+Math.min(7,events.length)*10+(sequence.complete?0:0));
  const phaseConfidence=sequence.confidence;
  const score=Math.round(phaseConfidence*.30+structureScore*.25+effortScore*.18+eventScore*.15+Math.min(100,Math.abs(trend)*15)*.12);
  const pools=[];
  const directionalLiquidity={side:null,total:0,swept:0,pending:0,completion:0,pools:[]};
  const missing=sequence.complete?'none':sequence.missingStages.join(', ');
  return {phase:campaign,direction,phaseStage:sequence.phaseStage,confidence:phaseConfidence,score,
    range:{high:rangeHigh,low:rangeLow},atr:a,trendAtr:+trend.toFixed(2),priorTrendAtr:+priorTrend.toFixed(2),volumeRatio:+volRatio.toFixed(2),
    events,sequence,pools,directionalLiquidity,liquidity:{total:0,swept:0,pending:0,completion:0},
    metrics:{structureScore,effortScore,eventScore},timeframe,completeCampaign:sequence.complete,
    reason:sequence.notes.join('; ')||`Incomplete Wyckoff campaign; missing ${missing}`};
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


__define("wyckoff/engine.js", (exports, require) => {
const {analyzeCampaign} = require("./campaign.js");
const {clamp} = require("./indicators.js");
const {evaluateStageExecution} = require("./stage-execution.js");




function analyzeWyckoff(timeframes, primaryTf='4h', tradeFlow=null) {
  const frames={};
  for(const [tf,candles] of Object.entries(timeframes))frames[tf]=analyzeCampaign(candles,tf);
  const primary=frames[primaryTf]||frames['4h']||frames[Object.keys(frames)[0]]||{phase:'UNKNOWN',confidence:0,direction:'NEUTRAL',events:[],pools:[],sequence:{complete:false}};
  const all=Object.values(frames).filter(x=>x.direction!=='NEUTRAL');
  const aligned=all.length?all.filter(x=>x.direction===primary.direction).length/all.length:0;
  const entryTf=frames['5m']?'5m':frames['1h']?'1h':primaryTf;
  const entry=frames[entryTf]||primary;
  const entryCandles=(timeframes?.[entryTf]||[]).slice(0,-1);
  const lastEntry=entryCandles.at(-1);
  const entryRange=lastEntry?Math.max(lastEntry.high-lastEntry.low,1e-12):0;
  const entryClosePos=lastEntry?(lastEntry.close-lastEntry.low)/entryRange:0.5;
  const entryBody=lastEntry?Math.abs(lastEntry.close-lastEntry.open)/entryRange:0;
  const eventConfirm=primary.direction==='BULLISH'
    ?entry.events.some(x=>['SOS','LPS','SPRING'].includes(x.type))
    :primary.direction==='BEARISH'
      ?entry.events.some(x=>['SOW','LPSY','UTAD'].includes(x.type)):false;
  const candleConfirm=!!lastEntry && (primary.direction==='BULLISH'
    ?lastEntry.close>lastEntry.open && entryClosePos>=0.60 && entryBody>=0.25
    :primary.direction==='BEARISH'
      ?lastEntry.close<lastEntry.open && entryClosePos<=0.40 && entryBody>=0.25:false);
  const directionalConfirm=eventConfirm||candleConfirm;
  const legacyScore=clamp(Math.round(primary.score*.75+aligned*100*.25));
  primary.execution=evaluateStageExecution(primary,timeframes[primaryTf]||[]);
  const eligibleHypothesis=primary.execution.canAlert===true&&primary.phaseStage==='E'&&primary.sequence?.complete===true;
  return {primary,frames,score:legacyScore,legacyScore,footprint:null,phaseConfidence:primary.confidence,
    multiTimeframeAlignment:+(aligned*100).toFixed(1),directionalConfirm,eligibleHypothesis,
    rejectionReason:eligibleHypothesis?null:primary.execution.reason};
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
  let invalidated=false,invalidationReason=null;
  if(last&&direction==='BULLISH'&&spring&&last.close<spring.extreme){invalidated=true;invalidationReason='Closed candle below Spring structural extreme';}
  if(last&&direction==='BEARISH'&&utad&&last.close>utad.extreme){invalidated=true;invalidationReason='Closed candle above UTAD structural extreme';}
  const sequence=primary?.sequence||{};
  const complete=sequence.complete===true&&stage==='E'&&sequence.stages?.A&&sequence.stages?.B&&sequence.stages?.C&&sequence.stages?.D&&sequence.stages?.E;
  const missing=Array.isArray(sequence.missingStages)?sequence.missingStages:[];
  const status=invalidated?'INVALIDATED':complete?'READY':'WATCH';
  const reason=invalidated?invalidationReason:complete
    ?'All Wyckoff phases A–E are confirmed in order, including climax, automatic reaction, secondary test, Spring/UTAD plus separate test, SOS/SOW, LPS/LPSY hold and Phase E acceptance.'
    :`Full DeepScan-Wyckoff campaign not complete. Missing: ${missing.join('; ')||'ordered Phase A–E evidence'}`;
  const evidence={climaxEvent:direction==='BULLISH'?event('SC')?.type||null:event('BC')?.type||null,
    automaticReaction:sequence.eventIndices?.automaticReaction??null,secondaryTest:sequence.eventIndices?.secondaryTest??null,
    terminalEvent:direction==='BULLISH'?spring?.type||null:utad?.type||null,
    terminalTest:sequence.eventIndices?.terminalTest??null,strengthEvent:direction==='BULLISH'?event('SOS')?.type||null:event('SOW')?.type||null,
    continuationEvent:direction==='BULLISH'?event('LPS')?.type||null:event('LPSY')?.type||null,
    phaseEAccepted:sequence.stages?.E===true,lastClosedCandleTime:last?.time||null};
  return {stage,status,reason,invalidationReason,canAlert:status==='READY',completeCampaign:complete,missingStages:missing,evidence,
    score:complete?100:Math.min(79,Math.round((Object.values(sequence.stages||{}).filter(Boolean).length/5)*79)),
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
  log.info('Wyckoff Intraday BOS Order-Flow starting', 'BUILD=2026-12-24-bos-wyckoff-trap-guard-orderflow-v2', 'releaseGates=mandatory ordered Wyckoff Phase A-E climax/AR/ST/Spring-or-UTAD/test/SOS-or-SOW/LPS-or-LPSY/Phase-E acceptance + DeepScan fakeout/displacement/fractal/effort-result confluence AND closed 1H BOS + 1H retest hold + subsequent closed 15M directional confirmation AND 1D/4H macro trap guard AND same-exchange executed-trade order flow AND score/phase-confidence/MTF floors', `minScore=${config.minScore}`, `minPhaseConfidence=${config.minPhaseConfidence}`, `minMTF=${config.minMTF}`, 'vectorGate=REMOVED', 'institutionalGate=REMOVED', 'macroTrapGuard=block fresh opposing traps; block only two-frame opposing macro without supportive reversal evidence', 'triggerPolicy=closed 1H BOS, later 1H retest hold, then completed 15M directional close beyond prior post-retest 15M high/low; no sweep or reclaim', 'tradeStyle=INTRADAY POSITION; trigger=15M confirmation after 1H retest; stopPolicy=1H retest-candle boundary +/- 0.05x 1H ATR', 'targetPolicy=nearest valid opposing 4H campaign swing only; no 1D positional target or arbitrary percentage target', 'marketBehaviour=mandatory same-exchange order-book depth vs executed aggressor flow; stale/unavailable rejected; sizing tiers adjustable through Telegram', `exchanges=${config.exchanges.join(',')}`, `timeframes=${config.timeframes.join(',')}`, `batch=${config.batchSize}`, `workers=${config.concurrency}`, `universeLimit=${config.universeLimit||'uncapped'}`);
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
