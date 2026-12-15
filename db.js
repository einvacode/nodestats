// Persistent storage using Node's built-in SQLite (node:sqlite, Node >= 22.13). Multi-router aware.
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { DatabaseSync } = require('node:sqlite');

const DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
fs.mkdirSync(DIR, { recursive: true });
const db = new DatabaseSync(path.join(DIR, 'nodestats.db'));
db.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;');

// ---- migration from single-router schema (all old data -> router id 1) ----
const hasCol = (table, col) => db.prepare(`PRAGMA table_info(${table})`).all().some((c) => c.name === col);
const hasTable = (table) => !!db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?").get(table);
const legacy = hasTable('samples') && !hasCol('samples', 'router_id');
if (legacy) {
  db.exec(`DROP INDEX IF EXISTS idx_events_ts; DROP INDEX IF EXISTS idx_events_name;
    ALTER TABLE samples RENAME TO samples_old; ALTER TABLE if_samples RENAME TO if_samples_old; ALTER TABLE events RENAME TO events_old;`);
}
db.exec(`
  CREATE TABLE IF NOT EXISTS routers (
    id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, host TEXT NOT NULL, port INTEGER NOT NULL DEFAULT 443,
    scheme TEXT NOT NULL DEFAULT 'https', user TEXT NOT NULL DEFAULT 'monitor', pass TEXT NOT NULL DEFAULT '',
    insecure INTEGER NOT NULL DEFAULT 1, enabled INTEGER NOT NULL DEFAULT 1
  );
  CREATE TABLE IF NOT EXISTS samples (
    router_id INTEGER NOT NULL, ts INTEGER NOT NULL, online INTEGER, offline INTEGER, cpu REAL, mem REAL, rx REAL, tx REAL,
    PRIMARY KEY (router_id, ts)
  ) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS if_samples (
    router_id INTEGER NOT NULL, name TEXT NOT NULL, ts INTEGER NOT NULL, rx REAL, tx REAL, up INTEGER,
    PRIMARY KEY (router_id, name, ts)
  ) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, router_id INTEGER NOT NULL, ts INTEGER NOT NULL, name TEXT NOT NULL, event TEXT NOT NULL
  );
  CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY, value TEXT NOT NULL
  );
  CREATE TABLE IF NOT EXISTS pops (
    id INTEGER PRIMARY KEY AUTOINCREMENT, router_id INTEGER NOT NULL DEFAULT 1,
    name TEXT NOT NULL, ip TEXT NOT NULL, location TEXT NOT NULL DEFAULT '',
    notes TEXT NOT NULL DEFAULT '', enabled INTEGER NOT NULL DEFAULT 1
  );
  CREATE TABLE IF NOT EXISTS pop_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, pop_id INTEGER NOT NULL, router_id INTEGER NOT NULL,
    ts INTEGER NOT NULL, name TEXT NOT NULL, ip TEXT NOT NULL, event TEXT NOT NULL, detail TEXT NOT NULL DEFAULT ''
  );
  CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT NOT NULL UNIQUE COLLATE NOCASE,
    pass_hash TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'noc',
    name TEXT NOT NULL DEFAULT '',
    router_ids TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL DEFAULT 0
  );
  CREATE TABLE IF NOT EXISTS noc_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    router_id INTEGER NOT NULL DEFAULT 0,
    ts INTEGER NOT NULL,
    level TEXT NOT NULL DEFAULT 'info',
    category TEXT NOT NULL DEFAULT 'patrol',
    title TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '',
    action TEXT NOT NULL DEFAULT '',
    ack INTEGER NOT NULL DEFAULT 0
  );
  CREATE TABLE IF NOT EXISTS noc_chats (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    router_id INTEGER NOT NULL DEFAULT 0,
    ts INTEGER NOT NULL,
    sender TEXT NOT NULL,
    role TEXT NOT NULL,
    text TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'web'
  );
  CREATE INDEX IF NOT EXISTS idx_events_r_ts ON events(router_id, ts);
  CREATE INDEX IF NOT EXISTS idx_events_r_name ON events(router_id, name, ts);
  CREATE INDEX IF NOT EXISTS idx_pop_events_r_ts ON pop_events(router_id, ts);
  CREATE INDEX IF NOT EXISTS idx_noc_logs_r_ts ON noc_logs(router_id, ts);
  CREATE INDEX IF NOT EXISTS idx_noc_chats_r_ts ON noc_chats(router_id, ts);
`);
if (!hasCol('users', 'router_ids')) {
  db.exec("ALTER TABLE users ADD COLUMN router_ids TEXT NOT NULL DEFAULT ''");
}
if (!hasCol('routers', 'tg_chat_id')) {
  db.exec("ALTER TABLE routers ADD COLUMN tg_chat_id TEXT NOT NULL DEFAULT ''");
}
if (!hasCol('routers', 'tg_bot_token')) {
  db.exec("ALTER TABLE routers ADD COLUMN tg_bot_token TEXT NOT NULL DEFAULT ''");
}
if (legacy) {
  db.exec(`INSERT INTO samples SELECT 1, ts, online, offline, cpu, mem, rx, tx FROM samples_old;
    INSERT INTO if_samples SELECT 1, name, ts, rx, tx, up FROM if_samples_old;
    INSERT INTO events (router_id, ts, name, event) SELECT 1, ts, name, event FROM events_old ORDER BY id;
    DROP TABLE samples_old; DROP TABLE if_samples_old; DROP TABLE events_old;`);
  console.log('[db] migrated legacy data to router #1');
}

const SAMPLE_SEC = Math.max(10, +(process.env.SAMPLE_SECONDS || 60));
const RETENTION_DAYS = +(process.env.RETENTION_DAYS || 90);

const tx = (fn) => { db.exec('BEGIN'); try { fn(); db.exec('COMMIT'); } catch (e) { db.exec('ROLLBACK'); throw e; } };

// ---- company / app settings ----
const DEFAULT_SETTINGS = {
  companyName: 'NodeStats',
  tagline: '',
  address: '',
  contact: '',
  website: '',
  footer: '',
  logo: '',
};
const DEFAULT_TG_SETTINGS = {
  tgEnabled: '0',
  tgBotToken: '',
  tgChatId: '',
  tgPopDown: '1',
  tgPopUp: '1',
  tgPppoeDown: '1',
  tgPppoeUp: '0',
  tgPppoeMinDown: '1',
  tgRouterDown: '1',
};
const upSetting = db.prepare('INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)');
function getSettings() {
  const out = { ...DEFAULT_SETTINGS };
  for (const r of db.prepare('SELECT key, value FROM settings').all()) {
    if (r.key in DEFAULT_SETTINGS) out[r.key] = r.value;
  }
  return out;
}
function setSettings(obj) {
  tx(() => {
    for (const k of Object.keys(DEFAULT_SETTINGS)) {
      if (obj[k] !== undefined) {
        const max = k === 'logo' ? 400000 : 300;
        const val = String(obj[k] ?? '').trim().slice(0, max);
        upSetting.run(k, val);
      }
    }
  });
  return getSettings();
}
function getTelegramSettings() {
  const out = { ...DEFAULT_TG_SETTINGS };
  for (const r of db.prepare('SELECT key, value FROM settings').all()) {
    if (r.key in DEFAULT_TG_SETTINGS) out[r.key] = r.value;
  }
  const routerChats = {};
  const routerTokens = {};
  for (const r of db.prepare('SELECT id, tg_chat_id, tg_bot_token FROM routers').all()) {
    routerChats[r.id] = r.tg_chat_id || '';
    routerTokens[r.id] = r.tg_bot_token || '';
  }
  return {
    enabled: out.tgEnabled === '1',
    botToken: out.tgBotToken,
    chatId: out.tgChatId,
    popDown: out.tgPopDown !== '0',
    popUp: out.tgPopUp !== '0',
    pppoeDown: out.tgPppoeDown !== '0',
    pppoeUp: out.tgPppoeUp === '1',
    pppoeMinDown: Math.max(1, +out.tgPppoeMinDown || 1),
    routerDown: out.tgRouterDown !== '0',
    routerChats,
    routerTokens,
  };
}
function setTelegramSettings(obj) {
  tx(() => {
    if (obj.enabled !== undefined) upSetting.run('tgEnabled', obj.enabled ? '1' : '0');
    if (obj.botToken !== undefined) upSetting.run('tgBotToken', String(obj.botToken ?? '').trim().slice(0, 200));
    if (obj.chatId !== undefined) upSetting.run('tgChatId', String(obj.chatId ?? '').trim().slice(0, 200));
    if (obj.popDown !== undefined) upSetting.run('tgPopDown', obj.popDown ? '1' : '0');
    if (obj.popUp !== undefined) upSetting.run('tgPopUp', obj.popUp ? '1' : '0');
    if (obj.pppoeDown !== undefined) upSetting.run('tgPppoeDown', obj.pppoeDown ? '1' : '0');
    if (obj.pppoeUp !== undefined) upSetting.run('tgPppoeUp', obj.pppoeUp ? '1' : '0');
    if (obj.pppoeMinDown !== undefined) upSetting.run('tgPppoeMinDown', String(Math.max(1, Math.min(5000, +obj.pppoeMinDown || 1))));
    if (obj.routerDown !== undefined) upSetting.run('tgRouterDown', obj.routerDown ? '1' : '0');
    if (obj.routerChats && typeof obj.routerChats === 'object') {
      const upRChat = db.prepare('UPDATE routers SET tg_chat_id = ? WHERE id = ?');
      for (const [rid, cid] of Object.entries(obj.routerChats)) {
        upRChat.run(String(cid ?? '').trim().slice(0, 200), +rid);
      }
    }
    if (obj.routerTokens && typeof obj.routerTokens === 'object') {
      const upRTok = db.prepare('UPDATE routers SET tg_bot_token = ? WHERE id = ?');
      for (const [rid, tok] of Object.entries(obj.routerTokens)) {
        upRTok.run(String(tok ?? '').trim().slice(0, 200), +rid);
      }
    }
  });
  return getTelegramSettings();
}

function replaceChatIdInList(str, oldId, newId) {
  const tokens = String(str || '').split(/[,;\s]+/).map((x) => x.trim()).filter(Boolean);
  if (!tokens.length) return { changed: false, value: String(str || '') };
  let changed = false;
  const out = [];
  const seen = new Set();
  for (const tok of tokens) {
    let next = tok;
    if (tok === oldId) {
      next = newId;
      changed = true;
    } else if (tok.startsWith(oldId) && /^[:/_]\d+$/.test(tok.slice(oldId.length))) {
      next = newId + tok.slice(oldId.length);
      changed = true;
    }
    if (!seen.has(next)) {
      seen.add(next);
      out.push(next);
    }
  }
  return changed ? { changed: true, value: out.join(', ').slice(0, 200) } : { changed: false, value: String(str || '') };
}

function migrateTelegramChatId(oldChatId, newChatId) {
  const oldId = String(oldChatId ?? '').trim();
  const newId = String(newChatId ?? '').trim();
  if (!oldId || !newId || oldId === newId) {
    return { changed: false, updatedDefault: false, updatedRouters: [] };
  }
  let updatedDefault = false;
  const updatedRouters = [];
  tx(() => {
    const defRow = db.prepare("SELECT value FROM settings WHERE key = 'tgChatId'").get();
    if (defRow) {
      const next = replaceChatIdInList(defRow.value, oldId, newId);
      if (next.changed) {
        upSetting.run('tgChatId', next.value);
        updatedDefault = true;
      }
    }
    const upRChat = db.prepare('UPDATE routers SET tg_chat_id = ? WHERE id = ?');
    for (const r of db.prepare('SELECT id, tg_chat_id FROM routers').all()) {
      const next = replaceChatIdInList(r.tg_chat_id, oldId, newId);
      if (next.changed) {
        upRChat.run(next.value, r.id);
        updatedRouters.push(r.id);
      }
    }
  });
  return { changed: updatedDefault || updatedRouters.length > 0, updatedDefault, updatedRouters };
}

// ---- routers CRUD ----
const listRouters = () => db.prepare('SELECT * FROM routers ORDER BY id').all();
const getRouter = (id) => db.prepare('SELECT * FROM routers WHERE id = ?').get(id);
function addRouter(r) {
  const info = db.prepare('INSERT INTO routers (name, host, port, scheme, user, pass, insecure, enabled, tg_chat_id, tg_bot_token) VALUES (?,?,?,?,?,?,?,?,?,?)')
    .run(r.name, r.host, r.port, r.scheme, r.user, r.pass, r.insecure ? 1 : 0, r.enabled === false ? 0 : 1, String(r.tg_chat_id || '').trim(), String(r.tg_bot_token || '').trim());
  return getRouter(Number(info.lastInsertRowid));
}
function updateRouter(id, r) {
  const cur = getRouter(id); if (!cur) return null;
  const m = {
    ...cur, ...r,
    pass: r.pass ? r.pass : cur.pass,
    tg_chat_id: r.tg_chat_id !== undefined ? String(r.tg_chat_id).trim() : (cur.tg_chat_id || ''),
    tg_bot_token: r.tg_bot_token !== undefined ? String(r.tg_bot_token).trim() : (cur.tg_bot_token || ''),
  };
  db.prepare('UPDATE routers SET name=?, host=?, port=?, scheme=?, user=?, pass=?, insecure=?, enabled=?, tg_chat_id=?, tg_bot_token=? WHERE id=?')
    .run(m.name, m.host, m.port, m.scheme, m.user, m.pass, m.insecure ? 1 : 0, m.enabled ? 1 : 0, m.tg_chat_id, m.tg_bot_token, id);
  return getRouter(id);
}
function deleteRouter(id) {
  tx(() => {
    for (const t of ['samples', 'if_samples', 'events', 'pops', 'pop_events', 'noc_logs', 'noc_chats']) db.prepare(`DELETE FROM ${t} WHERE router_id = ?`).run(id);
    db.prepare('DELETE FROM routers WHERE id = ?').run(id);
  });
}

// ---- Virtual NOC settings, logs & chats ----
const DEFAULT_NOC_SETTINGS = {
  nocEnabled: '1',
  nocName: 'Budi (Virtual NOC)',
  nocRoleTitle: 'Senior NOC Engineer & AI Analyst',
  nocPatrolSec: '30',
  nocCpuThreshold: '80',
  nocMemThreshold: '85',
  nocTempThreshold: '70',
  nocMassDropThreshold: '5',
  nocFlapThreshold: '4',
  nocShiftReportEnabled: '1',
  nocShiftHours: '08:00,20:00',
  nocTgAlertIncident: '1',
  nocTgBotInteractive: '1',
  nocAiProvider: 'free_ai', // 'free_ai' | 'gemini' | 'openai' | 'groq' | 'deepseek' | 'ollama' | 'builtin'
  nocAiApiKey: '',
  nocAiModel: '',
  nocLastShiftSlot: '',
  nocCallEnabled: '1',
  nocCallMassDropWindow: '21:00-07:00',
  nocCallDnsEnabled: '1',
  nocCallDnsTargets: '8.8.8.8,1.1.1.1',
  nocCallDnsMaxRttMs: '100',
  nocCallDnsHoldSec: '60',
  nocCallTgUser: '',
};
function getNocSettings() {
  const out = { ...DEFAULT_NOC_SETTINGS };
  for (const r of db.prepare('SELECT key, value FROM settings').all()) {
    if (r.key in DEFAULT_NOC_SETTINGS) out[r.key] = r.value;
  }
  return {
    enabled: out.nocEnabled !== '0',
    name: out.nocName || 'Budi (Virtual NOC)',
    roleTitle: out.nocRoleTitle || 'Senior NOC Engineer & AI Analyst',
    patrolSec: Math.max(15, Math.min(600, +out.nocPatrolSec || 30)),
    cpuThreshold: Math.max(30, Math.min(99, +out.nocCpuThreshold || 80)),
    memThreshold: Math.max(40, Math.min(99, +out.nocMemThreshold || 85)),
    tempThreshold: Math.max(40, Math.min(100, +out.nocTempThreshold || 70)),
    massDropThreshold: Math.max(2, Math.min(1000, +out.nocMassDropThreshold || 5)),
    flapThreshold: Math.max(2, Math.min(100, +out.nocFlapThreshold || 4)),
    shiftReportEnabled: out.nocShiftReportEnabled !== '0',
    shiftHours: out.nocShiftHours || '08:00,20:00',
    tgAlertIncident: out.nocTgAlertIncident !== '0',
    tgBotInteractive: out.nocTgBotInteractive !== '0',
    aiProvider: out.nocAiProvider || 'free_ai',
    aiApiKey: out.nocAiApiKey || '',
    aiModel: out.nocAiModel || '',
    lastShiftSlot: out.nocLastShiftSlot || '',
    callEnabled: out.nocCallEnabled !== '0',
    callMassDropWindow: out.nocCallMassDropWindow || '21:00-07:00',
    callDnsEnabled: out.nocCallDnsEnabled !== '0',
    callDnsTargets: out.nocCallDnsTargets || '8.8.8.8,1.1.1.1',
    callDnsMaxRttMs: Math.max(20, Math.min(2000, +out.nocCallDnsMaxRttMs || 100)),
    callDnsHoldSec: Math.max(20, Math.min(600, +out.nocCallDnsHoldSec || 60)),
    callTgUser: out.nocCallTgUser || '',
  };
}
function setNocSettings(obj) {
  tx(() => {
    if (obj.enabled !== undefined) upSetting.run('nocEnabled', obj.enabled ? '1' : '0');
    if (obj.name !== undefined) upSetting.run('nocName', String(obj.name || 'Budi (Virtual NOC)').trim().slice(0, 80));
    if (obj.roleTitle !== undefined) upSetting.run('nocRoleTitle', String(obj.roleTitle || 'Senior NOC Engineer').trim().slice(0, 100));
    if (obj.patrolSec !== undefined) upSetting.run('nocPatrolSec', String(Math.max(15, Math.min(600, +obj.patrolSec || 30))));
    if (obj.cpuThreshold !== undefined) upSetting.run('nocCpuThreshold', String(Math.max(30, Math.min(99, +obj.cpuThreshold || 80))));
    if (obj.memThreshold !== undefined) upSetting.run('nocMemThreshold', String(Math.max(40, Math.min(99, +obj.memThreshold || 85))));
    if (obj.tempThreshold !== undefined) upSetting.run('nocTempThreshold', String(Math.max(40, Math.min(100, +obj.tempThreshold || 70))));
    if (obj.massDropThreshold !== undefined) upSetting.run('nocMassDropThreshold', String(Math.max(2, Math.min(1000, +obj.massDropThreshold || 5))));
    if (obj.flapThreshold !== undefined) upSetting.run('nocFlapThreshold', String(Math.max(2, Math.min(100, +obj.flapThreshold || 4))));
    if (obj.shiftReportEnabled !== undefined) upSetting.run('nocShiftReportEnabled', obj.shiftReportEnabled ? '1' : '0');
    if (obj.shiftHours !== undefined) upSetting.run('nocShiftHours', String(obj.shiftHours || '08:00,20:00').trim().slice(0, 100));
    if (obj.tgAlertIncident !== undefined) upSetting.run('nocTgAlertIncident', obj.tgAlertIncident ? '1' : '0');
    if (obj.tgBotInteractive !== undefined) upSetting.run('nocTgBotInteractive', obj.tgBotInteractive ? '1' : '0');
    if (obj.aiProvider !== undefined) upSetting.run('nocAiProvider', String(obj.aiProvider || 'builtin').trim().slice(0, 30));
    if (obj.aiApiKey !== undefined) upSetting.run('nocAiApiKey', String(obj.aiApiKey ?? '').trim().slice(0, 300));
    if (obj.aiModel !== undefined) upSetting.run('nocAiModel', String(obj.aiModel ?? '').trim().slice(0, 100));
    if (obj.lastShiftSlot !== undefined) upSetting.run('nocLastShiftSlot', String(obj.lastShiftSlot ?? '').trim().slice(0, 60));
    if (obj.callEnabled !== undefined) upSetting.run('nocCallEnabled', obj.callEnabled ? '1' : '0');
    if (obj.callMassDropWindow !== undefined) upSetting.run('nocCallMassDropWindow', String(obj.callMassDropWindow || '21:00-07:00').trim().slice(0, 40));
    if (obj.callDnsEnabled !== undefined) upSetting.run('nocCallDnsEnabled', obj.callDnsEnabled ? '1' : '0');
    if (obj.callDnsTargets !== undefined) upSetting.run('nocCallDnsTargets', String(obj.callDnsTargets || '8.8.8.8,1.1.1.1').trim().slice(0, 120));
    if (obj.callDnsMaxRttMs !== undefined) upSetting.run('nocCallDnsMaxRttMs', String(Math.max(20, Math.min(2000, +obj.callDnsMaxRttMs || 100))));
    if (obj.callDnsHoldSec !== undefined) upSetting.run('nocCallDnsHoldSec', String(Math.max(20, Math.min(600, +obj.callDnsHoldSec || 60))));
    if (obj.callTgUser !== undefined) upSetting.run('nocCallTgUser', String(obj.callTgUser ?? '').trim().slice(0, 120));
  });
  return getNocSettings();
}
function addNocLog(e) {
  try {
    const info = db.prepare('INSERT INTO noc_logs (router_id, ts, level, category, title, detail, action, ack) VALUES (?,?,?,?,?,?,?,?)')
      .run(e.router_id || 0, e.ts || Math.floor(Date.now() / 1000), e.level || 'info', e.category || 'patrol', String(e.title || '').slice(0, 300), String(e.detail || '').slice(0, 2000), String(e.action || '').slice(0, 1000), e.ack ? 1 : 0);
    return Number(info.lastInsertRowid);
  } catch (err) { console.error('[db] noc_logs', err.message); return 0; }
}
function listNocLogs(rid, limit = 100) {
  const rows = rid
    ? db.prepare('SELECT * FROM noc_logs WHERE router_id = ? OR router_id = 0 ORDER BY ts DESC, id DESC LIMIT ?').all(rid, limit)
    : db.prepare('SELECT * FROM noc_logs ORDER BY ts DESC, id DESC LIMIT ?').all(limit);
  return rows.map((r) => ({ ...r, ts: r.ts * 1000, ack: !!r.ack }));
}
function ackNocLog(id) {
  db.prepare('UPDATE noc_logs SET ack = 1 WHERE id = ?').run(id);
}
function ackAllNocLogs(rid) {
  if (rid) db.prepare('UPDATE noc_logs SET ack = 1 WHERE router_id = ? OR router_id = 0').run(rid);
  else db.prepare('UPDATE noc_logs SET ack = 1').run();
}
function clearNocLogs(rid) {
  if (rid) db.prepare('DELETE FROM noc_logs WHERE router_id = ?').run(rid);
  else db.prepare('DELETE FROM noc_logs').run();
}
function addNocChat(m) {
  try {
    const ts = m.ts || Math.floor(Date.now() / 1000);
    const info = db.prepare('INSERT INTO noc_chats (router_id, ts, sender, role, text, source) VALUES (?,?,?,?,?,?)')
      .run(m.router_id || 0, ts, String(m.sender || 'NOC').slice(0, 80), m.role || 'assistant', String(m.text || '').slice(0, 4000), m.source || 'web');
    return { id: Number(info.lastInsertRowid), router_id: m.router_id || 0, ts: ts * 1000, sender: m.sender, role: m.role, text: m.text, source: m.source || 'web' };
  } catch (err) { console.error('[db] noc_chats', err.message); return null; }
}
function listNocChats(rid, limit = 80) {
  const rows = rid
    ? db.prepare('SELECT * FROM noc_chats WHERE router_id = ? OR router_id = 0 ORDER BY id DESC LIMIT ?').all(rid, limit)
    : db.prepare('SELECT * FROM noc_chats ORDER BY id DESC LIMIT ?').all(limit);
  return rows.reverse().map((r) => ({ ...r, ts: r.ts * 1000 }));
}
function clearNocChats(rid) {
  if (rid) db.prepare('DELETE FROM noc_chats WHERE router_id = ?').run(rid);
  else db.prepare('DELETE FROM noc_chats').run();
}

// ---- POPs CRUD & events ----
const listPops = (rid) => rid ? db.prepare('SELECT * FROM pops WHERE router_id = ? ORDER BY id').all(rid) : db.prepare('SELECT * FROM pops ORDER BY id').all();
const getPop = (id) => db.prepare('SELECT * FROM pops WHERE id = ?').get(id);
function addPop(p) {
  const info = db.prepare('INSERT INTO pops (router_id, name, ip, location, notes, enabled) VALUES (?,?,?,?,?,?)')
    .run(p.router_id || 1, p.name, p.ip, p.location || '', p.notes || '', p.enabled === false ? 0 : 1);
  return getPop(Number(info.lastInsertRowid));
}
function updatePop(id, p) {
  const cur = getPop(id); if (!cur) return null;
  const m = { ...cur, ...p };
  db.prepare('UPDATE pops SET router_id=?, name=?, ip=?, location=?, notes=?, enabled=? WHERE id=?')
    .run(m.router_id, m.name, m.ip, m.location || '', m.notes || '', m.enabled ? 1 : 0, id);
  return getPop(id);
}
function deletePop(id) {
  tx(() => {
    db.prepare('DELETE FROM pop_events WHERE pop_id = ?').run(id);
    db.prepare('DELETE FROM pops WHERE id = ?').run(id);
  });
}
function addPopEvent(e) {
  try {
    db.prepare('INSERT INTO pop_events (pop_id, router_id, ts, name, ip, event, detail) VALUES (?,?,?,?,?,?,?)')
      .run(e.pop_id, e.router_id, e.ts, e.name, e.ip, e.event, e.detail || '');
  } catch (err) { console.error('[db] pop_events', err.message); }
}
function listPopEvents(rid, limit = 100) {
  return db.prepare('SELECT * FROM pop_events WHERE router_id = ? ORDER BY ts DESC, id DESC LIMIT ?')
    .all(rid, limit).map((r) => ({ ...r, ts: r.ts * 1000 }));
}

// ---- users & roles (admin / noc) ----
function hashPass(pw) {
  const salt = crypto.randomBytes(16).toString('hex');
  const hash = crypto.scryptSync(String(pw), salt, 64).toString('hex');
  return `${salt}:${hash}`;
}
function checkPass(pw, stored) {
  const [salt, hash] = String(stored || '').split(':');
  if (!salt || !hash) return false;
  const test = crypto.scryptSync(String(pw), salt, 64);
  const want = Buffer.from(hash, 'hex');
  return test.length === want.length && crypto.timingSafeEqual(test, want);
}
function getAuthSecret() {
  const row = db.prepare("SELECT value FROM settings WHERE key = '_authSecret'").get();
  if (row && row.value) return row.value;
  const sec = crypto.randomBytes(32).toString('hex');
  upSetting.run('_authSecret', sec);
  return sec;
}
function parseRouterIds(v) {
  if (!v) return [];
  if (Array.isArray(v)) return [...new Set(v.map((x) => +x).filter((x) => x > 0))];
  return [...new Set(String(v).split(',').map((x) => +x.trim()).filter((x) => x > 0))];
}
const pubUser = (u) => u ? {
  id: u.id,
  username: u.username,
  role: u.role === 'admin' ? 'admin' : 'noc',
  name: u.name || u.username,
  routerIds: u.role === 'admin' ? [] : parseRouterIds(u.router_ids),
  created_at: u.created_at,
} : null;
const listUsers = () => db.prepare('SELECT id, username, role, name, router_ids, created_at FROM users ORDER BY role ASC, id ASC').all().map(pubUser);
const getUser = (id) => pubUser(db.prepare('SELECT * FROM users WHERE id = ?').get(id));
const getUserRaw = (id) => db.prepare('SELECT * FROM users WHERE id = ?').get(id);
const getUserByUsername = (u) => db.prepare('SELECT * FROM users WHERE username = ?').get(String(u || '').trim());

function verifyUser(username, password) {
  const u = getUserByUsername(username);
  if (!u || !checkPass(password, u.pass_hash)) return null;
  return pubUser(u);
}
function addUser({ username, password, role, name, routerIds }) {
  const un = String(username || '').trim().slice(0, 60);
  if (!un || !/^[a-zA-Z0-9_.-]+$/.test(un)) throw new Error('Username hanya boleh huruf, angka, titik, strip, atau underscore');
  if (!password || String(password).length < 4) throw new Error('Password minimal 4 karakter');
  if (getUserByUsername(un)) throw new Error('Username sudah terdaftar');
  const rl = role === 'admin' ? 'admin' : 'noc';
  const nm = String(name || un).trim().slice(0, 100);
  const rids = rl === 'admin' ? '' : parseRouterIds(routerIds).join(',');
  const info = db.prepare('INSERT INTO users (username, pass_hash, role, name, router_ids, created_at) VALUES (?,?,?,?,?,?)')
    .run(un, hashPass(password), rl, nm, rids, Math.floor(Date.now() / 1000));
  return getUser(Number(info.lastInsertRowid));
}
function countAdmins() {
  return db.prepare("SELECT COUNT(*) c FROM users WHERE role = 'admin'").get().c;
}
function updateUser(id, { username, password, role, name, routerIds }) {
  const cur = getUserRaw(id);
  if (!cur) throw new Error('User tidak ditemukan');
  let un = cur.username;
  if (username !== undefined) {
    un = String(username).trim().slice(0, 60);
    if (!un || !/^[a-zA-Z0-9_.-]+$/.test(un)) throw new Error('Username tidak valid');
    const ex = getUserByUsername(un);
    if (ex && ex.id !== cur.id) throw new Error('Username sudah dipakai akun lain');
  }
  const rl = role !== undefined ? (role === 'admin' ? 'admin' : 'noc') : cur.role;
  if (cur.role === 'admin' && rl !== 'admin' && countAdmins() <= 1) {
    throw new Error('Tidak dapat mengubah role Admin terakhir menjadi NOC');
  }
  const nm = name !== undefined ? String(name).trim().slice(0, 100) : cur.name;
  const rids = rl === 'admin' ? '' : (routerIds !== undefined ? parseRouterIds(routerIds).join(',') : (cur.router_ids || ''));
  let ph = cur.pass_hash;
  if (password) {
    if (String(password).length < 4) throw new Error('Password minimal 4 karakter');
    ph = hashPass(password);
  }
  db.prepare('UPDATE users SET username=?, pass_hash=?, role=?, name=?, router_ids=? WHERE id=?').run(un, ph, rl, nm, rids, id);
  return getUser(id);
}
function deleteUser(id) {
  const cur = getUserRaw(id);
  if (!cur) throw new Error('User tidak ditemukan');
  if (cur.role === 'admin' && countAdmins() <= 1) throw new Error('Tidak dapat menghapus akun Admin terakhir');
  db.prepare('DELETE FROM users WHERE id = ?').run(id);
}
function ensureDefaultUsers(envUser, envPass) {
  const cnt = db.prepare('SELECT COUNT(*) c FROM users').get().c;
  if (cnt === 0) {
    const u = (envUser && String(envUser).trim()) || 'admin';
    const p = (envPass && String(envPass).trim()) || 'admin123';
    addUser({ username: u, password: p, role: 'admin', name: 'Administrator' });
    console.log(`[auth] Akun Admin default dibuat: username="${u}"`);
  }
}

// ---- aggregation: average all polls inside one SAMPLE_SEC window, then write one row ----
const insSample = db.prepare('INSERT OR REPLACE INTO samples VALUES (?,?,?,?,?,?,?,?)');
const insIf = db.prepare('INSERT OR REPLACE INTO if_samples VALUES (?,?,?,?,?,?)');
const insEv = db.prepare('INSERT INTO events (router_id,ts,name,event) VALUES (?,?,?,?)');
const accs = new Map(); // routerId -> acc

function record(rid, s) {
  const bucket = Math.floor(s.t / 1000 / SAMPLE_SEC) * SAMPLE_SEC;
  let acc = accs.get(rid);
  if (acc && acc.bucket !== bucket) { flush(rid); acc = null; }
  if (!acc) accs.set(rid, (acc = { bucket, n: 0, online: 0, offline: 0, cpu: 0, mem: 0, rx: 0, tx: 0, ifs: new Map() }));
  acc.n++; acc.online += s.online; acc.offline += s.offline; acc.cpu += s.cpu; acc.mem += s.mem; acc.rx += s.rx; acc.tx += s.tx;
  for (const i of s.ifs) {
    let a = acc.ifs.get(i.name);
    if (!a) acc.ifs.set(i.name, (a = { n: 0, rx: 0, tx: 0, up: 1 }));
    a.n++; a.rx += i.rx; a.tx += i.tx; if (!i.up) a.up = 0;
  }
}
function flush(rid) {
  const a = accs.get(rid); if (!a) return;
  accs.delete(rid);
  try {
    tx(() => {
      insSample.run(rid, a.bucket, Math.round(a.online / a.n), Math.round(a.offline / a.n), a.cpu / a.n, a.mem / a.n, a.rx / a.n, a.tx / a.n);
      for (const [name, v] of a.ifs) insIf.run(rid, name, a.bucket, v.rx / v.n, v.tx / v.n, v.up);
    });
  } catch (e) { console.error('[db] flush', e.message); }
}
function flushAll(force) {
  const cur = Math.floor(Date.now() / 1000 / SAMPLE_SEC) * SAMPLE_SEC;
  for (const [rid, a] of [...accs]) if (force || a.bucket < cur) flush(rid);
}
function addEvents(rid, list) {
  if (!list.length) return;
  try { tx(() => list.forEach((e) => insEv.run(rid, e.ts, e.name, e.event))); } catch (e) { console.error('[db] events', e.message); }
}
function forget(rid) { accs.delete(rid); }

// ---- queries ----
const TARGET_POINTS = 400;
function history({ rid, from, to, iface }) {
  const span = Math.max(60, to - from);
  const b = Math.max(SAMPLE_SEC, Math.ceil(span / TARGET_POINTS / SAMPLE_SEC) * SAMPLE_SEC);
  const rows = db.prepare(`
    SELECT (ts / ?1) * ?1 AS t, AVG(online) online, AVG(offline) offline, AVG(cpu) cpu, AVG(mem) mem, AVG(rx) rx, AVG(tx) tx
    FROM samples WHERE router_id = ?4 AND ts BETWEEN ?2 AND ?3 GROUP BY ts / ?1 ORDER BY t`).all(b, from, to, rid);
  const out = { bucket: b, t: [], online: [], offline: [], cpu: [], mem: [], rx: [], tx: [], ifaces: {} };
  for (const r of rows) {
    out.t.push(r.t * 1000); out.online.push(Math.round(r.online)); out.offline.push(Math.round(r.offline));
    out.cpu.push(+r.cpu.toFixed(1)); out.mem.push(+r.mem.toFixed(1)); out.rx.push(Math.round(r.rx)); out.tx.push(Math.round(r.tx));
  }
  if (iface) {
    const ir = db.prepare(`
      SELECT (ts / ?1) * ?1 AS t, AVG(rx) rx, AVG(tx) tx FROM if_samples
      WHERE router_id = ?5 AND name = ?2 AND ts BETWEEN ?3 AND ?4 GROUP BY ts / ?1 ORDER BY t`).all(b, iface, from, to, rid);
    out.ifaces[iface] = { t: ir.map((r) => r.t * 1000), rx: ir.map((r) => Math.round(r.rx)), tx: ir.map((r) => Math.round(r.tx)) };
  }
  return out;
}
function flaps({ rid, from, to, search, sort, page, size }) {
  const w = 'router_id = ? AND ts BETWEEN ? AND ?' + (search ? ' AND name LIKE ?' : '');
  const args = search ? [rid, from, to, '%' + search + '%'] : [rid, from, to];
  const base = `SELECT name, SUM(event = 'down') downs,
      MAX(CASE WHEN event = 'down' THEN ts END) last_down, MAX(CASE WHEN event = 'up' THEN ts END) last_up
    FROM events WHERE ${w} GROUP BY name HAVING downs > 0`;
  const total = db.prepare(`SELECT COUNT(*) c FROM (${base})`).get(...args).c;
  const sum = db.prepare(`SELECT COALESCE(SUM(downs),0) c FROM (${base})`).get(...args).c;
  const order = sort === 'last_down' ? ' ORDER BY last_down DESC, downs DESC'
    : sort === 'oldest_down' ? ' ORDER BY last_down ASC, downs DESC'
    : sort === 'name' ? ' ORDER BY name COLLATE NOCASE ASC'
    : ' ORDER BY downs DESC, last_down DESC';
  const rows = db.prepare(base + order + ' LIMIT ? OFFSET ?').all(...args, size, (page - 1) * size);
  return { total, totalDowns: sum, rows: rows.map((r) => ({ name: r.name, downs: r.downs, lastDown: r.last_down * 1000, lastUp: r.last_up ? r.last_up * 1000 : null })) };
}
function userEvents({ rid, name, from, to }) {
  return db.prepare('SELECT ts, event FROM events WHERE router_id = ? AND name = ? AND ts BETWEEN ? AND ? ORDER BY ts DESC, id DESC LIMIT 2000')
    .all(rid, name, from, to).map((r) => ({ ts: r.ts * 1000, event: r.event }));
}
function prune() {
  const cutoff = Math.floor(Date.now() / 1000) - RETENTION_DAYS * 86400;
  try {
    for (const t of ['samples', 'if_samples', 'events', 'pop_events', 'noc_logs', 'noc_chats']) db.prepare(`DELETE FROM ${t} WHERE ts < ?`).run(cutoff);
  } catch (e) { console.error('[db] prune', e.message); }
}
prune(); setInterval(prune, 6 * 3600 * 1000).unref();
setInterval(() => flushAll(false), SAMPLE_SEC * 1000 + 2000).unref();
process.on('SIGTERM', () => { flushAll(true); process.exit(0); });
process.on('SIGINT', () => { flushAll(true); process.exit(0); });

module.exports = {
  getSettings, setSettings, getTelegramSettings, setTelegramSettings, migrateTelegramChatId,
  getNocSettings, setNocSettings, addNocLog, listNocLogs, ackNocLog, ackAllNocLogs, clearNocLogs, addNocChat, listNocChats, clearNocChats,
  listRouters, getRouter, addRouter, updateRouter, deleteRouter,
  listPops, getPop, addPop, updatePop, deletePop, addPopEvent, listPopEvents,
  listUsers, getUser, verifyUser, addUser, updateUser, deleteUser, ensureDefaultUsers, getAuthSecret,
  record, forget, addEvents, history, flaps, userEvents, SAMPLE_SEC, RETENTION_DAYS,
};
