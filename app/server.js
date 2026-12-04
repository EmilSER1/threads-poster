// Threads Poster — локальный автопостинг в Threads (Mac).
// Без внешних зависимостей: node:http + node:sqlite + fetch.
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { spawn, execFile } from 'node:child_process';
import { DatabaseSync } from 'node:sqlite';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT) || 7790;
const DEFAULT_DATA_DIR = process.platform === 'win32'
  ? path.join(process.env.APPDATA || os.homedir(), 'ThreadsPoster')
  : process.platform === 'darwin'
    ? path.join(os.homedir(), 'Library/Application Support/ThreadsPoster')
    : path.join(os.homedir(), '.threads-poster');
const DATA_DIR = process.env.DATA_DIR || DEFAULT_DATA_DIR;
fs.mkdirSync(DATA_DIR, { recursive: true });

const MAX_LEN = 500;
// Цепочка: части разделены строкой «+++» (строка «---» в форме добавления разделяет отдельные посты); первая — пост, остальные — ответы на предыдущую часть.
const CHAIN_SEP = /\n\s*\+{3,}\s*\n/;
const chainParts = (t) => String(t).split(CHAIN_SEP).map((x) => x.trim()).filter(Boolean);
const maxPartLen = (t) => Math.max(...chainParts(t).map((x) => len(x)), 0);
const IS_MAC = process.platform === 'darwin';
const LISTEN_HOST = process.env.HOST || '127.0.0.1';
// Для сервера: ALLOWED_HOSTS=threads.example.com  APP_PASSWORD=...  (без пароля доступ только с этого компьютера)
const ALLOWED_HOSTS = ['127.0.0.1', 'localhost', ...(process.env.ALLOWED_HOSTS || '').split(',').map((s) => s.trim()).filter(Boolean)];
const APP_PASSWORD = process.env.APP_PASSWORD || '';
// Переключатель аккаунтов: несколько копий постера (у каждой своя база) + общий секрет для перехода без пароля.
// SITE_LABEL=Мой Threads  SITES=[{"label":"Мой Threads","url":"https://a"},{"label":"Второй аккаунт","url":"https://b"}]  SSO_SECRET=...
const SITE_LABEL = process.env.SITE_LABEL || '';
const SITES = (() => { try { return JSON.parse(process.env.SITES || '[]'); } catch { return []; } })();
const SSO_SECRET = process.env.SSO_SECRET || '';
const API = 'https://graph.threads.net';

// ---------- БД ----------
const db = new DatabaseSync(path.join(DATA_DIR, 'data.db'));
db.exec(`
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS posts(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  text TEXT NOT NULL,
  scheduled_at INTEGER NOT NULL,
  status TEXT NOT NULL DEFAULT 'queued',   -- queued | publishing | published | failed | missed
  attempts INTEGER NOT NULL DEFAULT 0,
  threads_id TEXT, permalink TEXT, error TEXT,
  simulated INTEGER NOT NULL DEFAULT 0,
  created_at INTEGER NOT NULL, published_at INTEGER
);
CREATE INDEX IF NOT EXISTS posts_sched ON posts(status, scheduled_at);
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS log(id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, level TEXT NOT NULL, msg TEXT NOT NULL, post_id INTEGER);
`);

const DEFAULTS = {
  dry_run: '1',
  // Время по часам Мака (Астана). Основа — исследование Buffer 2026 (2,5 млн постов):
  // пик будни 8–11 утра; плюс обед и вечер, когда растёт активность в СНГ-сегменте.
  slots_weekday: JSON.stringify(['08:30', '10:00', '12:30', '15:00', '19:00', '21:00']),
  slots_weekend: JSON.stringify(['10:00', '11:30', '14:00', '17:00', '20:00', '21:30']),
  min_gap_min: '3',
  max_late_hours: '6',
  keep_awake: '1',
  notify: '1',
  token: '', app_secret: '',
  token_expires_at: '0', token_refreshed_at: '0',
  user_id: '', username: '',
};
const getS = db.prepare('SELECT value FROM settings WHERE key=?');
const setS = db.prepare('INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value');
const get = (k) => getS.get(k)?.value ?? DEFAULTS[k] ?? '';
const set = (k, v) => setS.run(k, String(v));

const insLog = db.prepare('INSERT INTO log(ts,level,msg,post_id) VALUES(?,?,?,?)');
function log(level, msg, postId = null) {
  insLog.run(Date.now(), level, msg, postId);
  console.log(new Date().toISOString(), level.toUpperCase(), msg);
  db.exec('DELETE FROM log WHERE id < (SELECT MAX(id) - 2000 FROM log)');
  broadcast();
}

// ---------- SSE ----------
const clients = new Set();
let bTimer = null;
function broadcast() {
  if (bTimer) return;
  bTimer = setTimeout(() => {
    bTimer = null;
    for (const res of clients) res.write('event: update\ndata: 1\n\n');
  }, 150);
}

// ---------- Threads API ----------
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function call(url, method = 'GET', params = {}) {
  const u = new URL(url);
  const opts = { method, signal: AbortSignal.timeout(30000) };
  if (method === 'GET') for (const [k, v] of Object.entries(params)) u.searchParams.set(k, v);
  else opts.body = new URLSearchParams(params);
  const res = await fetch(u, opts);
  const j = await res.json().catch(() => ({}));
  if (!res.ok || j.error) {
    const e = new Error(j.error?.error_user_msg || j.error?.message || `HTTP ${res.status}`);
    e.code = j.error?.code;
    throw e;
  }
  return j;
}
const th = (method, p, params = {}) => call(`${API}/v1.0/${p}`, method, { ...params, access_token: get('token') });

async function fetchProfile() {
  const me = await th('GET', 'me', { fields: 'id,username' });
  set('user_id', me.id);
  set('username', me.username || '');
  return me;
}

async function refreshToken() {
  const j = await call(`${API}/refresh_access_token`, 'GET', { grant_type: 'th_refresh_token', access_token: get('token') });
  set('token', j.access_token);
  set('token_refreshed_at', Date.now());
  if (j.expires_in) set('token_expires_at', Date.now() + j.expires_in * 1000);
  return j;
}

async function exchangeToken() {
  const j = await call(`${API}/access_token`, 'GET', {
    grant_type: 'th_exchange_token', client_secret: get('app_secret'), access_token: get('token'),
  });
  set('token', j.access_token);
  set('token_refreshed_at', Date.now());
  if (j.expires_in) set('token_expires_at', Date.now() + j.expires_in * 1000);
  return j;
}

// Сохранение нового токена: проверяем профиль, стараемся получить долгий (60 дней).
async function connectToken(token, appSecret) {
  set('token', token.trim());
  if (appSecret !== undefined && appSecret !== '') set('app_secret', appSecret.trim());
  const me = await fetchProfile();
  let kind = 'unknown';
  try { await refreshToken(); kind = 'long'; } catch {
    if (get('app_secret')) {
      try { await exchangeToken(); kind = 'long'; } catch (e) { log('warn', `Не удалось обменять на долгий токен: ${e.message}`); kind = 'short'; }
    } else {
      // Свежий долгий токен нельзя продлить в первые 24 часа — это нормально.
      set('token_refreshed_at', Date.now());
      if (get('token_expires_at') === '0') set('token_expires_at', Date.now() + 60 * 86400e3);
    }
  }
  setTimeout(() => statsTick(), 2000);
  log('ok', `Подключён аккаунт @${me.username}${kind === 'short' ? ' (короткий токен — сработает ~1 час)' : ''}`);
  return me;
}

async function maybeRefreshToken() {
  if (!get('token')) return;
  const refreshed = Number(get('token_refreshed_at'));
  const expires = Number(get('token_expires_at'));
  const now = Date.now();
  // Продлеваем раз в ~10 дней (можно не раньше чем через 24 ч после выдачи).
  if (now - refreshed < 10 * 86400e3 && (!expires || expires - now > 20 * 86400e3)) return;
  if (now - refreshed < 86400e3) return;
  try { await refreshToken(); log('ok', 'Токен Threads продлён на 60 дней'); }
  catch (e) { set('token_refreshed_at', now - 9 * 86400e3); log('error', `Не удалось продлить токен: ${e.message}`); }
}

// Картинки к посту: posts.media_file = "a.jpg,b.png" (файлы в data/media, Threads сам скачивает по публичной ссылке)
const IMG_RE = /^[a-f0-9]{32}\.(jpg|png)$/;
function postImages(p) {
  if (!p || p.platform !== 'threads' || !p.media_file) return [];
  return String(p.media_file).split(',').map((s) => s.trim()).filter((f) => IMG_RE.test(f));
}

async function waitContainer(id) {
  for (let i = 0; i < 30; i++) {
    const st = await th('GET', id, { fields: 'status,error_message' });
    if (st.status === 'FINISHED') return;
    if (st.status === 'ERROR' || st.status === 'EXPIRED') throw new Error(`Threads не принял картинку: ${st.error_message || st.status}`);
    await sleep(3000);
  }
  throw new Error('Threads слишком долго обрабатывает картинку');
}

async function publishToThreads(fullText, images = []) {
  const parts = chainParts(fullText);
  const first = await publishOne(parts[0] || fullText, images);
  let prev = first.id;
  for (const part of parts.slice(1)) {
    await sleep(5000);
    const r = await publishOne(part, [], prev);
    prev = r.id;
  }
  return first;
}

async function publishOne(text, images = [], replyTo = null) {
  let c;
  if (!images.length) {
    c = await th('POST', 'me/threads', { media_type: 'TEXT', text, ...(replyTo ? { reply_to_id: replyTo } : {}) });
    await sleep(4000);
  } else if (images.length === 1) {
    c = await th('POST', 'me/threads', { media_type: 'IMAGE', image_url: mediaUrl(images[0]), text });
    await waitContainer(c.id);
  } else {
    const children = [];
    for (const f of images.slice(0, 20)) {
      const item = await th('POST', 'me/threads', { media_type: 'IMAGE', image_url: mediaUrl(f), is_carousel_item: 'true' });
      children.push(item.id);
    }
    for (const id of children) await waitContainer(id);
    c = await th('POST', 'me/threads', { media_type: 'CAROUSEL', children: children.join(','), text });
    await waitContainer(c.id);
  }
  let pub;
  for (let i = 0; ; i++) {
    try { pub = await th('POST', 'me/threads_publish', { creation_id: c.id }); break; }
    catch (e) { if (i >= 3) throw e; await sleep(10000); }
  }
  let permalink = null;
  try { permalink = (await th('GET', pub.id, { fields: 'permalink' })).permalink || null; } catch {}
  return { id: pub.id, permalink };
}

// ---------- статистика ----------
db.exec(`
CREATE TABLE IF NOT EXISTS th_posts(
  threads_id TEXT PRIMARY KEY, text TEXT, ts INTEGER NOT NULL, permalink TEXT, media_type TEXT,
  views INTEGER, likes INTEGER, replies INTEGER, reposts INTEGER, quotes INTEGER, shares INTEGER, stats_at INTEGER
);
CREATE INDEX IF NOT EXISTS th_posts_ts ON th_posts(ts);
CREATE TABLE IF NOT EXISTS profile_daily(day TEXT PRIMARY KEY, followers INTEGER, views INTEGER);
`);
const upsertTh = db.prepare(`INSERT INTO th_posts(threads_id,text,ts,permalink,media_type) VALUES(?,?,?,?,?)
  ON CONFLICT(threads_id) DO UPDATE SET text=excluded.text, permalink=COALESCE(excluded.permalink, th_posts.permalink), media_type=excluded.media_type`);
const setStats = db.prepare('UPDATE th_posts SET views=?,likes=?,replies=?,reposts=?,quotes=?,shares=?,stats_at=? WHERE threads_id=?');
const dayKey = (d = new Date()) => `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;

async function syncPostList(full) {
  let url = null, pages = 0, count = 0;
  do {
    const j = url ? await call(url) : await th('GET', 'me/threads', { fields: 'id,text,timestamp,permalink,media_type', limit: '100' });
    for (const p of j.data || []) {
      if (p.media_type === 'REPOST_FACADE') continue;
      upsertTh.run(p.id, p.text || '', Date.parse(p.timestamp), p.permalink || null, p.media_type || null);
      count++;
    }
    url = full ? j.paging?.next : null;
    pages++;
  } while (url && pages < 20);
  return count;
}

async function fetchInsights(id) {
  const j = await th('GET', `${id}/insights`, { metric: 'views,likes,replies,reposts,quotes,shares' });
  const v = {};
  for (const m of j.data || []) v[m.name] = m.values?.[0]?.value ?? m.total_value?.value ?? 0;
  setStats.run(v.views ?? 0, v.likes ?? 0, v.replies ?? 0, v.reposts ?? 0, v.quotes ?? 0, v.shares ?? 0, Date.now(), id);
}

async function syncProfile() {
  const until = Math.floor(Date.now() / 1000), since = until - 29 * 86400;
  const j = await th('GET', 'me/threads_insights', { metric: 'views,followers_count', since: String(since), until: String(until) });
  const up = db.prepare(`INSERT INTO profile_daily(day,views,followers) VALUES(?,?,?)
    ON CONFLICT(day) DO UPDATE SET views=COALESCE(excluded.views, profile_daily.views), followers=COALESCE(excluded.followers, profile_daily.followers)`);
  for (const m of j.data || []) {
    if (m.name === 'views') for (const x of m.values || []) {
      const d = new Date(Date.parse(x.end_time) - 3600e3); // end_time = конец дня → сам день
      up.run(dayKey(d), x.value ?? 0, null);
    }
    if (m.name === 'followers_count') up.run(dayKey(), null, m.total_value?.value ?? null);
  }
}

let statsBusy = false, lastList = 0, lastProfile = 0;
async function statsTick() {
  if (statsBusy || !get('token')) return;
  statsBusy = true;
  try {
    const now = Date.now();
    if (get('th_backfilled') !== '1') {
      const n = await syncPostList(true);
      set('th_backfilled', '1');
      log('ok', `Статистика: загружено ваших постов из Threads — ${n}`);
      lastList = now;
    } else if (now - lastList > 3600e3) { await syncPostList(false); lastList = now; }
    if (now - lastProfile > 3 * 3600e3) { await syncProfile(); lastProfile = now; }
    // свежие посты (< 7 дней) — раз в час, старые — раз в сутки; за один проход не больше 40 запросов
    const due = db.prepare(`SELECT threads_id FROM th_posts WHERE
      (ts > ? AND (stats_at IS NULL OR stats_at < ?)) OR (ts <= ? AND (stats_at IS NULL OR stats_at < ?))
      ORDER BY stats_at IS NOT NULL, ts DESC LIMIT ?`).all(now - 7 * 86400e3, now - 3600e3, now - 7 * 86400e3, now - 86400e3,
      db.prepare('SELECT 1 FROM th_posts WHERE stats_at IS NULL LIMIT 1').get() ? 500 : 40); // первая загрузка — всё сразу
    for (const r of due) { try { await fetchInsights(r.threads_id); } catch (e) { setStats.run(null, null, null, null, null, null, Date.now(), r.threads_id); } await sleep(300); }
    if (due.length) broadcast();
  } catch (e) {
    log('warn', `Статистика не обновилась: ${e.message}`);
  } finally { statsBusy = false; }
}

function median(a) { if (!a.length) return 0; const s = [...a].sort((x, y) => x - y); const m = s.length >> 1; return s.length % 2 ? s[m] : Math.round((s[m - 1] + s[m]) / 2); }

function statsSummary() {
  const now = Date.now();
  const all = db.prepare('SELECT threads_id,text,ts,permalink,views,likes,replies,reposts,quotes,shares FROM th_posts WHERE views IS NOT NULL ORDER BY ts DESC').all();
  const mature = all.filter((p) => p.ts < now - 24 * 3600e3); // моложе суток ещё набирают — не учитываем в «лучшем времени»
  const byHour = Array.from({ length: 24 }, (_, h) => ({ h, v: [] }));
  const byDow = Array.from({ length: 7 }, (_, d) => ({ d, v: [] }));
  for (const p of mature) { const d = new Date(p.ts); byHour[d.getHours()].v.push(p.views); byDow[d.getDay()].v.push(p.views); }
  const pack = (arr, k) => arr.map((x) => ({ [k]: x[k], n: x.v.length, median: median(x.v) }));
  const last7 = all.filter((p) => p.ts > now - 7 * 86400e3);
  const prof = db.prepare('SELECT day,followers,views FROM profile_daily ORDER BY day').all();
  const fNow = [...prof].reverse().find((r) => r.followers != null);
  const weekAgo = dayKey(new Date(now - 7 * 86400e3));
  const fOld = prof.find((r) => r.followers != null && r.day <= weekAgo) || prof.find((r) => r.followers != null);
  const pv = (days) => prof.filter((r) => r.day > dayKey(new Date(now - days * 86400e3))).reduce((s, r) => s + (r.views || 0), 0);
  return {
    total_posts: all.length,
    followers: fNow?.followers ?? null,
    followers_delta: fNow && fOld && fOld.day !== fNow.day ? fNow.followers - fOld.followers : null,
    followers_since: fOld?.day ?? null,
    profile_views_7d: pv(7), profile_views_today: prof.find((r) => r.day === dayKey())?.views ?? 0,
    post_views_7d: last7.reduce((s, p) => s + p.views, 0), posts_7d: last7.length,
    median_views: median(mature.slice(0, 30).map((p) => p.views)),
    by_hour: pack(byHour, 'h'), by_dow: pack(byDow, 'd'), sample: mature.length,
    top: [...all].sort((a, b) => b.views - a.views).slice(0, 10)
      .map((p) => ({ text: p.text.slice(0, 140), ts: p.ts, permalink: p.permalink, views: p.views, likes: p.likes, replies: p.replies, reposts: p.reposts })),
    updated_at: db.prepare('SELECT MAX(stats_at) m FROM th_posts').get().m,
  };
}

// ---------- уведомления и «не засыпать» ----------
function notify(title, body) {
  if (!IS_MAC || get('notify') !== '1') return;
  const esc = (s) => String(s).replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\s+/g, ' ').slice(0, 180);
  execFile('osascript', ['-e', `display notification "${esc(body)}" with title "${esc(title)}" sound name "Glass"`], () => {});
}

let caff = null;
function updateCaffeinate() {
  const need = IS_MAC && get('keep_awake') === '1' &&
    !!db.prepare("SELECT 1 FROM posts WHERE status='queued' AND scheduled_at < ? LIMIT 1").get(Date.now() + 24 * 3600e3);
  if (need && !caff) {
    caff = spawn('caffeinate', ['-i', '-w', String(process.pid)], { stdio: 'ignore' });
    caff.on('exit', () => { caff = null; });
  } else if (!need && caff) { caff.kill(); caff = null; }
}

// ---------- планировщик ----------
let busy = false;
let warnedNoToken = false;
const upd = {
  publishing: db.prepare("UPDATE posts SET status='publishing' WHERE id=?"),
  done: db.prepare("UPDATE posts SET status='published', threads_id=?, permalink=?, simulated=?, error=NULL, published_at=? WHERE id=?"),
  retry: db.prepare("UPDATE posts SET status='queued', attempts=?, error=?, scheduled_at=? WHERE id=?"),
  fail: db.prepare("UPDATE posts SET status='failed', attempts=?, error=? WHERE id=?"),
};

async function tick() {
  if (busy) return;
  busy = true;
  try {
    await maybeRefreshToken();
    const now = Date.now();
    const maxLate = Number(get('max_late_hours')) * 3600e3;
    if (maxLate > 0) {
      const late = db.prepare("SELECT id FROM posts WHERE status='queued' AND attempts=0 AND platform='threads' AND scheduled_at < ?").all(now - maxLate);
      for (const r of late) {
        db.prepare("UPDATE posts SET status='missed', error='Компьютер был выключен/спал — пост сильно опоздал' WHERE id=?").run(r.id);
        log('warn', `Пост #${r.id} пропущен: опоздал больше чем на ${get('max_late_hours')} ч. Можно вернуть в очередь.`, r.id);
      }
    }
    const last = db.prepare("SELECT MAX(published_at) m FROM posts WHERE status='published' AND platform='threads'").get().m || 0;
    if (now - last < Number(get('min_gap_min')) * 60e3) return;
    const p = db.prepare("SELECT * FROM posts WHERE status='queued' AND platform='threads' AND scheduled_at<=? ORDER BY scheduled_at, id LIMIT 1").get(now);
    if (!p) return;

    const dry = get('dry_run') === '1';
    if (!dry && !get('token')) {
      if (!warnedNoToken) log('warn', 'Боевой режим включён, но Threads не подключён — посты ждут. Добавьте токен в настройках.');
      warnedNoToken = true;
      return;
    }
    warnedNoToken = false;

    upd.publishing.run(p.id);
    log('info', `Публикую пост #${p.id}${dry ? ' (тест)' : ''}…`, p.id);
    try {
      let r;
      if (dry) { await sleep(1500); r = { id: null, permalink: null }; }
      else r = await publishToThreads(p.text, postImages(p));
      upd.done.run(r.id, r.permalink, dry ? 1 : 0, Date.now(), p.id);
      const imgs = postImages(p);
      if (r.id) upsertTh.run(r.id, p.text, Date.now(), r.permalink, imgs.length > 1 ? 'CAROUSEL_ALBUM' : imgs.length ? 'IMAGE' : 'TEXT_POST');
      if (!dry) for (const f of imgs) deleteMedia(f);
      log('ok', dry ? `Пост #${p.id} «опубликован» в тестовом режиме` : `Пост #${p.id} опубликован в Threads`, p.id);
      notify(dry ? 'Threads · тест' : 'Опубликовано в Threads', p.text);
    } catch (e) {
      const attempts = p.attempts + 1;
      if (attempts < 3) {
        upd.retry.run(attempts, e.message, Date.now() + 5 * 60e3, p.id);
        log('warn', `Пост #${p.id}: ошибка «${e.message}». Повтор через 5 минут (попытка ${attempts + 1} из 3).`, p.id);
      } else {
        upd.fail.run(attempts, e.message, p.id);
        log('error', `Пост #${p.id} не опубликован: ${e.message}`, p.id);
        notify('Threads: ошибка', `Пост #${p.id}: ${e.message}`);
      }
    }
  } catch (e) {
    log('error', `Планировщик: ${e.message}`);
  } finally {
    busy = false;
    updateCaffeinate();
  }
}

// ---------- слоты ----------
function parseSlots(key) {
  try { return JSON.parse(get(key)).filter((s) => /^\d{1,2}:\d{2}$/.test(s)).sort((a, b) => toMin(a) - toMin(b)); }
  catch { return []; }
}
const toMin = (s) => { const [h, m] = s.split(':').map(Number); return h * 60 + m; };

function nextFreeSlots(n) {
  const wd = parseSlots('slots_weekday'), we = parseSlots('slots_weekend');
  if (!wd.length && !we.length) return [];
  const now = Date.now();
  const taken = db.prepare("SELECT scheduled_at t FROM posts WHERE platform='threads' AND status IN ('queued','publishing','published') AND scheduled_at > ?")
    .all(now - 86400e3).map((r) => r.t);
  const out = [];
  const day0 = new Date(); day0.setHours(0, 0, 0, 0);
  for (let d = 0; d < 400 && out.length < n; d++) {
    const date = new Date(day0); date.setDate(day0.getDate() + d);
    const dow = date.getDay();
    for (const s of (dow === 0 || dow === 6) ? we : wd) {
      const t = new Date(date); const m = toMin(s); t.setHours(Math.floor(m / 60), m % 60, 0, 0);
      const ts = t.getTime();
      if (ts < now + 60e3) continue;
      if ([...taken, ...out].some((x) => Math.abs(x - ts) < 20 * 60e3)) continue;
      out.push(ts);
      if (out.length >= n) break;
    }
  }
  return out;
}

// ---------- идеи: поиск залетевших постов + переделка под автора ----------
db.exec(`
CREATE TABLE IF NOT EXISTS ideas(
  id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL, threads_id TEXT UNIQUE, keyword TEXT,
  text TEXT NOT NULL, username TEXT, permalink TEXT, ts INTEGER, rank INTEGER,
  status TEXT NOT NULL DEFAULT 'new', created_at INTEGER NOT NULL
);
`);
DEFAULTS.keywords = JSON.stringify(['IT', 'вайб-кодинг', 'вайб-код', 'маркетинг', 'недвижимость', 'приложение для недвижимости', 'приложение для бизнеса', 'малый бизнес', 'автоматизация бизнеса', 'нейросети для бизнеса']);
DEFAULTS.gap_weekday = JSON.stringify(['11:00', '16:00', '22:00']);
DEFAULTS.gap_weekend = JSON.stringify(['12:00', '17:00', '22:00']);
const getKeywords = () => { try { return JSON.parse(get('keywords')).filter(Boolean); } catch { return []; } };

let searchBusy = false;
async function searchTick(force) {
  if (searchBusy || !get('token')) return;
  if (!force && Date.now() - Number(get('search_at') || 0) < 6 * 3600e3) return;
  searchBusy = true;
  db.prepare("DELETE FROM ideas WHERE source='search' AND status!='used' AND created_at < ?").run(Date.now() - 90 * 86400e3);
  const ins = db.prepare(`INSERT INTO ideas(source,threads_id,keyword,text,username,permalink,ts,rank,created_at) VALUES('search',?,?,?,?,?,?,?,?)
    ON CONFLICT(threads_id) DO UPDATE SET rank=MIN(ideas.rank, excluded.rank)`);
  let found = 0, ownOnly = 0;
  set('search_progress', JSON.stringify({ done: 0, total: getKeywords().length, kw: '' })); broadcast();
  try {
    let n = 0;
    for (const kw of getKeywords()) {
      set('search_progress', JSON.stringify({ done: n++, total: getKeywords().length, kw })); broadcast();
      const j = await th('GET', 'keyword_search', { q: kw, search_type: 'TOP', fields: 'id,text,media_type,permalink,timestamp,username', limit: '25' });
      (j.data || []).forEach((p, i) => {
        if (p.username === get('username')) { ownOnly++; return; }
        if (!p.text) return;
        ins.run(p.id, kw, p.text, p.username || null, p.permalink || null, Date.parse(p.timestamp) || null, i + 1, Date.now());
        found++;
      });
      await sleep(800);
    }
    set('search_at', Date.now());
    set('search_error', !found && ownOnly ? 'Meta пока показывает в поиске только ваши собственные посты — это «стандартный доступ». Чтобы видеть чужие посты, приложению нужна проверка Meta (Advanced Access для threads_keyword_search). Пока пользуйтесь «Моими хитами» и ручным добавлением.' : '');
    log('ok', `Идеи: поиск по ${getKeywords().length} словам, найдено чужих постов: ${found}${!found && ownOnly ? ' (Meta отдаёт только ваши посты — нужен Advanced Access)' : ''}`);
  } catch (e) {
    set('search_at', Date.now());
    const msg = e.code === 10 ? 'Threads не дал доступ к поиску. Добавьте в приложении Meta разрешения threads_keyword_search и threads_profile_discovery и перевыпустите токен.' : e.message;
    if (get('search_error') !== msg) log('warn', `Идеи: ${msg}`);
    set('search_error', msg);
  } finally { searchBusy = false; set('search_progress', ''); broadcast(); }
}

// Профиль автора для переделки — только то, что он сам рассказывал о себе.
const AUTHOR_PROFILE = `Автор — Эмиль, Астана, Казахстан. Пишет в Threads от первого лица, по-русски.
Чем занимается: делает для бизнеса CRM, приложения для сотрудников, интеграции с Битрикс24 — с помощью ИИ (Claude Code), без диплома программиста. Клиенты: застройщики, доставка воды, сервисы, автосервисы.
Факты, которые можно использовать: в 34 года начал с нуля учить сайты и Битрикс; первый заказ в августе 2020 — 200 тысяч тенге; цены от 150 тысяч до 5 миллионов тенге; дочке 8 лет, он единственный, кто зарабатывает в семье; работает из дома; до IT продавал конфеты, работал массажистом, два года на СТО в Новосибирске, в продажах; по образованию финансы и право; боится, что ИИ заменит и его; код проверяет знакомый программист; цель — 3 миллиона тенге в месяц и своя команда к концу 2027.`;

const STYLE_RULES = `Правила стиля (из разбора аккаунта, соблюдать строго):
- Первая строка понятна без контекста: по ней ясно, о чём пост, его можно переслать без пояснений.
- Одна мысль, одна сцена. Короткие фразы; если фразу трудно прочитать вслух — дели точкой.
- Не отвечай за читателя: никаких «вот именно», «полюбому не знаете», готовых выводов в конце.
- Вопрос в конце — только настоящий, на который автору интересен ответ. Можно без вопроса.
- Разговорный тон, своё отношение называть прямо. Без эмодзи-гирлянд, без хэштегов, без канцелярита.
- Не больше 450 символов.
- НИЧЕГО не выдумывать. Любое утверждение о том, что автор делал, говорил, слышал, видел, как часто что-то происходит, что ответили клиенты или родные, — только если это прямо есть в профиле.
  Если такой детали в профиле нет, НЕ пиши её от себя: поставь на её место «⚠️ [что нужно дописать: подсказка]».
  Чужая прямая речь (клиент сказал, мама думает…) — всегда ⚠️, если её нет в профиле.
  Мнение, вопрос к читателю и общеизвестные вещи писать можно.
- needs_detail=true тогда и только тогда, когда в тексте есть ⚠️. Лучше один честный вариант без деталей, чем красивый с выдумкой.`;

let anthropicClient = null, anthropicKeyUsed = '';
async function getAnthropic() {
  const key = get('anthropic_key');
  if (!key) throw bad('Добавьте ключ Claude API в Настройках, чтобы переделывать посты');
  if (anthropicClient && anthropicKeyUsed === key) return anthropicClient;
  let Anthropic;
  try { ({ default: Anthropic } = await import('@anthropic-ai/sdk')); }
  catch { throw bad('Не установлен модуль @anthropic-ai/sdk (npm install в папке программы)'); }
  anthropicClient = new Anthropic({ apiKey: key, maxRetries: 2, timeout: 120000 });
  anthropicKeyUsed = key;
  return anthropicClient;
}

const VARIANTS_SCHEMA = {
  type: 'object',
  properties: {
    variants: {
      type: 'array',
      items: {
        type: 'object',
        properties: {
          angle: { type: 'string', description: 'В 3–6 словах: какой приём взят из исходника и как применён' },
          text: { type: 'string', description: 'Готовый текст поста' },
          needs_detail: { type: 'boolean', description: 'true, если в тексте есть ⚠️ и автору нужно дописать реальную деталь' },
        },
        required: ['angle', 'text', 'needs_detail'],
        additionalProperties: false,
      },
    },
  },
  required: ['variants'],
  additionalProperties: false,
};

async function rewriteForAuthor(source, note) {
  const client = await getAnthropic();
  const bio = get('author_profile');
  const system = `Ты помогаешь автору Threads писать свои посты по мотивам чужих постов, которые хорошо зашли.
Бери у исходника ФОРМАТ, а не текст: крючок первой строки, тип вопроса, структуру, эмоцию. Содержание — из жизни и работы автора.
Не пересказывай исходник и не копируй из него больше трёх слов подряд. Не упоминай исходник и его автора.

${bio ? `Биография автора и его правила — единственный источник фактов. Соблюдай разделы «Правила для текстов» и «Чего нельзя» строго:\n<biography>\n${bio}\n</biography>` : AUTHOR_PROFILE}

${STYLE_RULES}

Сделай 3 варианта с разными заходами.`;
  const user = `Пост, который хорошо зашёл:\n<source>\n${source.slice(0, 3000)}\n</source>${note ? `\n\nПожелание автора: ${note.slice(0, 500)}` : ''}`;
  let resp;
  try {
    resp = await client.beta.messages.create({
      model: 'claude-opus-5-5',
      max_tokens: 16000,
      betas: ['server-side-fallback-2026-07-01'],
      fallbacks: 'default',
      output_config: { effort: 'medium', format: { type: 'json_schema', schema: VARIANTS_SCHEMA } },
      system,
      messages: [{ role: 'user', content: user }],
    });
  } catch (e) {
    if (e?.status === 401) throw bad('Claude API не принял ключ — проверьте его в Настройках');
    if (e?.status === 429) throw bad('Claude API: слишком много запросов, попробуйте через минуту');
    if (e?.status === 400 && /credit|balance|billing/i.test(e.message)) throw bad('На счёте Claude API закончились деньги (console.anthropic.com → Billing)');
    throw bad(`Claude API: ${e?.message || e}`);
  }
  if (resp.stop_reason === 'refusal') throw bad('Claude отказался переделывать этот пост — попробуйте другой');
  const txt = resp.content.filter((b) => b.type === 'text').map((b) => b.text).join('');
  let parsed;
  try { parsed = JSON.parse(txt); } catch { throw bad('Claude вернул непонятный ответ, попробуйте ещё раз'); }
  const variants = (parsed.variants || []).filter((v) => v.text).map((v) => ({ ...v, needs_detail: v.text.includes('⚠️'), len: [...v.text].length }));
  log('info', `Идеи: Claude сделал вариантов: ${variants.length} (токенов ${resp.usage?.input_tokens ?? '?'} → ${resp.usage?.output_tokens ?? '?'})`);
  return variants;
}

function nextGapTime(extraTaken = []) {
  const parse = (k) => { try { return JSON.parse(get(k)); } catch { return []; } };
  const wd = parse('gap_weekday'), we = parse('gap_weekend');
  const taken = [...extraTaken, ...db.prepare("SELECT scheduled_at t FROM posts WHERE platform='threads' AND status IN ('queued','publishing','published') AND scheduled_at > ?").all(Date.now() - 3600e3).map((r) => r.t)];
  const d0 = new Date(); d0.setHours(0, 0, 0, 0);
  for (let d = 0; d < 60; d++) {
    const day = new Date(d0); day.setDate(d0.getDate() + d);
    for (const s of (day.getDay() % 6 === 0 ? we : wd)) {
      const [h, m] = s.split(':').map(Number); const t = new Date(day); t.setHours(h, m, 0, 0);
      if (+t < Date.now() + 5 * 60e3 || taken.some((x) => Math.abs(x - +t) < 30 * 60e3)) continue;
      return +t;
    }
  }
  return null;
}

// ---------- вход через Threads (OAuth) — токен со всеми нужными правами ----------
const OAUTH_SCOPES = ['threads_basic', 'threads_content_publish', 'threads_manage_insights', 'threads_read_replies', 'threads_manage_replies', 'threads_keyword_search', 'threads_profile_discovery'];
const oauthStates = new Map();
function publicBase(req) {
  const host = req.headers.host || '';
  return /^(127\.0\.0\.1|localhost)(:|$)/.test(host) ? `http://${host}` : `https://${host}`;
}
function redirectHtml(res, to) { res.writeHead(303, { Location: to }); res.end(); }
async function handleOAuth(req, res, url) {
  if (url.pathname === '/oauth/start') {
    const appId = get('app_id');
    if (!appId || !get('app_secret')) return redirectHtml(res, '/?oauth=nokeys');
    const state = crypto.randomBytes(16).toString('hex');
    oauthStates.set(state, Date.now());
    for (const [k, t] of oauthStates) if (Date.now() - t > 15 * 60e3) oauthStates.delete(k);
    const u = new URL('https://www.threads.com/oauth/authorize');
    u.searchParams.set('client_id', appId);
    u.searchParams.set('redirect_uri', `${publicBase(req)}/oauth/callback`);
    u.searchParams.set('scope', OAUTH_SCOPES.join(','));
    u.searchParams.set('response_type', 'code');
    u.searchParams.set('state', state);
    return redirectHtml(res, u.toString());
  }
  // /oauth/callback
  const state = url.searchParams.get('state'), code = url.searchParams.get('code');
  if (url.searchParams.get('error')) { log('warn', `Вход через Threads отменён: ${url.searchParams.get('error_description') || url.searchParams.get('error')}`); return redirectHtml(res, '/?oauth=cancel'); }
  if (!state || !oauthStates.has(state) || !code) return redirectHtml(res, '/?oauth=badstate');
  oauthStates.delete(state);
  try {
    const short = await call(`${API}/oauth/access_token`, 'POST', {
      client_id: get('app_id'), client_secret: get('app_secret'), grant_type: 'authorization_code',
      redirect_uri: `${publicBase(req)}/oauth/callback`, code: code.replace(/#_$/, ''),
    });
    const long = await call(`${API}/access_token`, 'GET', { grant_type: 'th_exchange_token', client_secret: get('app_secret'), access_token: short.access_token });
    set('token', long.access_token);
    set('token_refreshed_at', Date.now());
    set('token_expires_at', Date.now() + (long.expires_in || 60 * 86400) * 1000);
    const me = await fetchProfile();
    // Защита от входа «не тем» аккаунтом (у каждой копии постера свой аккаунт)
    const expect = (process.env.EXPECT_USERNAME || '').replace(/^@/, '').toLowerCase();
    if (expect && String(me.username || '').toLowerCase() !== expect) {
      for (const k of ['token', 'user_id', 'username', 'token_refreshed_at', 'token_expires_at']) set(k, '');
      log('warn', `Вход отклонён: вошли как @${me.username}, а эта панель для @${expect}`);
      return redirectHtml(res, `/?oauth=fail&msg=${encodeURIComponent(`Вы вошли как @${me.username}. Эта панель для @${expect}: выйдите из @${me.username} в Instagram/Threads в этом браузере (или откройте окно инкогнито) и войдите снова.`)}`);
    }
    set('search_error', ''); set('search_at', 0);
    log('ok', `Вход через Threads: подключён @${me.username}, токен на 60 дней со всеми правами`);
    setTimeout(() => { statsTick(); searchTick(true); }, 1500);
    return redirectHtml(res, '/?oauth=ok');
  } catch (e) {
    log('error', `Вход через Threads не удался: ${e.message}`);
    return redirectHtml(res, `/?oauth=fail&msg=${encodeURIComponent(e.message.slice(0, 200))}`);
  }
}

// ---------- публичные страницы для Meta: политика, удаление данных, колбэки ----------
const LEGAL_CSS = `body{margin:0;background:#f6f5f2;color:#111;font:16px/1.6 -apple-system,system-ui,sans-serif}@media(prefers-color-scheme:dark){body{background:#0e0e0f;color:#eee}a{color:#9bb8ff}}main{max-width:760px;margin:0 auto;padding:32px 20px 60px}h1{font-size:28px;letter-spacing:-.02em}h2{font-size:19px;margin-top:28px}hr{border:0;border-top:1px solid #ccc5;margin:36px 0}.m{color:#888;font-size:14px}`;
function legalPage(title, body) {
  return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${title}</title><style>${LEGAL_CSS}</style></head><body><main>${body}</main></body></html>`;
}
const contactLine = () => { const c = get('contact_email'); return c ? `<a href="mailto:${c.replace(/[<>"]/g, '')}">${c.replace(/[<>"]/g, '')}</a>` : 'the contact form on the developer page'; };
function privacyHtml(base) {
  return legalPage('Threads Poster — Privacy Policy', `
<h1>Threads Poster — Privacy Policy</h1>
<p class="m">Last updated: ${new Date().toISOString().slice(0, 10)}</p>
<p>Threads Poster is a private scheduling and analytics tool operated by its owner for their own Threads account (@${get('username') || 'owner'}). It is not offered to the public.</p>
<h2>What data we access</h2>
<ul>
<li><b>Your Threads profile</b> (ID, username) — to show which account is connected.</li>
<li><b>Your own posts and their insights</b> (views, likes, replies, reposts, quotes, shares) and profile insights (views, follower count) — to show statistics and the best time to post.</li>
<li><b>Replies to your posts</b> — to show what your audience asks about.</li>
<li><b>Public posts returned by keyword search</b> (text, username, link, timestamp) — to show popular topics as inspiration for your own original posts.</li>
<li><b>Texts you write and schedule</b> — to publish them at the chosen time.</li>
</ul>
<h2>How we use it</h2>
<p>Only to schedule and publish your posts, show your statistics, and help you write your own posts. Public posts found by search are shown only to the account owner, are never republished, and are used only as topic inspiration. When the owner asks the AI writing assistant (Anthropic Claude API) to draft a post, the selected text is sent to Anthropic to generate drafts; Anthropic does not use API data to train models.</p>
<h2>Storage and security</h2>
<p>Data is stored in a database on a private server, protected by a password and HTTPS. Access tokens are never shown in the interface. We do not sell, share or transfer data to third parties, and we do not use it for advertising.</p>
<h2>Retention</h2>
<p>Statistics and posts are kept while the account is connected. Public posts found by search are kept for up to 90 days.</p>
<h2>Deleting your data</h2>
<p>Remove the app in Threads (Settings → Account → Website permissions → Active → Threads Poster → Remove) — all data related to your account is deleted automatically. See <a href="${base}/data-deletion">Data deletion instructions</a>. You can also request deletion via ${contactLine()}.</p>
<h2>Contact</h2><p>${contactLine()}</p>
<hr>
<h1>Политика конфиденциальности (кратко)</h1>
<p>Threads Poster — личный инструмент владельца аккаунта @${get('username') || 'owner'} для планирования постов и статистики. Используются: профиль, ваши посты и их статистика, ответы на ваши посты, публичные посты из поиска (только как идеи для собственных постов, не перепубликуются). Данные хранятся на закрытом сервере, третьим лицам не передаются. Удаление: отключите приложение в настройках Threads — данные удалятся автоматически.</p>`);
}
function deletionHtml(base) {
  return legalPage('Threads Poster — Data Deletion', `
<h1>Data deletion instructions</h1>
<p>To delete all data Threads Poster has about your account:</p>
<ol>
<li>Open Threads → <b>Settings</b> → <b>Account</b> → <b>Website permissions</b>.</li>
<li>Open <b>Active</b>, choose <b>Threads Poster</b> and tap <b>Remove</b>.</li>
<li>Threads notifies our server and all data linked to your account (access token, profile, statistics, stored posts) is deleted automatically. You will receive a confirmation code.</li>
</ol>
<p>Alternatively, request deletion via ${contactLine()} — it will be completed within 7 days.</p>
<hr>
<h1>Как удалить свои данные</h1>
<p>Threads → Настройки → Аккаунт → Разрешения для сайтов → Активные → Threads Poster → Удалить. Все данные, связанные с аккаунтом, удаляются автоматически.</p>`);
}
function parseSignedRequest(sr) {
  const secret = get('app_secret');
  if (!sr || !secret) return null;
  const [sig, payload] = String(sr).split('.');
  if (!sig || !payload) return null;
  const expected = crypto.createHmac('sha256', secret).update(payload).digest('base64url');
  const a = Buffer.from(sig), b = Buffer.from(expected);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
  try { return JSON.parse(Buffer.from(payload, 'base64url').toString('utf8')); } catch { return null; }
}
function wipeAccountData(reason) {
  for (const k of ['token', 'username', 'user_id', 'token_expires_at', 'token_refreshed_at', 'th_backfilled']) set(k, k.startsWith('token_') ? '0' : '');
  set('dry_run', '1');
  db.exec("DELETE FROM th_posts; DELETE FROM profile_daily; DELETE FROM ideas WHERE source='search';");
  log('warn', `Данные аккаунта удалены по запросу Threads (${reason}). Включён тестовый режим.`);
}
async function handleMetaPublic(req, res, url) {
  const base = publicBase(req);
  const html = (code, body) => { res.writeHead(code, { 'Content-Type': 'text/html; charset=utf-8' }); res.end(body); };
  if (url.pathname === '/privacy') return html(200, privacyHtml(base));
  if (url.pathname === '/data-deletion') return html(200, deletionHtml(base));
  if (url.pathname === '/deletion-status') {
    const c = String(url.searchParams.get('code') || '').replace(/[^a-f0-9]/g, '').slice(0, 32);
    return html(200, legalPage('Deletion status', `<h1>Deletion status</h1><p>Request <b>${c || '—'}</b>: data deleted.</p><p>Запрос <b>${c || '—'}</b>: данные удалены.</p>`));
  }
  // POST /meta/uninstall, /meta/delete — Meta присылает signed_request
  let body = '';
  for await (const ch of req) { body += ch; if (body.length > 16384) break; }
  const sr = new URLSearchParams(body).get('signed_request');
  const data = parseSignedRequest(sr);
  if (!data) { res.writeHead(400); return res.end('bad signed_request'); }
  const mine = String(data.user_id || '') === String(get('user_id') || '');
  if (url.pathname === '/meta/uninstall') {
    if (mine) wipeAccountData('приложение удалено в Threads');
    res.writeHead(200); return res.end('ok');
  }
  const code = crypto.randomBytes(8).toString('hex');
  if (mine) wipeAccountData('запрос на удаление данных');
  return json(res, 200, { url: `${base}/deletion-status?code=${code}`, confirmation_code: code });
}

// ---------- Instagram Reels (в т.ч. пробные) ----------
for (const sql of [
  "ALTER TABLE posts ADD COLUMN platform TEXT NOT NULL DEFAULT 'threads'",
  'ALTER TABLE posts ADD COLUMN media_file TEXT', 'ALTER TABLE posts ADD COLUMN trial TEXT',
  'ALTER TABLE posts ADD COLUMN ig_container TEXT', 'ALTER TABLE posts ADD COLUMN ig_media_id TEXT',
  'ALTER TABLE posts ADD COLUMN m_views INTEGER', 'ALTER TABLE posts ADD COLUMN m_reach INTEGER', 'ALTER TABLE posts ADD COLUMN m_likes INTEGER',
  'ALTER TABLE posts ADD COLUMN m_comments INTEGER', 'ALTER TABLE posts ADD COLUMN m_saved INTEGER', 'ALTER TABLE posts ADD COLUMN m_shares INTEGER',
  'ALTER TABLE posts ADD COLUMN m_at INTEGER', 'ALTER TABLE posts ADD COLUMN processing_since INTEGER',
]) { try { db.exec(sql); } catch {} }
const MEDIA_DIR = path.join(DATA_DIR, 'media');
fs.mkdirSync(MEDIA_DIR, { recursive: true });
const IG_API = 'https://graph.instagram.com/v23.0';
const IG_CAPTION_MAX = 2200;
DEFAULTS.reel_slots = JSON.stringify(['12:30', '19:00']);

const igCall = (method, p, params = {}) => call(`${igBase()}/${p}`, method, { ...params, access_token: get('ig_token') });

async function igRefreshIfNeeded() {
  if (!get('ig_token')) return;
  if (get('ig_api') === FB_API) return fbRefreshIfNeeded();
  const refreshed = Number(get('ig_token_refreshed_at') || 0);
  if (Date.now() - refreshed < 10 * 86400e3 || Date.now() - refreshed < 86400e3) return;
  try {
    const j = await call('https://graph.instagram.com/refresh_access_token', 'GET', { grant_type: 'ig_refresh_token', access_token: get('ig_token') });
    set('ig_token', j.access_token); set('ig_token_refreshed_at', Date.now());
    if (j.expires_in) set('ig_token_expires_at', Date.now() + j.expires_in * 1000);
    log('ok', 'Токен Instagram продлён на 60 дней');
  } catch (e) { set('ig_token_refreshed_at', Date.now() - 9 * 86400e3); log('error', `Не удалось продлить токен Instagram: ${e.message}`); }
}

function mediaUrl(file) { return `${get('public_base') || ''}/media/${file}`; }
function deleteMedia(file) {
  for (const f of String(file || '').split(',').map((x) => x.trim())) {
    if (/^[a-f0-9]{32}\.(mp4|jpg|png)$/.test(f)) fs.rm(path.join(MEDIA_DIR, f), { force: true }, () => {});
  }
}

const reelUpd = {
  processing: db.prepare("UPDATE posts SET status='processing', ig_container=?, processing_since=?, error=NULL WHERE id=?"),
  done: db.prepare("UPDATE posts SET status='published', ig_media_id=?, permalink=?, simulated=?, published_at=?, error=NULL WHERE id=?"),
  fail: db.prepare("UPDATE posts SET status='failed', attempts=attempts+1, error=?, ig_container=NULL WHERE id=?"),
  retry: db.prepare("UPDATE posts SET status='queued', attempts=attempts+1, error=?, ig_container=NULL, scheduled_at=? WHERE id=?"),
};
let reelBusy = false, warnedNoIg = false;
async function reelTick() {
  if (reelBusy) return;
  reelBusy = true;
  try {
    await igRefreshIfNeeded();
    const dry = get('dry_run') === '1';
    // 1) ролики, которые Instagram обрабатывает
    for (const p of db.prepare("SELECT * FROM posts WHERE platform='ig_reel' AND status='processing'").all()) {
      try {
        const st = await igCall('GET', p.ig_container, { fields: 'status_code,status' });
        if (st.status_code === 'FINISHED') {
          const pub = await igCall('POST', `${get('ig_user_id')}/media_publish`, { creation_id: p.ig_container });
          let permalink = null;
          try { permalink = (await igCall('GET', pub.id, { fields: 'permalink' })).permalink || null; } catch {}
          reelUpd.done.run(pub.id, permalink, 0, Date.now(), p.id);
          deleteMedia(p.media_file);
          log('ok', `Reels #${p.id} опубликован в Instagram${p.trial ? ' как пробный' : ''}`, p.id);
          notify('Опубликовано в Instagram', p.text);
        } else if (st.status_code === 'ERROR' || st.status_code === 'EXPIRED') {
          reelUpd.fail.run(`Instagram не смог обработать видео: ${st.status || st.status_code}`, p.id);
          log('error', `Reels #${p.id}: Instagram не смог обработать видео (${st.status || st.status_code})`, p.id);
        } else if (Date.now() - (p.processing_since || 0) > 30 * 60e3) {
          reelUpd.fail.run('Instagram обрабатывал видео дольше 30 минут', p.id);
          log('error', `Reels #${p.id}: обработка дольше 30 минут — остановлено`, p.id);
        }
      } catch (e) {
        if (p.attempts < 2) { reelUpd.retry.run(e.message, Date.now() + 5 * 60e3, p.id); log('warn', `Reels #${p.id}: ${e.message}. Повтор через 5 минут`, p.id); }
        else { reelUpd.fail.run(e.message, p.id); log('error', `Reels #${p.id} не опубликован: ${e.message}`, p.id); }
      }
    }
    // 2) ролики, которым пора выходить
    const p = db.prepare("SELECT * FROM posts WHERE platform='ig_reel' AND status='queued' AND scheduled_at<=? ORDER BY scheduled_at, id LIMIT 1").get(Date.now());
    if (!p) return;
    if (!dry && !get('ig_token')) {
      if (!warnedNoIg) log('warn', 'Reels ждут: Instagram не подключён (Настройки → Войти через Instagram).');
      warnedNoIg = true; return;
    }
    warnedNoIg = false;
    if (!p.media_file || !fs.existsSync(path.join(MEDIA_DIR, p.media_file))) { reelUpd.fail.run('Файл видео не найден на сервере', p.id); log('error', `Reels #${p.id}: файл видео пропал`, p.id); return; }
    if (dry) {
      log('info', `Reels #${p.id}: тестовый прогон — загрузка, обработка, публикация…`, p.id);
      await sleep(2500);
      reelUpd.done.run(null, null, 1, Date.now(), p.id);
      log('ok', `Reels #${p.id} «опубликован» в тестовом режиме${p.trial ? ' (пробный)' : ''}`, p.id);
      notify('Instagram · тест', p.text);
      return;
    }
    log('info', `Reels #${p.id}: отправляю видео в Instagram${p.trial ? ' как пробный' : ''}…`, p.id);
    const params = { media_type: 'REELS', video_url: mediaUrl(p.media_file), caption: p.text };
    if (p.trial) params.trial_params = JSON.stringify({ graduation_strategy: p.trial });
    try {
      const c = await igCall('POST', `${get('ig_user_id')}/media`, params);
      reelUpd.processing.run(c.id, Date.now(), p.id);
      log('info', `Reels #${p.id}: Instagram обрабатывает видео (обычно 1–3 минуты)…`, p.id);
    } catch (e) {
      if (p.attempts < 2) { reelUpd.retry.run(e.message, Date.now() + 5 * 60e3, p.id); log('warn', `Reels #${p.id}: ${e.message}. Повтор через 5 минут`, p.id); }
      else { reelUpd.fail.run(e.message, p.id); log('error', `Reels #${p.id} не опубликован: ${e.message}`, p.id); }
    }
  } catch (e) {
    log('error', `Reels: ${e.message}`);
  } finally { reelBusy = false; broadcast(); }
}

// статистика роликов: первую неделю раз в час, потом раз в сутки (до 60 дней)
async function reelStatsTick() {
  if (!get('ig_token')) return;
  const now = Date.now();
  const due = db.prepare(`SELECT id, ig_media_id FROM posts WHERE platform='ig_reel' AND status='published' AND ig_media_id IS NOT NULL AND published_at > ?
    AND (m_at IS NULL OR (published_at > ? AND m_at < ?) OR m_at < ?) LIMIT 30`).all(now - 60 * 86400e3, now - 7 * 86400e3, now - 3600e3, now - 86400e3);
  for (const r of due) {
    try {
      const j = await igCall('GET', `${r.ig_media_id}/insights`, { metric: 'views,reach,likes,comments,saved,shares' });
      const v = {}; for (const m of j.data || []) v[m.name] = m.values?.[0]?.value ?? m.total_value?.value ?? 0;
      db.prepare('UPDATE posts SET m_views=?,m_reach=?,m_likes=?,m_comments=?,m_saved=?,m_shares=?,m_at=? WHERE id=?')
        .run(v.views ?? null, v.reach ?? null, v.likes ?? null, v.comments ?? null, v.saved ?? null, v.shares ?? null, now, r.id);
    } catch { db.prepare('UPDATE posts SET m_at=? WHERE id=?').run(now, r.id); }
    await sleep(300);
  }
  if (due.length) broadcast();
}

// уборка: файлы видео, на которые больше не ссылается ни один невышедший ролик (старше 2 дней)
function cleanupMedia() {
  const keep = new Set(db.prepare("SELECT media_file f FROM posts WHERE media_file IS NOT NULL AND status IN ('queued','publishing','processing','failed','missed')").all().flatMap((r) => String(r.f).split(',')));
  for (const f of fs.readdirSync(MEDIA_DIR)) {
    if (keep.has(f)) continue;
    try { const st = fs.statSync(path.join(MEDIA_DIR, f)); if (Date.now() - st.mtimeMs > 2 * 86400e3) fs.rmSync(path.join(MEDIA_DIR, f), { force: true }); } catch {}
  }
}

// приём видео потоком (без JSON): POST /api/reels/upload, тело = mp4
async function handleUpload(req, res) {
  const max = 1024 * 1024 * 1024;
  const declared = Number(req.headers['content-length'] || 0);
  if (declared > max) return json(res, 413, { error: 'Видео больше 1 ГБ' });
  const name = crypto.randomBytes(16).toString('hex') + '.mp4';
  const file = path.join(MEDIA_DIR, name);
  const out = fs.createWriteStream(file);
  let size = 0, head = null, aborted = false;
  req.on('data', (c) => {
    if (!head) head = c.subarray(0, 12);
    size += c.length;
    if (size > max && !aborted) { aborted = true; req.unpipe(out); out.destroy(); fs.rm(file, { force: true }, () => {}); json(res, 413, { error: 'Видео больше 1 ГБ' }); req.destroy(); }
  });
  req.pipe(out);
  out.on('finish', () => {
    if (aborted) return;
    // mp4/mov начинается с ....ftyp
    if (!head || head.subarray(4, 8).toString('latin1') !== 'ftyp') { fs.rm(file, { force: true }, () => {}); return json(res, 400, { error: 'Это не видео mp4/mov' }); }
    json(res, 200, { ok: true, file: name, size });
  });
  out.on('error', (e) => { if (!aborted) json(res, 500, { error: e.message }); });
}

// приём картинки: POST /api/images/upload, тело = jpg/png (до 8 МБ)
function handleImageUpload(req, res) {
  set('public_base', publicBase(req)); // Threads скачивает картинку по этому адресу
  const max = 8 * 1024 * 1024;
  if (Number(req.headers['content-length'] || 0) > max) return json(res, 413, { error: 'Картинка больше 8 МБ' });
  const chunks = []; let size = 0, aborted = false;
  req.on('data', (c) => {
    size += c.length;
    if (size > max && !aborted) { aborted = true; json(res, 413, { error: 'Картинка больше 8 МБ' }); req.destroy(); return; }
    chunks.push(c);
  });
  req.on('end', () => {
    if (aborted) return;
    const buf = Buffer.concat(chunks);
    let ext = null;
    if (buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) ext = 'jpg';
    else if (buf.subarray(0, 8).equals(Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]))) ext = 'png';
    if (!ext) return json(res, 400, { error: 'Нужна картинка JPG или PNG' });
    const name = crypto.randomBytes(16).toString('hex') + '.' + ext;
    fs.writeFile(path.join(MEDIA_DIR, name), buf, (e) => e ? json(res, 500, { error: e.message }) : json(res, 200, { ok: true, file: name, size }));
  });
}

function serveMedia(req, res, url) {
  const name = url.pathname.slice('/media/'.length);
  if (!/^[a-f0-9]{32}\.(mp4|jpg|png)$/.test(name)) { res.writeHead(404); return res.end(); }
  const file = path.join(MEDIA_DIR, name);
  let st; try { st = fs.statSync(file); } catch { res.writeHead(404); return res.end(); }
  if (!name.endsWith('.mp4')) {
    res.writeHead(200, { 'Content-Type': name.endsWith('.png') ? 'image/png' : 'image/jpeg', 'Content-Length': st.size, 'Cache-Control': 'public, max-age=86400' });
    if (req.method === 'HEAD') return res.end();
    return fs.createReadStream(file).pipe(res);
  }
  const range = req.headers.range && req.headers.range.match(/bytes=(\d*)-(\d*)/);
  if (range) {
    const start = range[1] ? Number(range[1]) : 0, end = range[2] ? Math.min(Number(range[2]), st.size - 1) : st.size - 1;
    if (start >= st.size || start > end) { res.writeHead(416, { 'Content-Range': `bytes */${st.size}` }); return res.end(); }
    res.writeHead(206, { 'Content-Type': 'video/mp4', 'Content-Length': end - start + 1, 'Content-Range': `bytes ${start}-${end}/${st.size}`, 'Accept-Ranges': 'bytes' });
    return fs.createReadStream(file, { start, end }).pipe(res);
  }
  res.writeHead(200, { 'Content-Type': 'video/mp4', 'Content-Length': st.size, 'Accept-Ranges': 'bytes' });
  fs.createReadStream(file).pipe(res);
}

function nextReelSlot(extra = []) {
  let slots; try { slots = JSON.parse(get('reel_slots')); } catch { slots = []; }
  const taken = [...extra, ...db.prepare("SELECT scheduled_at t FROM posts WHERE platform='ig_reel' AND status IN ('queued','processing','published') AND scheduled_at > ?").all(Date.now() - 3600e3).map((r) => r.t)];
  const d0 = new Date(); d0.setHours(0, 0, 0, 0);
  for (let d = 0; d < 120; d++) for (const s of slots) {
    const [h, m] = s.split(':').map(Number); const t = new Date(d0); t.setDate(d0.getDate() + d); t.setHours(h, m, 0, 0);
    if (+t < Date.now() + 5 * 60e3 || taken.some((x) => Math.abs(x - +t) < 60 * 60e3)) continue;
    return +t;
  }
  return null;
}

// вход через Instagram
async function handleIgOAuth(req, res, url) {
  const base = publicBase(req);
  if (url.pathname === '/oauth/ig/start') {
    if (!get('ig_app_id') || !get('ig_app_secret')) return redirectHtml(res, '/?oauth=nokeys');
    const state = crypto.randomBytes(16).toString('hex'); oauthStates.set(state, Date.now());
    const u = new URL('https://www.instagram.com/oauth/authorize');
    u.searchParams.set('client_id', get('ig_app_id'));
    u.searchParams.set('redirect_uri', `${base}/oauth/ig/callback`);
    u.searchParams.set('response_type', 'code');
    u.searchParams.set('scope', 'instagram_business_basic,instagram_business_content_publish,instagram_business_manage_insights');
    u.searchParams.set('state', state);
    return redirectHtml(res, u.toString());
  }
  const state = url.searchParams.get('state'), code = url.searchParams.get('code');
  if (url.searchParams.get('error')) { log('warn', `Вход через Instagram отменён: ${url.searchParams.get('error_description') || url.searchParams.get('error')}`); return redirectHtml(res, '/?oauth=cancel'); }
  if (!state || !oauthStates.has(state) || !code) return redirectHtml(res, '/?oauth=badstate');
  oauthStates.delete(state);
  try {
    const short = await call('https://api.instagram.com/oauth/access_token', 'POST', {
      client_id: get('ig_app_id'), client_secret: get('ig_app_secret'), grant_type: 'authorization_code',
      redirect_uri: `${base}/oauth/ig/callback`, code: code.replace(/#_$/, ''),
    });
    const long = await call('https://graph.instagram.com/access_token', 'GET', { grant_type: 'ig_exchange_token', client_secret: get('ig_app_secret'), access_token: short.access_token });
    set('ig_token', long.access_token); set('ig_api', IG_API); set('ig_token_refreshed_at', Date.now());
    set('ig_token_expires_at', Date.now() + (long.expires_in || 60 * 86400) * 1000);
    const me = await igCall('GET', 'me', { fields: 'user_id,username,account_type' });
    set('ig_user_id', me.user_id || me.id); set('ig_username', me.username || '');
    set('public_base', base);
    log('ok', `Вход через Instagram: подключён @${me.username}${me.account_type ? ` (${me.account_type})` : ''}`);
    return redirectHtml(res, '/?oauth=igok');
  } catch (e) {
    log('error', `Вход через Instagram не удался: ${e.message}`);
    return redirectHtml(res, `/?oauth=fail&msg=${encodeURIComponent(e.message.slice(0, 200))}`);
  }
}

// ---------- Instagram через «единый вход» Meta (Facebook Login for Business + конфигурация) ----------
const FB_API = 'https://graph.facebook.com/v23.0';
DEFAULTS.fb_config_id = '1148790224277085';
const igBase = () => get('ig_api') || IG_API;

async function fbRefreshIfNeeded() {
  if (get('ig_api') !== FB_API || !get('ig_token')) return;
  if (Date.now() - Number(get('ig_token_refreshed_at') || 0) < 10 * 86400e3) return;
  try {
    const j = await call(`${FB_API}/oauth/access_token`, 'GET', { grant_type: 'fb_exchange_token', client_id: get('fb_app_id'), client_secret: get('fb_app_secret'), fb_exchange_token: get('ig_token') });
    set('ig_token', j.access_token); set('ig_token_refreshed_at', Date.now());
    set('ig_token_expires_at', Date.now() + (j.expires_in || 60 * 86400) * 1000);
    log('ok', 'Ключ Instagram продлён на 60 дней');
  } catch (e) { set('ig_token_refreshed_at', Date.now() - 9 * 86400e3); log('error', `Не удалось продлить ключ Instagram: ${e.message}`); }
}

// найти профессиональный Instagram, к которому дали доступ
async function findIgAccount(token) {
  const found = [];
  try {
    const dbg = await call(`${FB_API}/debug_token`, 'GET', { input_token: token, access_token: `${get('fb_app_id')}|${get('fb_app_secret')}` });
    for (const g of dbg.data?.granular_scopes || []) if (/instagram/.test(g.scope)) for (const id of g.target_ids || []) found.push(String(id));
    log('info', `Meta: права ${JSON.stringify((dbg.data?.granular_scopes || []).map((g) => [g.scope, g.target_ids || []]))}`);
  } catch (e) { log('warn', `Meta debug_token: ${e.message}`); }
  try {
    const pages = await call(`${FB_API}/me/accounts`, 'GET', { fields: 'instagram_business_account{id}', access_token: token });
    for (const p of pages.data || []) if (p.instagram_business_account?.id) found.push(p.instagram_business_account.id);
  } catch {}
  if (process.env.IG_FALLBACK_ID) found.push(process.env.IG_FALLBACK_ID);
  for (const id of [...new Set(found)]) {
    try {
      const ig = await call(`${FB_API}/${id}`, 'GET', { fields: 'id,username', access_token: token });
      const want = (process.env.EXPECT_IG_USERNAME || '').replace(/^@/, '').toLowerCase();
      if (ig.username && (!want || ig.username.toLowerCase() === want)) return ig;
      if (ig.username) log('warn', `Meta дала доступ к Instagram @${ig.username}, но эта панель для @${want}`);
    } catch (e) { log('warn', `Instagram ${id}: ${e.message}`); }
  }
  return null;
}

async function handleFbOAuth(req, res, url) {
  const base = publicBase(req);
  if (url.pathname === '/oauth/fb/start') {
    if (!get('fb_app_id') || !get('fb_app_secret')) return redirectHtml(res, '/?oauth=nokeys');
    const state = crypto.randomBytes(16).toString('hex'); oauthStates.set(state, Date.now());
    const u = new URL('https://www.facebook.com/v23.0/dialog/oauth');
    u.searchParams.set('client_id', get('fb_app_id'));
    u.searchParams.set('redirect_uri', `${base}/oauth/fb/callback`);
    u.searchParams.set('config_id', get('fb_config_id'));
    u.searchParams.set('response_type', 'code');
    u.searchParams.set('state', state);
    return redirectHtml(res, u.toString());
  }
  const state = url.searchParams.get('state'), code = url.searchParams.get('code');
  if (url.searchParams.get('error')) { log('warn', `Вход Meta отменён: ${url.searchParams.get('error_description') || url.searchParams.get('error')}`); return redirectHtml(res, '/?oauth=cancel'); }
  if (!state || !oauthStates.has(state) || !code) return redirectHtml(res, '/?oauth=badstate');
  oauthStates.delete(state);
  try {
    const short = await call(`${FB_API}/oauth/access_token`, 'GET', { client_id: get('fb_app_id'), client_secret: get('fb_app_secret'), redirect_uri: `${base}/oauth/fb/callback`, code });
    let token = short.access_token, expires = short.expires_in;
    try {
      const long = await call(`${FB_API}/oauth/access_token`, 'GET', { grant_type: 'fb_exchange_token', client_id: get('fb_app_id'), client_secret: get('fb_app_secret'), fb_exchange_token: token });
      token = long.access_token; expires = long.expires_in;
    } catch {}
    const ig = await findIgAccount(token);
    if (!ig && process.env.EXPECT_IG_USERNAME) throw new Error(`Meta не дала доступ к Instagram @${process.env.EXPECT_IG_USERNAME}. В окне Meta отметьте именно его.`);
    if (!ig) throw new Error('Meta не дала доступ ни к одному профессиональному Instagram. При входе отметьте свой Instagram (и страницу Facebook, если спросит).');
    set('ig_token', token); set('ig_api', FB_API); set('ig_user_id', ig.id); set('ig_username', ig.username);
    set('ig_token_refreshed_at', Date.now()); set('ig_token_expires_at', Date.now() + (expires || 60 * 86400) * 1000);
    set('public_base', base);
    log('ok', `Instagram подключён через единый вход Meta: @${ig.username}`);
    return redirectHtml(res, '/?oauth=igok');
  } catch (e) {
    log('error', `Подключение Instagram не удалось: ${e.message}`);
    return redirectHtml(res, `/?oauth=fail&msg=${encodeURIComponent(e.message.slice(0, 200))}`);
  }
}

// ---------- HTTP ----------
const len = (s) => [...s].length;
const publicSettings = () => ({
  dry_run: get('dry_run') === '1',
  slots_weekday: parseSlots('slots_weekday'),
  slots_weekend: parseSlots('slots_weekend'),
  min_gap_min: Number(get('min_gap_min')),
  max_late_hours: Number(get('max_late_hours')),
  keep_awake: get('keep_awake') === '1',
  is_mac: IS_MAC,
  auth: !!APP_PASSWORD,
  site_label: SITE_LABEL, sites: SSO_SECRET ? SITES.map((x) => ({ label: x.label, current: x.label === SITE_LABEL })) : [],
  notify: get('notify') === '1',
  connected: !!get('token'),
  has_app_secret: !!get('app_secret'),
  app_id: get('app_id'),
  fb_app_id: get('fb_app_id'), fb_has_secret: !!get('fb_app_secret'), fb_config_id: get('fb_config_id'),
  ig_app_id: get('ig_app_id'), ig_has_secret: !!get('ig_app_secret'), ig_connected: !!get('ig_token'), ig_username: get('ig_username'),
  reel_slots: (() => { try { return JSON.parse(get('reel_slots')); } catch { return []; } })(), next_reel_slot: nextReelSlot(),
  has_ai: !!get('anthropic_key'),
  has_bio: !!get('author_profile'),
  username: get('username'),
  token_expires_at: Number(get('token_expires_at')),
});

function state() {
  const since = Date.now() - 14 * 86400e3;
  const posts = db.prepare(`SELECT p.id,p.text,p.scheduled_at,p.status,p.attempts,p.permalink,p.error,p.simulated,p.published_at,
      p.platform,p.media_file,p.trial,p.m_views,p.m_reach,p.m_likes,p.m_comments,p.m_saved,p.m_shares,
      t.views,t.likes,t.replies,t.reposts,t.quotes,t.shares
    FROM posts p LEFT JOIN th_posts t ON t.threads_id = p.threads_id
    WHERE p.status IN ('queued','publishing','processing','failed','missed') OR p.scheduled_at > ? OR p.published_at > ?
    ORDER BY p.scheduled_at, p.id`).all(since, since);
  const logRows = db.prepare('SELECT id,ts,level,msg,post_id FROM log ORDER BY id DESC LIMIT 150').all();
  return { now: Date.now(), settings: publicSettings(), posts, log: logRows, maxLen: MAX_LEN };
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on('data', (c) => { size += c.length; if (size > 2e6) { reject(new Error('Слишком большой запрос')); req.destroy(); } else chunks.push(c); });
    req.on('end', () => { try { resolve(chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) : {}); } catch { reject(new Error('Плохой JSON')); } });
    req.on('error', reject);
  });
}
const json = (res, code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)); };
const bad = (msg) => Object.assign(new Error(msg), { status: 400 });

const insPost = db.prepare('INSERT INTO posts(text,scheduled_at,status,created_at) VALUES(?,?,?,?)');

const routes = {
  'GET /api/state': () => state(),
  'GET /api/stats': () => statsSummary(),
  'POST /api/stats/refresh': async () => { db.exec('UPDATE th_posts SET stats_at=NULL WHERE ts > ' + (Date.now() - 7 * 86400e3)); lastList = 0; lastProfile = 0; statsTick(); return { ok: true }; },

  'POST /api/posts': async (b) => {
    const texts = (Array.isArray(b.texts) ? b.texts : []).map((t) => String(t).trim()).filter(Boolean);
    if (!texts.length) throw bad('Нет текста постов');
    const tooLong = texts.findIndex((t) => maxPartLen(t) > MAX_LEN);
    if (tooLong >= 0) throw bad(`Пост №${tooLong + 1}: часть длиннее ${MAX_LEN} символов (${maxPartLen(texts[tooLong])})`);
    let times;
    if (b.mode === 'gap') {
      times = [];
      for (let i = 0; i < texts.length; i++) { const t = nextGapTime(times); if (!t) throw bad('Нет свободных окон'); times.push(t); }
    } else if (b.mode === 'slots') {
      times = nextFreeSlots(texts.length);
      if (times.length < texts.length) throw bad('Не хватает слотов — проверьте расписание в настройках');
    } else if (b.mode === 'at') {
      const start = Number(b.at); const step = Math.max(1, Number(b.stepMin) || 60) * 60e3;
      if (!start) throw bad('Укажите дату и время');
      times = texts.map((_, i) => start + i * step);
    } else if (b.mode === 'now') {
      const step = Number(get('min_gap_min')) * 60e3;
      times = texts.map((_, i) => Date.now() + i * step);
    } else throw bad('Неизвестный режим');
    const now = Date.now();
    texts.forEach((t, i) => insPost.run(t, times[i], 'queued', now));
    log('info', `Добавлено постов: ${texts.length}`);
    setTimeout(tick, 300);
    return { ok: true, count: texts.length };
  },

  'PATCH /api/posts/:id': async (b, id) => {
    const p = db.prepare('SELECT * FROM posts WHERE id=?').get(id);
    if (!p) throw bad('Пост не найден');
    if (['published', 'publishing', 'processing'].includes(p.status)) throw bad('Опубликованный пост не редактируется');
    const text = b.text !== undefined ? String(b.text).trim() : p.text;
    if (!text && p.platform !== 'ig_reel') throw bad('Пустой текст');
    const lim = p.platform === 'ig_reel' ? IG_CAPTION_MAX : MAX_LEN;
    if ((p.platform === 'ig_reel' ? len(text) : maxPartLen(text)) > lim) throw bad(`Длиннее ${lim} символов`);
    const at = b.scheduled_at !== undefined ? Number(b.scheduled_at) : p.scheduled_at;
    if (!at) throw bad('Неверное время');
    db.prepare("UPDATE posts SET text=?, scheduled_at=?, status='queued', attempts=0, error=NULL WHERE id=?").run(text, at, id);
    log('info', `Пост #${id} изменён`, id);
    setTimeout(tick, 300); setTimeout(reelTick, 400);
    return { ok: true };
  },

  'POST /api/posts/:id/images': async (b, id) => {
    const p = db.prepare('SELECT * FROM posts WHERE id=?').get(id);
    if (!p) throw bad('Нет такого поста');
    if (p.platform !== 'threads') throw bad('Картинки — только для постов Threads');
    if (['published', 'publishing'].includes(p.status)) throw bad('Пост уже опубликован');
    const files = (Array.isArray(b.files) ? b.files : []).map(String);
    if (files.length > 10) throw bad('Не больше 10 картинок');
    for (const f of files) if (!IMG_RE.test(f) || !fs.existsSync(path.join(MEDIA_DIR, f))) throw bad('Картинка не найдена, загрузите заново');
    const old = postImages(p).filter((f) => !files.includes(f));
    db.prepare('UPDATE posts SET media_file=? WHERE id=?').run(files.length ? files.join(',') : null, id);
    for (const f of old) deleteMedia(f);
    log('info', files.length ? `Пост #${id}: картинок ${files.length}` : `Пост #${id}: картинки убраны`, id);
    return { ok: true };
  },

  'POST /api/posts/:id/now': async (_b, id) => {
    const r = db.prepare("UPDATE posts SET scheduled_at=?, status='queued', attempts=0, error=NULL WHERE id=? AND status NOT IN ('published','publishing','processing')").run(Date.now(), id);
    if (!r.changes) throw bad('Нельзя');
    log('info', `Пост #${id} поставлен на публикацию сейчас`, id);
    setTimeout(tick, 300); setTimeout(reelTick, 400);
    return { ok: true };
  },

  'DELETE /api/posts/:id': async (_b, id) => {
    const row = db.prepare('SELECT media_file FROM posts WHERE id=?').get(id);
    const r = db.prepare("DELETE FROM posts WHERE id=? AND status NOT IN ('publishing','processing')").run(id);
    if (r.changes && row?.media_file) deleteMedia(row.media_file);
    if (!r.changes) throw bad('Нельзя удалить');
    log('info', `Пост #${id} удалён`);
    return { ok: true };
  },

  'POST /api/settings': async (b) => {
    if (b.dry_run !== undefined) {
      set('dry_run', b.dry_run ? '1' : '0');
      log(b.dry_run ? 'info' : 'ok', b.dry_run ? 'Включён тестовый режим — в Threads ничего не уходит' : 'Включён БОЕВОЙ режим — посты уходят в Threads');
    }
    for (const k of ['slots_weekday', 'slots_weekend']) {
      if (b[k] !== undefined) {
        const arr = (Array.isArray(b[k]) ? b[k] : String(b[k]).split(/[,\s]+/))
          .map((s) => String(s).trim()).filter(Boolean)
          .map((s) => { const m = s.match(/^(\d{1,2})[:.](\d{2})$/); if (!m || +m[1] > 23 || +m[2] > 59) throw bad(`Неверное время «${s}»`); return `${m[1].padStart(2, '0')}:${m[2]}`; });
        set(k, JSON.stringify([...new Set(arr)]));
      }
    }
    if (b.min_gap_min !== undefined) set('min_gap_min', Math.max(1, Math.min(240, Number(b.min_gap_min) || 3)));
    if (b.max_late_hours !== undefined) set('max_late_hours', Math.max(0, Math.min(72, Number(b.max_late_hours) || 0)));
    if (b.keep_awake !== undefined) set('keep_awake', b.keep_awake ? '1' : '0');
    if (b.notify !== undefined) set('notify', b.notify ? '1' : '0');
    updateCaffeinate();
    broadcast();
    return { ok: true };
  },

  'POST /api/token': async (b) => {
    if (!b.token || String(b.token).trim().length < 20) throw bad('Вставьте токен целиком');
    try { const me = await connectToken(String(b.token), b.app_secret); return { ok: true, username: me.username }; }
    catch (e) { set('token', ''); set('username', ''); broadcast(); throw bad(`Threads не принял токен: ${e.message}`); }
  },

  'POST /api/token/disconnect': async () => {
    for (const k of ['token', 'username', 'user_id']) set(k, '');
    set('token_expires_at', 0); set('dry_run', '1');
    log('warn', 'Threads отключён, включён тестовый режим');
    return { ok: true };
  },

  'GET /api/ideas': () => {
    const ideas = db.prepare("SELECT id,source,keyword,text,username,permalink,ts,rank,status FROM ideas WHERE status!='hidden' ORDER BY (status='used'), rank, ts DESC LIMIT 300").all();
    const own = db.prepare("SELECT threads_id,text,ts,permalink,views,likes,replies FROM th_posts WHERE views IS NOT NULL AND text!='' ORDER BY views DESC LIMIT 30").all();
    return { ideas, own, keywords: getKeywords(), searching: searchBusy, progress: (() => { try { return JSON.parse(get('search_progress') || 'null'); } catch { return null; } })(), search_error: get('search_error'), search_at: Number(get('search_at') || 0), has_ai: !!get('anthropic_key'), next_gap: nextGapTime() };
  },
  'POST /api/ideas': async (b) => {
    const text = String(b.text || '').trim();
    if (text.length < 10) throw bad('Вставьте текст поста');
    db.prepare("INSERT INTO ideas(source,text,permalink,created_at,rank) VALUES('manual',?,?,?,0)").run(text.slice(0, 5000), String(b.permalink || '').trim() || null, Date.now());
    return { ok: true };
  },
  'POST /api/ideas/:id/hide': async (_b, id) => { db.prepare("UPDATE ideas SET status='hidden' WHERE id=?").run(id); return { ok: true }; },
  'POST /api/ideas/:id/used': async (_b, id) => { db.prepare("UPDATE ideas SET status='used' WHERE id=?").run(id); return { ok: true }; },
  'POST /api/ideas/search': async () => { searchTick(true); return { ok: true }; },
  'POST /api/ideas/keywords': async (b) => {
    const arr = (Array.isArray(b.keywords) ? b.keywords : String(b.keywords || '').split(/[,\n]/)).map((s) => String(s).trim()).filter(Boolean).slice(0, 30);
    set('keywords', JSON.stringify([...new Set(arr)]));
    return { ok: true, keywords: getKeywords() };
  },
  'POST /api/rewrite': async (b) => {
    const text = String(b.text || '').trim();
    if (text.length < 10) throw bad('Нечего переделывать');
    return { variants: await rewriteForAuthor(text, String(b.note || '')) };
  },
  'POST /api/app-keys': async (b) => {
    const id = String(b.app_id || '').trim(), secret = String(b.app_secret || '').trim();
    if (!/^\d{6,20}$/.test(id)) throw bad('ID приложения — это число из 15–16 цифр');
    set('app_id', id);
    if (secret) { if (!/^[0-9a-f]{32}$/i.test(secret)) throw bad('Секрет приложения — 32 символа (цифры и буквы a–f)'); set('app_secret', secret); }
    if (!get('app_secret')) throw bad('Нужен секрет приложения');
    return { ok: true };
  },
  'GET /api/author-profile': () => ({ text: get('author_profile') }),
  'POST /api/author-profile': async (b) => {
    const t = String(b.text || '').trim();
    if (t.length > 60000) throw bad('Слишком длинный текст (больше 60 000 символов)');
    set('author_profile', t);
    log('ok', t ? `Биография автора сохранена (${t.length} символов) — переделка постов опирается на неё` : 'Биография автора очищена');
    return { ok: true };
  },
  'POST /api/anthropic-key': async (b) => {
    const key = String(b.key || '').trim();
    if (!key) { set('anthropic_key', ''); anthropicClient = null; return { ok: true }; }
    if (!/^sk-ant-/.test(key)) throw bad('Ключ Claude API начинается с sk-ant-');
    set('anthropic_key', key); anthropicClient = null;
    log('ok', 'Ключ Claude API сохранён');
    return { ok: true };
  },
  'POST /api/reels': async (b) => {
    const caption = String(b.caption || '').trim();
    if (len(caption) > IG_CAPTION_MAX) throw bad(`Подпись длиннее ${IG_CAPTION_MAX} символов`);
    const file = String(b.file || '');
    if (!/^[a-f0-9]{32}\.mp4$/.test(file) || !fs.existsSync(path.join(MEDIA_DIR, file))) throw bad('Сначала загрузите видео');
    const trial = b.trial === 'MANUAL' || b.trial === 'SS_PERFORMANCE' ? b.trial : null;
    let at;
    if (b.mode === 'now') at = Date.now();
    else if (b.mode === 'at') { at = Number(b.at); if (!at) throw bad('Укажите время'); }
    else if (b.mode === 'slot') { at = nextReelSlot(); if (!at) throw bad('Нет свободных окон для Reels'); }
    else throw bad('Неизвестный режим');
    const r = db.prepare("INSERT INTO posts(text,scheduled_at,status,created_at,platform,media_file,trial) VALUES(?,?,'queued',?,'ig_reel',?,?)").run(caption, at, Date.now(), file, trial);
    log('info', `Reels #${r.lastInsertRowid} поставлен на ${new Date(at).toLocaleString('ru-RU')}${trial ? ' (пробный)' : ''}`, Number(r.lastInsertRowid));
    setTimeout(reelTick, 300);
    return { ok: true, at };
  },
  'POST /api/ig-keys': async (b) => {
    const id = String(b.app_id || '').trim(), secret = String(b.app_secret || '').trim();
    if (!/^\d{6,20}$/.test(id)) throw bad('ID приложения Instagram — это число');
    set('ig_app_id', id);
    if (secret) { if (!/^[0-9a-f]{32}$/i.test(secret)) throw bad('Секрет приложения Instagram — 32 символа'); set('ig_app_secret', secret); }
    if (!get('ig_app_secret')) throw bad('Нужен секрет приложения Instagram');
    return { ok: true };
  },
  'POST /api/ig-token': async (b, _id, req) => {
    const token = String(b.token || '').trim();
    if (token.length < 30) throw bad('Вставьте ключ Instagram целиком');
    let me;
    try { me = await call(`${IG_API}/me`, 'GET', { fields: 'user_id,username,account_type', access_token: token }); }
    catch (e) { throw bad(`Instagram не принял ключ: ${e.message}`); }
    set('ig_token', token); set('ig_api', IG_API); set('ig_user_id', me.user_id || me.id); set('ig_username', me.username || '');
    set('ig_token_refreshed_at', Date.now() - 9 * 86400e3); set('ig_token_expires_at', Date.now() + 60 * 86400e3);
    if (req) set('public_base', publicBase(req));
    log('ok', `Подключён Instagram @${me.username}${me.account_type ? ` (${me.account_type})` : ''}`);
    return { ok: true, username: me.username };
  },
  'POST /api/fb-keys': async (b) => {
    const id = String(b.app_id || '').trim(), secret = String(b.app_secret || '').trim(), cfg = String(b.config_id || '').trim();
    if (!/^\d{6,20}$/.test(id)) throw bad('ID приложения — число из 15–16 цифр (Настройки приложения → Основное)');
    set('fb_app_id', id);
    if (secret) { if (!/^[0-9a-f]{32}$/i.test(secret)) throw bad('Секрет приложения — 32 символа'); set('fb_app_secret', secret); }
    if (cfg) { if (!/^\d{6,20}$/.test(cfg)) throw bad('ID конфигурации — число'); set('fb_config_id', cfg); }
    if (!get('fb_app_secret')) throw bad('Нужен секрет приложения');
    return { ok: true };
  },
  'POST /api/ig-disconnect': async () => { for (const k of ['ig_token', 'ig_user_id', 'ig_username']) set(k, ''); log('warn', 'Instagram отключён'); return { ok: true }; },
  'POST /api/test-notify': async () => { notify('Threads Poster', 'Уведомления работают 👍'); return { ok: true }; },
};

// ---------- вход по паролю (для сервера) ----------
function authSecret() {
  let v = get('auth_secret');
  if (!v) { v = crypto.randomBytes(32).toString('hex'); set('auth_secret', v); }
  return v;
}
const sign = (v) => crypto.createHmac('sha256', authSecret()).update(v).digest('hex');
function makeSession() { const exp = Date.now() + 30 * 86400e3; return `${exp}.${sign(String(exp))}`; }
function validSession(req) {
  const m = (req.headers.cookie || '').match(/(?:^|;\s*)tp_s=([^;]+)/);
  if (!m) return false;
  const [exp, sig] = m[1].split('.');
  if (!exp || !sig || Number(exp) < Date.now()) return false;
  const good = sign(exp);
  return sig.length === good.length && crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(good));
}
const loginFails = new Map();
const LOGIN_HTML = (err) => `<!doctype html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Threads Poster — вход</title>
<style>body{margin:0;min-height:100vh;display:grid;place-items:center;background:#f6f5f2;font:15px -apple-system,system-ui,sans-serif;color:#111}@media(prefers-color-scheme:dark){body{background:#0e0e0f;color:#f2f2f2}form{background:#18181a!important;border-color:#2a2a2e!important}input{background:#0e0e0f;color:#f2f2f2;border-color:#2a2a2e!important}}
form{background:#fff;border:1px solid #e6e3dc;border-radius:16px;padding:28px;width:min(340px,90vw);display:grid;gap:12px}h1{font-size:18px;margin:0 0 4px}input{font:inherit;padding:11px;border:1px solid #e6e3dc;border-radius:10px}button{font:inherit;font-weight:600;padding:11px;border:0;border-radius:10px;background:#111;color:#fff;cursor:pointer}.e{color:#c0352b;font-size:13px}</style></head>
<body><form method="post" action="/login"><h1>Threads Poster</h1>${err ? `<div class="e">${err}</div>` : ''}<input type="password" name="password" placeholder="Пароль" autofocus required><button>Войти</button></form></body></html>`;

async function handleLogin(req, res) {
  const ip = req.headers['x-real-ip'] || req.socket.remoteAddress;
  const f = loginFails.get(ip) || { n: 0, t: 0 };
  if (f.n >= 5 && Date.now() - f.t < 15 * 60e3) {
    res.writeHead(429, { 'Content-Type': 'text/html; charset=utf-8' }); return res.end(LOGIN_HTML('Слишком много попыток. Подождите 15 минут.'));
  }
  let body = '';
  for await (const c of req) { body += c; if (body.length > 4096) break; }
  const pw = new URLSearchParams(body).get('password') || '';
  const a = crypto.createHash('sha256').update(pw).digest(), b = crypto.createHash('sha256').update(APP_PASSWORD).digest();
  if (!crypto.timingSafeEqual(a, b)) {
    loginFails.set(ip, { n: f.n + 1, t: Date.now() });
    res.writeHead(401, { 'Content-Type': 'text/html; charset=utf-8' }); return res.end(LOGIN_HTML('Неверный пароль'));
  }
  loginFails.delete(ip);
  res.writeHead(303, { Location: '/', 'Set-Cookie': `tp_s=${makeSession()}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=${30 * 86400}` });
  res.end();
}

// ---------- переход между копиями без повторного пароля ----------
const ssoSign = (v) => crypto.createHmac('sha256', SSO_SECRET).update(v).digest('hex');
function handleGo(req, res, url) {
  const t = SITES.find((x) => x.label === url.searchParams.get('to'));
  if (!SSO_SECRET || !t) { res.writeHead(303, { Location: '/' }); return res.end(); }
  const host = new URL(t.url).host, exp = String(Date.now() + 60e3);
  res.writeHead(303, { Location: `${t.url.replace(/\/$/, '')}/sso?e=${exp}&s=${ssoSign(`sso|${host}|${exp}`)}` }); res.end();
}
function handleSso(req, res, url) {
  const exp = url.searchParams.get('e') || '', sig = url.searchParams.get('s') || '';
  const good = SSO_SECRET ? ssoSign(`sso|${req.headers.host}|${exp}`) : '';
  const ok = SSO_SECRET && Number(exp) > Date.now() && Number(exp) < Date.now() + 120e3 && sig.length === good.length && crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(good));
  if (!ok) { res.writeHead(303, { Location: '/login' }); return res.end(); }
  res.writeHead(303, { Location: '/', 'Set-Cookie': `tp_s=${makeSession()}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=${30 * 86400}` }); res.end();
}

const server = http.createServer(async (req, res) => {
  // Защита: только локальный хост (от DNS-rebinding) и только свои запросы (от чужих сайтов).
  const host = (req.headers.host || '').split(':')[0];
  if (!ALLOWED_HOSTS.includes(host)) { res.writeHead(403); return res.end(); }
  const url = new URL(req.url, `http://${req.headers.host}`);
  // Видео для Instagram — публично по неугадываемому имени (Instagram скачивает его сам)
  if ((req.method === 'GET' || req.method === 'HEAD') && url.pathname.startsWith('/media/')) return serveMedia(req, res, url);
  if (req.method === 'GET' && url.pathname === '/oauth/ig/callback') return handleIgOAuth(req, res, url);
  if (req.method === 'GET' && url.pathname === '/oauth/fb/callback') return handleFbOAuth(req, res, url);
  // Публичные страницы и колбэки для Meta — без пароля
  if (req.method === 'GET' && ['/privacy', '/data-deletion', '/deletion-status'].includes(url.pathname)) return handleMetaPublic(req, res, url);
  if (req.method === 'POST' && ['/meta/uninstall', '/meta/delete'].includes(url.pathname)) return handleMetaPublic(req, res, url);
  // Возврат от Threads: защищён одноразовым state, который выдаётся только вошедшему пользователю на /oauth/start
  if (req.method === 'GET' && url.pathname === '/oauth/callback') return handleOAuth(req, res, url);
  if (req.method === 'GET' && url.pathname === '/sso') return handleSso(req, res, url);
  if (APP_PASSWORD) {
    if (url.pathname === '/login') {
      if (req.method === 'POST') return handleLogin(req, res);
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); return res.end(LOGIN_HTML(''));
    }
    if (url.pathname === '/logout') {
      res.writeHead(303, { Location: '/login', 'Set-Cookie': 'tp_s=; Path=/; Max-Age=0' }); return res.end();
    }
    if (!validSession(req)) {
      if (url.pathname.startsWith('/api/')) return json(res, 401, { error: 'Нужно войти' });
      res.writeHead(303, { Location: '/login' }); return res.end();
    }
  }

  if (req.method === 'GET' && url.pathname === '/go') return handleGo(req, res, url);
  if (req.method === 'GET' && url.pathname === '/oauth/start') return handleOAuth(req, res, url);
  if (req.method === 'GET' && url.pathname === '/oauth/ig/start') return handleIgOAuth(req, res, url);
  if (req.method === 'GET' && url.pathname === '/oauth/fb/start') return handleFbOAuth(req, res, url);
  if (req.method === 'POST' && url.pathname === '/api/images/upload') {
    if (req.headers['x-app'] !== '1') return json(res, 403, { error: 'forbidden' });
    return handleImageUpload(req, res);
  }
  if (req.method === 'POST' && url.pathname === '/api/reels/upload') {
    if (req.headers['x-app'] !== '1') return json(res, 403, { error: 'forbidden' });
    return handleUpload(req, res);
  }
  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    return fs.createReadStream(path.join(__dirname, 'public/index.html')).pipe(res);
  }
  if (req.method === 'GET' && url.pathname === '/api/events') {
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store', Connection: 'keep-alive' });
    res.write('retry: 2000\n\n');
    clients.add(res);
    const ping = setInterval(() => res.write(': ping\n\n'), 25000);
    req.on('close', () => { clearInterval(ping); clients.delete(res); });
    return;
  }
  if (!url.pathname.startsWith('/api/')) { res.writeHead(404); return res.end('Not found'); }
  if (req.method !== 'GET' && req.headers['x-app'] !== '1') return json(res, 403, { error: 'forbidden' });

  const m = url.pathname.match(/^(\/api\/(?:posts|ideas)\/)(\d+)(\/[a-z]+)?$/);
  const key = m ? `${req.method} ${m[1]}:id${m[3] || ''}` : `${req.method} ${url.pathname}`;
  const h = routes[key];
  if (!h) return json(res, 404, { error: 'Не найдено' });
  try {
    const body = req.method === 'GET' ? {} : await readBody(req);
    json(res, 200, await h(body, m ? Number(m[2]) : null, req));
  } catch (e) {
    json(res, e.status || 500, { error: e.message });
  }
});

// Если упали посреди публикации — возвращаем в очередь.
const stuck = db.prepare("UPDATE posts SET status='queued' WHERE status='publishing'").run();
if (stuck.changes) log('warn', `Возвращено в очередь после перезапуска: ${stuck.changes}`);

server.on('error', (e) => {
  // Порт занят = программа уже запущена. Код 3 — сигнал лаунчеру не перезапускать.
  if (e.code === 'EADDRINUSE') { console.error(`Порт ${PORT} занят — программа уже запущена`); process.exit(3); }
  throw e;
});
server.listen(PORT, LISTEN_HOST, () => {
  console.log(`Threads Poster: http://127.0.0.1:${PORT}  (данные: ${DATA_DIR})`);
  log('info', 'Программа запущена');
  setInterval(tick, 15000);
  setInterval(statsTick, 10 * 60e3);
  setInterval(reelTick, 20000);
  setInterval(reelStatsTick, 15 * 60e3);
  setInterval(cleanupMedia, 6 * 3600e3);
  setInterval(() => searchTick(false), 30 * 60e3);
  setTimeout(() => searchTick(false), 15000);
  setTimeout(statsTick, 8000);
  setTimeout(tick, 1500);
});
