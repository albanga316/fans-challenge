// تحدي الجماهير — سيرفر يربط بث تيك توك بشاشة اللعبة ولوحة التحكم
// التشغيل: انقر start.bat مرتين (أو: node server.js)
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';
import { TikTokLiveConnection, WebcastEvent, ControlEvent } from 'tiktok-live-connector';

const dir = path.dirname(fileURLToPath(import.meta.url));
const cfg = fs.existsSync(path.join(dir, 'config.json')) ? JSON.parse(fs.readFileSync(path.join(dir, 'config.json'), 'utf8')) : {};
const username = (process.argv[2] || process.env.TIKTOK_USERNAME || cfg.username || '').replace(/^@/, '').trim();
const CONTROL_KEY = process.env.CONTROL_KEY || cfg.controlKey || '';
const port = +process.env.PORT || cfg.port || 3000;

// ---------- الصفحات ----------
const pub = path.join(dir, 'public');
const TYPES = { '.html':'text/html; charset=utf-8', '.png':'image/png', '.jpg':'image/jpeg', '.jpeg':'image/jpeg',
                '.webp':'image/webp', '.svg':'image/svg+xml', '.js':'text/javascript', '.json':'application/manifest+json', '.mp3':'audio/mpeg' };
const server = http.createServer((req, res) => {
  let p = decodeURIComponent(req.url.split('?')[0]);
  if (p === '/') p = '/index.html';
  if (p === '/control') p = '/control.html';
  if (p === '/health') { res.writeHead(200); return res.end('ok'); }
  const file = path.normalize(path.join(pub, p));
  if (!file.startsWith(pub) || !fs.existsSync(file) || fs.statSync(file).isDirectory()) { res.writeHead(404); return res.end(); }
  const type = TYPES[path.extname(file).toLowerCase()] || 'application/octet-stream';
  const size = fs.statSync(file).size, isMp3 = type === 'audio/mpeg';
  const base = { 'Content-Type': type, 'Accept-Ranges': 'bytes', 'Cache-Control': isMp3 ? 'public, max-age=604800' : 'no-cache' };
  const rg = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range || '');
  if (rg && (rg[1] || rg[2])) {            // الجوالات (خصوصًا الآيفون) تطلب الصوت على أجزاء
    let start = rg[1] ? +rg[1] : size - +rg[2], end = rg[1] && rg[2] ? +rg[2] : size - 1;
    end = Math.min(end, size - 1);
    if (start < 0 || start > end) { res.writeHead(416, { 'Content-Range': `bytes */${size}` }); return res.end(); }
    res.writeHead(206, { ...base, 'Content-Range': `bytes ${start}-${end}/${size}`, 'Content-Length': end - start + 1 });
    return fs.createReadStream(file, { start, end }).pipe(res);
  }
  res.writeHead(200, { ...base, 'Content-Length': size });
  fs.createReadStream(file).pipe(res);
});

// ---------- القنوات ----------
const wss = new WebSocketServer({ server });
const displays = new Set(), controls = new Set();
let lastStatus = { t: 'status', state: 'offline', msg: 'جاري الاتصال…' };
let lastState = null, lastViewers = null, lastAudio = null, lastMusic = null;   // lastMusic: إعدادات وحالة الأغاني
const out = (set, m) => { const s = JSON.stringify(m); set.forEach(c => c.readyState === 1 && c.send(s)); };
const status = (state, msg) => { lastStatus = { t: 'status', state, msg }; out(controls, lastStatus); console.log(`[${state}] ${msg}`); };
const countDisplays = () => out(controls, { t: 'displays', count: displays.size });

wss.on('connection', (ws, req) => {
  const role = new URL(req.url, 'http://x').searchParams.get('role');
  if (role === 'display') {
    displays.add(ws);
    ws.send(JSON.stringify({ t: 'config', pointsPerLike: cfg.pointsPerLike || 1, pointsPerCoin: cfg.pointsPerCoin || 50, pointsPerShare: cfg.pointsPerShare || 100, pointsPerGift: cfg.pointsPerGift || 500 }));
    if (lastAudio) ws.send(JSON.stringify({ t: 'cmd', cmd: 'audio', audio: lastAudio }));
    if (lastMusic) ws.send(JSON.stringify({ t: 'cmd', cmd: 'music', music: { sync: true, action: lastMusic.playing ? 'play' : 'pause', idx: lastMusic.idx, vol: lastMusic.vol, shuffle: lastMusic.shuffle, repeat: lastMusic.repeat, duck: lastMusic.duck, win: lastMusic.win } }));
    countDisplays();
    ws.on('message', d => { try { const m = JSON.parse(d); if (m.t === 'state') { lastState = m; out(controls, m); } else if (m.t === 'music') { lastMusic = { ...(lastMusic || {}), ...m.s }; out(controls, { t: 'music', s: m.s }); } } catch (_) {} });
    ws.on('close', () => { displays.delete(ws); countDisplays(); });
  } else {
    const key = new URL(req.url, 'http://x').searchParams.get('key') || '';
    if (CONTROL_KEY && key !== CONTROL_KEY) { ws.send(JSON.stringify({ t: 'status', state: 'offline', msg: 'رمز لوحة التحكم غلط — افتحها بالرابط اللي فيه ?key=' })); ws.close(); return; }
    controls.add(ws);
    ws.send(JSON.stringify(lastStatus));
    ws.send(JSON.stringify({ t: 'displays', count: displays.size }));
    if (lastState) ws.send(JSON.stringify(lastState));
    if (lastViewers) ws.send(JSON.stringify(lastViewers));
    if (lastAudio) ws.send(JSON.stringify({ t: 'audio', audio: lastAudio }));
    if (lastMusic) ws.send(JSON.stringify({ t: 'music', s: lastMusic }));
    ws.on('message', d => {
      try {
        const m = JSON.parse(d);
        if (m.t === 'cmd' && m.cmd === 'audio' && m.audio) { lastAudio = { music: !!m.audio.music, crowd: !!m.audio.crowd, sfx: !!m.audio.sfx, vol: Math.max(0, Math.min(1, +m.audio.vol || 0)) }; out(displays, { t: 'cmd', cmd: 'audio', audio: lastAudio, test: !!m.test }); out(controls, { t: 'audio', audio: lastAudio }); }
        else if (m.t === 'cmd' && m.cmd === 'music' && m.music) {
          const o = m.music, c = {};
          if (['play', 'pause', 'toggle', 'next', 'prev', 'select', 'testwin', 'stopwin'].includes(o.action)) c.action = o.action;
          if (o.idx !== undefined) c.idx = Math.max(0, Math.min(50, o.idx | 0));
          if (o.vol !== undefined) c.vol = Math.max(0, Math.min(1, +o.vol || 0));
          if (o.shuffle !== undefined) c.shuffle = !!o.shuffle;
          if (o.repeat !== undefined && ['all', 'one', 'off'].includes(o.repeat)) c.repeat = o.repeat;
          if (o.duck !== undefined) c.duck = !!o.duck;
          if (o.win !== undefined) c.win = !!o.win;
          const keep = {}; ['vol', 'shuffle', 'repeat', 'duck', 'win'].forEach(k => { if (c[k] !== undefined) keep[k] = c[k]; });
          if (c.action === 'play') keep.playing = true; if (c.action === 'pause') keep.playing = false;
          if (c.action === 'select') { keep.idx = c.idx; keep.playing = true; }
          if (Object.keys(keep).length) { lastMusic = { ...(lastMusic || {}), ...keep }; out(controls, { t: 'music', s: keep }); }
          out(displays, { t: 'cmd', cmd: 'music', music: c });
        }
        else if (m.t === 'cmd' && m.cmd === 'clubs' && Array.isArray(m.clubs)) { out(displays, { t: 'cmd', cmd: 'clubs', clubs: m.clubs.map(Number).filter(n => n >= 1 && n <= 12).slice(0, 12) }); console.log('أندية الجولة:', m.clubs.join(',')); }
        else if (m.t === 'cmd' && ['start', 'close', 'ready'].includes(m.cmd)) { out(displays, { t: 'cmd', cmd: m.cmd, sec: Math.max(0, Math.min(3600, m.sec | 0)), min: +m.min || 0 }); console.log('أمر:', m.cmd, m.min ? m.min + ' دقيقة' : '', m.sec ? 'عد ' + m.sec + 's' : ''); }
        else if (m.t === 'sim' && m.ev) out(displays, m.ev);
      } catch (_) {}
    });
    ws.on('close', () => controls.delete(ws));
  }
});

const who = (u = {}) => {
  const id = u.uniqueId || u.displayId || u.userId || u.id || 'unknown';
  return { id: String(id), name: u.nickname || String(id) };
};

// ---------- الاتصال بالبث ----------
let conn = null, retryTimer = null;
const retry = sec => { clearTimeout(retryTimer); retryTimer = setTimeout(connectLive, sec * 1000); };

async function connectLive() {
  if (!username) { status('offline', 'اكتب اسم حسابك في config.json ثم أعد التشغيل'); return; }
  if (conn) { try { conn.removeAllListeners(); await conn.disconnect(); } catch (_) {} }
  conn = new TikTokLiveConnection(username);

  conn.on(WebcastEvent.CHAT, d => out(displays, { t: 'chat', ...who(d.user), text: d.comment ?? d.content ?? '' }));
  conn.on(WebcastEvent.LIKE, d => out(displays, { t: 'like', ...who(d.user), count: d.likeCount ?? d.count ?? 1 }));
  conn.on(WebcastEvent.ROOM_USER, d => { const v = +(d.viewerCount ?? d.total ?? 0); if (v) { lastViewers = { t: 'viewers', count: v }; out(controls, lastViewers); } });
  conn.on(WebcastEvent.SHARE, d => out(displays, { t: 'share', ...who(d.user) }));   // شارك البث ← نقاط لناديه
  conn.on(WebcastEvent.MEMBER, d => out(displays, { t: 'join', ...who(d.user) }));   // دخل البث ← يقدر يغيّر ناديه
  conn.on(WebcastEvent.GIFT, d => {
    const g = d.gift || d.giftDetails || {};
    if ((g.type ?? g.giftType) === 1 && !d.repeatEnd) return;   // ننتظر نهاية سلسلة الهدايا ونحسبها مرة وحدة
    const coins = (g.diamondCount || d.diamondCount || 1) * (d.repeatCount || 1);
    out(displays, { t: 'gift', ...who(d.user), coins, count: d.repeatCount || 1, giftName: g.name || g.giftName || d.extendedGiftInfo?.name || 'هدية' });
  });
  conn.on(ControlEvent.DISCONNECTED, () => { status('offline', 'انقطع الاتصال بالبث… إعادة المحاولة'); retry(15); });
  conn.on(ControlEvent.ERROR, e => console.log('خطأ:', e?.message || e));
  conn.on(WebcastEvent.STREAM_END, () => { status('offline', 'انتهى البث'); retry(30); });

  try {
    await conn.connect();
    status('connected', `متصل ببث @${username}`);
  } catch (e) {
    status('offline', `@${username} مو في بث الآن — إعادة المحاولة بعد 20 ثانية`);
    console.log('   السبب:', e?.message || e);
    retry(20);
  }
}

server.listen(port, '0.0.0.0', () => {
  console.log('\n⚽ تحدي الجماهير شغال');
  console.log(`   لوحة التحكم (افتحها بالمتصفح):  http://localhost:${port}/control`);
  console.log(`   شاشة اللعبة (لبرنامج البث):     http://localhost:${port}/\n`);
  connectLive();
});
