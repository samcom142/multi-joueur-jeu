(() => {
'use strict';
window.SJ_OK = true;

/* ================= Réglages ================= */
const NS = 'soireejeux-v1-k7q3';            // préfixe des canaux
let BROKERS = [                             // relais temps réel publics, utilisés en même temps
  'wss://mqtt.eclipseprojects.io:443/mqtt',
  'wss://broker.hivemq.com:8884/mqtt',
  'wss://broker.emqx.io:8084/mqtt',
  'wss://test.mosquitto.org:8081/mqtt'
];
const qp = new URLSearchParams(location.search);
if (qp.getAll('broker').length) BROKERS = qp.getAll('broker');
const QUIZ_TIME = 20000;
const hash = s => { let h = 0x811c9dc5; for (const ch of 'sj#' + s) { h ^= ch.codePointAt(0); h = Math.imul(h, 0x01000193) >>> 0; } return h.toString(36); };
const DEF_CFG = {
  title: 'Multi-Joueur Jeu',
  pw: '0000',
  gate: 'Entre le mot de passe pour accéder aux jeux.',
  welcome: 'Crée un salon, partage le code, et jouez chacun depuis votre téléphone.',
  max: 5, talk: 90, off: [], bans: [], t: 0
};
const ADMIN = 'hg89pc';                       // empreinte du code admin
const FLAG = c => 'https://cdn.jsdelivr.net/npm/flag-icons@7.5.0/flags/4x3/' + encodeURIComponent(c) + '.svg';
const COLORS = ['#ff4a1c','#1e3df5','#0e9f55','#c026d3','#e0a000','#0891b2','#e11d48','#5d9a0a','#7c3aed','#ea580c','#0d9488','#db2777','#4f46e5','#a16207','#059669','#be123c','#2563eb','#9333ea','#ca8a04','#16a34a'];

/* ================= Outils ================= */
const $ = s => document.querySelector(s);
const app = $('#app');
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const mk = st => ({
  get(k, d) { try { const v = st().getItem(k); return v == null ? d : v; } catch { return d; } },
  set(k, v) { try { st().setItem(k, v); } catch {} },
  del(k) { try { st().removeItem(k); } catch {} }
});
const store = mk(() => localStorage), sess = mk(() => sessionStorage);
const rnd = n => { const a = 'abcdefghijkmnpqrstuvwxyz23456789'; let s = ''; for (const x of crypto.getRandomValues(new Uint8Array(n))) s += a[x % a.length]; return s; };
const genCode = () => { const a = 'ABCDEFGHJKLMNPQRSTUVWXYZ'; let s = ''; for (const x of crypto.getRandomValues(new Uint8Array(4))) s += a[x % a.length]; return s; };
const shuffle = a => { a = a.slice(); for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; };
const pickOne = a => a[Math.floor(Math.random() * a.length)];
const cleanTxt = (s, n) => String(s || '').replace(/[\u0000-\u001f\u007f​-‏‪-‮]/g, '').trim().slice(0, n);
const cleanName = s => cleanTxt(s, 16);
const fmt = n => Number(n).toLocaleString('fr-FR').replace(/[  ]/g, ' ');
const norm = s => String(s).toLowerCase().normalize('NFD').replace(/[̀-ͯ]/g, '').replace(/[^a-z0-9]+/g, ' ').trim()
  .replace(/^(le|la|les|un|une|des|l|du|de) /, '').replace(/^(.{2,}?)(s|x)$/, '$1');
const sleep = ms => new Promise(r => setTimeout(r, ms));

/* ================= Configuration (modifiable dans l'espace admin) ================= */
let cfg = { ...DEF_CFG };
try { cfg = { ...DEF_CFG, ...JSON.parse(store.get('sj_cfg', '{}')) }; } catch {}
let cfgLive = false;
const hasAccess = () => store.get('sj_pw', null) === cfg.pw;
function onCfg(m) {
  if (!m || typeof m !== 'object') return;
  cfgLive = true;
  if ((m.t || 0) <= (cfg.t || 0)) return;
  cfg = { ...DEF_CFG, ...m };
  store.set('sj_cfg', JSON.stringify(cfg));
  if (banned() && code) leaveRoom(true);
  if (!code && view !== 'gate' && !hasAccess()) view = 'gate';
  render(true);
}

/* ================= État local ================= */
const me = { id: sess.get('sj_id') || rnd(10), name: store.get('sj_name', '') };
const dev = store.get('sj_dev', '') || rnd(12);
store.set('sj_dev', dev);
const banned = () => (cfg.bans || []).includes(dev);
sess.set('sj_id', me.id);
let view = hasAccess() ? 'home' : 'gate';
let code = null, S = null, isHost = false;
let lastState = 0, clockOff = 0, lastPub = 0, lastPing = 0, pubTimer = null, joinStart = 0;
let pings = {}, seen = new Set();
let err = '', lastKey = '';
const probes = {};

/* ================= Réseau : plusieurs relais en parallèle ================= */
const conns = BROKERS.map(url => ({ url, c: null, up: false }));
const subs = new Set([NS + '/cfg']);
let netState = 'wait'; // wait | ok | down
const anyUp = () => conns.some(x => x.up);
function netChanged() {
  netState = anyUp() ? 'ok' : (netState === 'wait' ? 'wait' : 'down');
  document.body.classList.toggle('net-off', netState !== 'ok');
  render(true);
}
function startNet() {
  if (typeof mqtt === 'undefined') { netState = 'down'; return; }
  for (const x of conns) {
    try { x.c = mqtt.connect(x.url, { clientId: 'sj_' + rnd(12), clean: true, connectTimeout: 8000, reconnectPeriod: 4000, keepalive: 30 }); }
    catch { continue; }
    x.c.on('connect', () => { x.up = true; for (const t of subs) x.c.subscribe(t, { qos: 1 }); netChanged(); announce(); });
    const down = () => { if (x.up) { x.up = false; netChanged(); } };
    x.c.on('close', down); x.c.on('offline', down);
    x.c.on('error', () => {});
    x.c.on('message', onMsg);
  }
  setTimeout(() => { if (!anyUp()) { netState = 'down'; netChanged(); } }, 12000);
}
function devKind() {
  const u = navigator.userAgent;
  const os = /iPad/.test(u) || (/Macintosh/.test(u) && navigator.maxTouchPoints > 1) ? 'iPad' : /iPhone/.test(u) ? 'iPhone' : /Android/.test(u) ? 'Android' : /Windows/.test(u) ? 'Windows' : /Mac/.test(u) ? 'Mac' : /Linux/.test(u) ? 'Linux' : 'Appareil';
  const br = /SamsungBrowser/.test(u) ? 'Samsung Internet' : /Edg\//.test(u) ? 'Edge' : /Firefox|FxiOS/.test(u) ? 'Firefox' : /Chrome|CriOS/.test(u) ? 'Chrome' : /Safari/.test(u) ? 'Safari' : '';
  return os + (br ? ' · ' + br : '');
}
let lastAnn = 0, annT = null;
function announce() {
  if (!anyUp()) return;
  lastAnn = Date.now();
  pub(NS + '/dev/' + dev, JSON.stringify({ id: dev, n: me.name, k: devKind(), t: Date.now(), r: code && view === 'room' ? code : '' }), true);
}
function sub(t) { subs.add(t); for (const x of conns) if (x.up) x.c.subscribe(t, { qos: 1 }); }
function unsub(t) { subs.delete(t); for (const x of conns) if (x.up) x.c.unsubscribe(t); }
function pub(t, s, retain = false) { let n = 0; for (const x of conns) if (x.up) { x.c.publish(t, s, { qos: 1, retain }); n++; } return n; }
async function waitNet(ms) { const t0 = Date.now(); while (!anyUp() && Date.now() - t0 < ms) await sleep(150); return anyUp(); }
const topic = k => NS + '/' + code + '/' + k;
const roomT = c => NS + '/' + c + '/#';

function onMsg(t, buf) {
  if (t === NS + '/cfg') { try { onCfg(JSON.parse(buf.toString())); } catch {} return; }
  if (t.startsWith(NS + '/dev/')) { onDev(t.slice(NS.length + 5), buf); return; }
  const parts = t.split('/');
  const c = parts[1], kind = parts[2];
  let m = null;
  if (buf && buf.length) { try { m = JSON.parse(buf.toString()); } catch { return; } }
  if (kind === 's' && probes[c]) probes[c](m);
  if (c !== code) return;
  if (kind === 's') onState(m);
  else if (kind === 'a' && isHost && m && typeof m === 'object') {
    if (m.mid) { if (seen.has(m.mid)) return; seen.add(m.mid); if (seen.size > 600) seen = new Set([...seen].slice(-300)); }
    handleAction(m);
  }
}

const fresh = m => m && Math.abs(Date.now() - m.at) < 45000;

function probe(c) {
  return new Promise(res => {
    const t = NS + '/' + c + '/s';
    let done = false;
    const end = v => { if (done) return; done = true; delete probes[c]; unsub(t); res(v); };
    probes[c] = m => { if (fresh(m)) end(true); };
    sub(t);
    setTimeout(() => end(false), 1500);
  });
}

/* ================= Salons ================= */
async function createRoom() {
  view = 'connecting'; render();
  if (!await waitNet(12000)) return netError();
  let c = genCode();
  for (let k = 0; k < 4 && await probe(c); k++) c = genCode();
  if (view !== 'connecting') return;
  code = c; isHost = true; pings = {};
  S = { v: 2, code, hostId: me.id, at: Date.now(), seq: 0, max: cfg.max,
        players: [{ id: me.id, name: me.name, c: 0 }], sc: {},
        phase: 'lobby', sel: { type: firstGame(), theme: 'mix', n: 10, talk: cfg.talk, time: 60 }, g: null };
  sub(roomT(code));
  sess.set('sj_room', code);
  view = 'room';
  publishState();
  render();
}

async function joinRoom(c) {
  code = c; S = null; isHost = false; err = '';
  view = 'joining'; render();
  if (!await waitNet(12000)) { code = null; return netError(); }
  if (code !== c) return;
  joinStart = Date.now(); lastPing = 0;
  sub(roomT(code));
}

function leaveRoom(silent) {
  if (code) {
    if (isHost && S) {
      const others = S.players.filter(p => p.id !== me.id && !p.off);
      if (others.length) { // on passe la main au premier joueur présent
        S.players = S.players.filter(p => p.id !== me.id);
        S.hostId = others[0].id; pings = {};
        publishState();
      } else {
        pub(topic('s'), '', true); // ferme le salon
      }
    } else if (!silent) {
      pub(topic('a'), JSON.stringify({ k: 'leave', pid: me.id, mid: rnd(8) }));
    }
    unsub(roomT(code));
  }
  code = null; S = null; isHost = false; sess.del('sj_room');
  view = 'home'; render(true);
}
function backHome(msg) {
  if (code) unsub(roomT(code));
  code = null; S = null; isHost = false; sess.del('sj_room');
  view = 'home'; err = msg; render(true);
}
function netError() {
  view = 'home';
  err = 'Impossible de joindre le serveur de jeu. Vérifie que tu as internet (4G ou Wi-Fi), puis réessaie.';
  render(true);
}

function onState(m) {
  if (!m) { if (view === 'room' && !isHost) backHome('Le salon a été fermé.'); return; }
  if (m.code !== code || !Array.isArray(m.players)) return;
  if (isHost) {
    if (m.hostId === me.id) return; // mon propre écho
    if ((m.seq || 0) <= (S.seq || 0)) return; // ancien état venant d'un autre relais
    isHost = false; toast('Un autre joueur est maintenant l\'hôte');
  }
  if (S && (m.seq || 0) <= (S.seq || 0)) { if (m.hostId === S.hostId) lastState = Date.now(); return; }
  if (m.hostId === me.id) { // je reprends la main (ex. après rechargement)
    S = m; isHost = true; pings = {}; lastState = Date.now(); clockOff = 0;
    enterRoomView(); dirty(); return;
  }
  if (view === 'joining' && !fresh(m)) return;
  if ((m.ban || []).includes(me.id)) return backHome('Tu as été retiré du salon par l\'hôte.');
  S = m; lastState = Date.now(); clockOff = m.at - Date.now();
  if (view === 'joining' && inRoom()) enterRoomView();
  render();
}
function enterRoomView() { view = 'room'; sess.set('sj_room', code); err = ''; announce(); }
const inRoom = () => S && S.players.some(p => p.id === me.id);

function sendAction(a) {
  a.pid = me.id; a.mid = rnd(8);
  if (isHost) handleAction(a);
  else if (code) pub(topic('a'), JSON.stringify(a));
}

function dirty() {
  render();
  if (!isHost) return;
  clearTimeout(pubTimer);
  pubTimer = setTimeout(publishState, 40);
}
function publishState() {
  if (!isHost || !S) return;
  S.at = Date.now(); S.seq = (S.seq || 0) + 1;
  pub(topic('s'), JSON.stringify(S), true);
  lastPub = Date.now();
}

/* ================= Côté hôte : actions des joueurs ================= */
function handleAction(a) {
  if (!S || typeof a.pid !== 'string') return;
  const p = S.players.find(x => x.id === a.pid);
  pings[a.pid] = Date.now();
  if (a.k === 'join') {
    const name = cleanName(a.name);
    if (!name || (S.ban || []).includes(a.pid) || (cfg.bans || []).includes(a.dev)) return;
    if (!p) {
      if (S.players.length >= (S.max || 20)) return;
      const taken = new Set(S.players.map(x => x.name.toLowerCase()));
      let n = name, k = 2; while (taken.has(n.toLowerCase())) n = name.slice(0, 13) + ' ' + k++;
      const used = new Set(S.players.map(x => x.c)); let c = 0; while (used.has(c)) c++;
      S.players.push({ id: a.pid, name: n, c, dev: typeof a.dev === 'string' ? a.dev.slice(0, 20) : '' });
      dirty();
    } else if (p.off) { delete p.off; dirty(); }
  } else if (a.k === 'ping') {
    if (p && p.off) { delete p.off; dirty(); }
  } else if (a.k === 'leave') {
    if (p) removePlayer(a.pid);
  } else if (a.k === 'ans' && p) {
    answer(a.pid, a.v);
  }
}
function removePlayer(id, ban) {
  if (ban) S.ban = [...(S.ban || []), id].slice(-30);
  S.players = S.players.filter(x => x.id !== id);
  if (S.g) { if (S.g.ans) delete S.g.ans[id]; if (S.g.w) delete S.g.w[id]; }
  dirty(); autoAdvance();
}

/* ================= Jeux ================= */
const D = window.DATA || {};
const themesOf = t => D[t] || {};
function poolOf(type, theme) {
  const th = themesOf(type);
  const keys = theme === 'mix' || !th[theme] ? Object.keys(th).filter(k => k !== 'coquin') : [theme]; // « Mélange » sans le +18
  const out = [];
  for (const k of keys) { const t = th[k]; if (t && t.items) t.items.forEach((it, i) => out.push({ key: k + ':' + i, it, th: k })); }
  return out;
}
function draw(g) {
  const pool = poolOf(g.type, g.theme);
  let left = pool.filter(x => !g.used.includes(x.key));
  if (!left.length) { g.used = []; left = pool; }
  const x = pickOne(left);
  g.used.push(x.key);
  return x;
}
const active = () => S.players.filter(p => !p.off);
const pname = id => (S.players.find(p => p.id === id) || {}).name || '???';
const addPts = pts => { for (const [id, n] of Object.entries(pts || {})) if (n) S.sc[id] = (S.sc[id] || 0) + n; };
function tally(ans) {
  const counts = {};
  for (const v of Object.values(ans)) counts[v] = (counts[v] || 0) + 1;
  const max = Math.max(0, ...Object.values(counts));
  const top = max ? Object.keys(counts).filter(k => counts[k] === max) : [];
  return { counts, top };
}
const isPlayer = v => S.players.some(p => p.id === v);
function toVote(g) { g.q.ph = 'vote'; g.q.end = null; g.q.dur = null; dirty(); autoAdvance(); }
function toTalk(g) { const d = (S.sel.talk || cfg.talk || 90) * 1000; g.q.ph = 'talk'; g.q.end = Date.now() + d; g.q.dur = d; dirty(); }
function impostorReveal(g) {
  const { counts, top } = tally(g.ans), pts = {};
  const caught = top.length === 1 && top[0] === g.q.imp;
  if (caught) { for (const [pid, v] of Object.entries(g.ans)) if (v === g.q.imp) pts[pid] = 1; }
  else pts[g.q.imp] = 2;
  return { counts, top, caught, pts };
}

const GAMES = {
  plus: {
    name: 'Qui est le plus…', min: 2,
    desc: 'Une question tombe, chacun vote pour un joueur du salon. Ceux qui votent comme la majorité gagnent 1 point.',
    make(g) { const x = draw(g); return { t: x.it }; },
    valid: v => isPlayer(v),
    reveal(g) {
      const { counts, top } = tally(g.ans), pts = {};
      for (const [pid, v] of Object.entries(g.ans)) if (top.includes(v)) pts[pid] = 1;
      return { counts, top, pts };
    }
  },
  prefere: {
    name: 'Tu préfères…', min: 2,
    desc: 'Deux choix impossibles. Chacun choisit, puis on découvre qui a pris quoi. Le camp majoritaire gagne 1 point.',
    make(g) { const x = draw(g); return { a: x.it[0], b: x.it[1] }; },
    valid: v => v === 'a' || v === 'b',
    reveal(g) {
      const { counts, top } = tally(g.ans), pts = {};
      if (top.length === 1) for (const [pid, v] of Object.entries(g.ans)) if (v === top[0]) pts[pid] = 1;
      return { counts, top, pts };
    }
  },
  quiz: {
    name: 'Culture G', min: 1,
    desc: 'Tout le monde a la même question et 4 propositions. 20 secondes pour répondre : bonne réponse la plus rapide 3 points, la 2e 2 points, les autres bonnes réponses 1 point.',
    make(g) {
      const x = draw(g), [q, ok, ...no] = x.it, c = shuffle([ok, ...no]), now = Date.now();
      return { t: q, c, k: c.indexOf(ok), start: now, end: now + QUIZ_TIME, dur: QUIZ_TIME };
    },
    valid: v => Number.isInteger(v) && v >= 0 && v < 4,
    store: (v, g) => ({ i: v, t: Date.now() - g.q.start }),
    reveal(g) {
      const pts = {};
      const good = Object.entries(g.ans).filter(([, a]) => a.i === g.q.k).sort((a, b) => a[1].t - b[1].t);
      good.forEach(([pid], i) => pts[pid] = i === 0 ? 3 : i === 1 ? 2 : 1);
      return { pts, fast: good.length ? good[0][0] : null };
    }
  },
  drapeaux: {
    name: 'Les drapeaux', min: 1,
    desc: 'Un drapeau s\'affiche : trouve le pays parmi 4 propositions. 15 secondes, et les plus rapides gagnent le plus de points.',
    make(g) {
      const x = draw(g), [f, ok] = x.it;
      const others = shuffle(poolOf('drapeaux', 'mix').map(y => y.it[1]).filter(n => n !== ok)).slice(0, 3);
      const c = shuffle([ok, ...others]), now = Date.now();
      return { f, c, k: c.indexOf(ok), start: now, end: now + 15000, dur: 15000 };
    },
    valid: v => Number.isInteger(v) && v >= 0 && v < 4,
    store: (v, g) => ({ i: v, t: Date.now() - g.q.start }),
    reveal: g => GAMES.quiz.reveal(g)
  },
  prix: {
    name: 'Le juste prix', min: 1,
    desc: 'Un produit et une enseigne s\'affichent sur tous les téléphones. Chacun écrit le prix qu\'il pense. Le plus proche gagne 2 points, le deuxième 1 point.',
    make(g) { const x = draw(g); return { t: x.it[0], e: x.it[1], a: x.it[2] }; },
    valid: v => typeof v === 'number' && isFinite(v) && v >= 0 && v < 1e9,
    reveal: g => GAMES.estim.reveal(g)
  },
  front: {
    name: 'Le mot sur le front', min: 2, timed: true,
    desc: 'Un joueur met son téléphone sur son front : un mot s\'affiche et les autres le lui font deviner. Un autre joueur valide sur son téléphone avec « Trouvé » ou « Passer ». À la fin du chrono, on voit combien de mots ont été trouvés.',
    make(g) {
      const ids = active().map(p => p.id), n = ids.length;
      g.turn = ((g.turn ?? Math.floor(Math.random() * n)) + 1) % Math.max(1, n);
      const words = [];
      for (let k = 0; k < 40; k++) { const w = draw(g).it; if (!words.includes(w)) words.push(w); }
      const d = (S.sel.time || 60) * 1000;
      return { gu: ids[g.turn], ar: ids[(g.turn + 1) % n], words, i: 0, ok: [], ko: [], ph: 'ready', dur: d };
    },
    onAns(pid, v, g) {
      const q = g.q, boss = pid === q.ar || pid === S.hostId;
      if (v === 'go' && q.ph === 'ready' && (boss || pid === q.gu)) { q.ph = 'play'; q.end = Date.now() + q.dur; return dirty(); }
      const m = /^(ok|ko):(\d+)$/.exec(String(v));
      if (!m || q.ph !== 'play' || !boss || Number(m[2]) !== q.i) return;
      q[m[1]].push(q.words[q.i]); q.i++;
      if (q.i >= q.words.length) return reveal();
      dirty();
    },
    allDone: () => false,
    tick(g, now) { if (g.q.ph === 'play' && now > g.q.end + 300) reveal(); },
    skip: g => g.q.ph === 'ready' ? ['Lancer le chrono', () => GAMES.front.onAns(S.hostId, 'go', g)] : ['Terminer la manche', reveal],
    reveal(g) { return { pts: g.q.ok.length ? { [g.q.gu]: g.q.ok.length } : {} }; }
  },
  bombe: {
    name: 'La bombe', min: 2,
    desc: 'La bombe passe de joueur en joueur. Celui qui l\'a doit dire à voix haute un mot qui correspond (une syllabe à placer ou une catégorie), puis la passer. Personne ne sait quand elle explose ! Le groupe juge les mots.',
    make(g) {
      const ids = active().map(p => p.id);
      const now = Date.now();
      return { h: pickOne(ids), p: draw(g).it, n: 0, start: now, boom: now + 20000 + Math.random() * 40000 };
    },
    onAns(pid, v, g) {
      const q = g.q;
      if (v !== 'pass:' + q.n || (pid !== q.h && pid !== S.hostId)) return;
      const ids = active().map(p => p.id);
      const at = ids.indexOf(q.h);
      q.h = ids[(at + 1) % ids.length] || ids[0];
      q.p = draw(g).it; q.n++;
      dirty();
    },
    allDone: () => false,
    tick(g, now) { if (now > g.q.boom) reveal(); },
    skip: g => ['Passer à sa place', () => GAMES.bombe.onAns(S.hostId, 'pass:' + g.q.n, g)],
    reveal(g) {
      const pts = {};
      for (const p of active()) if (p.id !== g.q.h) pts[p.id] = 1;
      return { pts, loser: g.q.h };
    }
  },
  imposteur: {
    name: "L'imposteur", min: 3, talk: true,
    desc: 'Chacun reçoit un mot secret sur son téléphone, sauf l\'imposteur qui a un mot différent sans le savoir. Chacun décrit son mot à voix haute ; à la fin du temps, tout le monde vote sur son écran.',
    make(g) {
      const x = draw(g), sw = Math.random() < .5, ids = active().map(p => p.id);
      const imp = pickOne(ids), others = ids.filter(i => i !== imp);
      const d = (S.sel.talk || cfg.talk || 90) * 1000;
      return { w: sw ? x.it[1] : x.it[0], iw: sw ? x.it[0] : x.it[1], imp, first: pickOne(others.length ? others : ids), ph: 'talk', end: Date.now() + d, dur: d };
    },
    accepts: g => g.q.ph === 'vote',
    valid: (v, pid) => v !== pid && isPlayer(v),
    tick(g, now) { if (g.q.ph === 'talk' && now > g.q.end) toVote(g); },
    skip: g => g.q.ph === 'talk' ? ['Passer au vote', () => toVote(g)] : null,
    reveal: impostorReveal
  },
  piege: {
    name: 'La question piège', min: 3, talk: true,
    desc: 'Tout le monde répond à la même question… sauf l\'imposteur qui a reçu une autre question. On découvre les réponses, on débat, puis on vote.',
    make(g) {
      const x = draw(g), ids = active().map(p => p.id);
      return { qa: x.it[0], qb: x.it[1], imp: pickOne(ids), ph: 'write' };
    },
    onAns(pid, v, g) {
      if (g.q.ph === 'write') {
        const t = cleanTxt(v, 60);
        if (!t || pid in g.w) return;
        g.w[pid] = t; dirty(); autoAdvance();
      } else if (g.q.ph === 'vote') {
        if (pid in g.ans || v === pid || !isPlayer(v)) return;
        g.ans[pid] = v; dirty(); autoAdvance();
      }
    },
    accepts: g => g.q.ph !== 'talk',
    pending: g => g.q.ph === 'write' ? g.w : g.ans,
    allDone(g) { const src = g.q.ph === 'write' ? g.w : g.ans; const a = active(); return a.length && a.every(p => p.id in src); },
    advance(g) { if (g.q.ph === 'write') toTalk(g); else reveal(); },
    tick(g, now) { if (g.q.ph === 'talk' && now > g.q.end) toVote(g); },
    skip: g => g.q.ph === 'write' ? ['Passer à la discussion', () => toTalk(g)] : g.q.ph === 'talk' ? ['Passer au vote', () => toVote(g)] : null,
    reveal: impostorReveal
  },
  pareil: {
    name: 'Esprit commun', min: 2,
    desc: 'Un thème s\'affiche (ex. « un fruit rouge »). Chacun écrit un mot en secret. Tu gagnes 1 point par joueur qui a écrit la même chose que toi.',
    make(g) { const x = draw(g); return { t: x.it }; },
    valid: v => typeof v === 'string' && !!cleanTxt(v, 30),
    store: v => cleanTxt(v, 30),
    reveal(g) {
      const groups = {};
      for (const [pid, v] of Object.entries(g.ans)) { const k = norm(v) || v; (groups[k] = groups[k] || { label: v, ids: [] }).ids.push(pid); }
      const list = Object.values(groups).sort((a, b) => b.ids.length - a.ids.length);
      const pts = {};
      for (const gr of list) if (gr.ids.length > 1) for (const id of gr.ids) pts[id] = gr.ids.length - 1;
      return { list, pts };
    }
  },
  reflex: {
    name: 'Réflexes', min: 1,
    desc: 'Attends que ton écran passe au vert, puis touche-le le plus vite possible. Trop tôt = faux départ. Le plus rapide gagne 2 points.',
    make() { const go = Date.now() + 2500 + Math.random() * 4000; return { go, end: go + 5000 }; },
    valid: v => Number.isInteger(v) && v >= -1 && v < 10000,
    reveal(g) {
      const rows = Object.entries(g.ans).map(([pid, v]) => ({ pid, v })).sort((a, b) => (a.v < 0) - (b.v < 0) || a.v - b.v);
      const ok = rows.filter(r => r.v >= 0), pts = {};
      if (ok[0]) pts[ok[0].pid] = 2; if (ok[1]) pts[ok[1].pid] = 1;
      return { rows, pts };
    }
  },
  jamais: {
    name: "Je n'ai jamais", min: 2,
    desc: 'Une affirmation tombe. Chacun répond en secret « Moi si ! » ou « Jamais », puis tout est dévoilé.',
    make(g) { const x = draw(g); return { t: x.it }; },
    valid: v => v === 1 || v === 0,
    reveal: () => ({ pts: {} })
  },
  estim: {
    name: 'Le juste chiffre', min: 1,
    desc: 'Une question dont la réponse est un nombre. Le plus proche gagne 2 points, le deuxième 1 point.',
    make(g) { const x = draw(g); return { t: x.it[0], a: x.it[1], u: x.it[2] }; },
    valid: v => typeof v === 'number' && isFinite(v) && Math.abs(v) < 1e12,
    reveal(g) {
      const rows = Object.entries(g.ans).map(([pid, v]) => ({ pid, v, d: Math.abs(v - g.q.a) })).sort((a, b) => a.d - b.d);
      const pts = {}, d = [...new Set(rows.map(r => r.d))];
      for (const r of rows) { if (r.d === d[0]) pts[r.pid] = 2; else if (r.d === d[1]) pts[r.pid] = 1; }
      return { rows, pts };
    }
  },
  av: {
    name: 'Action ou vérité', min: 2,
    desc: 'Un joueur est désigné et choisit : action ou vérité. Le défi apparaît sur tous les écrans.',
    make(g) {
      const ids = active().map(p => p.id);
      g.turn = ((g.turn ?? Math.floor(Math.random() * ids.length)) + 1) % Math.max(1, ids.length);
      return { p: ids[g.turn] || ids[0], ch: null, txt: null };
    },
    onAns(pid, v, g) { if ((v === 'a' || v === 'v') && (pid === g.q.p || pid === S.hostId)) chooseAV(v); },
    allDone: () => false,
    skip: () => ['Tirer au hasard', () => chooseAV(pickOne(['a', 'v']))],
    reveal: () => ({ pts: {} })
  }
};
const GAME_ORDER = ['plus', 'imposteur', 'front', 'bombe', 'quiz', 'drapeaux', 'prix', 'piege', 'pareil', 'reflex', 'prefere', 'jamais', 'estim', 'av'];
const enabledGames = () => GAME_ORDER.filter(t => !(cfg.off || []).includes(t));
const firstGame = () => enabledGames()[0] || 'plus';

function startGame() {
  const sel = S.sel, G = GAMES[sel.type];
  if (!G) return;
  if (active().length < G.min) return toast('Il faut au moins ' + G.min + ' joueurs');
  S.phase = 'game';
  S.g = { type: sel.type, theme: sel.theme, n: sel.n, r: 0, used: (S.g && S.g.type === sel.type) ? S.g.used : [], step: 'q', q: null, ans: {}, w: {}, res: null };
  nextRound();
}
function nextRound() {
  const g = S.g;
  if (g.r >= g.n) { g.step = 'end'; return dirty(); }
  g.r++; g.ans = {}; g.w = {}; g.res = null; g.step = 'q';
  g.q = GAMES[g.type].make(g);
  dirty();
}
function reveal() {
  const g = S.g;
  if (!g || g.step !== 'q') return;
  g.res = GAMES[g.type].reveal(g);
  addPts(g.res.pts);
  g.step = 'r';
  dirty();
}
function chooseAV(v) {
  const g = S.g;
  if (!g || g.step !== 'q') return;
  const th = D.av[g.theme === 'mix' ? pickOne(Object.keys(D.av).filter(k => k !== 'coquin')) : g.theme] || D.av.soft;
  g.q.ch = v; g.q.txt = pickOne(v === 'a' ? th.a : th.v);
  g.res = { pts: {} }; g.step = 'r';
  dirty();
}
function answer(pid, v) {
  const g = S.g;
  if (S.phase !== 'game' || !g || g.step !== 'q') return;
  const G = GAMES[g.type];
  if (G.onAns) return G.onAns(pid, v, g);
  if (G.accepts && !G.accepts(g)) return;
  if (!G.valid(v, pid) || pid in g.ans) return;
  g.ans[pid] = G.store ? G.store(v, g) : v;
  dirty(); autoAdvance();
}
let advT = null;
function autoAdvance() {
  const g = S && S.g;
  if (!isHost || !g || S.phase !== 'game' || g.step !== 'q') return;
  const G = GAMES[g.type];
  let done;
  if (G.allDone) done = G.allDone(g);
  else { if (G.accepts && !G.accepts(g)) return; const a = active(); done = a.length && a.every(p => p.id in g.ans); }
  if (!done) return;
  clearTimeout(advT);
  const key = g.r + (g.q.ph || '');
  advT = setTimeout(() => {
    if (!S.g || S.g.step !== 'q' || S.g.r + (S.g.q.ph || '') !== key) return;
    (G.advance || reveal)(S.g);
  }, 700);
}
function stopGame() { S.phase = 'lobby'; dirty(); }

/* ================= Boucle (battements, absences, reprise d'hôte) ================= */
setInterval(() => {
  const now = Date.now();
  if (now - lastAnn > 60000) announce();
  if (view === 'joining' && code) {
    if (S && fresh(S) && !inRoom()) {
      if (S.players.length >= (S.max || 20)) return backHome('Ce salon est complet (' + (S.max || 20) + ' joueurs maximum).');
      if (now - lastPing > 1500) { sendAction({ k: 'join', name: me.name, dev }); lastPing = now; }
    }
    if (joinStart && now - joinStart > 12000 && !inRoom()) backHome('Salon introuvable. Vérifie le code (ou l\'hôte a quitté).');
    return;
  }
  if (!code || !S || view !== 'room') return;
  if (isHost) {
    for (const p of S.players) {
      if (p.id === me.id) { if (p.off) { delete p.off; dirty(); } continue; }
      if (pings[p.id] == null) pings[p.id] = now;
      const off = now - pings[p.id] > 15000;
      if (!!p.off !== off) { if (off) p.off = true; else delete p.off; dirty(); if (off) autoAdvance(); }
    }
    const g = S.g;
    if (S.phase === 'game' && g && g.step === 'q' && g.q) {
      const G = GAMES[g.type];
      if (G.tick) G.tick(g, now);
      else if (g.q.end && now > g.q.end + 300) reveal();
    }
    if (now - lastPub > 4000) publishState();
  } else {
    if (now - lastPing > 4000) { lastPing = now; sendAction(inRoom() ? { k: 'ping' } : { k: 'join', name: me.name, dev }); }
    // l'hôte ne répond plus : le premier joueur présent reprend la partie
    const cands = S.players.filter(p => p.id !== S.hostId && !p.off);
    const rank = cands.findIndex(p => p.id === me.id);
    if (rank >= 0 && anyUp() && now - lastState > 15000 + rank * 8000) {
      isHost = true; pings = {};
      const old = S.players.find(p => p.id === S.hostId); if (old) old.off = true;
      S.hostId = me.id;
      toast('L\'hôte a disparu : tu prends le relais');
      dirty();
    }
  }
  tickTimer();
  bombSounds();
}, 1000);

/* ================= Sons (bombe) ================= */
let actx = null, boomKey = null;
document.addEventListener('pointerdown', () => {
  try { actx = actx || new (window.AudioContext || window.webkitAudioContext)(); if (actx.state === 'suspended') actx.resume(); } catch {}
}, true);
function beep(f, d, vol = .12, type = 'square') {
  if (!actx || actx.state !== 'running') return;
  try {
    const o = actx.createOscillator(), gn = actx.createGain(), t = actx.currentTime;
    o.type = type; o.frequency.setValueAtTime(f, t); gn.gain.setValueAtTime(vol, t);
    gn.gain.exponentialRampToValueAtTime(0.001, t + d);
    o.connect(gn); gn.connect(actx.destination); o.start(t); o.stop(t + d);
  } catch {}
}
function bombSounds() {
  const g = S && S.g;
  if (view !== 'room' || !g || S.phase !== 'game' || g.type !== 'bombe') return;
  if (g.step === 'q') { beep(1100, .05); boomKey = null; }
  else if (g.step === 'r' && boomKey !== g.r) {
    boomKey = g.r;
    beep(70, 1.2, .5, 'sawtooth'); beep(45, 1.5, .4, 'square');
    try { navigator.vibrate && navigator.vibrate([300, 100, 400]); } catch {}
  }
}

function tickTimer() {
  const el = $('#timer');
  if (!el || !S || !S.g || !S.g.q || !S.g.q.end) return;
  const ms = Math.max(0, S.g.q.end - (Date.now() + clockOff));
  const left = Math.ceil(ms / 1000);
  el.textContent = left >= 60 ? Math.floor(left / 60) + ' min ' + String(left % 60).padStart(2, '0') : left + ' s';
  const bar = $('#tbar');
  if (bar && S.g.q.dur) bar.style.width = Math.min(100, ms / S.g.q.dur * 100) + '%';
}

/* ================= Réflexes : chrono local ================= */
const RX = { key: null, timer: null, green: false, t0: 0, mine: null };
function reflexSync() {
  const g = S && S.g;
  if (view !== 'room' || !g || S.phase !== 'game' || g.type !== 'reflex' || g.step !== 'q') { clearTimeout(RX.timer); RX.key = null; return; }
  const key = g.r + ':' + g.q.go;
  if (RX.key !== key) {
    RX.key = key; RX.green = false; RX.mine = null; clearTimeout(RX.timer);
    RX.timer = setTimeout(() => { RX.green = true; RX.t0 = performance.now(); paintReflex(); }, Math.max(0, g.q.go - (Date.now() + clockOff)));
  }
  paintReflex();
}
function paintReflex() {
  const el = $('#rx'); if (!el) return;
  const mine = RX.mine ?? (S.g.ans[me.id]);
  const done = mine != null;
  el.className = 'rx ' + (done ? (mine < 0 ? 'bad' : 'done') : RX.green ? 'go' : 'wait');
  el.querySelector('b').textContent = done ? (mine < 0 ? 'Faux départ !' : mine + ' ms') : RX.green ? 'TOUCHE !' : 'Attends le vert…';
  el.querySelector('small').textContent = done ? 'En attente des autres…' : RX.green ? '' : 'Ne touche pas encore';
}
function reflexTap() {
  if (RX.mine != null || !S.g || S.g.ans[me.id] != null) return;
  const v = RX.green ? Math.round(performance.now() - RX.t0) : -1;
  RX.mine = v; paintReflex();
  sendAction({ k: 'ans', v });
}

/* ================= Rendu ================= */
let toastT;
function toast(t) {
  const el = $('#toast'); el.textContent = t; el.classList.add('on');
  clearTimeout(toastT); toastT = setTimeout(() => el.classList.remove('on'), 2800);
}
const color = p => COLORS[p.c % COLORS.length];
const chip = (p, extra = '') => `<span class="pl${p.off ? ' off' : ''}" style="--pc:${color(p)}"><i>${esc(p.name.slice(0, 1).toUpperCase())}</i>${esc(p.name)}${extra}</span>`;
const player = id => S.players.find(p => p.id === id) || { id, name: '???', c: 0 };
const choiceBtn = p => `<button class="choice" style="--pc:${color(p)}" data-act="ans" data-v="${esc(p.id)}" data-t="s"><i>${esc(p.name.slice(0, 1).toUpperCase())}</i>${esc(p.name)}</button>`;

function render(force) {
  if (force) lastKey = '';
  const key = JSON.stringify([view, err, isHost, code, netState, cfg.t, banned(), S && { ...S, at: 0, seq: 0 }]);
  if (key === lastKey) return;
  lastKey = key;
  const keep = {};
  for (const el of app.querySelectorAll('input[id]')) keep[el.id] = { v: el.value, f: document.activeElement === el };
  document.body.dataset.view = view;
  $('#sitename').textContent = cfg.title; document.title = cfg.title;
  $('#roomchip').hidden = view !== 'room';
  if (view === 'room') $('#roomcode').textContent = code;
  app.innerHTML = banned() ? vBanned() : ({ gate: vGate, home: vHome, connecting: vWait, joining: vWait, room: vRoom })[view]();
  for (const [id, k] of Object.entries(keep)) { const el = document.getElementById(id); if (el && !el.defaultValue) { el.value = k.v; if (k.f) el.focus(); } }
  tickTimer();
  reflexSync();
}

const vBanned = () => `<section class="card center"><h2>Accès bloqué</h2><p>Cet appareil a été bloqué par l'administrateur du site.</p></section>`;
const netBadge = () => `<p class="netb ${netState}">${netState === 'ok' ? 'Serveur de jeu connecté' : netState === 'wait' ? 'Connexion au serveur de jeu…' : 'Serveur de jeu injoignable : essaie en 4G ou un autre Wi-Fi'} <small>(${conns.filter(x => x.up).length}/${conns.length})</small></p>`;

function vGate() {
  return `<section class="hero"><h1>${esc(cfg.title)}</h1></section>
  <form class="card" data-form="gate">
    <p class="gatemsg">${esc(cfg.gate)}</p>
    <label for="pw">Mot de passe</label>
    <input id="pw" type="password" inputmode="numeric" autocomplete="off" placeholder="••••" maxlength="30">
    ${err ? `<p class="err">${esc(err)}</p>` : ''}
    <button class="btn big">Entrer</button>
  </form>`;
}

function vHome() {
  const pre = (qp.get('salon') || '').toUpperCase().replace(/[^A-Z]/g, '').slice(0, 4);
  return `<section class="hero">
    <h1>${esc(cfg.title)}</h1>
    <p class="lead">${esc(cfg.welcome)}</p>
  </section>
  ${netBadge()}
  ${err ? `<p class="err card">${esc(err)}</p>` : ''}
  <div class="card">
    <label for="name">Ton pseudo</label>
    <input id="name" maxlength="16" autocomplete="nickname" placeholder="Ex. Léa" value="${esc(me.name)}">
  </div>
  <div class="two">
    <form class="card" data-form="join">
      <h2>Rejoindre</h2>
      <label for="code">Code du salon</label>
      <input id="code" class="codein" maxlength="4" autocomplete="off" autocapitalize="characters" placeholder="ABCD" value="${esc(pre)}">
      <button class="btn big">Rejoindre</button>
    </form>
    <div class="card">
      <h2>Créer</h2>
      <p class="muted">Tu deviens l'hôte : tu choisis les jeux et lances les manches. Jusqu'à ${cfg.max} joueurs.</p>
      <button class="btn big alt" data-act="create">Créer un salon</button>
    </div>
  </div>
  <section class="games">
    <h2>${enabledGames().length} jeux</h2>
    <ul>${enabledGames().map(t => `<li><b>${esc(GAMES[t].name)}</b><span>${esc(GAMES[t].desc)}</span></li>`).join('')}</ul>
  </section>`;
}

function vWait() {
  return `<div class="card center wait"><div class="spin"></div><p>${view === 'joining' ? 'Connexion au salon ' + esc(code) + '…' : 'Création du salon…'}</p>
  ${netState !== 'ok' ? netBadge() : ''}
  <button class="btn ghost" data-act="cancel">Annuler</button></div>`;
}

function vRoom() {
  if (!S) return vWait();
  return S.phase === 'game' && S.g ? vGame() : vLobby();
}

function scoreboard(title) {
  const rows = S.players.map(p => ({ p, s: S.sc[p.id] || 0 })).sort((a, b) => b.s - a.s);
  if (!rows.some(r => r.s)) return '';
  const max = Math.max(1, ...rows.map(r => r.s));
  return `<section class="card"><h2>${title}</h2><div class="bars">${rows.map((r, i) => `
    <div class="bar"><span class="rk">${i + 1}</span>${chip(r.p)}<div class="track"><div style="width:${r.s / max * 100}%;background:${color(r.p)}"></div></div><b>${r.s}</b></div>`).join('')}</div>
    ${isHost ? '<button class="btn ghost small" data-act="resetsc">Remettre les scores à zéro</button>' : ''}</section>`;
}

function vLobby() {
  const games = enabledGames();
  const sel = S.sel, G = GAMES[sel.type] || GAMES.plus, th = themesOf(sel.type);
  const thKeys = Object.keys(th);
  const link = location.origin + location.pathname + '?salon=' + code;
  const dis = isHost ? '' : 'disabled';
  const opt = (k, v, label) => `<button class="op${sel[k] === v ? ' on' : ''}" ${isHost ? `data-act="sel" data-k="${k}" data-v="${v}"` : dis}>${label}</button>`;
  return `<section class="card codebox">
      <span class="muted">Code du salon</span>
      <div class="bigcode">${esc(code)}</div>
      <div class="row"><button class="btn small" data-act="share" data-v="${esc(link)}">Partager le lien</button></div>
    </section>
    <section class="card"><h2>Joueurs <small>${S.players.length}/${S.max || 20}</small></h2>
      <div class="pls">${S.players.map(p => chip(p,
        (p.id === S.hostId ? '<em>hôte</em>' : '') + (p.id === me.id ? '<em>toi</em>' : '') +
        (isHost && p.id !== me.id ? `<button class="x" data-act="kick" data-v="${esc(p.id)}" aria-label="Retirer ${esc(p.name)}">×</button>` : ''))).join('')}</div>
    </section>
    <section class="card"><h2>${isHost ? 'Choisis un jeu' : 'Jeu choisi par l\'hôte'}</h2>
      <div class="gamegrid">${games.map(t => `<button class="gm${t === sel.type ? ' on' : ''}" ${isHost ? `data-act="sel" data-k="type" data-v="${t}"` : dis}>${esc(GAMES[t].name)}</button>`).join('')}</div>
      <p class="desc">${esc(G.desc)}</p>
      ${thKeys.length > 1 ? `<h3>Thème</h3><div class="opts">${opt('theme', 'mix', 'Mélange')}${thKeys.map(k => opt('theme', k, esc(th[k].label))).join('')}</div>` : ''}
      ${G.timed ? `<h3>Durée de chaque manche</h3><div class="opts">${[45, 60, 90, 120].map(n => opt('time', n, n < 60 || n % 60 ? n + ' s' : (n / 60) + ' min')).join('')}</div>` : ''}
      ${G.talk ? `<h3>Temps de discussion avant le vote</h3><div class="opts">${[30, 60, 90, 120, 180].map(n => opt('talk', n, n < 60 ? n + ' s' : (n / 60) + ' min')).join('')}</div>` : ''}
      <h3>${sel.type === 'av' ? 'Tours' : 'Manches'}</h3>
      <div class="opts">${[3, 5, 10, 15, 20].map(n => opt('n', n, n)).join('')}</div>
      ${isHost ? `<button class="btn big" data-act="start" ${active().length < G.min ? 'disabled' : ''}>Lancer la partie</button>
        ${active().length < G.min ? `<p class="muted center">Il faut au moins ${G.min} joueurs pour ce jeu.</p>` : ''}`
        : '<p class="muted center">En attente du lancement par l\'hôte…</p>'}
    </section>
    ${scoreboard('Classement')}`;
}

function gameHead(g, G) {
  const th = themesOf(g.type), n = Object.keys(th).length;
  const thl = g.theme === 'mix' ? (n > 1 ? 'Mélange' : '') : th[g.theme] ? th[g.theme].label : '';
  return `<div class="ghead"><b>${esc(G.name)}</b>${thl ? `<span>${esc(thl)}</span>` : ''}<span class="rd">${g.step === 'end' ? 'Terminé' : (g.type === 'av' ? 'Tour ' : 'Manche ') + g.r + '/' + g.n}</span></div>`;
}
function waitList(src, label = 'ont répondu') {
  const act = active();
  const done = act.filter(p => p.id in src).length;
  return `<div class="answered"><span>${done}/${act.length} ${label}</span><div class="pls mini">${act.map(p => `<span class="dot${p.id in src ? ' ok' : ''}" style="--pc:${color(p)}" title="${esc(p.name)}">${esc(p.name.slice(0, 1).toUpperCase())}</span>`).join('')}</div></div>`;
}
function hostBar(g) {
  if (!isHost) return '';
  const G = GAMES[g.type];
  let b = '';
  if (g.step === 'q') {
    const sk = G.skip ? G.skip(g) : null;
    b += sk ? `<button class="btn alt" data-act="skip">${esc(sk[0])}</button>` : '<button class="btn alt" data-act="reveal">Révéler maintenant</button>';
  }
  if (g.step === 'r') b += `<button class="btn" data-act="next">${g.r >= g.n ? 'Voir le classement' : 'Suivant'}</button>`;
  if (g.step === 'end') b += '<button class="btn" data-act="again">Rejouer</button>';
  b += `<button class="btn ghost" data-act="stop">${g.step === 'end' ? 'Retour au salon' : 'Arrêter la partie'}</button>`;
  return `<div class="hostbar">${b}</div>`;
}
const ptsTag = (res, id) => res && res.pts && res.pts[id] ? `<em class="pts">+${res.pts[id]}</em>` : '';
const timerBox = (label) => `<div class="timer"><div class="tt"><div id="tbar"></div></div><span>${label ? esc(label) + ' ' : ''}<span id="timer"></span></span></div>`;

function voteBars(g, ids, labelFn) {
  const total = Math.max(1, Object.keys(g.ans).length), c = g.res.counts;
  return `<div class="results">${ids.map(id => {
    const n = c[id] || 0, voters = Object.keys(g.ans).filter(v => g.ans[v] === id);
    return `<div class="res${g.res.top.includes(id) ? ' top' : ''}"><div class="rl">${labelFn(id)}<b>${n}</b></div>
      <div class="track"><div style="width:${n / total * 100}%"></div></div>
      <div class="who">${voters.map(v => chip(player(v), ptsTag(g.res, v))).join('')}</div></div>`;
  }).join('')}</div>`;
}
function impostorResult(g, extra) {
  const q = g.q;
  const ids = S.players.map(p => p.id).filter(id => g.res.counts[id] || id === q.imp).sort((a, b) => (g.res.counts[b] || 0) - (g.res.counts[a] || 0));
  return `<p class="win">${g.res.caught ? 'Démasqué !' : 'L\'imposteur s\'en sort !'}</p>
    <section class="card center"><p>L'imposteur était <b>${esc(pname(q.imp))}</b>${ptsTag(g.res, q.imp)}</p>${extra}</section>` +
    voteBars(g, ids, id => chip(player(id), id === q.imp ? '<em>imposteur</em>' : ''));
}
function voteGrid(g, mine) {
  if (mine !== undefined) return `<p class="card center sent">Vote contre <b>${esc(pname(mine))}</b> envoyé.</p>`;
  return `<h3 class="center">Qui est l'imposteur ?</h3><div class="choices">${S.players.filter(p => p.id !== me.id).map(choiceBtn).join('')}</div>`;
}

function vGame() {
  const g = S.g, G = GAMES[g.type], q = g.q || {};
  const mine = g.ans ? g.ans[me.id] : undefined, answered = mine !== undefined;
  let body = '', wait = g.step === 'q';

  if (g.step === 'end') {
    body = `<section class="card center"><h1 class="q">Partie terminée !</h1></section>` + (scoreboard('Classement') || '<p class="card muted center">Pas de points dans ce jeu, mais beaucoup de souvenirs.</p>');
    return gameHead(g, G) + body + hostBar(g);
  }

  if (g.type === 'plus') {
    body = `<section class="card qcard"><p class="q">${esc(q.t)}</p></section>`;
    if (g.step === 'q') body += answered ? `<p class="card center sent">Vote envoyé pour <b>${esc(pname(mine))}</b>. En attente des autres…</p>` :
      `<div class="choices">${S.players.map(choiceBtn).join('')}</div>`;
    else {
      const ids = S.players.map(p => p.id).filter(id => g.res.counts[id]).sort((a, b) => g.res.counts[b] - g.res.counts[a]);
      body += (g.res.top.length ? `<p class="win">${g.res.top.map(id => esc(pname(id))).join(' et ')}</p>` : '<p class="card center">Personne n\'a voté.</p>') +
        voteBars(g, ids, id => chip(player(id)));
    }
  }

  else if (g.type === 'prefere') {
    body = `<p class="kicker">Tu préfères…</p>`;
    if (g.step === 'q') {
      body += `<div class="duel">
        <button class="side a${mine === 'a' ? ' on' : ''}" data-act="ans" data-v="a" data-t="s" ${answered ? 'disabled' : ''}>${esc(q.a)}</button>
        <span class="ou">ou</span>
        <button class="side b${mine === 'b' ? ' on' : ''}" data-act="ans" data-v="b" data-t="s" ${answered ? 'disabled' : ''}>${esc(q.b)}</button></div>`;
    } else body += voteBars(g, ['a', 'b'], id => `<span class="opt ${id}">${esc(q[id])}</span>`);
  }

  else if (g.type === 'quiz' || g.type === 'drapeaux') {
    body = g.type === 'quiz' ? `<section class="card qcard"><p class="q">${esc(q.t)}</p>${g.step === 'q' ? timerBox() : ''}</section>`
      : `<section class="card qcard flagc"><span class="kicker">De quel pays est ce drapeau ?</span><img class="flag" src="${FLAG(q.f)}" alt="Drapeau à deviner">${g.step === 'q' ? timerBox() : ''}</section>`;
    body += `<div class="quiz">${q.c.map((c, i) => {
      let cls = 'qa';
      if (g.step === 'r') cls += i === q.k ? ' good' : (answered && mine.i === i ? ' bad' : ' dim');
      else if (answered && mine.i === i) cls += ' on';
      const who = g.step === 'r' ? Object.keys(g.ans).filter(id => g.ans[id].i === i).map(id => chip(player(id), ptsTag(g.res, id))).join('') : '';
      return `<button class="${cls}" data-act="ans" data-v="${i}" data-t="n" ${answered || g.step !== 'q' ? 'disabled' : ''}><i>${'ABCD'[i]}</i><span>${esc(c)}</span>${who ? `<div class="who">${who}</div>` : ''}</button>`;
    }).join('')}</div>`;
    if (g.step === 'r' && g.res.fast) body += `<p class="center muted">Le plus rapide : <b>${esc(pname(g.res.fast))}</b> (${(g.ans[g.res.fast].t / 1000).toFixed(1)} s)</p>`;
  }

  else if (g.type === 'imposteur') {
    const myWord = me.id === q.imp ? q.iw : q.w;
    if (g.step === 'q') {
      body = `<section class="card word"><span class="muted">Ton mot secret</span><div class="secret" data-act="peek">${esc(myWord)}</div><small class="muted">Ne le montre à personne. Touche le mot pour le cacher.</small></section>`;
      if (q.ph === 'talk') {
        body += `<section class="card center talk">${timerBox('Vote dans')}<p>Chacun dit <b>un mot</b> pour décrire le sien, à voix haute.<br>On commence par <b>${esc(pname(q.first))}</b>, puis dans le sens des aiguilles d'une montre. Faites plusieurs tours !</p><p class="muted">Attention : l'imposteur ne sait pas qu'il l'est.</p></section>`;
        wait = false;
      } else body += voteGrid(g, mine);
    } else body = impostorResult(g, `<div class="words"><div><span class="muted">Mot du groupe</span><b>${esc(q.w)}</b></div><div><span class="muted">Mot de l'imposteur</span><b>${esc(q.iw)}</b></div></div>`);
  }

  else if (g.type === 'piege') {
    const myQ = me.id === q.imp ? q.qb : q.qa;
    const answers = () => `<div class="card list">${S.players.filter(p => p.id in g.w).map(p => `<div class="ansrow">${chip(p, g.step === 'r' && p.id === q.imp ? '<em>imposteur</em>' : '')}<b>${esc(g.w[p.id])}</b></div>`).join('')}</div>`;
    if (g.step === 'q' && q.ph === 'write') {
      body = `<section class="card qcard"><span class="kicker">Ta question secrète</span><p class="q">${esc(myQ)}</p></section>`;
      body += me.id in g.w ? `<p class="card center sent">Ta réponse : <b>${esc(g.w[me.id])}</b>. En attente des autres…</p>` :
        `<form class="card" data-form="txt"><label for="txt">Ta réponse (courte)</label><input id="txt" maxlength="60" autocomplete="off" placeholder="Ta réponse"><button class="btn big">Valider</button></form>`;
      body += waitList(g.w); wait = false;
    } else if (g.step === 'q') {
      body = `<section class="card qcard"><span class="kicker">La question du groupe était</span><p class="q">${esc(q.qa)}</p>${q.ph === 'talk' ? timerBox('Vote dans') : ''}</section>`;
      body += answers();
      if (q.ph === 'talk') { body += `<p class="card center">Débattez : quelle réponse ne colle pas à la question ? Chacun peut se justifier.</p>`; wait = false; }
      else body += voteGrid(g, mine);
    } else body = impostorResult(g, `<p class="muted">Sa question était :</p><p><b>${esc(q.qb)}</b></p>`) + answers();
  }

  else if (g.type === 'pareil') {
    body = `<section class="card qcard"><span class="kicker">Écris…</span><p class="q">${esc(q.t)}</p><p class="muted">Pense comme les autres !</p></section>`;
    if (g.step === 'q') body += answered ? `<p class="card center sent">Ta réponse : <b>${esc(mine)}</b>. En attente des autres…</p>` :
      `<form class="card" data-form="txt"><label for="txt">Un seul mot ou une courte réponse</label><input id="txt" maxlength="30" autocomplete="off" placeholder="Ta réponse"><button class="btn big">Valider</button></form>`;
    else body += `<div class="results">${g.res.list.map(gr => `<div class="res${gr.ids.length > 1 ? ' top' : ''}"><div class="rl"><span class="opt">${esc(gr.label)}</span><b>${gr.ids.length}</b></div><div class="who">${gr.ids.map(id => chip(player(id), ptsTag(g.res, id))).join('')}</div></div>`).join('')}</div>`;
  }

  else if (g.type === 'reflex') {
    if (g.step === 'q') body = `<button id="rx" class="rx wait" data-act="tap"><b>Attends le vert…</b><small></small></button>`;
    else body = `<p class="win">${g.res.rows[0] && g.res.rows[0].v >= 0 ? esc(pname(g.res.rows[0].pid)) + ' gagne !' : 'Personne !'}</p>
      <div class="card list">${g.res.rows.map((r, i) => `<div class="lr"><span class="rk">${i + 1}</span>${chip(player(r.pid), ptsTag(g.res, r.pid))}<b>${r.v < 0 ? 'Faux départ' : r.v + ' ms'}</b></div>`).join('') || '<p class="muted">Personne n\'a touché.</p>'}</div>`;
  }

  else if (g.type === 'prix') {
    const eur = n => Number(n).toLocaleString('fr-FR', { minimumFractionDigits: n % 1 ? 2 : 0, maximumFractionDigits: 2 }).replace(/[\u202f\u00a0]/g, ' ') + ' €';
    body = `<section class="card qcard prixc"><span class="kicker">Combien ça coûte ?</span><p class="q">${esc(q.t)}</p><p class="shop">chez <b>${esc(q.e)}</b></p></section>`;
    if (g.step === 'q') body += answered ? `<p class="card center sent">Ton prix : <b>${esc(eur(mine))}</b>. En attente des autres…</p>` :
      `<form class="card" data-form="estim"><label for="num">Ton prix en euros</label><input id="num" type="number" inputmode="decimal" step="any" min="0" placeholder="Ex. 12,50"><button class="btn big">Valider</button></form>`;
    else body += `<p class="win">Prix : ${esc(eur(q.a))}</p><div class="card list">${g.res.rows.map((r, i) => `<div class="lr"><span class="rk">${i + 1}</span>${chip(player(r.pid), ptsTag(g.res, r.pid))}<b>${esc(eur(r.v))}</b><small>écart ${esc(eur(Math.round(r.d * 100) / 100))}</small></div>`).join('') || '<p class="muted">Aucune réponse.</p>'}</div><p class="center muted small">Prix indicatif, il peut varier selon le magasin et la date.</p>`;
  }

  else if (g.type === 'front') {
    const gu = player(q.gu), ar = player(q.ar), isGu = me.id === q.gu, isAr = me.id === q.ar;
    const word = q.words[q.i] || '';
    wait = false;
    if (g.step === 'r') {
      body = `<p class="win">${q.ok.length} mot${q.ok.length > 1 ? 's' : ''} trouvé${q.ok.length > 1 ? 's' : ''} !</p>
        <section class="card"><p class="center">${chip(gu, ptsTag(g.res, gu.id))} devinait</p>
        <h3>Trouvés <small>${q.ok.length}</small></h3><div class="pls">${q.ok.map(w => `<span class="wd ok">${esc(w)}</span>`).join('') || '<span class="muted">Aucun</span>'}</div>
        <h3>Passés <small>${q.ko.length}</small></h3><div class="pls">${q.ko.map(w => `<span class="wd">${esc(w)}</span>`).join('') || '<span class="muted">Aucun</span>'}</div></section>`;
    } else if (q.ph === 'ready') {
      body = `<section class="card center roles"><p><b style="color:${color(gu)}">${esc(gu.name)}</b> devine : téléphone sur le front, écran tourné vers les autres.</p>
        <p><b style="color:${color(ar)}">${esc(ar.name)}</b> valide les mots avec « Trouvé » ou « Passer ».</p>
        <p class="muted">Tous les autres font deviner, sans dire le mot !</p></section>`;
      body += isGu ? '<p class="card center big">Mets ton téléphone sur ton front, écran vers les autres. Le chrono démarre quand ' + esc(ar.name) + ' lance la manche.</p>' : '';
      if (isAr || isGu || isHost) body += `<button class="btn big" data-act="ans" data-v="go" data-t="s">C'est parti !</button>`;
    } else if (isGu) {
      body = `<div class="forehead"><div class="fw">${esc(word)}</div>${timerBox()}<small>${q.ok.length} trouvé${q.ok.length > 1 ? 's' : ''}</small></div>`;
    } else {
      body = `<section class="card qcard"><span class="kicker">${esc(gu.name)} doit deviner</span><p class="q">${esc(word)}</p>${timerBox()}</section>
        <p class="center"><b>${q.ok.length}</b> trouvé${q.ok.length > 1 ? 's' : ''} · ${q.ko.length} passé${q.ko.length > 1 ? 's' : ''}</p>`;
      if (isAr || isHost) body += `${isAr ? '' : '<p class="center muted">Tu es l\'hôte : tu peux aussi valider.</p>'}<div class="duel"><button class="side ok" data-act="ans" data-v="ok:${q.i}" data-t="s">Trouvé !</button><button class="side b" data-act="ans" data-v="ko:${q.i}" data-t="s">Passer</button></div>`;
      else body += `<p class="card center">${esc(ar.name)} valide les mots.</p>`;
    }
  }

  else if (g.type === 'bombe') {
    const h = player(q.h), mineB = q.h === me.id;
    wait = false;
    if (g.step === 'r') {
      const l = player(g.res.loser);
      body = `<div class="boom">BOUM !</div><p class="win">La bombe a explosé dans les mains de <span style="color:${color(l)}">${esc(l.name)}</span></p>
        <p class="center muted">Tous les autres gagnent 1 point.</p>`;
    } else {
      const syl = g.theme === 'syllabes' || (g.theme === 'mix' && q.p.length <= 3);
      body = `<section class="card center bombc${mineB ? ' mine' : ''}"><div class="bomb" aria-hidden="true"><span></span></div>
        <span class="muted">${mineB ? 'Tu as la bombe !' : 'La bombe est chez'}</span>
        ${mineB ? '' : `<div class="bigname" style="color:${color(h)}">${esc(h.name)}</div>`}
        <p class="kicker">${syl ? 'Un mot qui contient' : 'Cite'}</p><p class="q bombp">${esc(q.p)}</p></section>`;
      if (mineB) body += `<button class="btn big ok" data-act="ans" data-v="pass:${q.n}" data-t="s">Trouvé ! Je passe la bombe</button>`;
      else body += `<p class="center muted">Dis un mot à voix haute pour l'aider… ou pas !</p>`;
    }
  }

  else if (g.type === 'estim') {
    body = `<section class="card qcard"><p class="q">${esc(q.t)}</p>${q.u ? `<p class="muted">Réponse en ${esc(q.u)}</p>` : ''}</section>`;
    if (g.step === 'q') body += answered ? `<p class="card center sent">Ta réponse : <b>${esc(fmt(mine))}</b>. En attente des autres…</p>` :
      `<form class="card" data-form="estim"><label for="num">Ta réponse</label><input id="num" type="number" inputmode="decimal" step="any" placeholder="Un nombre"><button class="btn big">Valider</button></form>`;
    else body += `<p class="win">Réponse : ${esc(fmt(q.a))} ${esc(q.u)}</p><div class="card list">${g.res.rows.map((r, i) => `<div class="lr"><span class="rk">${i + 1}</span>${chip(player(r.pid), ptsTag(g.res, r.pid))}<b>${esc(fmt(r.v))}</b><small>écart ${esc(fmt(r.d))}</small></div>`).join('') || '<p class="muted">Aucune réponse.</p>'}</div>`;
  }

  else if (g.type === 'jamais') {
    body = `<section class="card qcard"><p class="q">${esc(q.t)}</p></section>`;
    if (g.step === 'q') body += answered ? `<p class="card center sent">Réponse envoyée. En attente des autres…</p>` :
      `<div class="duel"><button class="side a" data-act="ans" data-v="1" data-t="n">Moi si !</button><span class="ou">ou</span><button class="side b" data-act="ans" data-v="0" data-t="n">Jamais</button></div>`;
    else {
      const yes = Object.keys(g.ans).filter(id => g.ans[id] === 1), no = Object.keys(g.ans).filter(id => g.ans[id] === 0);
      body += `<section class="card"><h3>Moi si ! <small>${yes.length}</small></h3><div class="pls">${yes.map(id => chip(player(id))).join('') || '<span class="muted">Personne… vraiment ?</span>'}</div>
        <h3>Jamais <small>${no.length}</small></h3><div class="pls">${no.map(id => chip(player(id))).join('') || '<span class="muted">Personne</span>'}</div></section>`;
    }
  }

  else if (g.type === 'av') {
    const who = player(q.p), mineTurn = q.p === me.id;
    wait = false;
    body = `<section class="card center turn"><span class="muted">Au tour de</span><div class="bigname" style="color:${color(who)}">${esc(who.name)}</div></section>`;
    if (g.step === 'q') {
      if (mineTurn || isHost) body += `${!mineTurn ? '<p class="center muted">Tu es l\'hôte : tu peux choisir à sa place.</p>' : ''}<div class="duel"><button class="side a" data-act="ans" data-v="a" data-t="s">Action</button><span class="ou">ou</span><button class="side b" data-act="ans" data-v="v" data-t="s">Vérité</button></div>`;
      else body += `<p class="card center">${esc(who.name)} choisit : action ou vérité…</p>`;
    } else body += `<section class="card qcard av ${q.ch}"><span class="kicker">${q.ch === 'a' ? 'Action' : 'Vérité'}</span><p class="q">${esc(q.txt)}</p></section>`;
  }

  if (wait && g.type !== 'reflex') body += waitList(g.ans, (g.type === 'imposteur' || g.type === 'piege') ? 'ont voté' : 'ont répondu');
  if (wait && g.type === 'reflex') body += waitList(g.ans, 'ont touché');
  return gameHead(g, G) + body + hostBar(g);
}

/* ================= Espace admin ================= */
let adminOk = false, adminErr = '';
const modal = $('#modal');
function openAdmin() { adminErr = ''; modal.hidden = false; drawAdmin(); }
function closeAdmin() { modal.hidden = true; modal.innerHTML = ''; }
function drawAdmin() {
  if (!adminOk) {
    modal.innerHTML = `<form class="card sheet" data-form="admlogin">
      <div class="shead"><h2>Espace admin</h2><button type="button" class="btn ghost small" data-act="admclose">Fermer</button></div>
      <label for="admcode">Code admin</label>
      <input id="admcode" type="password" autocomplete="off" inputmode="numeric" maxlength="30">
      ${adminErr ? `<p class="err">${esc(adminErr)}</p>` : ''}
      <button class="btn big">Ouvrir</button></form>`;
    setTimeout(() => { const i = $('#admcode'); if (i) i.focus(); }, 50);
    return;
  }
  const off = cfg.off || [];
  modal.innerHTML = `<form class="card sheet" data-form="admsave">
    <div class="shead"><h2>Espace admin</h2><button type="button" class="btn ghost small" data-act="admclose">Fermer</button></div>
    ${netState !== 'ok' ? '<p class="err">Pas connecté au serveur : impossible d\'enregistrer pour le moment.</p>' : ''}
    <p class="muted">Les changements s'appliquent à tous ceux qui ouvrent le site.</p>
    <label for="a_title">Nom du site</label>
    <input id="a_title" maxlength="40" autocomplete="off" value="${esc(cfg.title)}">
    <label for="a_pw">Mot de passe d'accès au site</label>
    <input id="a_pw" maxlength="30" autocomplete="off" value="${esc(cfg.pw)}">
    <label for="a_gate">Message de l'écran d'accès</label>
    <textarea id="a_gate" maxlength="200" rows="2">${esc(cfg.gate)}</textarea>
    <label for="a_wel">Message d'accueil</label>
    <textarea id="a_wel" maxlength="200" rows="2">${esc(cfg.welcome)}</textarea>
    <label for="a_max">Nombre maximum de joueurs par salon</label>
    <input id="a_max" type="number" min="2" max="20" inputmode="numeric" value="${cfg.max}">
    <label for="a_talk">Temps de discussion par défaut (imposteur), en secondes</label>
    <input id="a_talk" type="number" min="15" max="600" inputmode="numeric" value="${cfg.talk}">
    <fieldset><legend>Jeux disponibles</legend>
      ${GAME_ORDER.map(t => `<label class="chk"><input type="checkbox" name="g" value="${t}" ${off.includes(t) ? '' : 'checked'}> ${esc(GAMES[t].name)}</label>`).join('')}
    </fieldset>
    ${adminErr ? `<p class="err">${esc(adminErr)}</p>` : ''}
    <button class="btn big">Enregistrer</button>
    <button type="button" class="btn ghost small" data-act="admreset">Remettre les réglages d'origine</button>
    <h2 class="devh">Appareils connectés</h2>
    <p class="muted">Les appareils qui ont ouvert le site. Un appareil bloqué ne peut plus jouer, même s'il recharge la page.</p>
    <div id="devlist"></div>
  </form>`;
  drawDevs();
}
const devices = {};
let devTimer = null;
function onDev(id, buf) {
  if (!/^[a-z0-9]{6,20}$/.test(id)) return;
  let m = null;
  if (buf && buf.length) { try { m = JSON.parse(buf.toString()); } catch { return; } }
  if (m && typeof m === 'object') devices[id] = m; else delete devices[id];
  clearTimeout(devTimer); devTimer = setTimeout(drawDevs, 200);
}
function ago(t) {
  const m = Math.round((Date.now() - t) / 60000);
  return m < 2 ? 'en ligne' : m < 60 ? 'il y a ' + m + ' min' : m < 1440 ? 'il y a ' + Math.round(m / 60) + ' h' : 'il y a ' + Math.round(m / 1440) + ' j';
}
function drawDevs() {
  const el = $('#devlist'); if (!el) return;
  const bans = cfg.bans || [];
  const ids = new Set([...Object.keys(devices), ...bans]);
  const rows = [...ids].map(id => ({ id, d: devices[id] || { n: '', k: 'Appareil inconnu', t: 0, r: '' } }))
    .sort((a, b) => bans.includes(b.id) - bans.includes(a.id) || (b.d.t || 0) - (a.d.t || 0));
  el.innerHTML = rows.length ? rows.map(({ id, d }) => {
    const b = bans.includes(id);
    return `<div class="dev${b ? ' banned' : ''}"><div><b>${esc(d.n || 'Sans pseudo')}</b>${id === dev ? ' <em class="tag">cet appareil</em>' : ''}${b ? ' <em class="tag red">bloqué</em>' : ''}
      <small>${esc(d.k || '')}${d.t ? ' · ' + ago(d.t) : ''}${d.r ? ' · salon ' + esc(d.r) : ''} · n° ${esc(id.slice(0, 6))}</small></div>
      <div class="devb">${id === dev ? '' : `<button type="button" class="btn small ${b ? 'alt' : ''}" data-act="${b ? 'unban' : 'ban'}" data-v="${esc(id)}">${b ? 'Débloquer' : 'Bloquer'}</button>`}
      ${b ? '' : `<button type="button" class="btn ghost small" data-act="forget" data-v="${esc(id)}" aria-label="Retirer de la liste">Retirer</button>`}</div></div>`;
  }).join('') : '<p class="muted">Aucun appareil pour l\'instant.</p>';
}
function saveCfg(n, keep) {
  n.t = Math.max(Date.now(), (cfg.t || 0) + 1);
  if (!n.bans) n.bans = cfg.bans || [];
  if (!pub(NS + '/cfg', JSON.stringify(n), true)) { adminErr = 'Pas connecté au serveur : réessaie dans un instant.'; return drawAdmin(); }
  cfg = n; store.set('sj_cfg', JSON.stringify(cfg));
  store.set('sj_pw', cfg.pw);
  if (S && isHost) { S.max = Math.max(S.players.length, cfg.max); if (!enabledGames().includes(S.sel.type)) S.sel.type = firstGame(); dirty(); }
  if (keep) drawDevs(); else closeAdmin();
  toast(keep ? 'C\'est fait' : 'Réglages enregistrés'); render(true);
}
modal.addEventListener('click', e => {
  if (e.target === modal) return closeAdmin();
  const b = e.target.closest('[data-act]'); if (!b) return;
  if (b.dataset.act === 'admclose') closeAdmin();
  if (b.dataset.act === 'admreset') saveCfg({ ...DEF_CFG, bans: cfg.bans || [] });
  const id = b.dataset.v;
  if (b.dataset.act === 'ban') saveCfg({ ...cfg, bans: [...new Set([...(cfg.bans || []), id])].slice(-200) }, true);
  if (b.dataset.act === 'unban') saveCfg({ ...cfg, bans: (cfg.bans || []).filter(x => x !== id) }, true);
  if (b.dataset.act === 'forget') { pub(NS + '/dev/' + id, '', true); delete devices[id]; drawDevs(); }
});
modal.addEventListener('submit', async e => {
  e.preventDefault();
  if (e.target.dataset.form === 'admlogin') {
    const typed = $('#admcode').value;
    if (adminOk || !$('#admcode')) return;
    if (hash(typed) === ADMIN) { adminOk = true; adminErr = ''; sub(NS + '/dev/+'); }
    else adminErr = 'Code admin incorrect';
    return drawAdmin();
  }
  const v = id => $('#' + id).value;
  const pw = cleanTxt(v('a_pw'), 30);
  if (!pw) { adminErr = 'Le mot de passe ne peut pas être vide.'; return drawAdmin(); }
  const off = GAME_ORDER.filter(t => !modal.querySelector(`input[name=g][value=${t}]`).checked);
  if (off.length === GAME_ORDER.length) { adminErr = 'Garde au moins un jeu.'; return drawAdmin(); }
  const clamp = (x, a, b, d) => { x = parseInt(x, 10); return isFinite(x) ? Math.min(b, Math.max(a, x)) : d; };
  saveCfg({ title: cleanTxt(v('a_title'), 40) || DEF_CFG.title, pw, gate: cleanTxt(v('a_gate'), 200) || DEF_CFG.gate, welcome: cleanTxt(v('a_wel'), 200) || DEF_CFG.welcome,
    max: clamp(v('a_max'), 2, 20, 5), talk: clamp(v('a_talk'), 15, 600, 90), off, bans: cfg.bans || [] });
});
async function waitCfg(ms) { const t0 = Date.now(); while (!cfgLive && Date.now() - t0 < ms) await sleep(150); }
$('#admin').addEventListener('click', openAdmin);

/* ================= Événements ================= */
function saveName() {
  const el = $('#name'); if (!el) return true;
  const n = cleanName(el.value);
  if (!n) { el.focus(); toast('Choisis d\'abord un pseudo'); return false; }
  me.name = n; store.set('sj_name', n); announce(); return true;
}
app.addEventListener('input', e => {
  if (e.target.id === 'code') e.target.value = e.target.value.toUpperCase().replace(/[^A-Z]/g, '').slice(0, 4);
  if (e.target.id === 'name') { me.name = cleanName(e.target.value); store.set('sj_name', me.name); clearTimeout(annT); annT = setTimeout(announce, 1500); }
});
app.addEventListener('submit', async e => {
  e.preventDefault();
  const f = e.target.dataset.form;
  if (f === 'gate') {
    const typed = $('#pw').value.trim();
    if (typed !== cfg.pw && !cfgLive) { await waitNet(6000); await waitCfg(3000); }
    if (typed === cfg.pw) { store.set('sj_pw', typed); err = ''; view = 'home'; render(true); resume(); }
    else { err = 'Mot de passe incorrect'; render(true); }
  } else if (f === 'join') {
    if (banned() || !saveName()) return;
    const c = $('#code').value.trim().toUpperCase();
    if (c.length !== 4) return toast('Le code fait 4 lettres');
    joinRoom(c);
  } else if (f === 'estim') {
    const v = parseFloat(String($('#num').value).replace(',', '.'));
    if (!isFinite(v)) return toast('Entre un nombre');
    sendAction({ k: 'ans', v });
  } else if (f === 'txt') {
    const v = cleanTxt($('#txt').value, 60);
    if (!v) return toast('Écris une réponse');
    sendAction({ k: 'ans', v });
  }
});
app.addEventListener('pointerdown', e => { if (e.target.closest('#rx')) { e.preventDefault(); reflexTap(); } });
app.addEventListener('click', e => {
  const b = e.target.closest('[data-act]');
  if (!b || b.disabled) return;
  const act = b.dataset.act, v = b.dataset.v;
  switch (act) {
    case 'create': if (banned()) break; if (saveName()) { err = ''; createRoom(); } break;
    case 'cancel': leaveRoom(true); break;
    case 'ans': sendAction({ k: 'ans', v: b.dataset.t === 'n' ? Number(v) : v }); break;
    case 'peek': b.classList.toggle('hid'); break;
    case 'share': {
      if (navigator.share) navigator.share({ title: cfg.title, text: 'Rejoins mon salon ' + code, url: v }).catch(() => {});
      else if (navigator.clipboard) navigator.clipboard.writeText(v).then(() => toast('Lien copié !'), () => toast(v));
      else toast(v);
      break;
    }
  }
  if (!isHost || !S) return;
  switch (act) {
    case 'sel': S.sel[b.dataset.k] = ['n', 'talk', 'time'].includes(b.dataset.k) ? Number(v) : v;
      if (b.dataset.k === 'type') S.sel.theme = 'mix';
      dirty(); break;
    case 'start': startGame(); break;
    case 'reveal': reveal(); break;
    case 'skip': { const sk = GAMES[S.g.type].skip(S.g); if (sk) sk[1](); break; }
    case 'next': nextRound(); break;
    case 'again': S.sel.type = S.g.type; startGame(); break;
    case 'stop': stopGame(); break;
    case 'kick': removePlayer(v, true); break;
    case 'resetsc': S.sc = {}; dirty(); break;
  }
});
$('#leave').addEventListener('click', () => {
  const l = $('#leave');
  if (l.dataset.c === '1') { l.dataset.c = ''; l.textContent = 'Quitter'; leaveRoom(false); }
  else { l.dataset.c = '1'; l.textContent = 'Sûr ?'; setTimeout(() => { l.dataset.c = ''; l.textContent = 'Quitter'; }, 3000); }
});

function resume() {
  const r = sess.get('sj_room', '');
  if (r && me.name) joinRoom(r);
}

startNet();
render(true);
if (view === 'home') resume();
})();
