'use strict';
/* Unísono: sala de música sincronizada, sin servidor propio.
   - Los mensajes viajan por relays MQTT públicos, cifrados con una clave que sale del código de sala.
   - Todos comparten un "reloj de sala"; la canción es una posición sobre ese reloj. */
const BROKERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
const $ = id => document.getElementById(id);
const rnd = n => { const a = 'abcdefghijkmnpqrstuvwxyz23456789'; return [...crypto.getRandomValues(new Uint8Array(n))].map(b => a[b % 32]).join(''); };
const enc = new TextEncoder(), dec = new TextDecoder();
const store = { get(k) { try { return localStorage.getItem(k); } catch { return null; } }, set(k, v) { try { localStorage.setItem(k, v); } catch {} } };
const me = { id: rnd(10), name: '', born: performance.now() };
const ROOM_RE = /^[a-z0-9]{16}$/, VID_RE = /^[\w-]{11}$/, KEY_RE = /^[a-z0-9]{8}$/;

/* ---------- MQTT mínimo sobre WebSocket ---------- */
class Mqtt {
  constructor(url, topic, onmsg, onstatus) { Object.assign(this, { url, topic, onmsg, onstatus, up: false, wait: 1000 }); this.open(); }
  open() {
    let ws; this.buf = new Uint8Array(0); this.seen = Date.now();
    try { ws = this.ws = new WebSocket(this.url, 'mqtt'); } catch { return; }
    ws.binaryType = 'arraybuffer';
    ws.onopen = () => this.send(0x10, [...this.str('MQTT'), 4, 2, 0, 60, ...this.str('uni' + rnd(16))]);
    ws.onmessage = e => { this.seen = Date.now(); this.feed(new Uint8Array(e.data), Date.now()); };
    ws.onclose = () => { if (ws !== this.ws) return; this.up = false; this.onstatus(); setTimeout(() => this.open(), this.wait); this.wait = Math.min(this.wait * 2, 20000); };
  }
  str(s) { const b = enc.encode(s); return [b.length >> 8, b.length & 255, ...b]; }
  send(type, body) {
    if (this.ws.readyState !== 1) return;
    let n = body.length; const h = [type];
    do { let d = n % 128; n = n >> 7; h.push(n ? d | 128 : d); } while (n);
    const p = new Uint8Array(h.length + body.length); p.set(h); p.set(body, h.length); this.ws.send(p);
  }
  pub(sub, data, retain) {
    if (!this.up) return;
    const t = this.str(this.topic + '/' + sub), b = new Uint8Array(t.length + data.length);
    b.set(t); b.set(data, t.length); this.send(0x30 | (retain ? 1 : 0), b);
  }
  tick() { // latido y detección de conexión muerta
    if (!this.up) return;
    const idle = Date.now() - this.seen;
    if (idle > 45000) { const w = this.ws; w.onclose = w.onmessage = null; w.close(); this.up = false; this.onstatus(); this.open(); }
    else if (idle > 20000) this.send(0xc0, []);
  }
  feed(chunk, at) {
    const b = new Uint8Array(this.buf.length + chunk.length); b.set(this.buf); b.set(chunk, this.buf.length);
    let o = 0;
    for (;;) {
      let len = 0, m = 0, i = o + 1, done = false;
      while (i < b.length && m < 28) { const d = b[i++]; len |= (d & 127) << m; m += 7; if (!(d & 128)) { done = true; break; } }
      if (!done || i + len > b.length) break;
      const type = b[o] >> 4, p = b.subarray(i, i + len);
      if (type === 2 && p[1] === 0) this.send(0x82, [0, 1, ...this.str(this.topic + '/#'), 0]);
      if (type === 9) { this.up = true; this.wait = 1000; this.onstatus(); }
      if (type === 3) { const tl = p[0] << 8 | p[1]; this.onmsg(p.slice(2 + tl + ((b[o] >> 1 & 3) ? 2 : 0)), this, at); }
      o = i + len;
    }
    this.buf = b.slice(o);
  }
}

/* ---------- Canal cifrado de la sala ---------- */
let room = '', key, links = [];
async function connect() {
  const raw = new Uint8Array(await crypto.subtle.digest('SHA-256', enc.encode('unisono-clave:' + room)));
  key = await crypto.subtle.importKey('raw', raw, 'AES-GCM', false, ['encrypt', 'decrypt']);
  const t = new Uint8Array(await crypto.subtle.digest('SHA-256', enc.encode('unisono-canal:' + room)));
  const topic = 'unisono1/' + [...t.slice(0, 16)].map(x => x.toString(16).padStart(2, '0')).join('');
  links = BROKERS.map(u => new Mqtt(u, topic, receive, status));
}
async function publish(msg, link, retain) {
  msg.f = me.id;
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const c = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, enc.encode(JSON.stringify(msg))));
  const out = new Uint8Array(12 + c.length); out.set(iv); out.set(c, 12);
  for (const l of link ? [link] : links) l.pub(retain ? 's' : 'm', out, retain);
}
async function receive(data, link, at) {
  let m;
  try { m = JSON.parse(dec.decode(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: data.slice(0, 12) }, key, data.slice(12)))); } catch { return; }
  if (!m || m.f === me.id || typeof m.f !== 'string') return;
  if (m.k === 'state') merge(m);
  else if (m.k === 'here') heard(m);
  else if (m.k === 'bye') { peers.delete(m.f); drawPeople(); }
  else if (m.k === 'ping' && m.to === me.id) publish({ k: 'pong', to: m.f, t0: m.t0, t1: at + offset }, link);
  else if (m.k === 'pong' && m.to === me.id && m.f === leader()) sample(+m.t0, +m.t1, at);
}
let everUp = false;
function status() {
  const up = links.some(l => l.up);
  $('net').textContent = up ? 'Conectado' : everUp ? 'Reconectando…' : 'Conectando…';
  if (up) { everUp = true; hello(); setTimeout(ping, 300); }
}

/* ---------- Personas y reloj de sala ---------- */
const peers = new Map(); // id -> {name, born (en mi reloj), seen, st}
let offset = 0, samples = [], lastLeader = me.id;
const now = () => Date.now() + offset;
function leader() { // la persona que lleva más tiempo presta su reloj
  let id = me.id, born = me.born;
  for (const [i, p] of peers) if (p.born < born - 3000 || (Math.abs(p.born - born) <= 3000 && i < id)) { id = i; born = p.born; }
  return id;
}
function hello() { publish({ k: 'here', n: me.name, age: performance.now() - me.born, st: myStatus(), v: play.v, q: items.size, hi: !hello.done }); hello.done = true; }
function heard(m) {
  const isNew = !peers.has(m.f), age = Number(m.age) || 0, old = peers.get(m.f);
  peers.set(m.f, { name: String(m.n || 'Invitado').slice(0, 24), born: old ? old.born : performance.now() - age, seen: Date.now(), st: String(m.st || '') });
  if (isNew) { hello(); if (entered) toast(peers.get(m.f).name + ' está en la sala'); }
  if (m.v < play.v || m.q < items.size) { clearTimeout(heard.t); heard.t = setTimeout(sendState, leader() === me.id ? 0 : 600); }
  checkLeader(); drawPeople();
}
function checkLeader() { const l = leader(); if (l !== lastLeader) { lastLeader = l; samples = []; ping.fast = 6; ping(); } }
function ping() { const l = leader(); if (l !== me.id) for (const k of links) if (k.up) publish({ k: 'ping', to: l, t0: Date.now() }, k); }
function sample(t0, t1, t2) {
  const rtt = t2 - t0; if (!(rtt >= 0 && rtt < 5000) || !isFinite(t1)) return;
  samples.push({ rtt, off: t1 + rtt / 2 - t2 }); if (samples.length > 24) samples.shift();
  const best = samples.reduce((a, b) => b.rtt < a.rtt ? b : a);
  if (Math.abs(best.off - offset) > 10) { offset = best.off; drift = []; }
}

/* ---------- Estado compartido ---------- */
const items = new Map(); // key -> {k,id,t,by,o,x}
let play = { v: 0, by: '', cur: null, on: false, pos: 0, at: 0 };
const list = () => [...items.values()].filter(i => !i.x).sort((a, b) => a.o - b.o || (a.k < b.k ? -1 : 1));
const cur = () => play.cur && items.get(play.cur);
const sendState = () => publish({ k: 'state', p: play, q: [...items.values()].sort((a, b) => a.o - b.o).slice(-150) }, null, true);
function merge(m) {
  for (const i of Array.isArray(m.q) ? m.q.slice(0, 150) : []) {
    if (!i || !KEY_RE.test(i.k) || !VID_RE.test(i.id)) continue;
    const h = items.get(i.k);
    if (!h) items.set(i.k, { k: i.k, id: i.id, t: String(i.t || '').slice(0, 150), by: String(i.by || '').slice(0, 24), o: +i.o || 0, x: !!i.x });
    else { h.x = h.x || !!i.x; if (!h.t && i.t) h.t = String(i.t).slice(0, 150); }
  }
  const p = m.p;
  if (p && Number.isFinite(p.v) && Number.isFinite(p.pos) && Number.isFinite(p.at) && (p.cur === null || KEY_RE.test(p.cur)) && (p.v > play.v || (p.v === play.v && String(p.by) > play.by))) {
    play = { v: p.v, by: String(p.by), cur: p.cur, on: !!p.on, pos: p.pos, at: p.at }; changed();
  }
  draw();
}
function setPlay(c) { play = { cur: play.cur, on: play.on, pos: 0, at: now(), ...c, v: play.v + 1, by: me.id }; changed(); sendState(); draw(); }
const position = () => play.on ? play.pos + (now() - play.at) / 1000 : play.pos; // negativo = cuenta previa
const start = (k, lead = 1500) => setPlay({ cur: k, on: true, pos: 0, at: now() + lead });
function advance() {
  const c = cur(), l = list(), n = c && l.find(i => i.o > c.o || (i.o === c.o && i.k > c.k));
  n ? start(n.k) : setPlay({ cur: null, on: false });
}

/* ---------- Reproductor y sincronía ---------- */
let yt, ready = false, loaded = null, entered = false, drift = [], playingSince = 0, lastFix = 0, seekLag = 0.25, seekSeen = false, fixes = 0;
let nudgeEnd = 0, away = false, wantSince = 0, needTap = false, ended = null, holding = false, adj = 0, errorMsg = '', ad = false, adT = 0, adAt = 0;
const S = { END: 0, PLAY: 1, PAUSE: 2, BUF: 3 };
function loadPlayer() {
  const s = document.createElement('script'); s.src = 'https://www.youtube.com/iframe_api';
  s.onerror = () => { errorMsg = 'No se pudo cargar YouTube. Revisa si lo bloquea una extensión.'; notice(); };
  document.head.append(s);
  window.onYouTubeIframeAPIReady = () => {
    yt = new YT.Player('yt', { width: '100%', height: '100%', playerVars: { controls: 0, disablekb: 1, playsinline: 1, rel: 0, fs: 0, origin: location.origin },
      events: { onReady: () => { ready = true; volume(); changed(); }, onStateChange: e => onState(e.data), onError: e => onError(e.data) } });
  };
}
function changed() { // cambió lo que debe sonar
  if (!ready || !entered) return;
  drift = []; lastFix = 0; fixes = 0; wantSince = Date.now();
  const c = cur();
  if (!c) { if (loaded) yt.stopVideo(); loaded = null; errorMsg = ''; needTap = away = ad = false; notice(); return; }
  if (loaded !== c.k) {
    loaded = c.k; ended = null; away = false; errorMsg = ''; playingSince = 0;
    const o = { videoId: c.id, startSeconds: Math.max(0, position()) };
    play.on ? yt.loadVideoById(o) : yt.cueVideoById(o);
  } else if (!away) {
    yt.seekTo(Math.max(0, position() + (play.on ? seekLag + adj / 1000 : 0)), true); lastFix = Date.now(); seekSeen = false;
    play.on ? yt.playVideo() : yt.pauseVideo();
  }
  notice();
}
function onState(s) {
  drift = [];
  if (s === S.PLAY) {
    playingSince = Date.now(); needTap = false;
    const c = cur(), d = yt.getVideoData && yt.getVideoData();
    if (c && !c.t && d && d.title && d.video_id === c.id) { c.t = d.title; draw(); }
    if (!play.on) { yt.pauseVideo(); }
    else if (away) { away = false; resync(); }
  } else playingSince = 0;
  if (s === S.PAUSE && play.on && !holding && loaded && position() > 0.5 && !nearEnd()) away = true;
  if (s === S.END && loaded === play.cur && play.on) finish();
  notice(); drawPeople();
}
const nearEnd = () => { const d = yt.getDuration(); return d > 0 && position() > d - 1.5; };
function finish(delay) { // avanza una sola persona; el resto es respaldo
  const k = play.cur; if (!k || ended === k) return; ended = k;
  setTimeout(() => { if (play.cur === k && play.on) advance(); ended = null; }, delay || (leader() === me.id ? 0 : 3000));
}
function onError(code) {
  errorMsg = [101, 150].includes(code) ? 'YouTube no permite reproducir este video fuera de su sitio.' : code === 100 ? 'Este video es privado o ya no existe.' : 'YouTube no pudo reproducir este video.';
  if (leader() === me.id && loaded === play.cur) { errorMsg += ' Pasando al siguiente…'; const k = play.cur; setTimeout(() => { if (play.cur === k) advance(); }, 4000); }
  notice();
}
function resync() { if (!ready || !loaded) return; lastFix = 0; drift = []; yt.seekTo(Math.max(0, position() + seekLag + adj / 1000), true); lastFix = Date.now(); seekSeen = false; yt.playVideo(); }
function rate(r) { try { yt.setPlaybackRate(r); } catch {} }
function sync() {
  if (!ready || !entered || !loaded || loaded !== play.cur) return;
  const st = yt.getPlayerState(), t = Date.now(), pos = position(), live = (yt.getVideoData() || {}).isLive;
  // Durante un anuncio YouTube dice "sin empezar" (-1), pero su tiempo avanza
  const ct = yt.getCurrentTime(); if (st === -1 && ct !== adT && ct > 0) adAt = t; adT = ct;
  const isAd = st === -1 && t - adAt < 3000;
  if (isAd !== ad) { ad = isAd; if (ad) needTap = false; else wantSince = t; notice(); drawPeople(); }
  if (nudgeEnd && t >= nudgeEnd) { nudgeEnd = 0; rate(1); drift = []; playingSince = t; }
  if (!play.on) return;
  if (pos < 0) { if (st === S.PLAY) { holding = true; yt.pauseVideo(); yt.seekTo(0, true); } if (holding && !sync.w) sync.w = setTimeout(() => { sync.w = 0; if (holding) { holding = false; if (play.on) yt.playVideo(); } }, -pos * 1000); return; }
  if (holding && !sync.w) { holding = false; yt.playVideo(); }
  const dur = yt.getDuration();
  if (!live && st !== -1 && dur > 0 && pos > dur + 1) return finish();
  if (away || ad) return;
  if (st !== S.PLAY && st !== S.BUF && t - wantSince > 3500 && !errorMsg) { if (!needTap) { needTap = true; notice(); drawPeople(); } return; }
  if (st !== S.PLAY || live || nudgeEnd || t - playingSince < 900 || t - lastFix < 1200) return;
  drift.push(yt.getCurrentTime() - pos - adj / 1000);
  if (drift.length < 7) return;
  const d = [...drift].sort((a, b) => a - b)[3]; drift = []; sync.d = d;
  if (!seekSeen && lastFix) { seekSeen = true; seekLag = Math.min(2, Math.max(0, seekLag - d * 0.7)); }
  if (Math.abs(d) < 0.05) { fixes = 0; return; }
  if (Math.abs(d) <= 0.6) { rate(d < 0 ? 1.25 : 0.75); nudgeEnd = t + Math.abs(d) * 4000; return; }
  if (t - lastFix > 3000 * Math.min(10, 1 + fixes)) { fixes++; lastFix = t; seekSeen = false; yt.seekTo(Math.max(0, pos + adj / 1000 + seekLag), true); }
}
function volume() { if (!ready) return; const m = $('mute').getAttribute('aria-pressed') === 'true'; m ? yt.mute() : yt.unMute(); yt.setVolume(+$('vol').value); }
function myStatus() {
  if (!cur()) return ''; if (errorMsg) return 'con problemas'; if (ad) return 'en un anuncio'; if (needTap) return 'por activar'; if (away) return 'en pausa';
  if (!play.on) return ''; return playingSince ? 'escuchando' : 'cargando';
}

/* ---------- Interfaz ---------- */
const mmss = s => { s = Math.max(0, Math.floor(s || 0)); const h = Math.floor(s / 3600), m = Math.floor(s / 60) % 60; return (h ? h + ':' + String(m).padStart(2, '0') : m) + ':' + String(s % 60).padStart(2, '0'); };
const el = (t, c, x) => { const e = document.createElement(t); if (c) e.className = c; if (x !== undefined) e.textContent = x; return e; };
function toast(s) { $('toast').textContent = s; $('toast').hidden = false; clearTimeout(toast.t); toast.t = setTimeout(() => $('toast').hidden = true, 2800); }
function notice() {
  const n = $('notice'), msg = errorMsg || (ad ? 'YouTube está mostrando un anuncio. Al terminar te pones al día con la sala.' : needTap ? 'Toca el video para activar el sonido en este dispositivo.' : away ? 'Pausaste solo en tu dispositivo. La sala sigue.' : '');
  n.hidden = !msg; n.firstElementChild.textContent = msg; n.lastElementChild.hidden = !(away && !errorMsg && !ad);
}
function draw() {
  const c = cur(), l = list();
  $('empty').hidden = !!c; $('empty').textContent = l.length ? 'La lista terminó. Elige una canción o agrega otra.' : 'Pega un link de YouTube para empezar.';
  $('title').textContent = c ? c.t || 'Video de YouTube' : l.length ? 'La lista terminó' : 'Todavía no suena nada';
  $('by').textContent = c ? 'La puso ' + c.by : '';
  $('play').textContent = play.on ? 'Pausar' : 'Reproducir'; $('play').disabled = !c; $('next').disabled = !c; $('seek').disabled = !c;
  $('qe').hidden = l.length > 0;
  $('queue').replaceChildren(...l.map(i => {
    const on = c && i.k === c.k, old = c && !on && i.o < c.o, li = el('li', on ? 'on' : old ? 'old' : '');
    const go = el('button', 'go'), im = el('img'), tx = el('span'), x = el('button', 'x', '×');
    im.src = 'https://i.ytimg.com/vi/' + i.id + '/mqdefault.jpg'; im.alt = ''; im.loading = 'lazy';
    tx.append(el('span', 't', i.t || 'Video de YouTube'), el('small', '', on ? 'Sonando ahora' : 'La puso ' + i.by));
    go.append(im, tx); go.onclick = () => start(i.k); go.title = 'Reproducir para toda la sala';
    x.setAttribute('aria-label', 'Quitar ' + (i.t || 'video')); x.onclick = () => { if (on) advance(); i.x = true; sendState(); draw(); };
    li.append(go, x); return li;
  }));
}
function drawPeople() {
  const all = [[me.id, { name: me.name + ' (tú)', st: myStatus() }], ...peers];
  const sig = JSON.stringify(all.map(([i, p]) => [i, p.name, p.st])); if (sig === drawPeople.s) return; drawPeople.s = sig;
  $('ph').textContent = 'En la sala: ' + all.length;
  $('people').replaceChildren(...all.map(([id, p]) => {
    const li = el('li'), b = el('b', '', [...p.name][0].toUpperCase()); b.style.background = `hsl(${[...id].reduce((a, c) => a * 31 + c.charCodeAt(0) >>> 0, 7) % 90 + 285} 80% 80%)`;
    li.append(b, el('span', '', p.name)); if (p.st) li.append(el('small', '', p.st)); return li;
  }));
}
function videoId(s) {
  s = s.trim(); if (VID_RE.test(s)) return s;
  const m = s.match(/https?:\/\/\S+/); if (m) s = m[0]; else s = 'https://' + s;
  let u; try { u = new URL(s); } catch { return null; }
  const h = u.hostname.replace(/^(www|m|music)\./, '');
  const id = h === 'youtu.be' ? u.pathname.split('/')[1] : /^youtube(-nocookie)?\.com$/.test(h) ? u.searchParams.get('v') || (u.pathname.match(/^\/(?:shorts|live|embed|v)\/([\w-]{11})/) || [])[1] : null;
  return id && VID_RE.test(id) ? id : null;
}
async function titleOf(id) {
  const w = 'https://www.youtube.com/watch?v=' + id;
  for (const u of ['https://www.youtube.com/oembed?format=json&url=', 'https://noembed.com/embed?url=']) {
    try { const j = await (await fetch(u + encodeURIComponent(w), { signal: AbortSignal.timeout(4000) })).json(); if (j.title) return String(j.title).slice(0, 150); } catch {}
  } return '';
}
$('add').onsubmit = async e => {
  e.preventDefault(); const raw = $('url').value, id = videoId(raw);
  $('adde').textContent = id ? '' : /[?&]list=|\/playlist/.test(raw) ? 'Ese link es de una lista completa. Abre una canción y pega su link.' : 'No reconozco ese link. Copia el de un video de YouTube.';
  if (!id) return;
  $('url').value = ''; const i = { k: rnd(8), id, t: '', by: me.name, o: now(), x: false };
  items.set(i.k, i); cur() ? (sendState(), draw(), toast('Agregada a la lista')) : start(i.k);
  const t = await titleOf(id); if (t) { i.t = t; sendState(); draw(); }
};
$('play').onclick = () => { const p = Math.max(0, position()); setPlay({ on: !play.on, pos: p, at: now() + (play.on ? 0 : 400) }); };
$('next').onclick = advance;
let dragging = false;
$('seek').oninput = () => { dragging = true; $('tc').textContent = mmss(+$('seek').value); };
$('seek').onchange = () => { dragging = false; setPlay({ pos: +$('seek').value, at: now() + 400 }); };
$('vol').oninput = volume;
$('mute').onclick = () => { const m = $('mute').getAttribute('aria-pressed') !== 'true'; $('mute').setAttribute('aria-pressed', m); $('mute').textContent = m ? 'Activar sonido' : 'Silenciar'; volume(); };
$('adj').oninput = () => { adj = +$('adj').value; $('adjv').textContent = (adj > 0 ? '+' : '') + adj + ' ms'; store.set('unisono-ajuste', adj); drift = []; };
$('notice').lastElementChild.onclick = () => { away = false; resync(); notice(); };
$('share').onclick = async () => {
  const url = location.href;
  if (navigator.share && matchMedia('(pointer:coarse)').matches) { try { await navigator.share({ title: 'Unísono', text: 'Escuchemos música al mismo tiempo:', url }); } catch {} return; }
  try { await navigator.clipboard.writeText(url); toast('Link copiado. Mándaselo a quien quieras.'); } catch { prompt('Copia este link:', url); }
};

/* ---------- Entrada ---------- */
const hash = () => { const h = location.hash.slice(1).toLowerCase(); return ROOM_RE.test(h) ? h : ''; };
function gate() {
  room = hash(); $('joinf').hidden = !!room;
  if (room) { $('gh').textContent = 'Te invitaron a escuchar juntos.'; $('gp').textContent = 'Entra y oirás lo mismo que el resto de la sala, en el mismo segundo.'; $('enterb').textContent = 'Entrar a la sala'; }
}
$('name').value = store.get('unisono-nombre') || '';
adj = +store.get('unisono-ajuste') || 0; $('adj').value = adj; $('adjv').textContent = (adj > 0 ? '+' : '') + adj + ' ms';
$('joinf').onsubmit = e => { e.preventDefault(); const m = $('code').value.trim().toLowerCase().match(/(?:^|#)([a-z0-9]{16})$/); if (m) location.hash = m[1]; else $('codee').textContent = 'Ese link no es de una sala. Pide que te lo manden de nuevo.'; };
addEventListener('hashchange', () => { if (!entered) gate(); else if (hash() !== room) location.reload(); });
$('enter').onsubmit = async e => {
  e.preventDefault(); me.name = $('name').value.trim(); if (!me.name || entered) return;
  store.set('unisono-nombre', me.name); entered = true; me.born = performance.now();
  if (!room) { room = rnd(16); history.replaceState(null, '', '#' + room); }
  $('gate').hidden = true; $('room').hidden = false; draw(); drawPeople(); loadPlayer(); await connect(); beat(); wake();
};
gate();
if (/iPhone|iPad/.test(navigator.userAgent) || (/Mac/.test(navigator.platform) && navigator.maxTouchPoints > 1)) $('vol').hidden = true; // iOS solo deja cambiar el volumen con los botones

/* ---------- Pulso (en un worker, para que no se duerma en segundo plano) ---------- */
let n = 0;
function beat() {
  const run = () => {
    n++; sync();
    if (n % 2 === 0 && !dragging) { const d = ready && loaded ? yt.getDuration() || 0 : 0, p = cur() ? Math.max(0, d ? Math.min(d, position()) : position()) : 0; $('seek').max = Math.max(1, Math.floor(d)); $('seek').value = p; $('tc').textContent = mmss(p); $('td').textContent = mmss(d); }
    if (n % 16 === 0) { hello(); links.forEach(l => l.tick()); for (const [i, p] of peers) if (Date.now() - p.seen > 16000) peers.delete(i); checkLeader(); drawPeople(); }
    if (ping.fast > 0 ? n % 2 === 0 : n % 40 === 0) { if (ping.fast > 0) ping.fast--; ping(); }
  };
  try { const w = new Worker(URL.createObjectURL(new Blob(['setInterval(()=>postMessage(0),250)']))); w.onmessage = run; w.onerror = () => setInterval(run, 250); } catch { setInterval(run, 250); }
}
async function wake() { try { await navigator.wakeLock.request('screen'); } catch {} }
document.addEventListener('visibilitychange', () => { if (document.visibilityState === 'visible' && entered) { wake(); hello(); samples = []; ping.fast = 4; if (away && play.on) { away = false; resync(); notice(); } } });
addEventListener('pagehide', () => { if (entered && key) publish({ k: 'bye' }); });
