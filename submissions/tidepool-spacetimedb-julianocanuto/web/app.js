// Tidepool browser client. Speaks the core contract (docs/CORE.md) plus
// Tidepool's fishing extensions over a WebSocket bridge (the bridge speaks
// UDP or TCP to the server and hands us the plain frame stream). The look:
// harbor-navy chrome, sun-gold for money, coral for you, Fortnite
// tier colors for loot, and the same flat-vector fish art.
import { FightSim } from './sim.js?v=4';
import { fishSvg } from './fish.js?v=4';
import * as T from './terrain.js?v=9';

// ------------------------------------------------------------ protocol
// core: HELLO, MOVE, USE, LAYER; 0xA0+ are Tidepool's extensions
const C = { HELLO: 1, MOVE: 2, USE: 3, LAYER: 4, CAST: 0xa1, HOOK: 0xa2, FIGHT_END: 0xa3, SELL: 0xa4, BUY_BOAT: 0xa5, OPEN_BOX: 0xa6, PICK: 0xa7, CHAT: 0xa8 };
const S = { WELCOME: 0x81, STATE: 0x82, LEAVE: 0x83, INFO: 0x84, RESULT: 0x85, HOTSPOT: 0x86, TICK_END: 0x87, REJECT: 0x88, FISH: 0xa1, WALLET: 0xa2, CHAT: 0xa3, FEED: 0xa4, WORLD: 0xa5, BOBBERS: 0xa6 };
// USE outcomes (data/core.json): what a crab trap turns up
const TRAP = ['a hermit crab', 'a blue crab', 'a stone crab', 'a lobster', 'a sunken coin purse', 'a pirate’s doubloon'];
const F = { CAST_OK: 1, NIBBLE: 2, BITE: 3, FIGHT: 4, CAUGHT: 5, ESCAPED: 6, SPOOKED: 7, MISSED: 8 };
const REJECT = { 1: 'Not right now', 2: 'Too far. Cast closer.', 3: 'That’s not open water', 4: 'You need a bigger boat for that water', 5: 'Cooler is full. Sell at a fish house.', 6: 'Walk up to a fish house first', 7: 'Not enough money', 8: 'You already own that', 9: 'Buy the previous boat first', 10: 'Sold out. Time for a better box.', 11: 'Your cooler is empty', 12: 'Slow down a little', 13: 'Invalid input', 14: 'Pick an upgrade from your box first', 15: 'The trap needs a second to reset', 16: 'You can only launch or land at a fish house dock' };
const TOWNS = ['Gulf Shores', 'Orange Beach', 'Perdido Key', 'Pensacola', 'Navarre', 'Destin', 'Panama City', 'Port St. Joe', 'Apalachicola', 'Cedar Key'];
const STYLE_TITLE = ['Fish on! A steady puller', 'Fish on! It darts around', 'Fish on! A bulldog that dives hard', 'Fish on! A runner, watch the long runs', 'Fish on! A jumper, watch for leaps'];
const enc = new TextEncoder();
const dec = new TextDecoder();

class W {
  constructor(op) { this.b = []; this.op = op; }
  u8(v) { this.b.push(v & 255); return this; }
  u16(v) { this.b.push(v & 255, (v >> 8) & 255); return this; }
  u32(v) { this.b.push(v & 255, (v >> 8) & 255, (v >> 16) & 255, (v >>> 24) & 255); return this; }
  f32(v) { const a = new Uint8Array(new Float32Array([v]).buffer); this.b.push(...a); return this; }
  str(s) { const a = enc.encode(s).slice(0, 255); this.b.push(a.length, ...a); return this; }
  bytes() { const n = this.b.length + 1; return new Uint8Array([n & 255, n >> 8, this.op, ...this.b]); }
}
class R {
  constructor(dv, p, end) { this.dv = dv; this.p = p; this.end = end; }
  u8() { return this.dv.getUint8(this.p++); }
  i8() { return this.dv.getInt8(this.p++); }
  u16() { const v = this.dv.getUint16(this.p, true); this.p += 2; return v; }
  u32() { const v = this.dv.getUint32(this.p, true); this.p += 4; return v; }
  u64() { const lo = this.dv.getUint32(this.p, true), hi = this.dv.getUint32(this.p + 4, true); this.p += 8; return hi * 4294967296 + lo; }
  f32() { const v = this.dv.getFloat32(this.p, true); this.p += 4; return v; }
  f64() { const v = this.dv.getFloat64(this.p, true); this.p += 8; return v; }
  str() { const n = this.u8(); const s = dec.decode(new Uint8Array(this.dv.buffer, this.dv.byteOffset + this.p, n)); this.p += n; return s; }
}

// ------------------------------------------------------------ state
let G = null; // game_data.json
let ws = null;
let rx = new Uint8Array(0);
const me = { id: 0, x: 0, y: 0, rx: 0, ry: 0, hx: 1, hy: 0, spd: 0, state: 0, layer: 0, name: '', tick: 0 };
const ents = new Map();
const wallet = { cents: 0, cooler: 0, cap: 6, boat: 0, vessel: 0, bought: [0, 0, 0], sinceEpic: [0, 0, 0], sinceLeg: [0, 0, 0], stats: [0, 0, 0, 0, 0, 0], dex: 0, box: null, seen: false };
let frenzies = [];
let density = new Uint8Array(1024);
let online = 0;
let fishing = null;
let fight = null;
let moveSeq = 0, dir = [0, 0];
let useSeq = 0, layerSeq = 0;
const keys = new Set();
let zoom = 3.2;
let mouse = null; // stage px
let coolerValue = 0;
const pb = new Map();          // species -> { wh, n } this session
const serverBest = new Map();  // species -> { wh, name } heard on the radio
const bigCatches = [];         // notable catches heard on the radio
const fx = [];
let boxPrice = null, picking = false, catchArmedAt = 0;

const $ = (s) => document.querySelector(s);
const canvas = $('#scene');
const ctx = canvas.getContext('2d');
const mini = $('#minimap');
const mctx = mini.getContext('2d');
let CW = 0, CH = 0;

const fmt$ = (c) => '$' + (c / 100).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const fmtLb = (wh) => (wh / 100).toLocaleString('en-US', { minimumFractionDigits: wh < 1000 ? 2 : 1, maximumFractionDigits: wh < 1000 ? 2 : 1 });
const esc = (s) => String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const tierColor = (r) => G.rarities[r].color;
const statEff = (i, total) => G.stats[i].cap * (1 - Math.exp(-total / G.stats[i].cap));
const kb = (k) => `<span class="k">${k}</span>`;
const TOUCH = window.matchMedia('(pointer: coarse)').matches;
if (TOUCH) {
  document.querySelector('.join-keys').innerHTML = '<span>Thumb stick to walk &amp; steer</span><span>Tap the water to cast</span><span>Tap to hook, hold to reel</span>';
  document.querySelector('.fight-help').textContent = 'Hold your finger down to raise the bar. Keep the fish inside it.';
}

function send(w) { if (ws && ws.readyState === 1) ws.send(w.bytes()); }

// One stroke icon family (24px grid, 1.8 stroke, currentColor) for the chrome.
const icon = (d, cls = '') => `<svg class="ico ${cls}" viewBox="0 0 24 24" aria-hidden="true"><path d="${d}"/></svg>`;
const ICON = {
  0: 'M3 12a9 9 0 0 1 18 0ZM12 12v8M8 20.5h8',
  1: 'M8 21l2-12h4l2 12M6.5 9h11M12 9V4.5M15 4.5h2.5M9.3 15h5.4',
  2: 'M2.5 9.5c2.3-1.8 4.7-1.8 7 0s4.7 1.8 7 0 3.4-1.4 5 0M2.5 15.5c2.3-1.8 4.7-1.8 7 0s4.7 1.8 7 0 3.4-1.4 5 0',
  lock: 'M6.5 11h11v9h-11ZM8.8 11V8.2a3.2 3.2 0 0 1 6.4 0V11',
  box: 'M3.5 9h17v10.5h-17ZM3.5 9l2-4h13l2 4M10 9v3.5h4V9',
  check: 'M5 12.5l4.5 4.5L19 7.5',
  book: 'M5 4.5h10.5a3 3 0 0 1 3 3v12H8a3 3 0 0 1-3-3ZM5 16.5a3 3 0 0 1 3-3h10.5',
  up: 'M4 17l5.5-5.5 4 4L20 9M14.5 9H20v5.5',
  bird: 'M2.5 10c3-2.4 5.6-2.2 9.5 1.6 3.9-3.8 6.5-4 9.5-1.6',
  release: 'M4 12a8 8 0 0 1 14-5.3M20 12a8 8 0 0 1-14 5.3M18.5 3v4h-4M5.5 21v-4h4',
  house: 'M4 11l8-6.5 8 6.5M6 9.5V20h12V9.5M10 20v-5h4v5',
  pin: 'M12 21s-6.5-6-6.5-11a6.5 6.5 0 0 1 13 0c0 5-6.5 11-6.5 11ZM12 12.3a2.3 2.3 0 1 0 0-4.6 2.3 2.3 0 0 0 0 4.6Z',
};

// ------------------------------------------------------------ boats
// Side profiles, bow to the right, waterline at y = 0. HULL is the owner's color.
function outboard(xr, fill, leg) {
  return [[`M${xr - 13} -37Q${xr - 14.5} -27 ${xr - 9} -22L${xr} -22L${xr} -36Q${xr - 6} -40 ${xr - 13} -37Z`, fill],
          [`M${xr - 8} -22L${xr - 3} -22L${xr - 3.6} 4L${xr - 7.4} 4Z`, leg]];
}
const BOAT_ART = {
  1: { box: [-68, -52, 126, 60], parts: [
    ['M-62 -30Q-63.5 -21 -58 -16L-49 -16L-49 -29Q-55 -33 -62 -30Z', '#1F252B'],
    ['M-61.5 -27.4Q-56 -30.8 -50 -27.8L-50 -26.4Q-56 -29.2 -61.5 -26Z', 'rgba(255,255,255,.4)'],
    ['M-57 -16L-52 -16L-52.6 4L-56.4 4Z', '#2B3238'],
    ['M-48 -12L28 -14Q44 -15 53 -19L47 -8Q40 1 24 3L-46 3Z', 'HULL'],
    ['M-46 -5L30 -5.5Q41 -6.5 46.5 -8.6L47 -8Q40 1 24 3L-46 3Z', 'rgba(8,20,32,.16)'],
    ['M-48 -12L28 -14Q44 -15 53 -19L52.3 -17.2Q44 -13.2 28 -12L-48 -10Z', '#F5F7F8'],
    ['M-46 -1.8L28 -1.8Q38 -2.2 44.4 -5.2L43.6 -3.6Q38 -0.6 28 -0.2L-46 -0.2Z', '#13222E'],
    ['M-15 -13L-6 -13L-6 -22L-15 -22Z', '#E1E7EA'],
    ['M-16 -22.5L-5 -22.5L-5 -25L-16 -25Z', '#56636D'],
    ['M-3 -13L14 -13.6L14 -25L4 -25Z', '#F5F7F8'],
    ['M4 -25L14 -25L16.6 -31L8.6 -31Z', 'rgba(150,206,232,.9)'],
    ['M-4.6 -13L-4.6 -44L-3 -44L-3 -13Z', '#C5CED4'],
    ['M15.4 -13.4L14 -44L15.6 -44L17 -13.4Z', '#C5CED4'],
    ['M-11 -43.4L23 -43.4L21 -48L-9 -48Z', '#24303A'],
  ], strokes: [['M30 -14L30 -18.5M40 -15L40 -19.5M30 -18.5L46 -21', '#D7DEE3', 0.8]] },
  2: { box: [-92, -120, 178, 128], parts: [
    ...outboard(-79.5, '#AEB7BE', '#2A3036'), ...outboard(-77, '#C3CBD1', '#2A3036'),
    ...outboard(-74.5, '#D7DDE1', '#2A3036'), ...outboard(-72, '#EEF1F3', '#2A3036'),
    ['M-72 -20L40 -22Q62 -24 80 -32L71 -14Q62 0 38 4L-70 4Z', 'HULL'],
    ['M-70 -7L40 -7.6Q56 -9 66 -12.5L71 -14Q62 0 38 4L-70 4Z', 'rgba(8,20,32,.18)'],
    ['M-72 -20L40 -22Q62 -24 80 -32L78.6 -28.8Q62 -21 40 -18.6L-72 -16.6Z', '#F5F7F8'],
    ['M-70 -3.2L40 -3.2Q52 -3.8 61 -7.2L60 -5.2Q52 -1.8 40 -1.4L-70 -1.4Z', '#F5F7F8'],
    ['M8 -12.6L28 -13.2L27.4 -10.6L8 -10.2Z', 'rgba(16,30,44,.85)'],
    ['M-33 -21L-20 -21L-20 -31L-33 -31Z', '#E1E7EA'],
    ['M-34 -31.5L-19 -31.5L-19 -35L-34 -35Z', '#56636D'],
    ['M-14 -21L30 -22L30 -40L2 -40Q-10 -37 -14 -30Z', '#F5F7F8'],
    ['M2 -40L30 -40L33.6 -50L9 -50Z', 'rgba(150,206,232,.9)'],
    ['M-13 -22L-11 -63L-8.6 -63L-10.6 -22Z', '#D1D8DD'],
    ['M33 -50L37 -63L39.4 -63L35.4 -50Z', '#D1D8DD'],
    ['M-22 -62L47 -62Q49.6 -64.5 47 -67L-19 -67Z', '#F5F7F8'],
    ['M-22 -62L47 -62L46.4 -63.6L-21.4 -63.6Z', '#B6C0C7'],
    ['M6 -67Q8 -73.5 15 -73.5Q22 -73.5 24 -67Z', '#F5F7F8'],
  ], strokes: [
    ['M-16 -66L-60 -112', '#CDD5DA', 1.1], ['M-4 -66L-40 -117', '#CDD5DA', 1.1],
    ['M40 -22L40 -27.5M50 -23.6L50 -29M60 -26.4L60 -31M38 -27.5L60 -31L74 -35.5', '#DCE3E8', 0.9],
  ] },
};
const HULL_DEFAULT = { 1: '#79C3BF', 2: '#1D3A5C' };
function boatSvg(level, { width = 120, hull = HULL_DEFAULT[level], water = true } = {}) {
  const a = BOAT_ART[level]; const [x, y, w, h] = a.box;
  const parts = a.parts.map(([d, f]) => `<path d="${d}" fill="${f === 'HULL' ? hull : f}"/>`).join('');
  const strokes = a.strokes.map(([d, c, sw]) => `<path d="${d}" fill="none" stroke="${c}" stroke-width="${sw}" stroke-linecap="round"/>`).join('');
  let sea = '';
  if (water) {
    let d = `M${x} 0.6`;
    for (let i = x; i < x + w; i += 10) d += 'q2.5 -1.6 5 0t5 0';
    sea = `<rect x="${x}" y="0.6" width="${w}" height="${y + h}" fill="#1B6B93"/><path d="${d}" fill="none" stroke="#E9F7FB" stroke-width="1.3" stroke-linecap="round"/>`;
  }
  return `<svg class="boat-art" viewBox="${x} ${y} ${w} ${h}" width="${width}" height="${(width * h / w).toFixed(1)}" aria-hidden="true">${strokes}${parts}${sea}</svg>`;
}

// ------------------------------------------------------------ per-player look
const SHIRTS = ['#3B82C4', '#2BA88A', '#D9A62E', '#8E6AD1', '#D0607F', '#3FA7C9', '#7A9A3A', '#C9773A'];
const SKINS = ['#F1C7A0', '#D9A47A', '#B47A52', '#8A5A3A', '#E8B994'];
const LOOKS = new Map();
function lookFor(id, isMe) {
  const key = isMe ? 'me' : id;
  let L = LOOKS.get(key);
  if (!L) {
    let h = Math.imul(id ^ 0x9e3779b9, 0x85ebca6b) >>> 0; h = (h ^ (h >>> 13)) >>> 0; h = Math.imul(h, 0xc2b2ae35) >>> 0; h = (h ^ (h >>> 16)) >>> 0;
    const shirt = isMe ? '#FF6A45' : SHIRTS[h % SHIRTS.length];
    L = { shirt, skin: SKINS[(h >>> 3) % SKINS.length], hat: (h >>> 5) % 2 ? '#F2EAD3' : '#24323E',
      bay: mix(shirt, '#FFFFFF', 0.28), big: mix(shirt, '#0E1A28', 0.5), phase: (h % 628) / 100 };
    LOOKS.set(key, L);
  }
  return L;
}

// ------------------------------------------------------------ boot
// the core terrain map: where you can walk (layer 0) and sail (layer 1)
fetch('data/tidepool_terrain.txt').then((r) => (r.ok ? r.text() : '')).then((t) => { if (t) T.loadMap(t); }).catch(() => {});
fetch('data/game_data.json').then((r) => r.json()).then((g) => {
  G = g;
  buildMinimapBase();
  const [bx, by] = T.buildingPos(5); // the join screen floats over Destin
  me.rx = me.x = bx + 70; me.ry = me.y = by + 20;
  renderHUD();
  $('#join-name').focus();
});

$('#join-form').addEventListener('submit', (e) => {
  e.preventDefault();
  if (!G) return;
  connect($('#join-name').value.trim() || 'Angler');
});

function connect(name) {
  const proto = location.protocol === 'https:' ? 'wss' : 'ws';
  ws = new WebSocket(`${proto}://${location.host}/ws`);
  ws.binaryType = 'arraybuffer';
  ws.onopen = () => send(new W(C.HELLO).str(name));
  ws.onmessage = (ev) => onBytes(new Uint8Array(ev.data));
  ws.onclose = () => {
    showModal(`<div class="m-gone"><h2>Lost the connection</h2><p>The server closed the line. Reload to jump back in.</p><button class="btn big" data-reload>Reload</button></div>`);
  };
  $('#join').classList.add('hidden');
  $('#keys').classList.remove('hidden');
  setTimeout(() => $('#keys').classList.add('hidden'), 45000);
}

function onBytes(chunk) {
  const buf = new Uint8Array(rx.length + chunk.length);
  buf.set(rx); buf.set(chunk, rx.length);
  const dv = new DataView(buf.buffer);
  let p = 0;
  while (buf.length - p >= 2) {
    const len = dv.getUint16(p, true);
    if (buf.length - p - 2 < len) break;
    const op = buf[p + 2];
    try { handle(op, new R(dv, p + 3, p + 2 + len)); } catch (e) { console.error('bad packet', op, e); }
    p += 2 + len;
  }
  rx = buf.slice(p);
}

// ------------------------------------------------------------ messages
function handle(op, r) {
  switch (op) {
    case S.WELCOME: {
      me.id = r.u32(); me.tick = r.u32(); me.x = me.rx = r.f32(); me.y = me.ry = r.f32(); me.name = r.str();
      sys(`You’re on the air as <b>${esc(me.name)}</b>. Walk to the surf and click the water to cast.`);
      break;
    }
    case S.STATE: {
      const tick = r.u32(); const n = r.u16();
      for (let i = 0; i < n; i++) {
        const id = r.u32(), x = r.f32(), y = r.f32(), st = r.u8();
        let e = ents.get(id);
        if (!e) { e = { id, x, y, rx: x, ry: y, name: '', hx: 1, hy: 0, spd: 0, bdx: 0, bdy: 0 }; ents.set(id, e); }
        if (Number.isNaN(e.rx)) { e.rx = x; e.ry = y; }
        const dx = x - e.x, dy = y - e.y;
        if (dx * dx + dy * dy > 0.01) { const l = Math.hypot(dx, dy); e.hx = dx / l; e.hy = dy / l; }
        e.x = x; e.y = y; e.state = st; e.tick = tick;
      }
      break;
    }
    case S.LEAVE: { r.u32(); const n = r.u16(); for (let i = 0; i < n; i++) { const id = r.u32(); ents.delete(id); LOOKS.delete(id); } break; }
    case S.INFO: {
      const id = r.u32(), name = r.str();
      let e = ents.get(id);
      if (!e) { e = { id, x: 0, y: 0, rx: NaN, ry: NaN, hx: 1, hy: 0, spd: 0, bdx: 0, bdy: 0 }; ents.set(id, e); }
      e.name = name;
      break;
    }
    case S.BOBBERS: {
      r.u32(); const n = r.u16();
      for (let i = 0; i < n; i++) {
        const id = r.u32(), bdx = r.i8(), bdy = r.i8();
        const e = ents.get(id);
        if (e) { e.bdx = bdx; e.bdy = bdy; }
      }
      break;
    }
    case S.RESULT: {
      r.u32(); const outcome = r.u16(); r.u64();
      const found = TRAP[outcome] || 'something';
      toast(`Crab trap: ${found}!`);
      break;
    }
    case S.HOTSPOT: break; // the Big Frenzy also arrives in WORLD
    case S.TICK_END: {
      me.tick = r.u32(); r.u32();
      const x = r.f32(), y = r.f32();
      const dx = x - me.x, dy = y - me.y;
      if (dx * dx + dy * dy > 0.01) { const l = Math.hypot(dx, dy); me.hx = dx / l; me.hy = dy / l; }
      me.x = x; me.y = y; me.state = r.u8();
      me.layer = r.p < r.end ? r.u8() : 0; // core terrain layer (0 on foot, 1 skiff, 2 bay boat, 3 offshore boat)
      break;
    }
    case S.FISH: onFish(r); break;
    case S.WALLET: onWallet(r); break;
    case S.CHAT: {
      const from = r.u32(), text = r.str();
      const e = from === me.id ? me : ents.get(from);
      const name = from === me.id ? me.name : (e && e.name) || 'someone';
      if (e) { e.chat = text; e.chatUntil = performance.now() + 6000; }
      const d = document.createElement('div');
      d.className = 'msg chat' + (from === me.id ? ' mine' : '');
      d.innerHTML = `<b>${esc(name)}</b> ${esc(text)}`;
      pushFeed(d);
      break;
    }
    case S.FEED: onFeed(r); break;
    case S.WORLD: {
      r.u32(); const n = r.u8(); frenzies = [];
      for (let i = 0; i < n; i++) frenzies.push({ zone: r.u8(), x: r.f32(), y: r.f32(), r: r.f32(), end: r.u32() });
      density = new Uint8Array(r.dv.buffer.slice(r.dv.byteOffset + r.p, r.dv.byteOffset + r.p + 1024));
      online = 0; for (let i = 0; i < 1024; i++) online += density[i];
      buildHeat();
      $('#online').textContent = `${online.toLocaleString()} online`;
      $('#chart-online').textContent = `${online.toLocaleString()} online`;
      break;
    }
    case S.REJECT: {
      const rop = r.u8(), reason = r.u8();
      if (rop === C.CAST) fishing = null;
      if (rop === C.FIGHT_END || rop === C.HOOK) endFishing();
      toast(REJECT[reason] || 'Not allowed');
      break;
    }
  }
}

function onFish(r) {
  const t = r.u8();
  const now = performance.now();
  if (t === F.CAST_OK) {
    const bx = r.f32(), by = r.f32(), zone = r.u8(), frenzy = r.u8();
    const from = fishing && fishing.from ? fishing : { from: [me.x, me.y], at: now };
    fishing = { phase: 'waiting', bx, by, zone, frenzy, splash: 0, from: from.from, at: from.at };
    setTimeout(() => addFx({ kind: 'splash', x: bx, y: by, big: 0.6 }), Math.max(0, 320 - (now - from.at)));
    if (frenzy) toast('You cast into the frenzy. Bites come faster here.');
  } else if (t === F.NIBBLE) {
    if (fishing) { fishing.splash = now; addFx({ kind: 'ring', x: fishing.bx, y: fishing.by }); }
  } else if (t === F.BITE) {
    const w = r.u16();
    if (fishing) { fishing.phase = 'biting'; fishing.splash = now; fishing.until = now + w; addFx({ kind: 'splash', x: fishing.bx, y: fishing.by, big: 1 }); }
  } else if (t === F.FIGHT) {
    const seed = r.u32(), style = r.u8();
    const p = { h: r.f64(), fill: r.f64(), drain: r.f64(), sc: r.f64(), rs: r.f64(), style, max_ticks: 0 };
    p.max_ticks = r.u16();
    fight = { sim: new FightSim(seed, p), p, start: now, ticks: 0, pressed: keys.has(' ') || mouseDown, lastPressed: false, toggles: [], done: null };
    if (fishing) fishing.phase = 'fighting';
    $('#fight-title').textContent = STYLE_TITLE[style] || 'Fish on!';
    $('#fight').classList.remove('hidden');
  } else if (t === F.CAUGHT) {
    const sp = r.u16(), wh = r.u32(), band = r.u8(), value = r.u64(), bounty = r.u64(), dexReward = r.u64(), flags = r.u8();
    const s = G.species[sp];
    const p = pb.get(sp) || { wh: 0, n: 0 };
    p.n++; if (wh > p.wh) p.wh = wh; pb.set(sp, p);
    if (!(flags & 4)) coolerValue += value;
    if (fishing) addFx({ kind: 'splash', x: fishing.bx, y: fishing.by, big: 1.2 });
    endFishing();
    showCatch({ s, wh, band, value, bounty, dexReward, flags });
    if ($('#tab-dex').classList.contains('active')) renderDex();
  } else if (t === F.ESCAPED) {
    const reason = r.u8(), sp = r.u16(); r.u8();
    const s = sp === 0xffff ? null : G.species[sp];
    const msg = [
      s ? `The ${s.name} won the fight and snapped the line` : 'The line snapped and it got away',
      s ? `Too slow. The ${s.name} spat the hook.` : 'Too slow. It spat the hook.',
      null,
      s ? `The ${s.name} wore you out` : 'It wore you out',
      'Server rejected that fight (too fast)',
      'Server rejected that fight (too slow)',
    ][reason];
    if (msg) toast(msg);
    endFishing();
  } else if (t === F.SPOOKED) {
    toast('Spooked it. Wait for the bobber to go under.');
    endFishing();
  } else if (t === F.MISSED) {
    toast('Missed it. Hook the moment the bobber goes under.');
    endFishing();
  }
}

function endFishing() {
  fishing = null; fight = null;
  $('#fight').classList.add('hidden');
}

function onWallet(r) {
  const prevBoat = wallet.boat;
  wallet.cents = r.u64(); wallet.cooler = r.u8(); wallet.cap = r.u8(); wallet.boat = r.u8(); wallet.vessel = r.u8();
  for (let i = 0; i < 3; i++) wallet.bought[i] = r.u16();
  for (let i = 0; i < 3; i++) wallet.sinceEpic[i] = r.u8();
  for (let i = 0; i < 3; i++) wallet.sinceLeg[i] = r.u8();
  for (let i = 0; i < 6; i++) wallet.stats[i] = r.f64();
  wallet.dex = r.u32();
  const hasBox = r.u8();
  wallet.box = null;
  if (hasBox) {
    const tier = r.u8(); const cards = [];
    for (let i = 0; i < 3; i++) cards.push({ stat: r.u8(), tier: r.u8(), boost: r.f64() });
    wallet.box = { tier, cards };
  }
  const kind = r.u8();
  if (kind === 1) {
    const n = r.u16(), total = r.u64();
    toast(`Sold ${n} fish for ${fmt$(total)}`);
    addFx({ kind: 'text', x: me.x, y: me.y, text: '+' + fmt$(total) });
    coolerValue = 0;
  }
  if (kind === 2) { const lvl = r.u8(); launched = false; if (wallet.seen) showBoat(lvl); }
  if (kind === 3) { r.u8(); boxPrice = r.u64(); }
  if (kind === 4) {
    const st = r.u8(), boost = r.f64();
    toast(`Kept +${(boost * 100).toFixed(1)}% ${G.stats[st].name}`);
  }
  if (!wallet.cooler) coolerValue = 0;
  wallet.seen = true;
  renderHUD();
  if (wallet.box && !picking) showPick();
  if (!wallet.box && picking) { picking = false; hideModal(); }
  void prevBoat;
}

function onFeed(r) {
  const type = r.u8(), pid = r.u32(), name = r.str(), sp = r.u16(), wh = r.u32(), band = r.u8(), extra = r.u8();
  const s = sp < G.species.length ? G.species[sp] : null;
  const who = `<b>${esc(name)}</b>`;
  const fish = s ? `<span style="color:${tierColor(s.rarity)}">${fmtLb(wh)} lb ${esc(s.name)}</span>` : '';
  let html = '', cls = '';
  if (type === 1) {
    html = `${band === 2 ? 'Record-class! ' : band === 1 ? 'Trophy! ' : ''}${who} landed a ${fish}`;
    bigCatches.unshift({ sp, wh, name, band, at: Date.now() });
    if (bigCatches.length > 12) bigCatches.pop();
  } else if (type === 2) {
    html = `New server best: ${who}’s ${fish}`;
    serverBest.set(sp, { wh, name });
  } else if (type === 3) html = `${who} just bought a ${esc(G.boats[extra]?.model || 'boat')}`;
  else if (type === 4) html = `${who} pulled a <span style="color:var(--legendary)">Legendary</span> upgrade from a ${esc(G.boxes[extra]?.name || 'box')}`;
  else if (type === 5) html = `${who} completed the ${esc(G.zones[extra]?.name || '')} Fishdex`;
  else if (type === 6) { html = extra === 0 ? 'The Big Frenzy moved. Birds are diving somewhere new, so check your chart.' : `Birds diving on bait: feeding frenzy ${esc(G.zones[extra]?.name || '')}`; cls = 'sys'; }
  else return;
  const d = document.createElement('div');
  d.className = 'msg ' + cls;
  d.innerHTML = html;
  pushFeed(d);
  void pid;
}

function sys(html) {
  const d = document.createElement('div');
  d.className = 'msg sys'; d.innerHTML = html; pushFeed(d);
}
function pushFeed(el) {
  const feed = $('#feed');
  const atBottom = feed.scrollTop + feed.clientHeight >= feed.scrollHeight - 30;
  feed.appendChild(el);
  while (feed.children.length > 200) feed.firstChild.remove();
  if (atBottom) feed.scrollTop = feed.scrollHeight;
}

let toastTimer;
function toast(text) {
  const t = $('#toast');
  t.textContent = text; t.classList.add('show');
  clearTimeout(toastTimer); toastTimer = setTimeout(() => t.classList.remove('show'), 2800);
}

// ------------------------------------------------------------ economy helpers
function priceOfBox(b, n) { const x = 1 + 0.12 * n; return Math.round(b.base_price * 100 * x * Math.sqrt(x)); }
function boxOdds(b, se, sl) {
  let e = b.p_epic, l = b.p_legendary;
  if (b.epic_soft != null && se >= b.epic_soft) e += (se - b.epic_soft + 1) * Math.max(0, 0.34 - b.p_epic) / Math.max(1, b.epic_pity - b.epic_soft);
  if (b.p_legendary > 0 && b.legendary_soft != null && sl >= b.legendary_soft) l += (sl - b.legendary_soft + 1) * Math.max(0, 0.34 - b.p_legendary) / Math.max(1, b.legendary_pity - b.legendary_soft);
  l = Math.min(l, 1); e = Math.min(e, 1 - l);
  const rr = Math.min(b.p_rare, 1 - l - e);
  return [Math.max(0, 1 - l - e - rr), rr, e, l];
}
function townInfo() {
  const i = T.nearestTown(me.y);
  const [bx, by] = T.buildingPos(i);
  const d = Math.hypot(me.x - bx, me.y - by);
  return { i, d, here: d <= G.world.interact_radius, north: by < me.y };
}
function myZone() { return (me.state & 3) === 0 && T.isLand(me.x, me.y) ? -1 : T.zoneAt(me.x, me.y); }

// ------------------------------------------------------------ HUD
let lastTownKey = '';
function renderHUD() {
  if (!G) return;
  $('#money').textContent = fmt$(wallet.cents);
  const next = G.boats[wallet.boat + 1];
  const goal = $('#goal');
  if (next) {
    const price = next.price * 100;
    const pct = Math.min(100, (wallet.cents / price) * 100);
    goal.innerHTML = `<span class="goal-bar"><span style="width:${pct.toFixed(1)}%"></span></span>${pct >= 100 ? 'Buy the ' + esc(next.model) + '!' : fmt$(price - wallet.cents) + ' to ' + esc(next.model)}`;
    goal.classList.remove('hidden');
  } else goal.classList.add('hidden');
  $('#cooler').textContent = `${wallet.cooler}/${wallet.cap}`;
  $('#cooler').style.color = wallet.cooler >= wallet.cap ? 'var(--bad)' : '';
  $('#cooler-value').textContent = coolerValue ? ' ' + fmt$(coolerValue) : '';
  $('#sell').disabled = !wallet.cooler;
  renderZones();
  renderShop();
  renderUpgrades();
}

let zonesKey = '';
function renderZones() {
  const z = Math.max(0, myZone());
  const key = `${z}|${wallet.boat}`;
  if (key === zonesKey) return;
  zonesKey = key;
  $('#zones').innerHTML = G.zones.map((zn) => {
    const locked = wallet.boat < zn.boat_level;
    const boat = G.boats[zn.boat_level];
    return `<span class="zone-btn ${zn.id === z ? 'active' : ''} ${locked ? 'locked' : ''}" title="${locked ? esc(zn.name) + ' needs the ' + esc(boat.model) : esc(zn.name) + ' water is open to you'}">${icon(locked ? ICON.lock : ICON[zn.id])}<span>${esc(zn.name)}</span></span>`;
  }).join('');
}

function renderShop() {
  const ti = townInfo();
  const away = !ti.here;
  const tName = TOWNS[ti.i];
  const town = ti.here
    ? `<div class="town here">${icon(ICON.house)}<div><b>${esc(tName)} Fish House</b><small>You’re at the counter. Buy, sell and open boxes here.</small></div></div>`
    : `<div class="town">${icon(ICON.pin)}<div><b>Shop at any fish house</b><small>Nearest is ${esc(tName)}. Walk up to the building.</small></div><span class="arrow" id="town-arrow">${Math.round(ti.d)} m ${ti.north ? '↑' : '↓'}</span></div>`;
  const boats = G.boats.filter((b) => b.level > 0).map((b) => {
    const owned = wallet.boat >= b.level;
    const nextUp = wallet.boat + 1 === b.level;
    const zone = G.zones.find((z) => z.boat_level === b.level);
    const price = b.price * 100;
    const short = Math.max(0, price - wallet.cents);
    return `<div class="card boat-card ${owned ? 'owned' : ''} ${away ? 'away' : ''}">
      <div class="boat-plate">${boatSvg(b.level, { width: 132 })}</div>
      <div class="row"><div><div class="title">${esc(b.model)}</div>
      <div class="sub">${b.length_ft}' ${esc(b.name.toLowerCase())} · unlocks ${esc(zone.name)} · cooler ${b.cooler}</div></div>
      ${owned ? `<span class="badge own">${icon(ICON.check)}Owned</span>`
        : `<button class="btn" data-boat="${b.level}" ${!nextUp || wallet.cents < price ? 'disabled' : ''}>${fmt$(price)}</button>`}
      </div>${!owned && nextUp && short > 0 ? `<div class="save"><span style="width:${Math.min(100, (wallet.cents / price) * 100).toFixed(1)}%"></span></div><div class="sub">${fmt$(short)} to go</div>` : ''}</div>`;
  }).join('');
  const order = ['common', 'rare', 'epic', 'legendary'];
  const boxes = G.boxes.map((b) => {
    const n = wallet.bought[b.tier];
    const price = priceOfBox(b, n);
    const locked = wallet.boat < b.boat_level;
    const soldOut = b.max_bought != null && n >= b.max_bought;
    const o = boxOdds(b, wallet.sinceEpic[b.tier], wallet.sinceLeg[b.tier]);
    const base = [b.p_common, b.p_rare, b.p_epic, b.p_legendary];
    const boosted = [false, false, o[2] > b.p_epic + 1e-9, o[3] > b.p_legendary + 1e-9];
    const bar = o.map((p, i) => p > 0 ? `<span style="flex:${p};background:${G.rarities[i].color}"></span>` : '').join('');
    const legend = o.map((p, i) => p > 0 ? `<span class="${boosted[i] ? 'boosted' : ''}"><i class="dot" style="background:${G.rarities[i].color}"></i>${order[i]} ${(p * 100).toFixed(p < 0.1 ? 1 : 0)}%${boosted[i] ? ' ▲' : ''}</span>` : '').join('');
    const pity = `Epic within ${b.epic_pity - wallet.sinceEpic[b.tier]}` + (b.legendary_pity ? ` · Legendary within ${b.legendary_pity - wallet.sinceLeg[b.tier]}` : '');
    const epicBox = 1 - Math.pow(1 - (o[2] + o[3]), 3);
    const left = b.max_bought != null ? ` · ${Math.max(0, b.max_bought - n)} left` : '';
    const boostNote = boosted[2] || boosted[3] ? '<div class="sub boost-note">▲ Pity is raising your odds. They reset when you get one.</div>' : '';
    void base;
    return `<div class="card box-card ${locked || soldOut ? 'locked' : ''} ${away ? 'away' : ''}"><div class="row"><div class="box-ico">${icon(locked ? ICON.lock : ICON.box)}</div><div class="grow"><div class="title">${esc(b.name)}</div>
      <div class="sub">${locked ? 'Needs the ' + esc(G.boats[b.boat_level].model) : soldOut ? 'Sold out. Move up to a better box.' : 'Pick 1 of 3 upgrades · ' + pity}</div></div>
      <button class="btn" data-box="${b.tier}" ${locked || soldOut || wallet.cents < price || wallet.box ? 'disabled' : ''}>${soldOut ? 'Sold out' : fmt$(price)}</button></div>
      ${soldOut || locked ? '' : `<div class="odds">${bar}</div><div class="odds-legend">${legend}</div>
      <div class="sub odds-meta">Odds per card · ${(epicBox * 100).toFixed(0)}% chance of Epic+ in this box${left}</div>${boostNote}`}</div>`;
  }).join('');
  $('#tab-shop').innerHTML = `${town}<h3>Loot boxes</h3>${boxes}<h3>Boats</h3>${boats}`;
  lastTownKey = `${ti.i}|${ti.here}`;
}

function renderUpgrades() {
  $('#tab-upgrades').innerHTML = '<p class="lede">Permanent upgrades from loot boxes. Bonuses stack with diminishing returns toward each cap.</p>' +
    G.stats.map((s, i) => {
      const eff = statEff(i, wallet.stats[i]);
      return `<div class="statrow"><div class="row"><b>${esc(s.name)}</b><span class="num">+${(eff * 100).toFixed(1)}%</span></div>
      <div class="meterbar"><span style="width:${(eff / s.cap) * 100}%"></span></div>
      <div class="desc">${esc(s.description)} · ${(wallet.stats[i] * 100).toFixed(1)}% collected · max +${(s.cap * 100).toFixed(0)}%</div></div>`;
    }).join('');
}

function renderDex() {
  let seen = 0;
  for (let i = 0; i < G.species.length; i++) if (wallet.dex & (1 << i)) seen++;
  let html = `<div class="dex-head"><b>${seen}</b> of ${G.species.length} species caught<div class="save"><span style="width:${(seen / G.species.length * 100).toFixed(1)}%"></span></div></div>`;
  let zone = -1;
  for (const s of G.species) {
    if (s.zone !== zone) {
      zone = s.zone;
      const zn = G.zones[zone];
      html += `<h3 class="dex-zone">${icon(ICON[zone])}${esc(zn.name)}<small style="margin-left:auto;color:var(--muted);font-weight:600">complete for ${fmt$(zn.dex_reward * 100)}</small></h3>`;
    }
    const caught = !!(wallet.dex & (1 << s.id));
    const mine = pb.get(s.id);
    const sb = serverBest.get(s.id);
    html += `<div class="dex ${caught ? '' : 'unseen'}" style="--tier:${tierColor(s.rarity)}">
      <div class="dex-art">${fishSvg(s.name, { width: 84, silhouette: !caught })}</div>
      <div class="dex-info"><b><i class="dot"></i>${esc(s.name)}</b><small>${s.typical_lo}–${s.typical_hi} lb · record ${s.record_lb} lb · ${s.price == null ? 'release only' : '$' + s.price.toFixed(2) + '/lb'}</small></div>
      <div class="dex-best">${caught ? (mine ? `<b>${fmtLb(mine.wh)} lb</b><small>${mine.n} caught this trip</small>` : '<small>caught before</small>') : '<small>not caught</small>'}
      ${sb ? `<small>server best ${fmtLb(sb.wh)} lb (${esc(sb.name)})</small>` : ''}</div></div>`;
  }
  $('#tab-dex').innerHTML = html;
}

function renderAnglers() {
  const list = [...ents.values()].filter((e) => !Number.isNaN(e.rx) && e.name)
    .map((e) => ({ e, d: Math.hypot(e.x - me.x, e.y - me.y) })).sort((a, b) => a.d - b.d).slice(0, 40);
  const actName = ['', 'Waiting', 'Bite!', 'Fighting'];
  const actCls = ['', '', 'bite', 'fight'];
  let html = `<h3>Within sight · ${ents.size}</h3>`;
  if (!list.length) html += '<div class="empty">Nobody else is in sight. Follow the bright spots on your chart to find a crowd.</div>';
  for (const { e, d } of list) {
    const L = lookFor(e.id, false);
    const vessel = (e.state ?? 0) & 3, act = ((e.state ?? 0) >> 2) & 7;
    const boat = vessel === 3 ? 'Skiff' : vessel ? G.boats[vessel].model : 'On foot';
    html += `<div class="ang"><span class="av" style="background:${L.shirt}"></span><b>${esc(e.name)}<small>${esc(boat)}</small></b>${act ? `<span class="act ${actCls[act]}">${actName[act]}</span>` : ''}<span class="num">${Math.round(d)} m</span></div>`;
  }
  html += '<h3>Big catches on the radio</h3>';
  if (!bigCatches.length) html += '<div class="empty">Trophies, record-class fish and Epic or Legendary species show up here.</div>';
  for (const c of bigCatches) {
    const s = G.species[c.sp];
    html += `<div class="big-catch">${fishSvg(s.name, { width: 64 })}<div><b style="color:${tierColor(s.rarity)}">${esc(s.name)}</b><small>${esc(c.name)}${c.band === 2 ? ' · record-class' : c.band === 1 ? ' · trophy' : ''}</small></div><span class="num">${fmtLb(c.wh)} lb</span></div>`;
  }
  $('#tab-anglers').innerHTML = html;
}

// ------------------------------------------------------------ modals
function showModal(html) { $('#modal-card').innerHTML = html; $('#modal').classList.remove('hidden'); }
function hideModal() { $('#modal').classList.add('hidden'); }
const modalOpen = () => !$('#modal').classList.contains('hidden');

function showCatch(c) {
  const { s, wh, band, value, bounty, dexReward, flags } = c;
  const r = G.rarities[s.rarity];
  const bandTag = band === 2 ? '<span class="band-tag">Record-class</span>' : band === 1 ? '<span class="band-tag">Trophy</span>' : '';
  const extras = [flags & 1 ? `<span class="chip">${icon(ICON.book)}New in your Fishdex</span>` : null,
    !(flags & 1) && flags & 16 ? `<span class="chip">${icon(ICON.up)}Personal best</span>` : null,
    flags & 2 ? `<span class="chip">${icon(ICON.bird)}Frenzy catch</span>` : null].filter(Boolean).join('');
  const release = s.price == null || flags & 4;
  showModal(`<div class="m-catch" style="--tier:${r.color}">
    <div class="catch-plate"><div class="tags"><span class="rarity-tag">${esc(r.name)}</span>${bandTag}</div>
    <div class="fish-art">${fishSvg(s.name, { width: 300 })}</div></div>
    <h2>${esc(s.name)}</h2>
    <div class="weight">${fmtLb(wh)}<small> lb</small></div>
    ${dexReward ? `<p class="value zone-done">${esc(G.zones[s.zone].name)} Fishdex complete! <b>+${fmt$(dexReward)}</b></p>` : ''}
    ${release ? `<p class="value release">${icon(ICON.release)}Release only: no legal commercial sale. Released for a <b>${fmt$(bounty)}</b> conservation bounty.</p>`
      : `<p class="value">Worth <b>${fmt$(value)}</b> at $${s.price.toFixed(2)}/lb · in your cooler</p>`}
    <p class="facts">Typical ${s.typical_lo}–${s.typical_hi} lb · IGFA record ${s.record_lb} lb</p>
    ${extras ? `<div class="chips">${extras}</div>` : ''}
    <button class="btn big" data-close disabled>Back to fishing</button></div>`);
  // arm after a beat so the Space held from the fight can't dismiss the card
  catchArmedAt = performance.now() + 600;
  setTimeout(() => { const b = $('#modal .m-catch .btn'); if (b) b.disabled = false; }, 600);
}

function showPick() {
  const b = wallet.box;
  picking = true;
  const box = G.boxes[b.tier];
  const html = b.cards.map((c, i) => {
    const r = G.rarities[c.tier], s = G.stats[c.stat];
    return `<button class="ucard" data-pick="${i}" disabled aria-label="${esc(r.name + ' ' + s.name)}">
    <div class="face back"><svg viewBox="0 0 40 40" aria-hidden="true"><path d="M20 5v19a6 6 0 0 1-12 0v-2.5M20 5l-3 3M8 21.5l-2.5 3"/></svg></div>
    <div class="face front" style="--tier:${r.color}"><div class="tier">${esc(r.name)}</div>
    <div class="val">+${(c.boost * 100).toFixed(1)}%</div><div class="name">${esc(s.name)}</div>
    <div class="desc">${esc(s.description)}</div></div></button>`;
  }).join('');
  showModal(`<div class="m-pick"><h2>${esc(box.name)}</h2><p>${boxPrice != null ? 'Paid ' + fmt$(boxPrice) + ' · ' : ''}Choose one upgrade to keep</p>
    <div class="cards">${html}</div></div>`);
  boxPrice = null;
  const els = [...document.querySelectorAll('.ucard')];
  els.forEach((el, i) => setTimeout(() => { el.classList.add('flip'); el.disabled = false; }, 300 + i * 380));
}

function showBoat(level) {
  const b = G.boats[level];
  const zone = G.zones.find((z) => z.boat_level === level);
  showModal(`<div class="m-boat"><div class="boat-plate big">${boatSvg(level, { width: 300, hull: lookFor(me.id, true)[level === 1 ? 'bay' : 'big'] })}</div>
    <h2>${esc(b.model)}</h2>
    <p>${b.length_ft}' ${esc(b.name.toLowerCase())} · cooler holds ${b.cooler} · <b>${esc(zone.name)}</b> water is open</p>
    <p>Walk onto any fish-house dock and press ${TOUCH ? "the launch button" : kb("E")} to launch it. Come back to a dock and press it again to go ashore and sell your catch.</p>
    <button class="btn big" data-close>Let’s go</button></div>`);
}

$('#modal').addEventListener('click', (e) => {
  const t = e.target;
  if (t.closest('[data-reload]')) return location.reload();
  const pick = t.closest('[data-pick]');
  if (pick) { if (!pick.disabled) send(new W(C.PICK).u8(+pick.dataset.pick)); return; }
  if (picking) return;
  if (t.closest('[data-close]:not([disabled])') || (t.id === 'modal' && !$('#modal .m-catch'))) hideModal();
});

// ------------------------------------------------------------ side panel + top bar
$('#side').addEventListener('click', (e) => {
  const tab = e.target.closest('[data-tab]');
  if (tab) showTab(tab.dataset.tab);
  const boat = e.target.closest('[data-boat]');
  if (boat) shopAction(() => send(new W(C.BUY_BOAT).u8(+boat.dataset.boat)));
  const box = e.target.closest('[data-box]');
  if (box) shopAction(() => send(new W(C.OPEN_BOX).u8(+box.dataset.box)));
});
function showTab(name) {
  document.querySelectorAll('.tabs button').forEach((b) => b.classList.toggle('active', b.dataset.tab === name));
  document.querySelectorAll('.tab').forEach((t) => t.classList.toggle('active', t.id === 'tab-' + name));
  if (name === 'dex') renderDex();
  if (name === 'anglers') renderAnglers();
}
function shopAction(fn) {
  if (fight || (fishing && fishing.phase !== 'waiting')) return toast('Land your fish first');
  if (!townInfo().here) { const ti = townInfo(); return toast(`Walk up to a fish house first. ${TOWNS[ti.i]} is ${Math.round(ti.d)} m ${ti.north ? 'north' : 'south'}`); }
  if ((me.state & 3) !== 0) return toast('Dock your boat first');
  fn();
}
$('#sell').addEventListener('click', () => shopAction(() => send(new W(C.SELL))));

// ------------------------------------------------------------ input
const chatInput = $('#chat-input');
let mouseDown = false;
$('#chat-form').addEventListener('submit', (e) => {
  e.preventDefault();
  const t = chatInput.value.trim();
  if (t) send(new W(C.CHAT).str(t));
  chatInput.value = ''; chatInput.blur();
});
window.addEventListener('keydown', (e) => {
  if (e.target === chatInput) { if (e.key === 'Escape') chatInput.blur(); return; }
  if (e.target.tagName === 'INPUT' || !me.id) return;
  const k = e.key.toLowerCase();
  if (e.key === 'Enter') {
    if (modalOpen() && !picking) { if (performance.now() >= catchArmedAt) hideModal(); e.preventDefault(); return; }
    chatInput.focus(); e.preventDefault(); return;
  }
  if (e.key === 'Escape') { if (!picking && modalOpen()) hideModal(); return; }
  if (k === 't' && !e.repeat && !modalOpen()) { send(new W(C.USE).u32(++useSeq)); return; }
  if (k === 'e' && !e.repeat && T.canLaunch(me.x, me.y)) { toggleBoat(); return; }
  if (k === 'e') { showTab('shop'); if (!townInfo().here) toast(`Walk up to a fish house to shop. ${TOWNS[townInfo().i]} is closest.`); return; }
  if (e.code === 'Space') {
    e.preventDefault();
    keys.add(' ');
    if (modalOpen()) { if (!picking && !e.repeat && performance.now() >= catchArmedAt) hideModal(); return; }
    if (fight) { fight.pressed = true; return; }
    if (e.repeat) return;
    primary();
    return;
  }
  if (['w', 'a', 's', 'd', 'arrowup', 'arrowdown', 'arrowleft', 'arrowright'].includes(k)) {
    e.preventDefault();
    if (modalOpen() && !picking && $('#modal .m-catch') && performance.now() >= catchArmedAt) hideModal();
    keys.add(k);
    updateDir();
  }
});
window.addEventListener('keyup', (e) => {
  if (e.code === 'Space') { keys.delete(' '); if (fight) fight.pressed = mouseDown; return; }
  keys.delete(e.key.toLowerCase());
  updateDir();
});
window.addEventListener('blur', () => { keys.clear(); mouseDown = false; updateDir(); if (fight) fight.pressed = false; });

let stickDir = null; // touch stick, when held
function updateDir() {
  let dx = 0, dy = 0;
  if (stickDir) [dx, dy] = stickDir;
  if (keys.has('w') || keys.has('arrowup')) dy -= 1;
  if (keys.has('s') || keys.has('arrowdown')) dy += 1;
  if (keys.has('a') || keys.has('arrowleft')) dx -= 1;
  if (keys.has('d') || keys.has('arrowright')) dx += 1;
  if (dx !== dir[0] || dy !== dir[1]) {
    dir = [dx, dy];
    send(new W(C.MOVE).u32(++moveSeq).f32(dx).f32(dy));
    if ((dx || dy) && fishing && !fight) endFishing();
  }
}

// Touch thumb stick: 8 directions, so a wobbly thumb doesn't spam MOVE.
{
  const st = $('#stick'), knob = st.querySelector('span');
  let pid = null;
  const at = (e) => {
    const r = st.getBoundingClientRect();
    let x = e.clientX - (r.left + r.width / 2), y = e.clientY - (r.top + r.height / 2);
    const d = Math.hypot(x, y), max = r.width / 2 - 10;
    if (d > max) { x *= max / d; y *= max / d; }
    knob.style.transform = `translate(${x}px, ${y}px)`;
    if (d < 14) { stickDir = [0, 0]; } else {
      const a = Math.round(Math.atan2(y, x) / (Math.PI / 4)) * (Math.PI / 4);
      stickDir = [Math.round(Math.cos(a) * 100) / 100, Math.round(Math.sin(a) * 100) / 100];
    }
    updateDir();
  };
  st.addEventListener('pointerdown', (e) => { e.preventDefault(); pid = e.pointerId; st.setPointerCapture(pid); st.classList.add('on'); at(e); });
  st.addEventListener('pointermove', (e) => { if (e.pointerId === pid) at(e); });
  const end = (e) => { if (e.pointerId !== pid) return; pid = null; stickDir = null; knob.style.transform = ''; st.classList.remove('on'); updateDir(); };
  st.addEventListener('pointerup', end); st.addEventListener('pointercancel', end);
}

// Launch your boat / go ashore (core LAYER). Only on a dock cell; the server
// checks too. Everyone has a free skiff (shore water); you launch your best
// boat, and each bought boat's layer reaches deeper water.
function toggleBoat() {
  if (!T.canLaunch(me.x, me.y)) return;
  if (dir[0] || dir[1]) { keys.clear(); stickDir = null; updateDir(); }
  send(new W(C.LAYER).u32(++layerSeq).u8(me.layer !== T.LAYER_FOOT ? T.LAYER_FOOT : T.boatLayer(wallet.boat)));
}
$('#hint').addEventListener('click', () => { if ($('#hint').dataset.act === 'boat') toggleBoat(); });
// The next step would be refused by the terrain (the same rule the server uses).
function blockedAhead() {
  if (!dir[0] && !dir[1]) return false;
  const l = Math.hypot(dir[0], dir[1]);
  const [nx, ny] = T.stepTerrain(me.x, me.y, Math.fround(dir[0] / l), Math.fround(dir[1] / l), me.layer);
  return Math.hypot(nx - me.x, ny - me.y) < 0.5;
}
function boatName() { return wallet.boat > 0 ? G.boats[wallet.boat].model : 'skiff'; }
// The boat you're in right now (by layer).
function inBoatName() { return me.layer > T.LAYER_SKIFF ? G.boats[me.layer - T.LAYER_SKIFF].model : 'skiff'; }

// Space or click: hook while a line is out, otherwise cast where the mouse points.
function primary(px, py) {
  if (fight) return;
  if (fishing && fishing.phase === 'casting') return;
  if (fishing && (fishing.phase === 'waiting' || fishing.phase === 'biting')) {
    send(new W(C.HOOK));
    fishing.phase = 'hooking';
    return;
  }
  if (fishing) return;
  const p = px != null ? [px, py] : mouse;
  if (!p) { toast('Point at the water, then click or press Space to cast'); return; }
  const a = aimAt(p[0], p[1]);
  if (!a.ok) { toast(a.why); return; }
  send(new W(C.CAST).f32(a.x).f32(a.y));
  fishing = { phase: 'casting', bx: a.x, by: a.y, splash: 0, from: [me.x, me.y], at: performance.now() };
}

function aimAt(px, py) {
  const [x, y] = screenToWorld(px, py);
  const d = Math.hypot(x - me.x, y - me.y);
  if (!T.isOpenWater(x, y)) return { x, y, d, ok: false, why: 'Cast onto open water' };
  if (d > G.world.cast_range) return { x, y, d, ok: false, why: 'Too far. Get closer to the water.' };
  if (dir[0] || dir[1]) return { x, y, d, ok: false, why: 'Stop moving to cast' };
  if (wallet.cooler >= wallet.cap) return { x, y, d, ok: false, why: 'Your cooler is full. Sell at a fish house.' };
  const z = T.zoneAt(x, y);
  // fishing reach: the level of the boat you're in (the free skiff: shore water), shore water on foot
  const reach = me.layer !== T.LAYER_FOOT ? me.layer - T.LAYER_SKIFF : 0;
  if (G.zones[z].boat_level > reach) {
    const need = G.boats[G.zones[z].boat_level].model;
    if (wallet.boat >= G.zones[z].boat_level) return { x, y, d, ok: false, why: `Launch your ${need} at a fish house dock to fish ${G.zones[z].name.toLowerCase()} water` };
    return { x, y, d, ok: false, why: `${G.zones[z].name} water needs the ${need}` };
  }
  return { x, y, d, ok: true };
}

const stagePos = (e) => { const r = canvas.getBoundingClientRect(); return [e.clientX - r.left, e.clientY - r.top]; };
canvas.addEventListener('pointermove', (e) => { mouse = stagePos(e); });
canvas.addEventListener('pointerleave', () => { mouse = null; });
canvas.addEventListener('pointerdown', (e) => {
  if (!me.id || !e.isPrimary || (e.pointerType === 'mouse' && e.button !== 0)) return;
  e.preventDefault();
  mouse = stagePos(e);
  mouseDown = true;
  if (fight) { fight.pressed = true; return; }
  primary(mouse[0], mouse[1]);
});
window.addEventListener('pointerdown', (e) => {
  if (!fight || e.target === canvas || !e.isPrimary) return;
  if (e.target.closest && e.target.closest('#fight')) { mouseDown = true; fight.pressed = true; }
});
window.addEventListener('pointerup', () => { mouseDown = false; if (fight) fight.pressed = keys.has(' '); });
canvas.addEventListener('wheel', (e) => { e.preventDefault(); zoom = Math.max(1.2, Math.min(6, zoom * (e.deltaY > 0 ? 0.9 : 1.1))); }, { passive: false });
document.addEventListener('contextmenu', (e) => { if (e.target === canvas) e.preventDefault(); });

// ------------------------------------------------------------ fight (60 Hz, real time)
function stepFight(now) {
  if (!fight || fight.done) return;
  const want = Math.floor((now - fight.start) / (1000 / 60));
  while (fight.ticks < want && !fight.done) {
    if (fight.pressed !== fight.lastPressed) { fight.toggles.push(fight.ticks); fight.lastPressed = fight.pressed; }
    const r = fight.sim.step(fight.pressed);
    fight.ticks++;
    if (r) {
      fight.done = r;
      const w = new W(C.FIGHT_END).u16(fight.toggles.length);
      for (const t of fight.toggles) w.u16(t);
      send(w);
      $('#fight-title').textContent = r === 'landed' ? 'Landed it!' : 'The line snapped…';
    }
  }
  drawMeter();
}

function drawMeter() {
  const c = $('#meter'), g = c.getContext('2d');
  const k = c.width / 150, W = 150, H = 420;
  g.setTransform(k, 0, 0, k, 0, 0);
  g.clearRect(0, 0, W, H);
  const tx = 24, tw = 70, ty = 6, th = H - 12;
  const grad = g.createLinearGradient(0, ty, 0, ty + th);
  grad.addColorStop(0, '#4DB8D2'); grad.addColorStop(0.35, '#1C7CA6'); grad.addColorStop(1, '#082842');
  roundRect(g, tx, ty, tw, th, 16); g.fillStyle = grad; g.fill();
  g.save(); roundRect(g, tx, ty, tw, th, 16); g.clip();
  g.fillStyle = 'rgba(255,255,255,.06)';
  for (let i = 0; i < 3; i++) { g.beginPath(); g.moveTo(tx + 8 + i * 22, ty); g.lineTo(tx + 20 + i * 22, ty); g.lineTo(tx + i * 22 - 6, ty + th * 0.7); g.lineTo(tx + i * 22 - 18, ty + th * 0.7); g.fill(); }
  g.strokeStyle = 'rgba(255,255,255,.14)'; g.lineWidth = 1; g.beginPath();
  for (let i = 1; i < 10; i++) { const yy = ty + th * i / 10; g.moveTo(tx, yy); g.lineTo(tx + (i % 5 ? 6 : 12), yy); }
  g.stroke();
  g.restore();
  roundRect(g, tx + 0.5, ty + 0.5, tw - 1, th - 1, 16); g.lineWidth = 1; g.strokeStyle = 'rgba(255,255,255,.18)'; g.stroke();
  const sim = fight && fight.sim; if (!sim) return;
  const y = (v) => ty + th - v * th;
  const inside = sim.inside;
  roundRect(g, tx + 6, y(sim.bar + sim.h), tw - 12, sim.h * th, 11);
  g.fillStyle = inside ? 'rgba(112,236,182,.42)' : 'rgba(112,236,182,.18)'; g.fill();
  g.lineWidth = 2; g.strokeStyle = inside ? '#A6F7D3' : 'rgba(166,247,211,.55)'; g.stroke();
  const mid = y(sim.bar + sim.h / 2);
  g.strokeStyle = inside ? 'rgba(220,255,240,.7)' : 'rgba(220,255,240,.35)'; g.lineWidth = 2; g.lineCap = 'round'; g.beginPath();
  for (let i = -1; i <= 1; i++) { g.moveTo(tx + tw / 2 - 9, mid + i * 5); g.lineTo(tx + tw / 2 + 9, mid + i * 5); }
  g.stroke();
  // jumpers telegraph a leap ~0.4 s ahead (peek with a copy of the sim)
  if (sim.style === 4 && !fight.done) {
    const peek = Object.assign(Object.create(Object.getPrototypeOf(sim)), sim);
    let leap = false;
    for (let i = 0; i < 24 && !leap; i++) { peek.step(fight.pressed); if (peek.tgt >= 0.85 && peek.spd > 0.05) leap = true; }
    if (leap && !(sim.tgt >= 0.85 && sim.spd > 0.05)) {
      const a = 0.55 + 0.45 * Math.sin(performance.now() / 60);
      g.fillStyle = `rgba(255,214,107,${a})`; g.font = '800 13px ui-rounded, system-ui'; g.textAlign = 'center';
      g.fillText('LEAP!', tx + tw / 2, ty + 20);
      g.strokeStyle = `rgba(255,214,107,${a})`; g.lineWidth = 3;
      roundRect(g, tx + 1.5, ty + 1.5, tw - 3, th * 0.22, 14); g.stroke();
    }
  }
  const wig = inside ? 0 : Math.sin(performance.now() / 45) * 3;
  drawFishIcon(g, tx + tw / 2 + wig, y(sim.fish), 32, inside ? '#FFD86B' : '#FF9A52');
  const px = tx + tw + 14, pw = 14;
  roundRect(g, px, ty, pw, th, 7); g.fillStyle = 'rgba(2,12,22,.7)'; g.fill();
  const prog = Math.max(0, Math.min(1, sim.prog));
  const pc = prog < 0.3 ? '#FF6B5B' : prog < 0.65 ? '#FFC24D' : '#5BD6A0';
  if (prog * th > 4) { roundRect(g, px + 3, y(prog) + 3, pw - 6, prog * th - 6, 4); g.fillStyle = pc; g.fill(); }
  g.fillStyle = 'rgba(255,255,255,.5)'; g.fillRect(px + 2, ty + 2, pw - 4, 2);
}

function drawFishIcon(g, x, y, s, color) {
  g.save(); g.translate(x, y);
  g.fillStyle = color; g.strokeStyle = 'rgba(30,18,4,.55)'; g.lineWidth = 1.5; g.lineJoin = 'round';
  g.beginPath();
  g.moveTo(-s * 0.55, 0);
  g.bezierCurveTo(-s * 0.4, -s * 0.36, s * 0.2, -s * 0.36, s * 0.42, -s * 0.04);
  g.lineTo(s * 0.72, -s * 0.3); g.quadraticCurveTo(s * 0.64, 0, s * 0.72, s * 0.3); g.lineTo(s * 0.42, s * 0.04);
  g.bezierCurveTo(s * 0.2, s * 0.32, -s * 0.4, s * 0.32, -s * 0.55, 0);
  g.closePath(); g.fill(); g.stroke();
  g.beginPath(); g.moveTo(-s * 0.1, -s * 0.26); g.quadraticCurveTo(s * 0.1, -s * 0.48, s * 0.26, -s * 0.2); g.fill(); g.stroke();
  g.fillStyle = 'rgba(255,255,255,.35)'; g.beginPath(); g.ellipse(-s * 0.05, -s * 0.1, s * 0.3, s * 0.07, -0.1, 0, Math.PI * 2); g.fill();
  g.fillStyle = '#FFFFFF'; g.beginPath(); g.arc(-s * 0.32, -s * 0.06, s * 0.085, 0, Math.PI * 2); g.fill();
  g.fillStyle = '#14100A'; g.beginPath(); g.arc(-s * 0.335, -s * 0.06, s * 0.05, 0, Math.PI * 2); g.fill();
  g.restore();
}

// ------------------------------------------------------------ drawing helpers
const TAU = Math.PI * 2;
const FONT = 'ui-rounded, "SF Pro Rounded", system-ui, -apple-system, "Segoe UI", sans-serif';
function hexRgb(h) { const n = parseInt(h.slice(1), 16); return [n >> 16, (n >> 8) & 255, n & 255]; }
function mix(a, b, k) { const A = hexRgb(a), B = hexRgb(b); return `rgb(${Math.round(A[0] + (B[0] - A[0]) * k)},${Math.round(A[1] + (B[1] - A[1]) * k)},${Math.round(A[2] + (B[2] - A[2]) * k)})`; }
function oval(g, x, y, rx, ry) { g.moveTo(x + rx, y); g.ellipse(x, y, rx, ry, 0, 0, TAU); }
function roundRect(g, x, y, w, h, r) {
  r = Math.max(0, Math.min(r, Math.abs(h) / 2, w / 2));
  g.beginPath(); g.moveTo(x + r, y); g.arcTo(x + w, y, x + w, y + h, r); g.arcTo(x + w, y + h, x, y + h, r);
  g.arcTo(x, y + h, x, y, r); g.arcTo(x, y, x + w, y, r); g.closePath();
}
// Stable per-cell noise for world decoration.
function hash(ix, iy, s = 0) {
  let h = Math.imul(ix | 0, 374761393) ^ Math.imul(iy | 0, 668265263) ^ Math.imul(s + 1, 2246822519);
  h = Math.imul(h ^ (h >>> 13), 1274126177); h ^= h >>> 16;
  return (h >>> 0) / 4294967296;
}
function pill(text, x, y, bg, ink, weight = 700, size = 12) {
  ctx.font = `${weight} ${size}px ${FONT}`; ctx.textAlign = 'center'; ctx.textBaseline = 'middle';
  const w = ctx.measureText(text).width + 16, h = size + 8;
  ctx.fillStyle = 'rgba(0,12,24,.22)'; roundRect(ctx, x - w / 2, y - h / 2 + 2, w, h, h / 2); ctx.fill();
  ctx.fillStyle = bg; roundRect(ctx, x - w / 2, y - h / 2, w, h, h / 2); ctx.fill();
  ctx.beginPath(); ctx.moveTo(x - 4, y + h / 2 - 1); ctx.lineTo(x, y + h / 2 + 4); ctx.lineTo(x + 4, y + h / 2 - 1); ctx.fill();
  ctx.fillStyle = ink; ctx.fillText(text, x, y + 0.5);
  ctx.textBaseline = 'alphabetic';
}

// ------------------------------------------------------------ camera
const cam = { x: 0, y: 0 };
function resize() {
  const st = $('#stage');
  const dpr = Math.min(2, window.devicePixelRatio || 1);
  CW = st.clientWidth; CH = st.clientHeight;
  canvas.width = Math.round(CW * dpr); canvas.height = Math.round(CH * dpr);
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
}
new ResizeObserver(resize).observe($('#stage'));
const sx = (x) => (x - cam.x) * zoom + CW / 2;
const sy = (y) => (y - cam.y) * zoom + CH / 2;
function screenToWorld(px, py) { return [cam.x + (px - CW / 2) / zoom, cam.y + (py - CH / 2) / zoom]; }

// ------------------------------------------------------------ world: water
// Shallow water hugging the coast, painted once as a 1-D strip and stretched
// along the coastline row by row.
const SHALLOW = (() => {
  const c = document.createElement('canvas'); c.width = 256; c.height = 1;
  const g = c.getContext('2d');
  const gr = g.createLinearGradient(0, 0, 256, 0);
  gr.addColorStop(0, 'rgba(126,214,200,1)');
  gr.addColorStop(0.06, 'rgba(92,196,190,1)');
  gr.addColorStop(0.35, 'rgba(56,168,184,0.9)');
  gr.addColorStop(0.72, 'rgba(46,150,176,0.55)');
  gr.addColorStop(0.8, 'rgba(46,150,176,0.25)');
  gr.addColorStop(1, 'rgba(46,150,176,0)');
  g.fillStyle = gr; g.fillRect(0, 0, 256, 1);
  return c;
})();
const SHALLOW_SPAN = 640, SHALLOW_START = -20;

function drawWater(t, y0, y1) {
  const g = ctx.createLinearGradient(sx(1000), 0, sx(9000), 0);
  g.addColorStop(0, '#2690AE');
  g.addColorStop(0.2, '#1E7EA2');
  g.addColorStop(0.4, '#186A94');
  g.addColorStop(0.435, '#125A8C');
  g.addColorStop(0.45, '#0E4A85');
  g.addColorStop(0.6, '#0B3F78');
  g.addColorStop(1, '#072C5E');
  ctx.fillStyle = g; ctx.fillRect(0, 0, CW, CH);
  // shallows: one stretched strip per few screen rows
  const step = 4;
  for (let py = 0; py < CH; py += step) {
    const wy = cam.y + (py + step / 2 - CH / 2) / zoom;
    const x = T.coastX(wy) + SHALLOW_START;
    const px = sx(x);
    if (px > CW) continue;
    ctx.drawImage(SHALLOW, 0, 0, 256, 1, px, py, SHALLOW_SPAN * zoom, step);
  }
  // wave marks, anchored to the world so they don't swim with the camera
  const cell = 34 * Math.max(1, 2.6 / zoom);
  const cx0 = Math.floor((cam.x - CW / 2 / zoom) / cell), cx1 = Math.ceil((cam.x + CW / 2 / zoom) / cell);
  const cy0 = Math.floor(y0 / cell), cy1 = Math.ceil(y1 / cell);
  ctx.lineCap = 'round';
  ctx.lineWidth = Math.max(1, zoom * 0.45);
  for (let iy = cy0; iy <= cy1; iy++) {
    for (let ix = cx0; ix <= cx1; ix++) {
      const h = hash(ix, iy);
      const wx = (ix + hash(ix, iy, 1)) * cell, wy = (iy + hash(ix, iy, 2)) * cell;
      const cX = T.coastX(wy);
      if (wx < cX + 14) continue;
      const a = Math.sin(t / 1300 + h * 40);
      if (a <= 0.15) continue;
      const deep = wx > T.OFFSHORE_X;
      const shallow = wx < cX + 300;
      ctx.strokeStyle = `rgba(255,255,255,${(a - 0.15) * (shallow ? 0.42 : deep ? 0.22 : 0.3)})`;
      const px = sx(wx), py = sy(wy), w = (3 + h * 4) * zoom;
      ctx.beginPath(); ctx.moveTo(px - w, py); ctx.quadraticCurveTo(px - w / 2, py - 1.1 * zoom, px, py); ctx.quadraticCurveTo(px + w / 2, py + 1.1 * zoom, px + w, py); ctx.stroke();
      if (h > 0.82 && a > 0.8) { ctx.fillStyle = `rgba(255,255,255,${(a - 0.8) * 3})`; ctx.fillRect(px + w * 0.4, py - 2, 2, 2); }
    }
  }
}

// Marker buoys on the zone lines, so you can see where the water changes.
function drawBuoys(t, y0, y1) {
  const sp = 60;
  for (let wy = Math.floor(y0 / sp) * sp; wy <= y1; wy += sp) {
    // on the exact cell edges the boats stop at (the skiff's, then the bay boat's)
    const lines = [[T.shoreEdgeX(wy), '#E8392F', 1], [T.OFFSHORE_X, '#FFC24D', 2]];
    for (const [wx, col, zi] of lines) {
      const px = sx(wx), py = sy(wy);
      if (px < -20 || px > CW + 20) continue;
      const bob = Math.sin(t / 600 + wy * 0.05) * 0.4 * zoom;
      const r = 1.9 * zoom;
      ctx.fillStyle = 'rgba(0,20,40,.25)'; ctx.beginPath(); oval(ctx, px + r * 0.5, py + r * 0.7, r * 1.2, r * 0.8); ctx.fill();
      ctx.strokeStyle = 'rgba(255,255,255,.35)'; ctx.lineWidth = 1; ctx.beginPath(); ctx.arc(px, py, r * (1.6 + 0.3 * Math.sin(t / 400 + wy)), 0, TAU); ctx.stroke();
      ctx.fillStyle = col; ctx.beginPath(); ctx.arc(px, py + bob, r, 0, TAU); ctx.fill();
      ctx.fillStyle = '#fff'; ctx.fillRect(px - r, py + bob - r * 0.25, r * 2, r * 0.5);
      if (wallet.boat < G.zones[zi].boat_level && Math.abs(wy % 1200) < 1) pill(`${G.zones[zi].name} · needs the ${G.boats[G.zones[zi].boat_level].model}`, px, py - r - 14, 'rgba(7,22,34,.82)', '#fff', 700, 11);
    }
  }
}


// ------------------------------------------------------------ world: structure
// Rigs, wrecks and reefs from game_data. Fish hang around them.
function inView(x, y, pad) {
  return Math.abs(x - cam.x) < CW / 2 / zoom + pad && Math.abs(y - cam.y) < CH / 2 / zoom + pad;
}
function fishShadows(st, i, t, n, spread) {
  for (let k = 0; k < n; k++) {
    const h = hash(i, k, 7), dirn = hash(i, k, 8) > 0.5 ? 1 : -1;
    const a = dirn * t / (5200 + h * 4000) + h * TAU;
    const rr = st.r * (0.35 + spread * hash(i, k, 9));
    const x = st.x + Math.cos(a) * rr, y = st.y + Math.sin(a) * rr * 0.9;
    const L = (2.2 + h * 1.8) * zoom, ang = a + dirn * Math.PI / 2;
    ctx.save(); ctx.translate(sx(x), sy(y)); ctx.rotate(ang);
    ctx.fillStyle = 'rgba(4,24,40,.28)';
    ctx.beginPath(); oval(ctx, 0, 0, L, L * 0.34); ctx.fill();
    ctx.beginPath(); ctx.moveTo(-L * 0.8, 0); ctx.lineTo(-L * 1.35, -L * 0.32); ctx.lineTo(-L * 1.35, L * 0.32); ctx.closePath(); ctx.fill();
    ctx.restore();
  }
}
function drawReef(st, i, t) {
  const px = sx(st.x), py = sy(st.y), R = st.r * zoom;
  const g = ctx.createRadialGradient(px, py, 0, px, py, R * 1.1);
  g.addColorStop(0, 'rgba(120,214,206,.38)'); g.addColorStop(0.6, 'rgba(90,190,196,.18)'); g.addColorStop(1, 'rgba(90,190,196,0)');
  ctx.fillStyle = g; ctx.beginPath(); ctx.arc(px, py, R * 1.1, 0, TAU); ctx.fill();
  const n = 9 + Math.floor(hash(i, 0, 3) * 6);
  for (let k = 0; k < n; k++) {
    const a = hash(i, k, 4) * TAU, d = Math.sqrt(hash(i, k, 5)) * st.r * 0.62;
    const x = sx(st.x + Math.cos(a) * d), y = sy(st.y + Math.sin(a) * d), r = (2.2 + hash(i, k, 6) * 3.8) * zoom;
    ctx.fillStyle = 'rgba(18,70,84,.55)'; ctx.beginPath(); oval(ctx, x + r * 0.15, y + r * 0.2, r, r * 0.8); ctx.fill();
    ctx.fillStyle = k % 3 ? 'rgba(64,132,120,.75)' : 'rgba(150,110,92,.6)'; ctx.beginPath(); oval(ctx, x, y, r * 0.85, r * 0.66); ctx.fill();
    if (k % 4 === 0) { ctx.fillStyle = 'rgba(236,120,120,.55)'; ctx.beginPath(); ctx.arc(x - r * 0.2, y - r * 0.15, r * 0.25, 0, TAU); ctx.fill(); }
  }
  fishShadows(st, i, t, 5, 0.6);
}
function drawWreck(st, i, t) {
  const px = sx(st.x), py = sy(st.y), R = st.r * zoom;
  const g = ctx.createRadialGradient(px, py, 0, px, py, R);
  g.addColorStop(0, 'rgba(10,40,64,.32)'); g.addColorStop(1, 'rgba(10,40,64,0)');
  ctx.fillStyle = g; ctx.beginPath(); ctx.arc(px, py, R, 0, TAU); ctx.fill();
  const ang = hash(i, 0, 11) * Math.PI, Lh = st.r * 0.62 * zoom, W = Lh * 0.3;
  ctx.save(); ctx.translate(px, py); ctx.rotate(ang);
  ctx.fillStyle = 'rgba(8,30,46,.55)';
  ctx.beginPath(); ctx.moveTo(-Lh, -W * 0.8); ctx.lineTo(Lh * 0.55, -W); ctx.quadraticCurveTo(Lh * 1.05, 0, Lh * 0.55, W); ctx.lineTo(-Lh, W * 0.8); ctx.closePath(); ctx.fill();
  ctx.strokeStyle = 'rgba(120,170,170,.28)'; ctx.lineWidth = Math.max(1, zoom * 0.5);
  for (let k = -3; k <= 2; k++) { const x = k * Lh * 0.26; ctx.beginPath(); ctx.moveTo(x, -W * 0.8); ctx.lineTo(x, W * 0.8); ctx.stroke(); }
  ctx.beginPath(); ctx.moveTo(-Lh, 0); ctx.lineTo(Lh * 0.8, 0); ctx.stroke();
  // broken mast breaking the surface
  const mx = Lh * 0.1, my = -W * 0.1;
  ctx.strokeStyle = 'rgba(255,255,255,' + (0.25 + 0.15 * Math.sin(t / 500 + i)) + ')'; ctx.lineWidth = 1;
  ctx.beginPath(); ctx.arc(mx, my, (1.6 + 0.4 * Math.sin(t / 420 + i)) * zoom, 0, TAU); ctx.stroke();
  ctx.fillStyle = '#3B2E26'; ctx.beginPath(); ctx.arc(mx, my, 0.7 * zoom, 0, TAU); ctx.fill();
  ctx.restore();
  fishShadows(st, i, t, 6, 0.5);
}
function drawRig(st, i, t) {
  const px = sx(st.x), py = sy(st.y), z = zoom;
  const S = 18 * z, leg = 24 * z;
  fishShadows(st, i, t, 8, 0.75);
  // legs + foam where they meet the water
  for (const [dx, dy] of [[-1, -1], [1, -1], [-1, 1], [1, 1]]) {
    const lx = px + dx * leg, ly = py + dy * leg;
    ctx.strokeStyle = `rgba(255,255,255,${0.35 + 0.2 * Math.sin(t / 380 + dx * 2 + dy)})`; ctx.lineWidth = 1.2;
    ctx.beginPath(); ctx.arc(lx, ly, (2.6 + 0.5 * Math.sin(t / 300 + dx + dy * 3)) * z, 0, TAU); ctx.stroke();
    ctx.fillStyle = '#4A5560'; ctx.beginPath(); ctx.arc(lx, ly, 1.7 * z, 0, TAU); ctx.fill();
    ctx.strokeStyle = '#5E6A75'; ctx.lineWidth = 0.9 * z; ctx.beginPath(); ctx.moveTo(lx, ly); ctx.lineTo(px + dx * S * 0.8, py + dy * S * 0.8); ctx.stroke();
  }
  // shadow, deck
  ctx.fillStyle = 'rgba(0,16,32,.35)'; roundRect(ctx, px - S + 5 * z, py - S + 6 * z, S * 2, S * 2, 2 * z); ctx.fill();
  ctx.fillStyle = '#8C969E'; roundRect(ctx, px - S, py - S, S * 2, S * 2, 1.5 * z); ctx.fill();
  ctx.fillStyle = '#A9B2B8'; roundRect(ctx, px - S + z, py - S + z, S * 2 - 2 * z, S * 2 - 2 * z, 1.2 * z); ctx.fill();
  ctx.strokeStyle = 'rgba(60,70,80,.35)'; ctx.lineWidth = 1;
  for (let k = 1; k < 4; k++) { const x = px - S + k * S / 2; ctx.beginPath(); ctx.moveTo(x, py - S + z); ctx.lineTo(x, py + S - z); ctx.stroke(); }
  // helipad
  const hx = px + S * 0.42, hy = py + S * 0.42, hr = S * 0.48;
  ctx.fillStyle = '#2F3A44'; ctx.beginPath(); ctx.arc(hx, hy, hr, 0, TAU); ctx.fill();
  ctx.strokeStyle = '#FFC24D'; ctx.lineWidth = Math.max(1, 0.5 * z); ctx.beginPath(); ctx.arc(hx, hy, hr * 0.8, 0, TAU); ctx.stroke();
  ctx.fillStyle = '#fff'; ctx.font = `800 ${Math.round(hr * 0.9)}px ${FONT}`; ctx.textAlign = 'center'; ctx.textBaseline = 'middle'; ctx.fillText('H', hx, hy + 0.5); ctx.textBaseline = 'alphabetic';
  // modules, crane, derrick
  ctx.fillStyle = '#E8DFC8'; roundRect(ctx, px - S * 0.85, py + S * 0.05, S * 0.75, S * 0.75, z); ctx.fill();
  ctx.fillStyle = '#D0573F'; roundRect(ctx, px - S * 0.85, py + S * 0.05, S * 0.75, S * 0.2, z * 0.6); ctx.fill();
  ctx.fillStyle = '#4C7FA8'; roundRect(ctx, px + S * 0.05, py - S * 0.85, S * 0.75, S * 0.6, z); ctx.fill();
  ctx.strokeStyle = '#E0A43A'; ctx.lineWidth = 1.1 * z; ctx.lineCap = 'round';
  const ca = hash(i, 1, 12) * TAU + Math.sin(t / 7000 + i) * 0.4;
  ctx.beginPath(); ctx.moveTo(px - S * 0.6, py - S * 0.6); ctx.lineTo(px - S * 0.6 + Math.cos(ca) * S * 1.3, py - S * 0.6 + Math.sin(ca) * S * 1.3); ctx.stroke();
  ctx.strokeStyle = '#59636C'; ctx.lineWidth = 0.8 * z;
  const dx0 = px - S * 0.55, dy0 = py - S * 0.55, dr = S * 0.32;
  ctx.strokeRect(dx0 - dr, dy0 - dr, dr * 2, dr * 2);
  ctx.beginPath(); ctx.moveTo(dx0 - dr, dy0 - dr); ctx.lineTo(dx0 + dr, dy0 + dr); ctx.moveTo(dx0 + dr, dy0 - dr); ctx.lineTo(dx0 - dr, dy0 + dr); ctx.stroke();
  // flare boom + flame
  const fx0 = px + S, fy0 = py - S * 0.2, fx1 = fx0 + 9 * z, fy1 = fy0 - 6 * z;
  ctx.strokeStyle = '#6B747C'; ctx.lineWidth = 0.9 * z; ctx.beginPath(); ctx.moveTo(fx0, fy0); ctx.lineTo(fx1, fy1); ctx.stroke();
  const fl = 1 + 0.25 * Math.sin(t / 90 + i) + 0.15 * Math.sin(t / 37 + i * 3);
  const fg = ctx.createRadialGradient(fx1, fy1, 0, fx1, fy1, 5 * z * fl);
  fg.addColorStop(0, 'rgba(255,240,180,.95)'); fg.addColorStop(0.35, 'rgba(255,160,60,.8)'); fg.addColorStop(1, 'rgba(255,90,40,0)');
  ctx.fillStyle = fg; ctx.beginPath(); ctx.arc(fx1, fy1, 5 * z * fl, 0, TAU); ctx.fill();
  ctx.lineCap = 'butt';
}
function drawStructures(t, y0, y1) {
  if (!G.structures) return;
  G.structures.forEach((st, i) => {
    if (st.y < y0 - 80 || st.y > y1 + 80 || !inView(st.x, st.y, 80)) return;
    if (st.kind === 'reef') drawReef(st, i, t);
    else if (st.kind === 'wreck') drawWreck(st, i, t);
  });
}
function drawRigs(t, y0, y1) {
  if (!G.structures) return;
  G.structures.forEach((st, i) => {
    if (st.kind !== 'rig' || st.y < y0 - 80 || st.y > y1 + 80 || !inView(st.x, st.y, 80)) return;
    drawRig(st, i, t);
  });
}
// Launch / landing marker on the nearest dock: everyone has a free skiff.
function drawLaunch(t) {
  if (!me.id || fishing) return;
  const i = T.nearestTown(me.y - T.DOCK_DY);
  const [x0, x1, dy0, dy1] = T.dockRect(i);
  const yc = (dy0 + dy1) / 2;
  const inBoat = me.layer !== T.LAYER_FOOT;
  const tx = inBoat ? x1 : (x0 + x1) / 2;
  if (Math.hypot(tx - me.x, yc - me.y) > 260) return;
  const px = sx(x1), py = sy(yc), b = Math.sin(t / 260) * 2;
  ctx.fillStyle = 'rgba(255,181,71,.9)';
  for (let k = 0; k < 3; k++) {
    const a = 0.35 + 0.65 * Math.max(0, Math.sin(t / 220 - k * 0.9));
    ctx.globalAlpha = a;
    // arrows point out to sea on foot, back to the dock from a boat
    const cx = inBoat ? px + (18 - k * 5) * zoom - b : px + (6 + k * 5) * zoom + b;
    const s = inBoat ? -1 : 1;
    ctx.beginPath(); ctx.moveTo(cx, py - 2.2 * zoom); ctx.lineTo(cx + s * 2.4 * zoom, py); ctx.lineTo(cx, py + 2.2 * zoom); ctx.lineTo(cx - s * 0.8 * zoom, py); ctx.closePath(); ctx.fill();
  }
  ctx.globalAlpha = 1;
  const here = T.canLaunch(me.x, me.y);
  const label = inBoat ? (here ? `${TOUCH ? 'Tap' : 'E'} · go ashore` : 'Land here') : (here ? `${TOUCH ? 'Tap' : 'E'} · launch your ${boatName()}` : 'Launch your boat');
  pill(label, px + 10 * zoom, py - 6 * zoom, '#FFB547', '#0A1C2B', 800, 12);
}

// ------------------------------------------------------------ world: land
function coastPath(off, y0, y1, step, left) {
  ctx.beginPath();
  ctx.moveTo(sx(left), sy(y0 - step));
  for (let y = y0 - step; y <= y1 + step; y += step) ctx.lineTo(sx(T.edgeX(y) + off(y)), sy(y));
  ctx.lineTo(sx(left), sy(y1 + step));
  ctx.closePath();
}
function coastLine(off, y0, y1, step) {
  ctx.beginPath();
  for (let y = y0 - step; y <= y1 + step; y += step) { const x = sx(T.edgeX(y) + off(y)), yy = sy(y); y === y0 - step ? ctx.moveTo(x, yy) : ctx.lineTo(x, yy); }
}

function drawLand(t, y0, y1) {
  const left = cam.x - CW / zoom;
  if (sx(1220) < 0) return;
  const step = Math.max(2, 6 / zoom);
  // wet sand, then dry sand, dunes and scrub
  ctx.fillStyle = '#D8BE86'; coastPath(() => 0, y0, y1, step, left); ctx.fill();
  ctx.fillStyle = '#EED9A6'; coastPath(() => -9, y0, y1, step, left); ctx.fill();
  ctx.fillStyle = '#F3E2B6'; coastPath(() => -45, y0, y1, step, left); ctx.fill();
  ctx.fillStyle = '#D6D49A'; coastPath((y) => -100 - 8 * Math.sin(y / 37), y0, y1, step, left); ctx.fill();
  ctx.fillStyle = '#A8C27A'; coastPath((y) => -118 - 10 * Math.sin(y / 53), y0, y1, step, left); ctx.fill();
  ctx.fillStyle = '#8DB062'; coastPath((y) => -160 - 18 * Math.sin(y / 71), y0, y1, step, left); ctx.fill();
  // swash: foam sheets sliding up the beach
  const sw = (y) => 2 + 3.5 * Math.sin(t / 1100 + y / 45) + 1.5 * Math.sin(t / 700 + y / 19);
  ctx.fillStyle = 'rgba(255,255,255,.5)';
  ctx.beginPath();
  for (let y = y0 - step; y <= y1 + step; y += step) { const x = sx(T.edgeX(y) - sw(y)), yy = sy(y); y === y0 - step ? ctx.moveTo(x, yy) : ctx.lineTo(x, yy); }
  for (let y = y1 + step; y >= y0 - step; y -= step) ctx.lineTo(sx(T.edgeX(y) + 5), sy(y));
  ctx.closePath(); ctx.fill();
  ctx.strokeStyle = 'rgba(255,255,255,.85)'; ctx.lineWidth = Math.max(1, zoom * 0.6);
  coastLine((y) => -sw(y), y0, y1, step); ctx.stroke();
  // breakers further out
  ctx.lineWidth = Math.max(1, zoom * 0.5);
  for (const [base, sp, a] of [[16, 900, 0.5], [34, 1300, 0.3]]) {
    ctx.strokeStyle = `rgba(255,255,255,${a})`;
    ctx.setLineDash([9 * zoom, 5 * zoom]);
    ctx.lineDashOffset = -t / 90;
    coastLine((y) => base + 4 * Math.sin(t / sp + y / 60), y0, y1, step); ctx.stroke();
  }
  ctx.setLineDash([]);
  // sand speckles and dune grass, world-anchored
  if (zoom >= 2) {
    const cell = 9;
    for (let iy = Math.floor(y0 / cell); iy <= y1 / cell; iy++) {
      const wy = iy * cell; const cX = T.coastX(wy);
      for (let ix = Math.floor((cX - 100) / cell); ix <= (cX - 12) / cell; ix++) {
        const h = hash(ix, iy, 7);
        if (h > 0.45) continue;
        ctx.fillStyle = h < 0.2 ? 'rgba(160,120,60,.22)' : 'rgba(255,255,255,.35)';
        ctx.fillRect(sx(ix * cell + h * 20), sy(wy + hash(ix, iy, 8) * cell), Math.max(1, zoom * 0.5), Math.max(1, zoom * 0.5));
      }
    }
  }
  const tc = 8;
  ctx.strokeStyle = '#7FA052'; ctx.lineWidth = Math.max(1, zoom * 0.45); ctx.lineCap = 'round';
  ctx.beginPath();
  for (let iy = Math.floor(y0 / tc); iy <= y1 / tc; iy++) {
    const wy = iy * tc + hash(0, iy, 3) * tc; const cX = T.coastX(wy);
    for (let k = 0; k < 3; k++) {
      const h = hash(k, iy, 4);
      if (h > 0.7) continue;
      const wx = cX - 98 - h * 40 - k * 9;
      const px = sx(wx), py = sy(wy), s = zoom * (1.6 + h);
      ctx.moveTo(px, py); ctx.lineTo(px - s * 0.6, py - s * 1.4);
      ctx.moveTo(px, py); ctx.lineTo(px + s * 0.1, py - s * 1.6);
      ctx.moveTo(px, py); ctx.lineTo(px + s * 0.7, py - s * 1.2);
    }
  }
  ctx.stroke();
}

// Palms and scrub on the high ground; drawn after the land, before people.
function drawPalms(t, y0, y1) {
  const cell = 46;
  for (let iy = Math.floor((y0 - 20) / cell); iy <= (y1 + 20) / cell; iy++) {
    const wyB = iy * cell; const cX = T.coastX(wyB);
    for (let ix = Math.floor((cX - 520) / cell); ix <= (cX - 150) / cell; ix++) {
      const h = hash(ix, iy, 11);
      if (h > 0.42) continue;
      const wx = (ix + hash(ix, iy, 12)) * cell, wy = wyB + hash(ix, iy, 13) * cell;
      if (wx > T.coastX(wy) - 150) continue;
      const px = sx(wx), py = sy(wy);
      if (px < -60 || px > CW + 60 || py < -60 || py > CH + 60) continue;
      if (h < 0.18) palm(px, py, (7 + h * 20) * zoom * 0.6, t, h);
      else shrub(px, py, (3 + h * 6) * zoom * 0.6, h);
    }
  }
}
function palm(x, y, r, t, h) {
  ctx.fillStyle = 'rgba(40,60,20,.25)'; ctx.beginPath(); oval(ctx, x + r * 0.5, y + r * 0.45, r * 1.05, r * 0.8); ctx.fill();
  const sway = Math.sin(t / 1400 + h * 30) * 0.05;
  for (let i = 0; i < 7; i++) {
    const a = i / 7 * TAU + h * 6 + sway;
    const ex = x + Math.cos(a) * r, ey = y + Math.sin(a) * r;
    const nx = -Math.sin(a) * r * 0.22, ny = Math.cos(a) * r * 0.22;
    ctx.fillStyle = i % 2 ? '#3F8A3B' : '#58A548';
    ctx.beginPath(); ctx.moveTo(x, y);
    ctx.quadraticCurveTo((x + ex) / 2 + nx, (y + ey) / 2 + ny, ex, ey);
    ctx.quadraticCurveTo((x + ex) / 2 - nx, (y + ey) / 2 - ny, x, y); ctx.fill();
  }
  ctx.fillStyle = '#7A5A33'; ctx.beginPath(); ctx.arc(x, y, r * 0.14, 0, TAU); ctx.fill();
}
function shrub(x, y, r, h) {
  ctx.fillStyle = 'rgba(40,60,20,.2)'; ctx.beginPath(); oval(ctx, x + r * 0.3, y + r * 0.35, r, r * 0.8); ctx.fill();
  ctx.fillStyle = h > 0.3 ? '#6E9E4A' : '#7CA954';
  ctx.beginPath(); ctx.arc(x - r * 0.3, y, r * 0.7, 0, TAU); ctx.arc(x + r * 0.35, y - r * 0.15, r * 0.6, 0, TAU); ctx.arc(x, y + r * 0.3, r * 0.6, 0, TAU); ctx.fill();
}

// ------------------------------------------------------------ world: piers, docks, towns
function planks(x0, x1, yc, half, deck, edge) {
  const px0 = sx(x0), px1 = sx(x1), py0 = sy(yc - half), py1 = sy(yc + half);
  ctx.fillStyle = 'rgba(0,30,50,.28)'; ctx.fillRect(px0 + 1.2 * zoom, py0 + 1.8 * zoom, px1 - px0, py1 - py0);
  // pilings
  ctx.fillStyle = '#5B4027';
  for (let x = x0 + 4; x < x1; x += 14) {
    ctx.beginPath(); ctx.arc(sx(x), py0, 0.9 * zoom, 0, TAU); ctx.arc(sx(x), py1, 0.9 * zoom, 0, TAU); ctx.fill();
  }
  ctx.fillStyle = deck; ctx.fillRect(px0, py0, px1 - px0, py1 - py0);
  if (zoom >= 1.8) {
    ctx.strokeStyle = 'rgba(80,50,20,.22)'; ctx.lineWidth = 1; ctx.beginPath();
    const s = Math.max(2, 4 / zoom * 1.5);
    for (let x = x0 + s; x < x1; x += s) { const p = Math.round(sx(x)) + 0.5; ctx.moveTo(p, py0); ctx.lineTo(p, py1); }
    ctx.stroke();
  }
  ctx.fillStyle = edge; ctx.fillRect(px0, py0, px1 - px0, Math.max(1, 0.6 * zoom)); ctx.fillRect(px0, py1 - Math.max(1, 0.6 * zoom), px1 - px0, Math.max(1, 0.6 * zoom));
}

function drawPiers(y0, y1) {
  for (const py of T.pierYs()) {
    if (py < y0 - 10 || py > y1 + 10) continue;
    // one row of map cells: exactly where you can walk
    const [x0, x1, py0, py1] = T.pierRect(py);
    if (sx(x1) < 0 || sx(x0) > CW) continue;
    const yc = (py0 + py1) / 2, hw = (py1 - py0) / 2;
    planks(x0, x1, yc, hw, '#B58A5A', '#7E5A36');
    // lamp posts on both rails
    ctx.fillStyle = '#2A3540';
    for (let x = x0 + 40; x < x1; x += 60) for (const ry of [py0 + 1.5, py1 - 1.5]) { ctx.beginPath(); ctx.arc(sx(x), sy(ry), 0.8 * zoom, 0, TAU); ctx.fill(); }
  }
}

function drawTowns(t, y0, y1) {
  const ti = me.id ? townInfo() : null;
  for (let i = 0; i < T.TOWN_COUNT; i++) {
    const ty = T.townY(i);
    if (ty < y0 - 260 || ty > y1 + 260) continue;
    const [bx, by] = T.buildingPos(i);
    if (sx(bx) < -400 || sx(bx) > CW + 400) continue;
    // umbrellas and towels on the sand near town
    for (let k = 0; k < 7; k++) {
      const u = hash(i, k, 21), v = hash(i, k, 22);
      const uy = ty + (k % 2 ? 1 : -1) * (70 + u * 150);
      const ux = T.coastX(uy) - 22 - v * 60;
      umbrella(sx(ux), sy(uy), 4.6 * zoom, k + i);
    }
    // boardwalk from the shop to its dock
    const [x0, x1, dy0, dy1] = T.dockRect(i);
    ctx.strokeStyle = '#C9A06A'; ctx.lineWidth = 6 * zoom; ctx.lineCap = 'butt';
    ctx.beginPath(); ctx.moveTo(sx(bx + 12), sy(by + 8)); ctx.quadraticCurveTo(sx(bx + 30), sy(dy0 + 10), sx(x0 + 2), sy((dy0 + dy1) / 2)); ctx.stroke();
    ctx.strokeStyle = 'rgba(110,70,30,.25)'; ctx.lineWidth = 1; ctx.setLineDash([1, 2 * zoom]);
    ctx.beginPath(); ctx.moveTo(sx(bx + 12), sy(by + 8)); ctx.quadraticCurveTo(sx(bx + 30), sy(dy0 + 10), sx(x0 + 2), sy((dy0 + dy1) / 2)); ctx.stroke(); ctx.setLineDash([]);
    planks(x0, x1, (dy0 + dy1) / 2, (dy1 - dy0) / 2, '#C69767', '#8A6440');
    // cleats + a ladder at the end
    ctx.fillStyle = '#2A3036';
    for (const x of [x0 + 18, x0 + 38, x1 - 4]) { ctx.fillRect(sx(x) - 0.8 * zoom, sy(dy0) + 0.4 * zoom, 1.6 * zoom, 0.8 * zoom); ctx.fillRect(sx(x) - 0.8 * zoom, sy(dy1) - 1.2 * zoom, 1.6 * zoom, 0.8 * zoom); }
    // the fish house: shadow, walls, gabled roof, awning facing the water
    const w = 30, h = 24;
    const X = sx(bx - w / 2), Y = sy(by - h / 2), Wd = w * zoom, Ht = h * zoom;
    ctx.fillStyle = 'rgba(40,40,20,.28)'; roundRect(ctx, X + 2.2 * zoom, Y + 3 * zoom, Wd, Ht, 2 * zoom); ctx.fill();
    ctx.fillStyle = '#F4EDE0'; roundRect(ctx, X, Y, Wd, Ht, 1.5 * zoom); ctx.fill();
    ctx.fillStyle = '#D0573F'; ctx.fillRect(X - 1.5 * zoom, Y - 1 * zoom, Wd + 3 * zoom, Ht / 2 + 1 * zoom);
    ctx.fillStyle = '#B0432F'; ctx.fillRect(X - 1.5 * zoom, Y + Ht / 2, Wd + 3 * zoom, Ht / 2 + 1 * zoom);
    ctx.fillStyle = 'rgba(255,255,255,.18)';
    for (let k = 1; k < 6; k++) ctx.fillRect(X - 1.5 * zoom + k * (Wd + 3 * zoom) / 6, Y - 1 * zoom, Math.max(1, 0.4 * zoom), Ht + 2 * zoom);
    ctx.fillStyle = '#8E3424'; ctx.fillRect(X - 1.5 * zoom, Y + Ht / 2 - 0.5 * zoom, Wd + 3 * zoom, 1 * zoom);
    // striped awning on the beach side
    const aw = 4 * zoom;
    for (let k = 0; k < 6; k++) { ctx.fillStyle = k % 2 ? '#FFFFFF' : '#2F8CFF'; ctx.fillRect(X + Wd + 1.5 * zoom, Y + k * Ht / 6, aw, Ht / 6); }
    // fish sign on the roof
    ctx.save(); ctx.translate(X + Wd / 2, Y + Ht / 2); drawFishIcon(ctx, 0, 0, 9 * zoom, '#FFD86B'); ctx.restore();
    // shop radius
    const here = ti && ti.i === i && ti.here;
    ctx.strokeStyle = here ? 'rgba(255,214,107,.85)' : 'rgba(255,255,255,.35)';
    ctx.lineWidth = here ? 2 : 1.2; ctx.setLineDash([5, 6]); ctx.lineDashOffset = -t / 120;
    ctx.beginPath(); ctx.arc(sx(bx), sy(by), G.world.interact_radius * zoom, 0, TAU); ctx.stroke(); ctx.setLineDash([]);
    pill(`${TOWNS[i]} Fish House`, sx(bx), Y - 18, here ? '#FFB547' : 'rgba(7,22,34,.82)', here ? '#2A1700' : '#fff', 750, 12);
  }
}
const UMB = [['#FF6A45', '#FFF4E0'], ['#2F8CFF', '#FFFFFF'], ['#FFC24D', '#FFFFFF'], ['#2BA88A', '#F2EAD3']];
function umbrella(x, y, r, k) {
  if (x < -30 || x > CW + 30 || y < -30 || y > CH + 30) return;
  const [a, b] = UMB[k % UMB.length];
  ctx.fillStyle = k % 3 ? '#F2EAD3' : '#7FC8E0';
  ctx.save(); ctx.translate(x - r * 1.1, y + r * 0.3); ctx.rotate(0.3); ctx.fillRect(-r * 0.4, -r * 0.9, r * 0.8, r * 1.8); ctx.restore();
  ctx.fillStyle = 'rgba(80,60,20,.25)'; ctx.beginPath(); oval(ctx, x + r * 0.5, y + r * 0.5, r, r * 0.85); ctx.fill();
  for (let i = 0; i < 8; i++) {
    ctx.fillStyle = i % 2 ? a : b;
    ctx.beginPath(); ctx.moveTo(x, y); ctx.arc(x, y, r, i / 8 * TAU, (i + 1) / 8 * TAU); ctx.closePath(); ctx.fill();
  }
  ctx.fillStyle = 'rgba(0,0,0,.25)'; ctx.beginPath(); ctx.arc(x, y, r * 0.12, 0, TAU); ctx.fill();
}

// ------------------------------------------------------------ world: frenzies
function gull(x, y, s, flap, ang) {
  ctx.save(); ctx.translate(x, y); ctx.rotate(ang);
  const w = 7 * s * (0.8 + 0.2 * flap);
  ctx.beginPath(); ctx.moveTo(-1.5 * s, -w); ctx.quadraticCurveTo(1.8 * s, -w * 0.4, 0, 0); ctx.quadraticCurveTo(1.8 * s, w * 0.4, -1.5 * s, w);
  ctx.stroke();
  if (ctx.strokeStyle === '#f7f9fa') { ctx.fillStyle = '#F7F9FA'; ctx.beginPath(); oval(ctx, 0.2 * s, 0, 2.2 * s, 0.9 * s); ctx.fill(); ctx.fillStyle = '#26323C'; ctx.beginPath(); ctx.arc(2.2 * s, 0, 0.5 * s, 0, TAU); ctx.fill(); }
  ctx.restore();
}
function drawFrenzies(t, top) {
  for (const f of frenzies) {
    const x = sx(f.x), y = sy(f.y), r = f.r * zoom;
    if (x < -r - 60 || y < -r - 60 || x > CW + r + 60 || y > CH + r + 60) continue;
    const big = f.zone === 0;
    if (!top) {
      const g = ctx.createRadialGradient(x, y, 0, x, y, r);
      g.addColorStop(0, big ? 'rgba(255,230,150,.16)' : 'rgba(255,255,255,.12)');
      g.addColorStop(0.75, big ? 'rgba(255,230,150,.07)' : 'rgba(255,255,255,.05)');
      g.addColorStop(1, 'rgba(255,255,255,0)');
      ctx.fillStyle = g; ctx.beginPath(); ctx.arc(x, y, r, 0, TAU); ctx.fill();
      ctx.strokeStyle = big ? 'rgba(255,210,63,.6)' : 'rgba(255,255,255,.45)'; ctx.lineWidth = 2;
      ctx.setLineDash([10, 10]); ctx.lineDashOffset = -t / 50; ctx.beginPath(); ctx.arc(x, y, r, 0, TAU); ctx.stroke(); ctx.setLineDash([]);
      // bait busting the surface
      ctx.fillStyle = 'rgba(255,255,255,.85)'; ctx.strokeStyle = 'rgba(255,255,255,.6)'; ctx.lineWidth = 1;
      for (let k = 0; k < 46; k++) {
        const a = hash(k, 1, f.zone) * TAU + t / 4000, rr = Math.sqrt(hash(k, 2, f.zone)) * r * 0.85;
        const px = x + Math.cos(a) * rr, py = y + Math.sin(a) * rr;
        const hop = Math.sin(t / 180 + k * 1.9);
        if (hop > 0.3) { ctx.beginPath(); ctx.arc(px, py, (0.4 + hop * 0.6) * zoom, 0, TAU); ctx.fill(); }
        else if (hop < -0.6) { ctx.beginPath(); ctx.arc(px, py, (1 - hop) * 1.2 * zoom, 0, TAU); ctx.stroke(); }
      }
      continue;
    }
    // birds working the school (with shadows on the water)
    const n = big ? 12 : 8;
    for (let k = 0; k < n; k++) {
      const sp = 0.00035 + hash(k, 3, f.zone) * 0.0003;
      const a = t * sp * (k % 2 ? 1 : -1) + k * 1.3;
      const rr = r * (0.25 + 0.6 * hash(k, 4, f.zone));
      const gx = x + Math.cos(a) * rr, gy = y + Math.sin(a) * rr;
      const ang = a + (k % 2 ? Math.PI / 2 : -Math.PI / 2);
      const s = Math.max(0.9, zoom * 0.55) * (k % 3 ? 0.85 : 1.1);
      const flap = Math.sin(t / 110 + k * 1.7);
      ctx.strokeStyle = 'rgba(0,25,50,.22)'; ctx.lineWidth = 2.2 * s; ctx.lineCap = 'round';
      gull(gx + 9 * s, gy + 14 * s, s, flap, ang);
      ctx.strokeStyle = '#F7F9FA'; ctx.lineWidth = 2.2 * s;
      gull(gx, gy, s, flap, ang);
    }
    const ly = Math.max(64, Math.min(CH - 30, y - r - 14));
    const lx = Math.max(130, Math.min(CW - 130, x));
    pill(big ? 'Big Frenzy · bites come fast' : 'Feeding frenzy', lx, ly, big ? '#FFD23F' : 'rgba(255,255,255,.92)', '#2A1700', 750, 12);
  }
}

// ------------------------------------------------------------ world: anglers and boats
function bobber(x, y, s) {
  const r = 1.5 * s;
  ctx.fillStyle = 'rgba(0,25,45,.25)'; ctx.beginPath(); ctx.arc(x + r * 0.4, y + r * 0.5, r, 0, TAU); ctx.fill();
  ctx.fillStyle = '#E8392F'; ctx.beginPath(); ctx.arc(x, y, r, Math.PI * 0.25, Math.PI * 1.25); ctx.fill();
  ctx.fillStyle = '#FFFFFF'; ctx.beginPath(); ctx.arc(x, y, r, Math.PI * 1.25, Math.PI * 2.25); ctx.fill();
  ctx.fillStyle = '#1D2730'; ctx.beginPath(); ctx.arc(x, y, r * 0.28, 0, TAU); ctx.fill();
}

function drawPerson(x, y, L, ang, k, walk, seated) {
  ctx.save(); ctx.translate(x, y); ctx.rotate(ang);
  if (!seated) { ctx.fillStyle = 'rgba(20,30,20,.22)'; ctx.beginPath(); oval(ctx, 0.6 * k, 0.9 * k, 2.6 * k, 2.1 * k); ctx.fill(); }
  // feet swinging while walking
  if (!seated && walk) {
    const sw = Math.sin(walk) * 1.3 * k;
    ctx.fillStyle = '#2A2F35';
    ctx.beginPath(); oval(ctx, sw, -1 * k, 0.9 * k, 0.6 * k); oval(ctx, -sw, 1 * k, 0.9 * k, 0.6 * k); ctx.fill();
  }
  ctx.fillStyle = L.shirt; ctx.beginPath(); oval(ctx, -0.2 * k, 0, 1.4 * k, 2.4 * k); ctx.fill();
  ctx.fillStyle = 'rgba(0,0,0,.16)'; ctx.beginPath(); oval(ctx, -0.6 * k, 0.6 * k, 0.9 * k, 1.6 * k); ctx.fill();
  ctx.fillStyle = L.skin; ctx.beginPath(); ctx.arc(0.25 * k, 0, 1.15 * k, 0, TAU); ctx.fill();
  ctx.fillStyle = L.hat; ctx.beginPath(); ctx.arc(0.1 * k, 0, 1.05 * k, 0, TAU); ctx.fill();
  ctx.beginPath(); oval(ctx, 1.05 * k, 0, 0.7 * k, 0.95 * k); ctx.fill();
  ctx.restore();
}

function hullPath(L, Wd) {
  ctx.beginPath();
  ctx.moveTo(L / 2, 0);
  ctx.bezierCurveTo(L * 0.25, -Wd * 0.62, -L * 0.1, -Wd / 2, -L / 2, -Wd * 0.42);
  ctx.lineTo(-L / 2, Wd * 0.42);
  ctx.bezierCurveTo(-L * 0.1, Wd / 2, L * 0.25, Wd * 0.62, L / 2, 0);
  ctx.closePath();
}
function drawBoat(x, y, ang, vessel, L, k, spd, t, isMe) {
  const big = vessel === 2, skiff = vessel === 3;
  const len = (big ? 24 : skiff ? 11 : 15) * k, wid = (big ? 8.4 : skiff ? 4.6 : 5.8) * k;
  // wake
  if (spd > 3) {
    const a = Math.min(1, spd / 200);
    ctx.save(); ctx.translate(x, y); ctx.rotate(ang);
    ctx.fillStyle = `rgba(255,255,255,${0.35 * a})`;
    ctx.beginPath(); ctx.moveTo(-len * 0.45, -wid * 0.35); ctx.lineTo(-len * (1.6 + a * 1.6), -wid * (1.6 + a * 1.4)); ctx.lineTo(-len * (1.6 + a * 1.6), -wid * (1.2 + a)); ctx.lineTo(-len * 0.45, 0);
    ctx.lineTo(-len * (1.6 + a * 1.6), wid * (1.2 + a)); ctx.lineTo(-len * (1.6 + a * 1.6), wid * (1.6 + a * 1.4)); ctx.lineTo(-len * 0.45, wid * 0.35); ctx.closePath(); ctx.fill();
    ctx.fillStyle = `rgba(255,255,255,${0.5 * a})`;
    ctx.beginPath(); oval(ctx, -len * 0.75, 0, len * 0.35, wid * 0.3); ctx.fill();
    for (let i = 0; i < 4; i++) {
      const ph = ((t / 300 + i * 0.25) % 1);
      ctx.fillStyle = `rgba(255,255,255,${0.4 * a * (1 - ph)})`;
      ctx.beginPath(); ctx.arc(-len * (0.55 + ph * 1.2), (i % 2 ? 1 : -1) * wid * ph * 0.9, k * (0.6 + ph), 0, TAU); ctx.fill();
    }
    ctx.restore();
  }
  ctx.save(); ctx.translate(x, y); ctx.rotate(ang);
  ctx.fillStyle = 'rgba(0,20,40,.3)'; ctx.save(); ctx.translate(1.2 * k, 1.8 * k); hullPath(len, wid); ctx.fill(); ctx.restore();
  ctx.fillStyle = big ? L.big : L.bay; hullPath(len, wid); ctx.fill();
  ctx.fillStyle = '#F5F7F8'; ctx.save(); ctx.scale(0.8, 0.64); hullPath(len, wid); ctx.fill(); ctx.restore();
  ctx.fillStyle = '#E3E9EC'; ctx.save(); ctx.scale(0.68, 0.5); hullPath(len, wid); ctx.fill(); ctx.restore();
  // outboards
  ctx.fillStyle = '#1F252B';
  const nOut = big ? 4 : 1;
  for (let i = 0; i < nOut; i++) { const oy = (i - (nOut - 1) / 2) * wid * 0.2; roundRect(ctx, -len / 2 - 2 * k, oy - 0.7 * k, 2.2 * k, 1.4 * k, 0.4 * k); ctx.fill(); }
  // console and T-top / hardtop
  ctx.fillStyle = '#D5DCE0'; roundRect(ctx, -len * 0.02, -wid * 0.18, len * 0.14, wid * 0.36, 0.5 * k); ctx.fill();
  ctx.fillStyle = big ? 'rgba(245,247,248,.95)' : 'rgba(36,48,58,.88)';
  roundRect(ctx, -len * 0.14, -wid * 0.3, len * (big ? 0.36 : 0.3), wid * 0.6, 1 * k); ctx.fill();
  if (big) { ctx.fillStyle = '#B6C0C7'; ctx.beginPath(); ctx.arc(len * 0.04, 0, wid * 0.12, 0, TAU); ctx.fill(); }
  ctx.restore();
  // skipper standing aft of the console
  drawPerson(x - Math.cos(ang) * len * 0.22, y - Math.sin(ang) * len * 0.22, L, ang, k * 0.85, 0, true);
  if (isMe) {
    ctx.strokeStyle = 'rgba(255,106,69,.9)'; ctx.lineWidth = 2;
    ctx.beginPath(); ctx.arc(x, y, len * 0.62, 0, TAU); ctx.stroke();
  }
}

function drawAngler(e, isMe, t) {
  const x = sx(e.rx), y = sy(e.ry);
  if (x < -80 || x > CW + 80 || y < -80 || y > CH + 80) return;
  const L = lookFor(e.id, isMe);
  const st = e.state ?? 0;
  let vessel = st & 3;
  const act = (st >> 2) & 7;
  // Another player in open water without a boat (e.g. a core-only client such as the load-test bots,
  // which never buy one) is drawn in a boat (the zone's, at least the bay boat), so nobody appears to wade or swim.
  // Display only: the server and the core rules don't change.
  if (!isMe && vessel === 0 && T.isOpenWater(e.rx, e.ry)) {
    const z = T.zoneAt(e.rx, e.ry);
    vessel = z === 0 ? 3 : Math.min(2, G.zones[z].boat_level); // the skiff in shore water: nobody wades in the sea
  }
  const k = zoom * (isMe ? 1.6 : 1.5);
  // where the line goes
  let bob = null;
  if (isMe && fishing) {
    if (fishing.phase === 'casting' || (fishing.at && t - fishing.at < 320)) {
      const p = Math.min(1, (t - fishing.at) / 320);
      const bx = fishing.from[0] + (fishing.bx - fishing.from[0]) * p, by = fishing.from[1] + (fishing.by - fishing.from[1]) * p;
      bob = [bx, by, Math.sin(p * Math.PI) * 14];
    } else bob = [fishing.bx, fishing.by, 0];
  } else if (!isMe && act > 0) bob = [e.rx + e.bdx, e.ry + e.bdy, 0];
  let ang = Math.atan2(e.hy ?? 0, e.hx ?? 1);
  if (bob && vessel === 0) ang = Math.atan2(bob[1] - e.ry, bob[0] - e.rx);
  if (vessel > 0) drawBoat(x, y, Math.atan2(e.hy ?? 0, e.hx ?? 1), vessel, L, zoom, e.spd || 0, t, isMe);
  else {
    if (isMe) { ctx.strokeStyle = 'rgba(255,106,69,.85)'; ctx.lineWidth = 2; ctx.beginPath(); oval(ctx, x + 0.5 * k, y + 0.8 * k, 3.6 * k, 3 * k); ctx.stroke(); }
    const walking = (e.spd || 0) > 2;
    drawPerson(x, y, L, ang, k, walking ? t / 90 + L.phase : 0, false);
  }
  if (bob) {
    const bx = sx(bob[0]), by = sy(bob[1]) - bob[2] * zoom * 0.5;
    const biting = act === 2 || (isMe && fishing && fishing.phase === 'biting');
    const fighting = act === 3 || (isMe && fight);
    const rodA = Math.atan2(by - y, bx - x);
    const tipX = x + Math.cos(rodA) * 5 * k, tipY = y + Math.sin(rodA) * 5 * k;
    ctx.strokeStyle = '#2A2F35'; ctx.lineWidth = Math.max(1, 0.5 * k); ctx.lineCap = 'round';
    ctx.beginPath(); ctx.moveTo(x + Math.cos(rodA + 0.6) * 1.4 * k, y + Math.sin(rodA + 0.6) * 1.4 * k); ctx.lineTo(tipX, tipY); ctx.stroke();
    const jig = fighting ? Math.sin(t / 30) * 1.6 * zoom : biting ? Math.sin(t / 45) * 0.8 * zoom : 0;
    ctx.strokeStyle = fighting ? 'rgba(255,255,255,.95)' : 'rgba(255,255,255,.7)'; ctx.lineWidth = 1;
    ctx.beginPath(); ctx.moveTo(tipX, tipY);
    const sag = fighting ? 0 : 6 * zoom * 0.5;
    ctx.quadraticCurveTo((tipX + bx) / 2 + sag * 0.3, (tipY + by) / 2 + sag, bx + jig, by); ctx.stroke();
    if (fighting) {
      // the fish thrashing at the end of a tight line
      for (let i = 0; i < 3; i++) {
        const ph = ((t / 500 + i / 3) % 1);
        ctx.strokeStyle = `rgba(255,255,255,${0.7 * (1 - ph)})`; ctx.lineWidth = 1.5;
        ctx.beginPath(); ctx.arc(bx + jig, by, (1 + ph * 5) * zoom, 0, TAU); ctx.stroke();
      }
    } else {
      // resting ripples
      const ph = (t / 1600 + (e.id % 7) / 7) % 1;
      ctx.strokeStyle = `rgba(255,255,255,${0.45 * (1 - ph)})`; ctx.lineWidth = 1;
      ctx.beginPath(); ctx.arc(bx, by, (1.5 + ph * 4) * zoom, 0, TAU); ctx.stroke();
      if (biting) {
        const s2 = zoom * (0.8 + 0.2 * Math.sin(t / 60));
        bobber(bx + jig, by, s2 * 0.7);
        for (let i = 0; i < 2; i++) {
          const p2 = ((t / 350 + i / 2) % 1);
          ctx.strokeStyle = `rgba(255,255,255,${0.9 * (1 - p2)})`; ctx.lineWidth = 2;
          ctx.beginPath(); ctx.arc(bx, by, (1.5 + p2 * 6) * zoom, 0, TAU); ctx.stroke();
        }
        if (isMe) pill('BITE!', bx, by - 7 * zoom - 8, '#FFB547', '#2A1700', 900, 14);
        else pill('!', bx, by - 5 * zoom - 6, '#FFB547', '#2A1700', 900, 12);
      } else bobber(bx, by, zoom);
    }
  }
}

// Name tags skip any spot already taken, so crowds stay readable; you and the
// anglers nearest you win.
function drawLabels(e, isMe, t, taken) {
  const x = sx(e.rx), y = sy(e.ry);
  if (x < -80 || x > CW + 80 || y < -80 || y > CH + 80) return;
  const vessel = (e.state ?? 0) & 3;
  const up = (vessel === 2 ? 9 : vessel === 1 ? 7 : vessel === 3 ? 6.5 : 6) * zoom + 14;
  const nm = isMe ? me.name : e.name;
  if (nm && (isMe || zoom >= 1.8)) {
    ctx.font = `${isMe ? 800 : 650} 11px ${FONT}`;
    const w = ctx.measureText(nm).width + 16;
    const r = [x - w / 2 - 2, y - up - 10, x + w / 2 + 2, y - up + 10];
    if (isMe || !taken.some((q) => r[0] < q[2] && r[2] > q[0] && r[1] < q[3] && r[3] > q[1])) {
      taken.push(r);
      pill(nm, x, y - up, isMe ? '#FF6A45' : 'rgba(7,22,34,.78)', '#fff', isMe ? 800 : 650, 11);
    }
  }
  if (e.chat && performance.now() < e.chatUntil) {
    ctx.font = `600 13px ${FONT}`;
    const text = e.chat.length > 44 ? e.chat.slice(0, 43) + '…' : e.chat;
    const w = Math.min(280, ctx.measureText(text).width + 20);
    const bx = x - w / 2, by = y - up - 44;
    ctx.fillStyle = 'rgba(0,12,24,.2)'; roundRect(ctx, bx, by + 2, w, 26, 12); ctx.fill();
    ctx.fillStyle = '#FFFFFF'; roundRect(ctx, bx, by, w, 26, 12); ctx.fill();
    ctx.beginPath(); ctx.moveTo(x - 5, by + 25); ctx.lineTo(x, by + 31); ctx.lineTo(x + 5, by + 25); ctx.fill();
    ctx.fillStyle = '#0B1D2C'; ctx.textAlign = 'center'; ctx.textBaseline = 'middle'; ctx.fillText(text, x, by + 13.5); ctx.textBaseline = 'alphabetic';
  }
}

// ------------------------------------------------------------ effects
function addFx(f) { f.t0 = performance.now(); fx.push(f); if (fx.length > 60) fx.shift(); }
function drawFx(t) {
  for (let i = fx.length - 1; i >= 0; i--) {
    const f = fx[i];
    const age = (t - f.t0) / 1000;
    const x = sx(f.x), y = sy(f.y);
    if (f.kind === 'splash') {
      const life = 0.9;
      if (age > life) { fx.splice(i, 1); continue; }
      const p = age / life;
      ctx.strokeStyle = `rgba(255,255,255,${0.9 * (1 - p)})`; ctx.lineWidth = 2;
      ctx.beginPath(); ctx.arc(x, y, (2 + p * 9 * f.big) * zoom, 0, TAU); ctx.stroke();
      ctx.fillStyle = `rgba(255,255,255,${0.9 * (1 - p)})`;
      for (let k = 0; k < 8; k++) {
        const a = k / 8 * TAU + f.t0;
        const d = (1 + p * 7 * f.big) * zoom;
        ctx.beginPath(); ctx.arc(x + Math.cos(a) * d, y + Math.sin(a) * d - Math.sin(p * Math.PI) * 3 * zoom, 0.6 * zoom, 0, TAU); ctx.fill();
      }
    } else if (f.kind === 'ring') {
      if (age > 0.6) { fx.splice(i, 1); continue; }
      const p = age / 0.6;
      ctx.strokeStyle = `rgba(255,255,255,${0.8 * (1 - p)})`; ctx.lineWidth = 1.5;
      ctx.beginPath(); ctx.arc(x, y, (1.5 + p * 4) * zoom, 0, TAU); ctx.stroke();
    } else if (f.kind === 'text') {
      if (age > 1.8) { fx.splice(i, 1); continue; }
      const p = age / 1.8;
      ctx.globalAlpha = Math.min(1, (1 - p) * 2);
      ctx.font = `900 20px ${FONT}`; ctx.textAlign = 'center';
      ctx.lineWidth = 4; ctx.strokeStyle = 'rgba(42,23,0,.55)';
      ctx.strokeText(f.text, x, y - 30 - p * 40); ctx.fillStyle = '#FFC874'; ctx.fillText(f.text, x, y - 30 - p * 40);
      ctx.globalAlpha = 1;
    }
  }
}

// Aim: range ring and a reticle that says whether a click would cast.
function drawAim(t) {
  if (!me.id || !mouse || fishing || fight || modalOpen()) { canvas.classList.remove('aim'); return; }
  const [wx, wy] = screenToWorld(mouse[0], mouse[1]);
  const water = !T.isLand(wx, wy);
  canvas.classList.toggle('aim', water);
  if (!water) return;
  const a = aimAt(mouse[0], mouse[1]);
  const x = sx(me.rx), y = sy(me.ry);
  ctx.strokeStyle = 'rgba(255,255,255,.22)'; ctx.lineWidth = 1.2; ctx.setLineDash([4, 6]);
  ctx.beginPath(); ctx.arc(x, y, G.world.cast_range * zoom, 0, TAU); ctx.stroke();
  const col = a.ok ? '#A6F7D3' : '#FF9A7E';
  ctx.strokeStyle = col; ctx.globalAlpha = 0.8;
  ctx.beginPath(); ctx.moveTo(x, y); ctx.lineTo(mouse[0], mouse[1]); ctx.stroke(); ctx.setLineDash([]); ctx.globalAlpha = 1;
  const r = 7 + Math.sin(t / 200) * 1.2;
  ctx.lineWidth = 2; ctx.beginPath(); ctx.arc(mouse[0], mouse[1], r, 0, TAU); ctx.stroke();
  ctx.beginPath(); ctx.moveTo(mouse[0] - r - 4, mouse[1]); ctx.lineTo(mouse[0] - r + 3, mouse[1]); ctx.moveTo(mouse[0] + r - 3, mouse[1]); ctx.lineTo(mouse[0] + r + 4, mouse[1]); ctx.stroke();
  if (!a.ok) {
    ctx.font = `700 12px ${FONT}`; ctx.textAlign = 'left'; ctx.textBaseline = 'middle';
    const w = ctx.measureText(a.why).width + 14;
    ctx.fillStyle = 'rgba(7,22,34,.85)'; roundRect(ctx, mouse[0] + 14, mouse[1] - 10, w, 20, 10); ctx.fill();
    ctx.fillStyle = '#FFD0C2'; ctx.fillText(a.why, mouse[0] + 21, mouse[1] + 0.5); ctx.textBaseline = 'alphabetic';
  }
}

// ------------------------------------------------------------ minimap ("Gulf chart")
let miniBase = null;
const heat = document.createElement('canvas'); heat.width = 32; heat.height = 32;
const hctx = heat.getContext('2d');
function buildMinimapBase() {
  const N = mini.width;
  miniBase = document.createElement('canvas'); miniBase.width = N; miniBase.height = N;
  const m = miniBase.getContext('2d');
  const s = N / T.WORLD;
  const g = m.createLinearGradient(0, 0, N, 0);
  g.addColorStop(0, '#2690AE'); g.addColorStop(0.44, '#165F8F'); g.addColorStop(0.45, '#0E4A85'); g.addColorStop(1, '#072C5E');
  m.fillStyle = g; m.fillRect(0, 0, N, N);
  for (let py = 0; py < N; py++) {
    const y = py / s;
    const c = T.coastX(y);
    m.fillStyle = 'rgba(110,205,196,.55)'; m.fillRect(0, py, (c + T.SHORE_WIDTH) * s, 1);
    m.fillStyle = '#EED9A6'; m.fillRect(0, py, c * s, 1);
    m.fillStyle = '#8DB062'; m.fillRect(0, py, (c - 160) * s, 1);
  }
  m.setLineDash([3, 4]); m.strokeStyle = 'rgba(255,194,77,.6)'; m.lineWidth = 1;
  m.beginPath(); m.moveTo(T.OFFSHORE_X * s, 0); m.lineTo(T.OFFSHORE_X * s, N); m.stroke();
  m.strokeStyle = 'rgba(232,57,47,.55)'; m.beginPath();
  for (let py = 0; py < N; py += 2) { const x = (T.coastX(py / s) + T.SHORE_WIDTH) * s; py ? m.lineTo(x, py) : m.moveTo(x, py); }
  m.stroke(); m.setLineDash([]);
  m.strokeStyle = 'rgba(181,138,90,.9)'; m.lineWidth = 1.2;
  for (const py of T.pierYs()) { const c = T.coastX(py); m.beginPath(); m.moveTo(c * s, py * s); m.lineTo((c + T.PIER_LENGTH) * s, py * s); m.stroke(); }
  for (let i = 0; i < T.TOWN_COUNT; i++) {
    const [bx, by] = T.buildingPos(i);
    m.fillStyle = '#F4EDE0'; m.fillRect(bx * s - 4, by * s - 4, 8, 8);
    m.fillStyle = '#D0573F'; m.fillRect(bx * s - 4, by * s - 4, 8, 4);
  }
  for (const st of G.structures || []) {
    const x = st.x * s, y = st.y * s;
    if (st.kind === 'rig') { m.fillStyle = '#C9D1D6'; m.fillRect(x - 3, y - 3, 6, 6); m.fillStyle = '#FF9A3C'; m.fillRect(x + 2, y - 4, 2, 2); }
    else if (st.kind === 'wreck') { m.strokeStyle = 'rgba(255,255,255,.6)'; m.lineWidth = 1.3; m.beginPath(); m.moveTo(x - 3, y); m.lineTo(x + 3, y); m.moveTo(x - 1.5, y - 2.5); m.lineTo(x - 1.5, y + 2.5); m.moveTo(x + 1.5, y - 2.5); m.lineTo(x + 1.5, y + 2.5); m.stroke(); }
    else { m.fillStyle = 'rgba(140,224,214,.6)'; for (let k = 0; k < 4; k++) { m.beginPath(); m.arc(x + (k % 2 ? 2 : -2), y + (k < 2 ? -1.5 : 1.5), 1.2, 0, TAU); m.fill(); } }
  }
  m.font = `700 13px ${FONT}`; m.fillStyle = 'rgba(255,255,255,.55)'; m.textAlign = 'center';
  m.save(); m.translate(((T.coastX(5000) + T.SHORE_WIDTH + T.OFFSHORE_X) / 2) * s, 18); m.fillText('NEARSHORE', 0, 0); m.restore();
  m.fillText('OFFSHORE', ((T.OFFSHORE_X + T.WORLD) / 2) * s, 18);
}
function buildHeat() {
  const img = hctx.createImageData(32, 32);
  for (let i = 0; i < 1024; i++) {
    const d = density[i];
    if (!d) continue;
    const a = Math.min(1, 0.25 + d / 30);
    img.data[i * 4] = 255; img.data[i * 4 + 1] = d > 20 ? 120 : 181; img.data[i * 4 + 2] = d > 20 ? 70 : 71; img.data[i * 4 + 3] = Math.round(a * 235);
  }
  hctx.putImageData(img, 0, 0);
}
function drawMinimap(t) {
  if (!miniBase) return;
  const N = mini.width, s = N / T.WORLD;
  mctx.drawImage(miniBase, 0, 0);
  mctx.imageSmoothingEnabled = true; mctx.imageSmoothingQuality = 'high';
  mctx.globalAlpha = 0.9; mctx.drawImage(heat, 0, 0, N, N); mctx.globalAlpha = 1;
  for (const f of frenzies) {
    const big = f.zone === 0;
    const pr = (big ? 9 : 7) + Math.sin(t / 220) * 2;
    mctx.strokeStyle = big ? '#FFD23F' : '#FFF6D8'; mctx.lineWidth = big ? 3 : 2;
    mctx.beginPath(); mctx.arc(f.x * s, f.y * s, pr, 0, TAU); mctx.stroke();
    mctx.fillStyle = big ? '#FFD23F' : '#FFF6D8'; mctx.beginPath(); mctx.arc(f.x * s, f.y * s, 2.5, 0, TAU); mctx.fill();
  }
  if (!me.id) return;
  const vw = CW / zoom * s, vh = CH / zoom * s;
  mctx.strokeStyle = 'rgba(255,255,255,.7)'; mctx.lineWidth = 1.5;
  mctx.strokeRect(me.rx * s - vw / 2, me.ry * s - vh / 2, vw, vh);
  mctx.save(); mctx.translate(me.rx * s, me.ry * s); mctx.rotate(Math.atan2(me.hy, me.hx));
  mctx.fillStyle = '#FF6A45'; mctx.strokeStyle = '#fff'; mctx.lineWidth = 2;
  mctx.beginPath(); mctx.moveTo(9, 0); mctx.lineTo(-6, -6); mctx.lineTo(-3, 0); mctx.lineTo(-6, 6); mctx.closePath(); mctx.stroke(); mctx.fill();
  mctx.restore();
}

// ------------------------------------------------------------ hints, banners
function setHint(html, cls = '', act = '') {
  const h = $('#hint');
  if (h.dataset.v !== html + cls) { h.innerHTML = html; h.dataset.v = html + cls; h.className = cls; }
  if (h.dataset.act !== act) { h.dataset.act = act; h.style.pointerEvents = act ? 'auto' : ''; h.style.cursor = act ? 'pointer' : ''; }
}
function updateHint(t) {
  if (!me.id) return setHint('');
  if (fight) return setHint('');
  if (fishing && fishing.phase === 'biting') return setHint(TOUCH ? 'Bite! Tap now' : `Bite! Press ${kb('Space')} or click`, 'alert');
  if (fishing && fishing.phase === 'waiting') return setHint('Wait for the bobber to go under.');
  if (fishing && fishing.phase === 'hooking') return setHint('Setting the hook…');
  if (fishing) return setHint('');
  const ti = townInfo();
  const inBoat = me.layer !== T.LAYER_FOOT;
  if (T.canLaunch(me.x, me.y)) {
    const key = TOUCH ? 'Tap here' : `Press ${kb('E')}`;
    return setHint(inBoat ? `${key} to go ashore${wallet.cooler ? ' and sell your catch' : ''}` : `${key} to launch your ${esc(boatName())}`, 'good', 'boat');
  }
  if (blockedAhead()) {
    if (inBoat) {
      // the buoys: deeper water than this boat may go
      const l = Math.hypot(dir[0], dir[1]), ax = me.x + dir[0] / l * 30, ay = me.y + dir[1] / l * 30;
      if (T.isOpenWater(ax, ay) && T.allowedAt(ax, ay, T.LAYER_OFFSHORE)) {
        const z = T.zoneAt(ax, ay), lv = G.zones[z].boat_level, need = G.boats[lv].model;
        if (wallet.boat >= lv) return setHint(`Your ${esc(inBoatName())} stops at the buoys. Come back to a dock and launch your ${esc(need)} for ${G.zones[z].name.toLowerCase()} water.`);
        return setHint(`Your ${esc(inBoatName())} stops at the buoys. ${G.zones[z].name} water needs the ${esc(need)}: buy it at any fish house.`);
      }
      return setHint(`Boats can’t run aground. Land at a fish house dock (${esc(TOWNS[T.nearestTown(me.y - T.DOCK_DY)])}) and press ${kb('E')}.`);
    }
    if (!T.isLand(me.x, me.y) || T.isOpenWater(me.x + 30, me.y) || T.isOpenWater(me.x - 30, me.y)) return setHint(`Too deep to wade. Walk onto a fish house dock and press ${kb('E')} to launch your ${esc(boatName())}.`, 'good');
  }
  if (wallet.boat > 0 && !launched && !inBoat) return setHint(`Your ${esc(G.boats[wallet.boat].model)} is ready. Walk onto a fish house dock and press ${kb('E')} to launch it.`, 'good');
  if (ti.here && (me.state & 3) === 0) {
    if (wallet.cooler) return setHint(`${esc(TOWNS[ti.i])} Fish House · ${kb('Sell catch')} up top, boats &amp; boxes in the shop`, 'good');
    return setHint(`${esc(TOWNS[ti.i])} Fish House · boats and loot boxes are in the Shop tab`, 'good');
  }
  if (wallet.cooler >= wallet.cap) return setHint(`Cooler full. Head to a fish house (${esc(TOWNS[ti.i])}, ${Math.round(ti.d)} m ${ti.north ? 'north' : 'south'})`);
  if ((me.state & 3) === 0 && wallet.boat === 0 && wallet.cents >= G.boats[1].price * 100) return setHint(`You can afford the ${esc(G.boats[1].model)}. Buy it at any fish house.`, 'good');
  if (dir[0] || dir[1]) return setHint('');
  return setHint(TOUCH ? 'Tap the water to cast' : `Point at the water and click or press ${kb('Space')} to cast`);
}

let lastZone = null, lastTownBanner = -1, bannerTimer = 0, launched = false;
const ZONE_SUB = ['Surf species · anyone can fish here', 'Reefs and wrecks · bay boat water', 'Bluewater giants · Contender water'];
function banner(title, sub) {
  const b = $('#banner');
  b.querySelector('b').textContent = title; b.querySelector('span').textContent = sub;
  b.classList.add('show');
  clearTimeout(bannerTimer); bannerTimer = setTimeout(() => b.classList.remove('show'), 2600);
}
function checkBanners() {
  if (!me.id) return;
  const z = myZone();
  if ((me.state & 3) !== 0) launched = true;
  if ((me.state & 3) !== 0 && lastZone !== null && z !== lastZone && z >= 0) banner(G.zones[z].name, ZONE_SUB[z]);
  lastZone = z;
  const ti = townInfo();
  if (ti.d < 220 && ti.i !== lastTownBanner) { lastTownBanner = ti.i; banner(TOWNS[ti.i], 'Fish house · sell your catch, buy boats and boxes'); }
  if (ti.d > 400) lastTownBanner = -1;
}

// ------------------------------------------------------------ frame
let lastFrame = performance.now(), slowTimer = 0;
function frame(t) {
  requestAnimationFrame(frame);
  if (!G || !CW) return;
  const dt = Math.min(0.1, (t - lastFrame) / 1000); lastFrame = t;
  stepFight(t);
  const k = 1 - Math.pow(0.0005, dt); // ~same feel at any refresh rate
  if (me.id) {
    const px = me.rx, py = me.ry;
    me.rx += (me.x - me.rx) * k; me.ry += (me.y - me.ry) * k;
    if (Math.hypot(me.x - me.rx, me.y - me.ry) > 60) { me.rx = me.x; me.ry = me.y; }
    me.spd = me.spd * 0.85 + (Math.hypot(me.rx - px, me.ry - py) / Math.max(dt, 1e-3)) * 0.15;
    cam.x = me.rx; cam.y = me.ry;
  } else {
    cam.x = me.rx + Math.sin(t / 9000) * 40; cam.y = me.ry + Math.cos(t / 11000) * 30;
  }
  const y0 = cam.y - CH / 2 / zoom - 30, y1 = cam.y + CH / 2 / zoom + 30;
  drawWater(t, y0, y1);
  drawStructures(t, y0, y1);
  drawBuoys(t, y0, y1);
  drawRigs(t, y0, y1);
  drawFrenzies(t, false);
  drawLand(t, y0, y1);
  drawPiers(y0, y1);
  drawTowns(t, y0, y1);
  drawPalms(t, y0, y1);
  drawLaunch(t);
  // people, sorted so lower ones draw in front
  const list = [];
  for (const e of ents.values()) {
    if (Number.isNaN(e.rx)) { e.rx = e.x; e.ry = e.y; }
    const px = e.rx, py = e.ry;
    e.rx += (e.x - e.rx) * k; e.ry += (e.y - e.ry) * k;
    if (Math.hypot(e.x - e.rx, e.y - e.ry) > 60) { e.rx = e.x; e.ry = e.y; }
    e.spd = (e.spd || 0) * 0.85 + (Math.hypot(e.rx - px, e.ry - py) / Math.max(dt, 1e-3)) * 0.15;
    list.push(e);
  }
  if (me.id) list.push(me);
  list.sort((a, b) => a.ry - b.ry);
  for (const e of list) drawAngler(e, e === me, t);
  drawFx(t);
  drawFrenzies(t, true);
  const taken = [[CW / 2 - 200, 0, CW / 2 + 200, 40]]; // keep clear of the hint pill
  const byNear = list.slice().sort((a, b) => (b === me) - (a === me) || Math.hypot(a.rx - me.rx, a.ry - me.ry) - Math.hypot(b.rx - me.rx, b.ry - me.ry));
  for (const e of byNear) drawLabels(e, e === me, t, taken);
  drawAim(t);
  drawMinimap(t);
  if (me.id) {
    updateHint(t);
    checkBanners();
    renderZones();
    if (t > slowTimer) {
      slowTimer = t + 500;
      const ti = townInfo();
      if (`${ti.i}|${ti.here}` !== lastTownKey) { renderShop(); if (ti.here && (me.state & 3) === 0) showTab('shop'); }
      const ar = $('#town-arrow'); if (ar) ar.textContent = `${Math.round(ti.d)} m ${ti.north ? '↑' : '↓'}`;
      if ($('#tab-anglers').classList.contains('active') && t % 2000 < 600) renderAnglers();
    }
  }
}
requestAnimationFrame(frame);

// Debug handle for automated play-testing.
window.__tide = { me, ents, wallet, get fishing() { return fishing; }, get fight() { return fight; }, get frenzies() { return frenzies; }, stepFight };
