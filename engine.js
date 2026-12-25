// Auxera web engine: JavaScript port of the Android native bridge (Engine/Project/Edl/Source/AudioIO).
// Exposes window.AX with the same method names and JSON shapes the shared UI expects, and calls
// window.AXev(type, data) for asynchronous events. Audio lives in memory (Float32) and in IndexedDB.
(function(){
'use strict';

const BLOCK = 256;              // samples per peak block
const CH = 1 << 16;             // samples per stored chunk
const SIL = 0;                  // source id meaning digital silence
const MAX_UNDO = 100, MAX_SAVED_UNDO = 20;
const J = JSON.stringify;
const err = m => J({ok:false, error:m});
const db = lin => lin <= 1e-12 ? -240 : 20*Math.log10(lin);
const undb = d => Math.pow(10, d/20);
const sleep0 = () => new Promise(r => setTimeout(r, 0));
const clip16 = v => { let q = Math.round(v); return q > 32767 ? 32767 : q < -32768 ? -32768 : q; };

function emit(type, data){
  setTimeout(() => { try { window.AXev && window.AXev(type, data || {}); } catch(e){ console.error(e); } }, 0);
}
function b64Bytes(u8){
  let s = '';
  for(let i = 0; i < u8.length; i += 0x8000) s += String.fromCharCode.apply(null, u8.subarray(i, i + 0x8000));
  return btoa(s);
}
const b64i16 = i16 => b64Bytes(new Uint8Array(i16.buffer, i16.byteOffset, i16.byteLength));

// =====================================================================================
// IndexedDB
// =====================================================================================
const DBN = 'auxera-app';
let dbp = null;
function idb(){
  if(!dbp) dbp = new Promise((res, rej) => {
    const r = indexedDB.open(DBN, 1);
    r.onupgradeneeded = () => { const d = r.result; d.createObjectStore('proj'); d.createObjectStore('chunk'); d.createObjectStore('kv'); };
    r.onsuccess = () => res(r.result); r.onerror = () => rej(r.error);
  });
  return dbp;
}
async function tx(stores, mode, fn){
  const d = await idb();
  return new Promise((res, rej) => {
    const t = d.transaction(stores, mode); let out;
    try { out = fn(t); } catch(e){ rej(e); return; }
    t.oncomplete = () => { Promise.resolve(out).then(res, rej); };
    t.onerror = () => rej(t.error); t.onabort = () => rej(t.error || new Error('abort'));
  });
}
const rq = r => new Promise((res, rej) => { r.onsuccess = () => res(r.result); r.onerror = () => rej(r.error); });
const ckey = (pid, src, i) => pid + ':' + src + ':' + String(i).padStart(6, '0');
const crange = (pid, src) => src == null ? IDBKeyRange.bound(pid + ':', pid + ':~') : IDBKeyRange.bound(pid + ':' + src + ':', pid + ':' + src + ':~');

// =====================================================================================
// audio stores: OPFS (one file per source, written by opfs-worker.js) or IndexedDB (one record per chunk).
// Project index (metas) always lives in IndexedDB 'proj'. New projects use OPFS when the browser has it;
// older projects keep their IndexedDB chunks (meta.store tells which).
// =====================================================================================
const IDBS = {
  kind: 'idb',
  put(pid, writes){ return tx(['chunk'], 'readwrite', t => { const c = t.objectStore('chunk'); for(const [src, ci, buf] of writes) c.put(buf, ckey(pid, src, ci)); }); },
  async load(pid, src, len){
    const r = crange(pid, src);
    const keys = await tx(['chunk'], 'readonly', t => rq(t.objectStore('chunk').getAllKeys(r)));
    const vals = await tx(['chunk'], 'readonly', t => rq(t.objectStore('chunk').getAll(r)));
    const chunks = [];
    for(let i = 0; i < keys.length; i++){ const ci = +String(keys[i]).split(':')[2]; if(ci * CH < len) chunks[ci] = new Float32Array(vals[i]); }
    return chunks;
  },
  remove(pid, src){ return tx(['chunk'], 'readwrite', t => { t.objectStore('chunk').delete(crange(pid, src)); }); },
  async copy(pid, nid){
    const keys = await tx(['chunk'], 'readonly', t => rq(t.objectStore('chunk').getAllKeys(crange(pid))));
    for(const k of keys){
      const v = await tx(['chunk'], 'readonly', t => rq(t.objectStore('chunk').get(k)));
      await tx(['chunk'], 'readwrite', t => { t.objectStore('chunk').put(v, nid + String(k).slice(pid.length)); });
    }
  },
};
const OPFS = {
  kind: 'opfs', w: null, seq: 0, jobs: new Map(), ok: false,
  call(op, args, transfer){
    return new Promise((res, rej) => { const id = ++this.seq; this.jobs.set(id, {res, rej}); this.w.postMessage(Object.assign({id, op}, args || {}), transfer || []); });
  },
  async init(){
    try {
      if(!navigator.storage || !navigator.storage.getDirectory || typeof Worker === 'undefined') return false;
      this.w = new Worker('opfs-worker.js');
      this.w.onmessage = ev => { const d = ev.data, j = this.jobs.get(d.id); if(!j) return; this.jobs.delete(d.id); if(d.ok) j.res(d.r); else j.rej(new Error(d.error)); };
      this.w.onerror = e => { for(const j of this.jobs.values()) j.rej(new Error('Depo hatası')); this.jobs.clear(); };
      // Safari < 15.2 / private windows: OPFS missing or without sync handles -> IndexedDB
      await Promise.race([this.call('probe'), new Promise((_, rej) => setTimeout(() => rej(new Error('zaman aşımı')), 4000))]);
      this.ok = true;
    } catch(e){ this.ok = false; try { this.w && this.w.terminate(); } catch(e2){} this.w = null; }
    return this.ok;
  },
  put(pid, writes){ return this.call('write', {pid, writes: writes.map(([src, ci, buf]) => [src, ci * CH * 4, buf])}, writes.map(w => w[2])); },
  async load(pid, src, len){
    const buf = await this.call('read', {pid, src, bytes: len * 4});
    const chunks = []; if(!buf) return chunks;
    const n = buf.byteLength >> 2;
    for(let ci = 0; ci * CH < n; ci++){
      if((ci + 1) * CH <= n) chunks[ci] = new Float32Array(buf, ci * CH * 4, CH);
      else { const c = new Float32Array(CH); c.set(new Float32Array(buf, ci * CH * 4, n - ci * CH)); chunks[ci] = c; }
    }
    return chunks;
  },
  remove(pid, src){ return this.call('remove', {pid, src}); },
  copy(pid, nid){ return this.call('copy', {pid, nid}); },
};
const storeOf = m => (m && m.store === 'opfs') ? OPFS : IDBS;
const newStoreKind = () => OPFS.ok ? 'opfs' : 'idb';

// =====================================================================================
// settings (localStorage)
// =====================================================================================
const DEF = {sr:48000, src:'auto', dev:0, res:'float', ch:'mix', room:'off', autoNr:false, autoNrDb:10, inGain:0, lowCut:true, prep:true,
  band:'-9,-6', preroll:3, countdown:0, norm:-3, orient:'auto', keepScreen:true, fmt:'wav16', mp3:192, m4a:192, outSr:0, srcV:2};
let settings = Object.assign({}, DEF);
try { Object.assign(settings, JSON.parse(localStorage.getItem('ax_settings') || '{}')); } catch(e){}
const saveSettings = () => { try { localStorage.setItem('ax_settings', J(settings)); } catch(e){} };

// =====================================================================================
// Source: one recorded/imported/processed take
// =====================================================================================
class Source {
  constructor(id){ this.id = id; this.chunks = []; this.len = 0; this.pk = new Int16Array(512); this.nBlocks = 0;
    this.bmn = 1e9; this.bmx = -1e9; this.bfill = 0; this.dirty = new Set(); this.loaded = true; }
  ensurePk(nb){ if(nb * 2 > this.pk.length){ const p = new Int16Array(Math.max(nb * 2, this.pk.length * 2)); p.set(this.pk); this.pk = p; } }
  append(f, off, n){
    off = off || 0; if(n == null) n = f.length - off;
    let i = 0;
    while(i < n){
      const ci = Math.floor(this.len / CH), co = this.len % CH;
      if(!this.chunks[ci]) this.chunks[ci] = new Float32Array(CH);
      const m = Math.min(CH - co, n - i);
      this.chunks[ci].set(f.subarray(off + i, off + i + m), co);
      this.dirty.add(ci); this.len += m; i += m;
    }
    for(let k = 0; k < n; k++){
      const v = f[off + k];
      if(v < this.bmn) this.bmn = v; if(v > this.bmx) this.bmx = v;
      if(++this.bfill === BLOCK){ this.pushBlock(); }
    }
  }
  pushBlock(){
    this.ensurePk(this.nBlocks + 1);
    this.pk[2 * this.nBlocks] = clip16(this.bmn * 32767); this.pk[2 * this.nBlocks + 1] = clip16(this.bmx * 32767);
    this.nBlocks++; this.bmn = 1e9; this.bmx = -1e9; this.bfill = 0;
  }
  finish(){ if(this.bfill > 0) this.pushBlock(); }
  rebuildPeaks(){
    this.nBlocks = 0; this.bfill = 0; this.bmn = 1e9; this.bmx = -1e9;
    const nb = Math.ceil(this.len / BLOCK); this.ensurePk(nb);
    for(let b = 0; b < nb; b++){
      let mn = 1e9, mx = -1e9; const a = b * BLOCK, e = Math.min(this.len, a + BLOCK);
      const c = this.chunks[Math.floor(a / CH)], o0 = a % CH;
      if(!c){ mn = 0; mx = 0; } else for(let k = 0; k < e - a; k++){ const v = c[o0 + k]; if(v < mn) mn = v; if(v > mx) mx = v; }
      this.pk[2*b] = clip16(mn * 32767); this.pk[2*b+1] = clip16(mx * 32767);
    }
    this.nBlocks = nb;
  }
  read(pos, out, o, n, gain){
    let k = 0;
    while(k < n){
      const p = pos + k;
      if(p < 0 || p >= this.len){ out[o + k] = 0; k++; continue; }
      const ci = Math.floor(p / CH), co = p % CH, c = this.chunks[ci];
      const m = Math.min(n - k, CH - co, this.len - p);
      if(!c){ for(let j = 0; j < m; j++) out[o + k + j] = 0; }
      else if(gain === 1){ for(let j = 0; j < m; j++) out[o + k + j] = c[co + j]; }
      else { for(let j = 0; j < m; j++) out[o + k + j] = c[co + j] * gain; }
      k += m;
    }
  }
  bytes(){ return this.len * 4; }
}

// =====================================================================================
// Edl: renderer over a snapshot of the edit list (with 5 ms crossfades at hard joins)
// =====================================================================================
const cont = (prev, g) => prev.src === g.src && prev.start + prev.len === g.start;
class Edl {
  constructor(sources, segs, sr){
    const n = segs.length; this.s = segs; this.off = new Float64Array(n); this.src = new Array(n); this.hw = new Int32Array(n);
    const xf = Math.max(8, Math.min(2000, Math.floor(sr / 200)));
    let t = 0;
    for(let i = 0; i < n; i++){
      const g = segs[i]; this.off[i] = t; t += g.len;
      this.src[i] = g.src === SIL ? null : (sources.get(g.src) || null);
      if(i > 0){ const a = segs[i-1]; this.hw[i] = (cont(a, g) && a.gain === g.gain) ? 0 : Math.max(0, Math.min(xf, Math.floor(a.len / 2), Math.floor(g.len / 2))); }
    }
    this.total = t; this.tmp = new Float32Array(4096);
  }
  find(p){ let lo = 0, hi = this.s.length - 1, ans = 0; while(lo <= hi){ const m = (lo + hi) >> 1; if(this.off[m] <= p){ ans = m; lo = m + 1; } else hi = m - 1; } return ans; }
  readSeg(i, sp, dst, o, n, gain){ const s = this.src[i]; if(!s || gain === 0){ dst.fill(0, o, o + n); } else s.read(sp, dst, o, n, gain); }
  read(pos, out, o, n){
    out.fill(0, o, o + n);
    if(n <= 0 || !this.s.length) return;
    const end = pos + n; if(end <= 0 || pos >= this.total) return;
    let p = Math.max(pos, 0), i = this.find(p);
    while(p < end && i < this.s.length){
      const g = this.s[i], ss = this.off[i], se = ss + g.len;
      if(g.len <= 0){ i++; continue; }
      const q = Math.min(end, se), cnt = q - p, dst = o + (p - pos), lo = p - ss;
      this.readSeg(i, g.start + lo, out, dst, cnt, g.gain);
      const h = this.hw[i];
      if(h > 0 && lo < h){
        const m = Math.min(h, lo + cnt) - lo; if(this.tmp.length < m) this.tmp = new Float32Array(m);
        const pv = this.s[i-1]; this.readSeg(i-1, pv.start + pv.len + lo, this.tmp, 0, m, pv.gain);
        // float arithmetic like Android Edl.read (0.10.0: bit-identical; before, double weights differed by ≤ 1 ulp)
        for(let k = 0; k < m; k++){ const w = Math.fround(((lo + k + 0.5) / h) * 0.5 + 0.5); const d = dst + k; out[d] = Math.fround(Math.fround(Math.fround(1 - w) * this.tmp[k]) + Math.fround(out[d] * w)); }
      }
      const t = (i + 1 < this.s.length) ? this.hw[i+1] : 0;
      if(t > 0){
        const b0 = Math.max(lo, g.len - t), b1 = lo + cnt;
        if(b0 < b1){
          const m = b1 - b0; if(this.tmp.length < m) this.tmp = new Float32Array(m);
          const nx = this.s[i+1]; this.readSeg(i+1, nx.start - (g.len - b0), this.tmp, 0, m, nx.gain);
          for(let k = 0; k < m; k++){ const x = b0 + k, w = Math.fround(((g.len - x - 0.5) / t) * 0.5 + 0.5); const di = dst + (x - lo); out[di] = Math.fround(Math.fround(Math.fround(1 - w) * this.tmp[k]) + Math.fround(out[di] * w)); }
        }
      }
      p = q; i++;
    }
  }
  peaks(start, spp, cols){
    const res = new Int16Array(cols * 2);
    if(cols <= 0 || !this.total) return res;
    if(spp < BLOCK){
      const a = Math.floor(start), b = Math.ceil(start + spp * cols) + 1, n = Math.min(b - a, 4000000);
      const buf = new Float32Array(Math.max(1, n)); this.read(a, buf, 0, n);
      for(let c = 0; c < cols; c++){
        let c0 = Math.floor(start + c * spp), c1 = Math.floor(start + (c + 1) * spp); if(c1 <= c0) c1 = c0 + 1;
        let mn = 1e9, mx = -1e9;
        for(let x = c0; x < c1; x++){ const ix = x - a; if(ix < 0 || ix >= n || x < 0 || x >= this.total) continue; const v = buf[ix]; if(v < mn) mn = v; if(v > mx) mx = v; }
        if(mn > mx){ mn = 0; mx = 0; }
        res[2*c] = clip16(mn * 32767); res[2*c+1] = clip16(mx * 32767);
      }
      return res;
    }
    for(let c = 0; c < cols; c++){
      let c0 = Math.floor(start + c * spp), c1 = Math.floor(start + (c + 1) * spp); if(c1 <= c0) c1 = c0 + 1;
      if(c0 < 0) c0 = 0; if(c1 > this.total) c1 = this.total; if(c0 >= c1) continue;
      let mn = 1e9, mx = -1e9, j = this.find(c0);
      while(j < this.s.length && this.off[j] < c1){
        const g = this.s[j], ov0 = Math.max(c0, this.off[j]), ov1 = Math.min(c1, this.off[j] + g.len);
        if(ov1 > ov0){
          const src = this.src[j];
          if(!src || g.gain === 0){ if(0 < mn) mn = 0; if(0 > mx) mx = 0; }
          else {
            const ss = g.start + (ov0 - this.off[j]), se = g.start + (ov1 - this.off[j]), pk = src.pk;
            const bb0 = Math.max(0, Math.floor(ss / BLOCK)), bb1 = Math.min(src.nBlocks - 1, Math.floor((se - 1) / BLOCK));
            for(let bb = bb0; bb <= bb1; bb++){ const lo = pk[2*bb] * g.gain, hi = pk[2*bb+1] * g.gain; if(lo < mn) mn = lo; if(hi > mx) mx = hi; }
          }
        }
        j++;
      }
      if(mn > mx){ mn = 0; mx = 0; }
      res[2*c] = clip16(mn); res[2*c+1] = clip16(mx);
    }
    return res;
  }
}
const seg = (src, start, len, gain) => ({src, start, len, gain: gain == null ? 1 : gain});
const total = l => l.reduce((t, g) => t + g.len, 0);
function addMerged(out, g){
  if(!g || g.len <= 0) return;
  const l = out[out.length - 1];
  if(l && cont(l, g) && l.gain === g.gain){ out[out.length - 1] = seg(l.src, l.start, l.len + g.len, l.gain); return; }
  out.push(g);
}
function sliceE(e, a, b){
  const r = []; if(a < 0) a = 0; if(b > e.total) b = e.total; if(b <= a || !e.s.length) return r;
  let i = e.find(a);
  while(i < e.s.length && e.off[i] < b){ const g = e.s[i], s0 = Math.max(a, e.off[i]), s1 = Math.min(b, e.off[i] + g.len); if(s1 > s0) addMerged(r, seg(g.src, g.start + (s0 - e.off[i]), s1 - s0, g.gain)); i++; }
  return r;
}

// =====================================================================================
// 0.9.0: müzik izi — tek iz, çok parça. Port of Bed.java / BedOps.java / BedMix.java (docs/KOPRU-YENI.md "0.9.0",
// docs/MUZIK-IZI-090.md): the voice track never changes; the music track is mixed only while playing / previewing /
// exporting. Every change is one history step (each undo snapshot carries the track). Ducking and mixing run in the
// C core (ax_duck_*, ax_mix_bed); everything around them does the same double/float operations in the same order as
// BedMix (envelope, micro fades with the same Taylor sinHalfPi, smooth edge rule), so the mix is bit-identical.
// =====================================================================================
const BED_GAIN_MIN = -40, BED_GAIN_MAX = 6, BED_GAIN_DEF = -14, BED_FADE_MAX = 30;
const CLIP_GAIN_MIN = -40, CLIP_GAIN_MAX = 12, BED_MIN_SEC = 0.05, BED_PASTE_MIN_SEC = 0.1;
const BED_INF = 2 ** 60;   // Long.MAX_VALUE / 4 in BedOps (an "unbounded" length / room)
const LN10_20 = 0.11512925464970229;
// Eq.AxMath.exp (same polynomial as the core's ax::exp): the bed gain must be the very same double as on Android
const AXF = new Float64Array(1), AXU = new Uint32Array(AXF.buffer);
function axScale2(y, n){
  while(n > 1000){ y *= 1.0715086071862673e+301; n -= 1000; }
  while(n < -1000){ y *= 9.332636185032189e-302; n += 1000; }
  AXU[0] = 0; AXU[1] = ((n + 1023) << 20) >>> 0; return y * AXF[0];
}
function axExp(x){
  if(x !== x) return x;
  if(x > 709.78) return Infinity;
  if(x < -745.2) return 0;
  const n = Math.floor(x * 1.4426950408889634 + 0.5);
  const r = x + n * -0.6931471803691238 + n * -1.9082149292705877e-10;
  const q = r * (r * (r * (r * (r * (r * (r * (r * (r * (r * (r * 1.6059043836821613e-10 + 2.08767569878681e-09)
    + 2.505210838544172e-08) + 2.755731922398589e-07) + 2.7557319223985893e-06)
    + 2.48015873015873e-05) + 0.0001984126984126984) + 0.001388888888888889)
    + 0.008333333333333333) + 0.041666666666666664) + 0.16666666666666666) + 0.5;
  const p = r + r * (r * q);
  return axScale2(p + 1.0, Math.abs(n) < 2147483648 ? n : -2147483648);
}
// org.json opt* semantics
const jNum = (v, d) => typeof v === 'number' ? v : (typeof v === 'string' && v.trim() !== '' && !isNaN(+v)) ? +v : d;
const jBool = (v, d) => typeof v === 'boolean' ? v : (typeof v === 'string' && /^(true|false)$/i.test(v)) ? v.toLowerCase() === 'true' : d;
const jInt = (v, d) => { const x = jNum(v, NaN); return isFinite(x) ? Math.trunc(x) : d; };
const jStr = (v, d) => v == null ? d : String(v);
const isObj = v => !!v && typeof v === 'object' && !Array.isArray(v);
const bclamp = (v, lo, hi, def) => (v !== v || v === Infinity || v === -Infinity) ? def : v < lo ? lo : v > hi ? hi : v;
const rint = x => { const r = Math.round(x); return (r - x === 0.5 && r % 2 !== 0) ? r - 1 : r; };
const floorMod = (a, n) => { const r = a % n; return r !== 0 && (r < 0) !== (n < 0) ? r + n : r + 0; };
const jround = x => x !== x ? 0 : Math.floor(x + 0.5);   // Java Math.round(double)

/** one music clip (Bed.Clip): content at t is src[srcStart + (t − pos)], wrapping at srcLen when looping */
function makeClip(id, src, name, srcLen, srcStart, pos, len, loop, gainDb, fadeIn, fadeOut){
  loop = !!loop;
  return Object.freeze({id, src, name: name == null ? '' : String(name), srcLen, srcStart: loop && srcLen > 0 ? floorMod(srcStart, srcLen) : srcStart,
    pos, len, loop, gainDb: bclamp(gainDb, CLIP_GAIN_MIN, CLIP_GAIN_MAX, 0), fadeIn: bclamp(fadeIn, 0, BED_FADE_MAX, 0), fadeOut: bclamp(fadeOut, 0, BED_FADE_MAX, 0)});
}
const clipEnd = c => c.pos + c.len;
const clipAt = (c, npos, nlen, nsrcStart, fi, fo, nid) => makeClip(nid, c.src, c.name, c.srcLen, nsrcStart, npos, nlen, c.loop, c.gainDb, fi, fo);
const clipWith = (c, g, fi, fo, lp, nlen) => makeClip(c.id, c.src, c.name, c.srcLen, c.srcStart, c.pos, nlen, lp, g, fi, fo);
const clipMaxLen = c => c.loop ? BED_INF : Math.max(0, c.srcLen - c.srcStart);
const clipGainLin = c => c.gainDb === 0 ? 1.0 : axExp(c.gainDb * LN10_20);
const clipJson = c => ({id:c.id, src:c.src, name:c.name, srcLen:c.srcLen, srcStart:c.srcStart, pos:c.pos, len:c.len, loop:c.loop, gainDb:c.gainDb, fadeIn:c.fadeIn, fadeOut:c.fadeOut});
function clipFromJson(o){
  if(!isObj(o) || !('src' in o) || !('pos' in o) || !('len' in o)) return null;
  const len = jInt(o.len, 0); if(len <= 0) return null;
  return makeClip(jInt(o.id, 0), jInt(o.src, -1), jStr(o.name, ''), jInt(o.srcLen, 0), jInt(o.srcStart, 0), Math.max(0, jInt(o.pos, 0)), len,
    jBool(o.loop, false), jNum(o.gainDb, 0), jNum(o.fadeIn, 0), jNum(o.fadeOut, 0));
}
const clipSame = (a, b) => a.id === b.id && a.src === b.src && a.name === b.name && a.srcLen === b.srcLen && a.srcStart === b.srcStart && a.pos === b.pos
  && a.len === b.len && a.loop === b.loop && a.gainDb === b.gainDb && a.fadeIn === b.fadeIn && a.fadeOut === b.fadeOut;

/** immutable music track (Bed.java): track gain + ducking, clips sorted by pos, never overlapping, never empty */
function makeBed(gainDb, duckOn, am, th, at, re, lo, clips){
  const c = clips.slice().sort((x, y) => x.pos - y.pos);   // stable, like Arrays.sort on objects
  return Object.freeze({gainDb: bclamp(gainDb, BED_GAIN_MIN, BED_GAIN_MAX, BED_GAIN_DEF), duckOn: !!duckOn,
    duckAmountDb: bclamp(am, -40, 0, -10), duckThrDb: bclamp(th, -80, 0, -40), duckAtkMs: bclamp(at, 1, 2000, 80),
    duckRelMs: bclamp(re, 10, 5000, 600), duckLookMs: bclamp(lo, 0, 500, 120), clips: Object.freeze(c)});
}
/** same track settings, other clips (empty: the track goes away) */
const bedWithClips = (b, c) => !c || !c.length ? null : makeBed(b.gainDb, b.duckOn, b.duckAmountDb, b.duckThrDb, b.duckAtkMs, b.duckRelMs, b.duckLookMs, c);
const bedFresh = c => makeBed(BED_GAIN_DEF, true, -10, -40, 80, 600, 120, c);
/** first import (like 0.8.0): pos 0, loop, len = voice length (or the file), fade in 1 s, out 2 s */
const bedFirst = (id, src, name, srcLen, voiceLen) => bedFresh([makeClip(id, src, name, srcLen, 0, 0, voiceLen > 0 ? voiceLen : srcLen, true, 0, 1, 2)]);
const bedEnd = b => b.clips.length ? clipEnd(b.clips[b.clips.length - 1]) : 0;
const bedIndexOf = (b, id) => { for(let i = 0; i < b.clips.length; i++) if(b.clips[i].id === id) return i; return -1; };
const bedMaxId = b => { let m = 0; for(const c of b.clips) m = Math.max(m, c.id); return m; };
const bedAddSrcs = (b, s) => { if(b) for(const c of b.clips) s.add(c.src); };
/** track-level partial update (gainDb, duck); clips unchanged, unknown fields ignored */
function bedWith(b, p){
  const d = isObj(p.duck) ? p.duck : null;
  let dOn = b.duckOn, am = b.duckAmountDb, th = b.duckThrDb, at = b.duckAtkMs, re = b.duckRelMs, lo = b.duckLookMs;
  if(d){ dOn = jBool(d.on, dOn); am = jNum(d.amountDb, am); th = jNum(d.thrDb, th); at = jNum(d.atk, at); re = jNum(d.rel, re); lo = jNum(d.look, lo); }
  else if('duck' in p) dOn = jBool(p.duck, dOn);
  return makeBed(jNum(p.gainDb, b.gainDb), dOn, am, th, at, re, lo, b.clips);
}
const bedDuckJson = b => ({on:b.duckOn, amountDb:b.duckAmountDb, thrDb:b.duckThrDb, atk:b.duckAtkMs, rel:b.duckRelMs, look:b.duckLookMs});
/** project file form (no listen, no end) */
const bedSave = b => ({gainDb:b.gainDb, duck:bedDuckJson(b), clips:b.clips.map(clipJson)});
const bedOut = (b, listen) => b ? {gainDb:b.gainDb, duck:bedDuckJson(b), listen: !!listen, end: bedEnd(b), clips:b.clips.map(clipJson)} : null;
/** 0.9.0 form; no clips / invalid -> null; overlapping clips (damaged file) are dropped */
function bedFromJson(o){
  if(!isObj(o) || !Array.isArray(o.clips)) return null;
  const cs = [];
  for(const x of o.clips){ const c = clipFromJson(x); if(c) cs.push(c); }
  cs.sort((x, y) => x.pos - y.pos);
  const ok = []; let end = -Infinity;
  for(const c of cs) if(c.pos >= end){ ok.push(c); end = clipEnd(c); }
  if(!ok.length) return null;
  return bedWith(bedFresh(ok), o);
}
/** 0.8.0 bed ({src,name,len,gainDb,offset,loop,fadeIn,fadeOut,duck}) -> one-clip track (Bed.fromLegacy); voiceEnd: that
 *  state's own voice length (the 0.8.0 bed ended there) */
function bedFromLegacy(o, voiceEnd, sr){
  if(!isObj(o) || !('src' in o)) return null;
  const srcLen = jInt(o.len, 0); if(srcLen <= 0) return null;
  const off = jNum(o.offset, 0), offset = (off === off && isFinite(off)) ? Math.max(-1e12, Math.min(1e12, rint(off))) + 0 : 0;
  const loop = jBool(o.loop, true);
  const pos = Math.max(0, offset);
  let srcStart = Math.max(0, -offset);
  if(loop) srcStart = floorMod(srcStart, srcLen);
  let len = voiceEnd - pos;
  const natural = loop ? srcLen : srcLen - srcStart;
  if(!loop) len = Math.min(len, natural);
  if(len <= 0) len = natural;
  if(len <= 0) return null;
  let fo = bclamp(jNum(o.fadeOut, 2.0), 0, BED_FADE_MAX, 2.0);
  if(!loop && pos + len < voiceEnd && voiceEnd - jround(fo * sr) >= pos + len) fo = 0.0;
  const c = makeClip(1, jInt(o.src, -1), jStr(o.name, ''), srcLen, srcStart, pos, len, loop, 0.0, jNum(o.fadeIn, 1.0), fo);
  const t = {gainDb: jNum(o.gainDb, BED_GAIN_DEF)}; if('duck' in o) t.duck = o.duck;
  return bedWith(bedFresh([c]), t);
}
function bedSame(a, b){
  if(a === b) return true; if(!a || !b) return false;
  if(!(a.gainDb === b.gainDb && a.duckOn === b.duckOn && a.duckAmountDb === b.duckAmountDb && a.duckThrDb === b.duckThrDb
    && a.duckAtkMs === b.duckAtkMs && a.duckRelMs === b.duckRelMs && a.duckLookMs === b.duckLookMs && a.clips.length === b.clips.length)) return false;
  for(let i = 0; i < a.clips.length; i++) if(!clipSame(a.clips[i], b.clips[i])) return false;
  return true;
}
const bedGainLin = b => axExp(b.gainDb * LN10_20);
/** a and the clip right after it join seamlessly (Bed.smooth): no micro fade on that edge, so a split is inaudible */
function bedSmooth(a, b, sr){
  if(clipEnd(a) !== b.pos || a.src !== b.src || a.srcLen !== b.srcLen || a.loop !== b.loop || a.gainDb !== b.gainDb || a.fadeOut !== 0 || b.fadeIn !== 0) return false;
  if(jround(a.fadeIn * sr) > a.len || jround(b.fadeOut * sr) > b.len) return false;
  if(a.loop) return a.srcLen > 0 && floorMod(a.srcStart + a.len - b.srcStart, a.srcLen) === 0;
  return a.srcStart + a.len === b.srcStart;
}

// ---- BedOps: pure clip operations (input never changes); errors are thrown as BedErr (Turkish message)
class BedErr extends Error {}
const bErr = m => new BedErr(m);
const bMinLen = sr => jround(BED_MIN_SEC * sr);
const bNeed = (b, id) => { const i = b ? bedIndexOf(b, id) : -1; if(i < 0) throw bErr('Müzik parçası bulunamadı'); return i; };
const bRes = bed => ({bed, changed: true, extra: {}, ids: []});
/** [a, b) piece of a clip (source shifts); a cut edge gets fade 0 */
function bPiece(c, a, b, id){ const na = Math.max(a, c.pos), nb = Math.min(b, clipEnd(c)); return clipAt(c, na, nb - na, c.srcStart + (na - c.pos), na === c.pos ? c.fadeIn : 0, nb === clipEnd(c) ? c.fadeOut : 0, id); }
const BedOps = {
  split(b, id, at, sr, ids){
    if(!b) throw bErr('Müzik yok');
    let i = -1;
    if(id > 0) i = bNeed(b, id);
    else { for(let k = 0; k < b.clips.length; k++) if(b.clips[k].pos < at && at < clipEnd(b.clips[k])) i = k; if(i < 0) throw bErr('İmleçte müzik parçası yok'); }
    const c = b.clips[i], m = bMinLen(sr);
    if(at <= c.pos || at >= clipEnd(c)) throw bErr('İmleç bu parçanın içinde değil');
    if(at - c.pos < m || clipEnd(c) - at < m) throw bErr('Bölme noktası parçanın kenarına çok yakın');
    const l = clipAt(c, c.pos, at - c.pos, c.srcStart, c.fadeIn, 0, c.id);
    const r = clipAt(c, at, clipEnd(c) - at, c.srcStart + (at - c.pos), 0, c.fadeOut, ids());
    const cs = b.clips.slice(); cs[i] = l; cs.splice(i + 1, 0, r);
    const res = bRes(bedWithClips(b, cs)); res.ids.push(l.id, r.id); return res;
  },
  deleteClip(b, id){ const i = bNeed(b, id), cs = b.clips.slice(); cs.splice(i, 1); const res = bRes(bedWithClips(b, cs)); res.ids.push(id); return res; },
  deleteRange(b, a, e, sr, ids){
    if(!b) throw bErr('Müzik yok'); if(e <= a) throw bErr('Seçim boş');
    const m = bMinLen(sr), out = [], res = bRes(null); let any = false;
    for(const c of b.clips){
      if(clipEnd(c) <= a || c.pos >= e){ out.push(c); continue; }
      any = true; res.ids.push(c.id);
      let keptLeft = false;
      if(c.pos < a && a - c.pos >= m){ out.push(bPiece(c, c.pos, a, c.id)); keptLeft = true; }
      if(clipEnd(c) > e && clipEnd(c) - e >= m) out.push(bPiece(c, e, clipEnd(c), keptLeft ? ids() : c.id));
    }
    if(!any) throw bErr('Seçimde müzik yok');
    res.bed = bedWithClips(b, out); return res;
  },
  copyClip(b, id){ const c = b.clips[bNeed(b, id)]; return {clips: [clipAt(c, 0, c.len, c.srcStart, c.fadeIn, c.fadeOut, 0)], span: c.len}; },
  copyRange(b, a, e, sr){
    if(!b) throw bErr('Müzik yok'); if(e <= a) throw bErr('Seçim boş');
    const m = bMinLen(sr), ps = [];
    for(const c of b.clips){ if(clipEnd(c) <= a || c.pos >= e) continue; const p = bPiece(c, a, e, 0); if(p.len >= m) ps.push(p); }
    if(!ps.length) throw bErr('Seçimde müzik yok');
    const p0 = ps[0].pos, out = ps.map(p => clipAt(p, p.pos - p0, p.len, p.srcStart, p.fadeIn, p.fadeOut, 0));
    return {clips: out, span: clipEnd(out[out.length - 1])};
  },
  /** room after at: up to the start of the next clip (0 inside a clip) */
  room(b, at){
    if(!b) return BED_INF;
    for(const c of b.clips){ if(c.pos <= at && at < clipEnd(c)) return 0; if(c.pos > at) return c.pos - at; }
    return BED_INF;
  },
  paste(b, bd, at, sr, ids){
    if(!bd) throw bErr('Müzik panosu boş');
    at = Math.max(0, at);
    const room = BedOps.room(b, at);
    if(room < jround(BED_PASTE_MIN_SEC * sr)) throw bErr('Burada yapıştırmaya yer yok (en az 0,1 sn boşluk gerekir)');
    const lim = at + Math.min(bd.span, room), m = bMinLen(sr), cs = b ? b.clips.slice() : [], res = bRes(null);
    for(const p of bd.clips){
      const pos = at + p.pos; if(pos >= lim) continue;
      const len = Math.min(p.len, lim - pos); if(len < m) continue;
      const n = clipAt(p, pos, len, p.srcStart, p.fadeIn, p.fadeOut, ids()); cs.push(n); res.ids.push(n.id);
    }
    if(!res.ids.length) throw bErr('Burada yapıştırmaya yer yok');
    res.bed = bedWithClips(b || bedFresh([cs[0]]), cs);
    res.extra.shrunk = bd.span > room;
    return res;
  },
  move(b, id, pos){
    const i = bNeed(b, id), c = b.clips[i];
    const lo = i > 0 ? clipEnd(b.clips[i - 1]) : 0, hi = i + 1 < b.clips.length ? b.clips[i + 1].pos - c.len : BED_INF;
    const np = Math.max(lo, Math.min(hi, pos)), res = bRes(b); res.ids.push(id);
    if(np === c.pos){ res.changed = false; return res; }
    const cs = b.clips.slice(); cs[i] = clipAt(c, np, c.len, c.srcStart, c.fadeIn, c.fadeOut, c.id); res.bed = bedWithClips(b, cs); return res;
  },
  trim(b, id, edge, to, sr){
    const i = bNeed(b, id), c = b.clips[i], m = bMinLen(sr); let n;
    if(edge === 'r'){
      let hi = c.pos + Math.min(clipMaxLen(c), (i + 1 < b.clips.length ? b.clips[i + 1].pos : BED_INF) - c.pos);
      hi = Math.max(hi, clipEnd(c));
      const lo = Math.min(c.pos + m, clipEnd(c)), ne = Math.max(lo, Math.min(hi, to));
      n = clipAt(c, c.pos, ne - c.pos, c.srcStart, c.fadeIn, c.fadeOut, c.id);
    } else if(edge === 'l'){
      let lo = i > 0 ? clipEnd(b.clips[i - 1]) : 0;
      if(!c.loop) lo = Math.max(lo, c.pos - c.srcStart);
      lo = Math.min(lo, c.pos);
      const hi = Math.max(clipEnd(c) - m, c.pos), np = Math.max(lo, Math.min(hi, to));
      n = clipAt(c, np, clipEnd(c) - np, c.srcStart + (np - c.pos), c.fadeIn, c.fadeOut, c.id);
    } else throw bErr('Geçersiz kenar');
    const res = bRes(b); res.ids.push(id);
    if(n.pos === c.pos && n.len === c.len){ res.changed = false; return res; }
    const cs = b.clips.slice(); cs[i] = n; res.bed = bedWithClips(b, cs); return res;
  },
  clip(b, id, j, sr){
    const i = bNeed(b, id), c = b.clips[i], loop = jBool(j.loop, c.loop); let len = c.len;
    if(c.loop && !loop){
      const max = c.srcLen - c.srcStart;
      if(max < bMinLen(sr)) throw bErr('Döngü kapatılamaz: parça kaynağın sonuna çok yakın başlıyor');
      len = Math.min(len, max);
    }
    const n = clipWith(c, jNum(j.gainDb, c.gainDb), jNum(j.fadeIn, c.fadeIn), jNum(j.fadeOut, c.fadeOut), loop, len), res = bRes(b); res.ids.push(id);
    if(clipSame(n, c)){ res.changed = false; return res; }
    const cs = b.clips.slice(); cs[i] = n; res.bed = bedWithClips(b, cs); return res;
  },
  /** a new file at `at` as a new clip (shortened to fit the room; loop on) */
  add(b, src, name, srcLen, at, sr, ids){
    at = Math.max(0, at);
    const room = BedOps.room(b, at);
    if(room < jround(BED_PASTE_MIN_SEC * sr)) throw bErr('Burada müzik eklemeye yer yok (en az 0,1 sn boşluk gerekir)');
    const len = Math.min(srcLen, room), sec = len / sr;
    const n = makeClip(ids(), src, name, srcLen, 0, at, len, true, 0.0, Math.min(1.0, sec / 4), Math.min(2.0, sec / 4));
    const cs = b ? b.clips.slice() : []; cs.push(n);
    const res = bRes(bedWithClips(b || bedFresh([n]), cs)); res.ids.push(n.id); res.extra.shrunk = len < srcLen; return res;
  },
  /** invariants: sorted, no overlap, pos >= 0, len >= 1, inside the source when not looping, unique ids; message or null */
  check(b){
    if(!b) return null; let end = 0; const seen = new Set();
    for(const c of b.clips){
      if(c.pos < end) return 'çakışma/sıra ' + c.id;
      if(c.len <= 0) return 'boş parça ' + c.id;
      if(!c.loop && (c.srcStart < 0 || c.srcStart + c.len > c.srcLen)) return 'kaynak dışı ' + c.id;
      if(c.loop && (c.srcStart < 0 || c.srcStart >= c.srcLen)) return 'srcStart ' + c.id;
      if(seen.has(c.id)) return 'kimlik tekrar ' + c.id; seen.add(c.id);
      end = clipEnd(c);
    }
    return null;
  },
};

// ---- BedMix: voice + music track
const BM_CAP = 1 << 16, BM_CH = 4096, BM_EXACT_MAX = 4000000;
const bmIdx = j => { const r = j % BM_CAP; return r < 0 ? r + BM_CAP : r; };
/** sin(π/2 · u), u ∈ [0, 1]: fixed-order Taylor series, the same operations as BedMix.sinHalfPi (same doubles) */
function sinHalfPi(u){
  const z = u * 1.5707963267948966, z2 = z * z;
  let r = 1.0 - z2 / 210.0;
  r = 1.0 - z2 / 156.0 * r; r = 1.0 - z2 / 110.0 * r; r = 1.0 - z2 / 72.0 * r;
  r = 1.0 - z2 / 42.0 * r; r = 1.0 - z2 / 20.0 * r; r = 1.0 - z2 / 6.0 * r;
  return z * r;
}
/** micro fade table H[k] = sin²(π/2 · (k+0.5)/M), M = round(0.003·sr) */
function bedMicro(sr){ const m = Math.max(1, jround(0.003 * sr)), h = new Float64Array(m); for(let k = 0; k < m; k++){ const s = sinHalfPi((k + 0.5) / m); h[k] = s * s; } return h; }
/** precomputed per clip values (BedMix.Lane) */
class Lane {
  constructor(c, s, sr, mL, mR){ this.c = c; this.s = s; this.pos = c.pos; this.end = clipEnd(c); this.fi = jround(c.fadeIn * sr); this.fo = jround(c.fadeOut * sr); this.mL = mL; this.mR = mR; this.cg = clipGainLin(c); }
  /** envelope at project position t (pos <= t < end): fades × micro fades × clip gain */
  env(t, h){
    let a = 1.0, b = 1.0;
    if(this.fi > 0){ let x = ((t - this.pos) + 0.5) / this.fi; x = x < 0.0 ? 0.0 : (x > 1.0 ? 1.0 : x); a = x * x; }
    let k = t - this.pos;
    if(this.mL && k < h.length) a = Math.min(a, h[k]);
    if(this.fo > 0){ let y = ((this.end - t) - 0.5) / this.fo; y = y < 0.0 ? 0.0 : (y > 1.0 ? 1.0 : y); b = y * y; }
    k = this.end - 1 - t;
    if(this.mR && k < h.length) b = Math.min(b, h[k]);
    let f = a * b;
    if(this.cg !== 1.0) f = f * this.cg;
    return f;
  }
  /** raw source for project positions [p, p+n) (all inside the clip) */
  read(p, out, off, n){
    const c = this.c; let k = 0;
    while(k < n){
      let q = c.srcStart + (p + k - this.pos), run;
      if(c.loop && c.srcLen > 0) q = q % c.srcLen;
      if(!this.s || q < 0 || q >= c.srcLen){ run = c.loop || q < 0 ? Math.min(n - k, Math.max(1, -q)) : n - k; out.fill(0, off + k, off + k + run); }
      else { run = Math.min(n - k, c.srcLen - q); this.s.read(q, out, off + k, run, 1); }
      k += run;
    }
  }
}
function bedLanes(bed, srcs, sr){
  const cs = bed.clips, l = [];
  for(let i = 0; i < cs.length; i++){
    const mL = !(i > 0 && bedSmooth(cs[i - 1], cs[i], sr)), mR = !(i + 1 < cs.length && bedSmooth(cs[i], cs[i + 1], sr));
    l.push(new Lane(cs[i], srcs.get(cs[i].src) || null, sr, mL, mR));
  }
  return l;
}
/** first lane with end > t (or lanes.length) */
function laneFind(ln, t){ let lo = 0, hi = ln.length; while(lo < hi){ const m = (lo + hi) >>> 1; if(ln[m].end <= t) lo = m + 1; else hi = m; } return lo; }
/** track: raw source and envelope (0 where no clip) for project positions [t, t+n) */
function readTrack(ln, h, t, raw, env, n){
  let i = laneFind(ln, t), k = 0;
  while(k < n){
    const p = t + k;
    while(i < ln.length && ln[i].end <= p) i++;
    if(i >= ln.length || ln[i].pos > p){
      const until = i >= ln.length ? Infinity : ln[i].pos, run = Math.min(n - k, until - p);
      raw.fill(0, k, k + run); env.fill(0, k, k + run); k += run; continue;
    }
    const l = ln[i], run = Math.min(n - k, l.end - p);
    l.read(p, raw, k, run);
    for(let q = 0; q < run; q++) env[k + q] = l.env(p + q, h);
    k += run;
  }
}
/** Reader: voice + music track (BedMix.java). Ducking is streaming; the last 64 Ki mixed samples stay in a ring so the
 *  resampler's overlapping reads and short rewinds are exact; a far jump re-warms the ducker W = max(1 s, 8·release) + L
 *  samples early (from the start, i.e. exact, when that reaches position 0). One reader per consumer. */
class BedMix {
  constructor(voice, base, bed, srcs, sr, bedOnly){
    Object.assign(this, {voice, base, bed, sr, bedOnly}); this.listen = true;
    this.g = bedGainLin(bed); this.lanes = bedLanes(bed, srcs, sr); this.h = bedMicro(sr);
    this.duck = null; this.look = 0;
    if(bed.duckOn){ this.duck = this.newDuck(); this.look = this.duck.lookahead(); }
    this.warm = Math.max(sr, jround(8.0 * bed.duckRelMs * sr / 1000.0)) + this.look;
    this.ring = new Float32Array(BM_CAP); this.validLo = Infinity; this.next = -Infinity;
    this.vbuf = new Float32Array(BM_CH + this.look); this.bbuf = new Float32Array(BM_CH); this.ebuf = new Float64Array(BM_CH); this.gbuf = new Float32Array(BM_CH);
    this.dbuf = new Float32Array(BM_CH); this.obuf = new Float32Array(BM_CH); this.zero = new Float32Array(BM_CH);
  }
  newDuck(){ const b = this.bed; return new D.DuckNative(this.sr, b.duckAmountDb, b.duckThrDb, b.duckAtkMs, b.duckRelMs, b.duckLookMs); }
  free(){ if(this.duck) this.duck.free(); this.duck = null; }
  /** reader length: max(voice, last clip end − base) */
  get total(){ return Math.max(this.voice.total || 0, bedEnd(this.bed) - this.base); }
  reset(j){
    const s = j < 0 ? j : Math.max(0, j - this.warm);
    if(this.duck){
      this.duck.free(); this.duck = this.newDuck();
      for(let p = s, end = j + this.look; p < end;){ const m = Math.min(BM_CH, end - p); this.voice.read(p, this.vbuf, 0, m); this.duck.gain(this.vbuf, 0, this.dbuf, 0, m); p += m; }
    }
    this.next = j; this.validLo = j;
  }
  step(m){
    const j = this.next, t = this.base + j;
    this.voice.read(j, this.vbuf, 0, m + this.look);
    readTrack(this.lanes, this.h, t, this.bbuf, this.ebuf, m);
    if(this.duck){
      this.duck.gain(this.vbuf, this.look, this.dbuf, 0, m);
      for(let i = 0; i < m; i++) this.gbuf[i] = this.dbuf[i] * this.ebuf[i];
    } else for(let i = 0; i < m; i++) this.gbuf[i] = this.ebuf[i];
    D.mixBed(this.bedOnly ? this.zero : this.vbuf, 0, this.bbuf, 0, this.gbuf, 0, this.g, this.obuf, 0, m);
    const r = bmIdx(j), first = Math.min(m, BM_CAP - r);
    this.ring.set(this.obuf.subarray(0, first), r); if(first < m) this.ring.set(this.obuf.subarray(first, m), 0);
    this.next = j + m;
  }
  read(j, out, off, n){
    if(!this.listen && !this.bedOnly){ this.voice.read(j, out, off, n); this.validLo = Infinity; return; }
    let done = 0;
    while(done < n){
      const m = Math.min(n - done, BM_CAP / 2), p = j + done, lo = Math.max(this.validLo, this.next - BM_CAP);
      if(this.validLo === Infinity || p < lo || p > this.next + this.warm) this.reset(p);
      while(this.next < p + m) this.step(Math.min(BM_CH, p + m - this.next));
      const r = bmIdx(p), first = Math.min(m, BM_CAP - r);
      out.set(this.ring.subarray(r, r + first), off + done); if(first < m) out.set(this.ring.subarray(0, m - first), off + done + first);
      done += m;
    }
  }
}
const clip16j = f => { const r = Math.round(f); const i = r <= 32767 ? r : 32767; return i >= -32767 ? i : -32767; };
/** column c = min/max of x over [i0, i1) ∩ [lo, hi) (0 if empty), Edl.peaks format */
function bmMinmax(x, i0, i1, lo, hi, res, c){
  let mn = 1e9, mx = -1e9;
  for(let p = Math.max(i0, lo), e = Math.min(i1, hi); p < e; p++){ const v = x[p]; if(v < mn) mn = v; if(v > mx) mx = v; }
  if(mn > mx){ mn = 0; mx = 0; }
  res[c * 2] = clip16j(Math.fround(mn * 32767)); res[c * 2 + 1] = clip16j(Math.fround(mx * 32767));
}
/** heard track contribution (clip gain, fades, track gain, ducking; no voice), AX.peaks format (BedMix.peaks); exact up
 *  to 4 M samples, else approximate; outside [0, mixLen) 0 */
function bedPeaksOf(edl, bed, srcs, sr, start, spp, cols, mixLen){
  const res = new Int16Array(cols * 2); if(cols <= 0) return res;
  if(spp * cols <= BM_EXACT_MAX){
    const a = Math.floor(start), len = Math.min(BM_EXACT_MAX + 2, Math.ceil(cols * spp + start) + 1 - a);
    const x = new Float32Array(Math.max(1, len)), m = new BedMix(edl, 0, bed, srcs, sr, true);
    try { m.read(a, x, 0, len); } finally { m.free(); }
    for(let c = 0; c < cols; c++){
      const p0 = Math.floor(c * spp + start); let p1 = Math.floor((c + 1) * spp + start); if(p1 <= p0) p1 = p0 + 1;
      bmMinmax(x, p0 - a, p1 - a, Math.max(0, -a), Math.min(len, mixLen - a), res, c);
    }
    return res;
  }
  const g = bedGainLin(bed), ln = bedLanes(bed, srcs, sr), h = bedMicro(sr), duckDb = new Float64Array(cols);
  if(bed.duckOn){
    const shift = jround(bed.duckLookMs * sr / 1000.0 / spp), vp = edl.peaks(start, spp, cols + shift + 1);
    const depth = Math.min(60.0, Math.abs(bed.duckAmountDb)), ca = Math.exp(-spp * 1000.0 / (bed.duckAtkMs * sr)), cr = Math.exp(-spp * 1000.0 / (bed.duckRelMs * sr));
    let gr = 0.0;
    for(let c = 0; c < cols; c++){
      const k = c + shift, pk = Math.max(Math.abs(vp[k * 2]), Math.abs(vp[k * 2 + 1])) / 32767.0, over = db(pk) - 9.0 - bed.duckThrDb;
      const want = over <= -3.0 ? 0.0 : (over >= 3.0 ? depth : depth * ((over + 3.0) / 6.0) ** 2 * (3.0 - 2.0 * (over + 3.0) / 6.0));
      const co = want > gr ? ca : cr; gr = co * gr + (1.0 - co) * want; duckDb[c] = gr;
    }
  }
  let i = 0;
  for(let c = 0; c < cols; c++){
    const p0 = Math.max(0, Math.floor(c * spp + start)), p1 = Math.min(mixLen, Math.floor((c + 1) * spp + start));
    let lo = 0, hi = 0;
    while(i < ln.length && ln[i].end <= p0) i++;
    for(let k = i; k < ln.length && ln[k].pos < p1 && p1 > p0; k++){
      const l = ln[k], a = Math.max(p0, l.pos), b = Math.min(p1, l.end); if(b <= a) continue;
      const mm = laneSrcPeak(l, l.c.srcStart + (a - l.pos), b - a);
      if(mm){ const f = g * l.env(Math.floor((a + b) / 2), h) * Math.pow(10.0, -duckDb[c] / 20.0); lo = Math.min(lo, Math.fround(mm[0] * f)); hi = Math.max(hi, Math.fround(mm[1] * f)); }
    }
    res[c * 2] = clip16j(lo); res[c * 2 + 1] = clip16j(hi);
  }
  return res;
}
/** one clip's content (clip gain, fades, micro fades, track gain; NO ducking) from `from` samples after the clip start
 *  (BedMix.clipPeaks); outside the clip (drag preview): the raw source × clip gain × track gain */
function bedClipPeaksOf(bed, idx, srcs, sr, from, spp, cols){
  const res = new Int16Array(cols * 2); if(cols <= 0) return res;
  const l = bedLanes(bed, srcs, sr)[idx], h = bedMicro(sr), g = bedGainLin(bed);
  if(spp * cols <= BM_EXACT_MAX){
    const a = Math.floor(from), len = Math.min(BM_EXACT_MAX + 2, Math.ceil(cols * spp + from) + 1 - a);
    const x = new Float32Array(Math.max(1, len));
    laneSrcRead(l, l.c.srcStart + a, x, len);
    for(let k = 0; k < len; k++){ const r = a + k, e = r >= 0 && r < l.c.len ? Math.fround(l.env(l.pos + r, h)) : l.cg; x[k] = (x[k] * g) * e; }
    for(let c = 0; c < cols; c++){
      const p0 = Math.floor(c * spp + from); let p1 = Math.floor((c + 1) * spp + from); if(p1 <= p0) p1 = p0 + 1;
      bmMinmax(x, p0 - a, p1 - a, 0, len, res, c);
    }
    return res;
  }
  for(let c = 0; c < cols; c++){
    const r0 = Math.floor(c * spp + from), r1 = Math.floor((c + 1) * spp + from);
    let lo = 0, hi = 0;
    if(r1 > r0){
      const mm = laneSrcPeak(l, l.c.srcStart + r0, r1 - r0);
      if(mm){ const mid = Math.trunc((r0 + r1) / 2), f = g * (mid >= 0 && mid < l.c.len ? l.env(l.pos + mid, h) : l.cg); lo = Math.fround(mm[0] * f); hi = Math.fround(mm[1] * f); }
    }
    res[c * 2] = clip16j(lo); res[c * 2 + 1] = clip16j(hi);
  }
  return res;
}
/** n source samples from q0 (looping: mod srcLen, else 0 outside [0, srcLen)) */
function laneSrcRead(l, q0, out, n){
  const c = l.c; let k = 0;
  while(k < n){
    let q = q0 + k; if(c.loop && c.srcLen > 0) q = floorMod(q, c.srcLen);
    let run;
    if(!l.s || q < 0 || q >= c.srcLen){ run = q < 0 ? Math.min(n - k, -q) : n - k; out.fill(0, k, k + run); }
    else { run = Math.min(n - k, c.srcLen - q); l.s.read(q, out, k, run, 1); }
    k += run;
  }
}
/** 256-sample block peaks (min, max; int16 units) of source range [qa, qa+n) (wrapping when looping), or null */
function laneSrcPeak(l, qa, n){
  const c = l.c, len = c.srcLen, s = l.s; if(len <= 0 || !s || n <= 0) return null;
  const mm = [32767, -32767]; let any = false;
  const blocks = (a, b) => { const pk = s.pk, b0 = Math.max(0, Math.floor(a / 256)), b1 = Math.min(s.nBlocks - 1, Math.floor((b - 1) / 256)); let r = false;
    for(let k = b0; k <= b1; k++){ const lo = pk[2 * k], hi = pk[2 * k + 1]; if(lo < mm[0]) mm[0] = lo; if(hi > mm[1]) mm[1] = hi; r = true; } return r; };
  if(c.loop){
    if(n >= len) any = blocks(0, len) || any;
    else { const a = floorMod(qa, len), b = a + n; if(b <= len) any = blocks(a, b) || any; else { any = blocks(a, len) || any; any = blocks(0, b - len) || any; } }
  } else { const a = Math.max(0, qa), b = Math.min(len, qa + n); if(b > a) any = blocks(a, b) || any; }
  return any ? mm : null;
}
/** playback reader: BedMix when the project has music (listen off = voice passes through) */
function playReader(p){
  if(!p.bed) return p.edl();
  const m = new BedMix(p.edl(), 0, p.bed, p.sources, p.sr, false); m.listen = p.bedListen; return m;
}

// ---- premium (0.12.0). The layer is on when PREMIUM_ON is true (sales open) or, for trying it out, with
// ?premiumtest=1 + the developer switch. Membership lives on UYELIK.site; the app only holds a signed licence
// (ECDSA P-256, checked with the public key below) and an opaque renewal key. No audio ever leaves the device.
// Empty UYELIK.site = no membership server yet: nothing is shown and nothing is contacted.
const PREMIUM_ON = false;
const UYELIK = {site:'', anahtar:''};
const PREMIUM_FEATURES = ['teleprompter', 'bayrak', 'mastering', 'gurultu', 'nefes', 'klik', 'ugultu', 'spektral', 'kirpilma', 'hedef', 'gain', 'gerisayim', 'altlik', 'kulaklik', 'mmse', 'wav32'], FX_PREMIUM = {eq:'mastering', comp:'mastering', deess:'mastering', dc:'mastering', chain:'mastering', declick:'klik', noiseReduce:'gurultu', dehum:'ugultu', declip:'kirpilma'};
const PREMIUM_TEST = (() => { try { return /[?&]premiumtest=1(&|$)/.test(location.search); } catch(e){ return false; } })();
const lsGet = k => { try { return localStorage.getItem(k); } catch(e){ return null; } };
const lsSet = (k, v) => { try { v == null ? localStorage.removeItem(k) : localStorage.setItem(k, v); } catch(e){} };
const LIC_KEY = 'ax_lisans', LIC_RENEW = 864e5;
const Licence = {
  d: null, bad: false,       // d = {lisans, yenileme, p: payload}; bad = signature did not verify
  b64: s => Uint8Array.from(atob(s.replace(/-/g, '+').replace(/_/g, '/')), c => c.charCodeAt(0)),
  read(){
    this.d = null; this.bad = false;
    if(!UYELIK.site) return;
    try { const o = JSON.parse(lsGet(LIC_KEY)); const p = JSON.parse(new TextDecoder().decode(this.b64(o.lisans.split('.')[0])));
      if(p && p.v === 1) this.d = {lisans:o.lisans, yenileme:o.yenileme, p}; } catch(e){}
  },
  valid(){ return !!this.d && !this.bad && Date.now() < this.d.p.exp; },
  async verify(text){
    const [g, i] = String(text).split('.');
    const k = await crypto.subtle.importKey('spki', this.b64(UYELIK.anahtar), {name:'ECDSA', namedCurve:'P-256'}, false, ['verify']);
    return crypto.subtle.verify({name:'ECDSA', hash:'SHA-256'}, k, this.b64(i || ''), new TextEncoder().encode(g));
  },
  async store(lisans, yenileme){
    if(!await this.verify(lisans)) throw new Error('Lisans doğrulanamadı');
    lsSet(LIC_KEY, JSON.stringify({lisans, yenileme})); this.read();
  },
  drop(){ lsSet(LIC_KEY, null); this.d = null; },
  async post(ad, g){
    const r = await fetch(UYELIK.site + '/api/' + ad, {method:'POST', headers:{'content-type':'application/json'}, body:JSON.stringify(g), credentials:'omit'});
    let j = {}; try { j = await r.json(); } catch(e){}
    return {kod:r.status, j};
  },
  /** at start-up and on demand: checks the signature, then renews at most once a day. Offline = keep what we have. */
  async refresh(force){
    if(!this.d) return;
    const was = this.valid();
    try { this.bad = !await this.verify(this.d.lisans); } catch(e){ this.bad = true; }
    const c = this.d;
    if(!this.bad && (force || Date.now() - c.p.iat > LIC_RENEW || Date.now() > c.p.exp)){
      try {
        const r = await this.post('yenile', {yenileme:c.yenileme});
        if(this.d !== c) return;
        if(r.kod === 200) await this.store(r.j.lisans, c.yenileme);
        else if(r.kod === 410 || r.kod === 403) this.drop();   // device removed or membership over
      } catch(e){}
    }
    if(force || was !== this.valid()) emit('premium', {ok:true, unlocked:this.valid()});
  },
  async activate(kod){
    let e = 'İnternete bağlanılamadı. Bağlantınızı denetleyip yeniden deneyin.';
    try {
      const r = await this.post('etkinlestir', {kod, cihaz:deviceName()});
      if(r.kod === 200){ e = 'Lisans doğrulanamadı'; await this.store(r.j.lisans, r.j.yenileme); emit('premium', {ok:true, activated:true, unlocked:this.valid()}); return; }
      e = r.j.hata || 'Etkinleştirilemedi';
    } catch(x){}
    emit('premium', {ok:false, error:e, unlocked:this.valid()});
  },
};
/** only a coarse label so the member can tell the devices apart on the account page */
function deviceName(){
  const u = navigator.userAgent, os = /iPhone|iPad/.test(u) ? 'iPhone/iPad' : /Android/.test(u) ? 'Android' : /Windows/.test(u) ? 'Windows' : /Mac OS/.test(u) ? 'Mac' : /Linux/.test(u) ? 'Linux' : 'Cihaz';
  return os + ' · ' + (/Edg\//.test(u) ? 'Edge' : /Firefox\//.test(u) ? 'Firefox' : /Chrome\//.test(u) ? 'Chrome' : /Safari\//.test(u) ? 'Safari' : 'tarayıcı');
}
const Premium = {
  testOn(){ return PREMIUM_TEST && lsGet('ax_premium_test') === '1'; },
  enabled(){ return PREMIUM_ON || this.testOn(); },
  unlocked(){ return Licence.valid(); },
  has(f){ return !this.enabled() || this.unlocked(); },
  state(){ const f = {}, p = Licence.valid() ? Licence.d.p : null; for(const k of PREMIUM_FEATURES) f[k] = this.has(k);
    return {enabled: this.enabled(), unlocked: this.unlocked(), features: f, testToggle: PREMIUM_TEST, testOn: this.testOn(), site: UYELIK.site,
      uyelik: p ? {plan:p.plan, donem:p.donem, kurucu:!!p.kurucu, test:!!p.test} : null}; },
  setTest(on){ if(!PREMIUM_TEST) return err('Yalnızca test yapısında'); lsSet('ax_premium_test', on ? '1' : '0'); return J({ok:true, premium: this.state()}); },
  locked: f => J({ok:false, premium:f, error:"Bu özellik Premium'a dahil"}),
};
Licence.read();
/** input gain in dB; 0 while the Premium gain control is locked (the saved value is kept) */
const recGain0 = () => Premium.has('gain') ? +settings.inGain || 0 : 0;

// =====================================================================================
// Project
// =====================================================================================
class Project {
  constructor(meta){
    this.id = meta.id; this.name = meta.name || 'Kayıt'; this.sr = meta.sr || 48000;
    this.created = meta.created || Date.now(); this.modified = meta.modified || this.created;
    this.sources = new Map(); this.nextSrc = meta.nextSrc || 1;
    this.segs = []; this.first = null; this.undo = []; this.redo = [];
    this.script = ''; this.cues = []; this.marks = []; this.recSrc = -1; this.recA = -1; this.recB = -1;
    this.noise = null; this.noiseA = -1; this.noiseB = -1;
    this._edl = null; this.loaded = false; this.saveT = 0;
    this.store = meta.store || 'idb'; this.loading = 0;
    this.bed = null; this.firstBed = null; this.bedListen = true;   // music track (part of every history snapshot)
    this.clipSeq = 1;   // 0.9.0: next music clip id (grows project-wide; never reused by history states)
    this.montage = null;   // 0.10.0: Montaj sayfası (own history; its sources are kept by gc)
    this.monMusic = null;  // 0.11.0: music for headphone listening while recording {src, name, start, montage} (project.json "mon")
    this.recSync = {};     // 0.11.0: take source id -> recSync (alignment of takes recorded with headphone music)
  }
  /** 0.11.0 (Project.monRefs): the headphone music and the music of pending takes are kept; with prune, entries whose
   *  take is gone are dropped */
  monRefs(refs, prune){
    if(this.monMusic){ const ms = jInt(this.monMusic.src, -1); if(this.sources.has(ms)) refs.add(ms); else if(prune) this.monMusic = null; }
    for(const key of Object.keys(this.recSync)){
      const e = this.recSync[key];
      if(!isObj(e) || !refs.has(jInt(e.src, -1))){ if(prune) delete this.recSync[key]; continue; }
      if(!jBool(e.applied, false) && 'musicSrc' in e) refs.add(jInt(e.musicSrc, -1));
    }
  }
  nextClipId(){ return this.clipSeq++; }
  /** mix length: max(voice end, end of the last music clip) */
  mixLen(){ return Math.max(this.length(), this.bed ? bedEnd(this.bed) : 0); }
  /** advances clipSeq past every clip id in the project (Project.bumpClipSeq) */
  bumpClipSeq(){
    let m = 0; const f = b => { if(b) m = Math.max(m, bedMaxId(b)); };
    f(this.bed); f(this.firstBed); for(const u of this.undo) f(u.bed); for(const r of this.redo) f(r.bed);
    if(this.clipSeq <= m) this.clipSeq = m + 1;
  }
  // ---- memory: only sources the current timeline (or the clipboard / a running take) uses stay in RAM.
  // Others (undo history, the original take after processing) are dropped once saved and read back on demand.
  residentSet(){
    const s = new Set(); for(const g of this.segs) s.add(g.src);
    if(clip && clipProject === this.id) for(const g of clip) s.add(g.src);
    if(this.recSrc >= 0) s.add(this.recSrc);
    bedAddSrcs(this.bed, s);
    if(bedBoard && bedBoardProject === this.id) for(const c of bedBoard.clips) s.add(c.src);   // music clipboard
    if(this.montage) for(const k of this.montage.curRefs()) s.add(k);   // 0.10.0: the montage's voice copy and music
    if(mtBoardM && mtBoardProject === this.id) for(const c of mtBoardM.clips) s.add(c.src);
    if(this.monMusic) s.add(jInt(this.monMusic.src, -1));   // 0.11.0: played while recording
    s.delete(SIL); return s;
  }
  needsLoad(){ for(const id of this.residentSet()){ const s = this.sources.get(id); if(s && !s.loaded) return true; } return false; }
  async ensureResident(tick){
    const need = [...this.residentSet()].map(id => this.sources.get(id)).filter(s => s && !s.loaded);
    if(!need.length) return false;
    this.loading++;
    try {
      let k = 0;
      for(const s of need){
        const chunks = await storeOf(this).load(this.id, s.id, s.len);
        if(!s.loaded){ s.chunks = chunks; s.loaded = true; if(!s.nBlocks && s.len > 0) s.rebuildPeaks(); }
        if(tick) await tick(++k / need.length);
      }
    } finally { this.loading--; }
    this._edl = null;
    return true;
  }
  trim(){
    if(this.loading || (rec && cur === this)) return;
    const keep = this.residentSet();
    for(const s of this.sources.values())
      if(!keep.has(s.id) && s.loaded && s.dirty.size === 0 && s.len > 0){ s.chunks = []; s.loaded = false; }
  }
  residentBytes(){ let b = 0; for(const s of this.sources.values()) if(s.loaded) b += s.chunks.length * CH * 4; return b; }
  edl(){ if(!this._edl) this._edl = new Edl(this.sources, this.segs, this.sr); return this._edl; }
  length(){ return this.edl().total; }
  newSource(){ const s = new Source(this.nextSrc++); this.sources.set(s.id, s); return s; }
  slice(a, b){ return sliceE(this.edl(), a, b); }
  replaced(a, b, ins){
    const e = this.edl(); if(a < 0) a = 0; if(b > e.total) b = e.total; if(b < a) b = a;
    const r = []; for(const g of sliceE(e, 0, a)) addMerged(r, g); if(ins) for(const g of ins) addMerged(r, g); for(const g of sliceE(e, b, e.total)) addMerged(r, g);
    return r;
  }
  withRegions(regions, factor){
    const e = this.edl(), r = []; let cur = 0;
    for(const rg of regions){
      const a = Math.max(cur, Math.max(0, rg[0])), b = Math.min(e.total, rg[1]); if(b <= a) continue;
      for(const g of sliceE(e, cur, a)) addMerged(r, g);
      // segment gains are float like Android (Project.withRegions(…, float f): float × float)
      if(factor >= 0) for(const g of sliceE(e, a, b)) addMerged(r, seg(g.src, g.start, g.len, Math.fround(Math.fround(g.gain) * Math.fround(factor))));
      cur = b;
    }
    for(const g of sliceE(e, cur, e.total)) addMerged(r, g);
    return r;
  }
  /** kinds: montage-relevant processing kinds of the step ("eq,comp"; AX.mtWarn), or null */
  commit(label, next, kinds){
    if(!this.first && total(next) > 0){ this.first = next; this.firstBed = this.bed; }
    this.undo.push({label, segs: this.segs, bed: this.bed, kinds: kinds || null}); while(this.undo.length > MAX_UNDO) this.undo.shift();
    this.redo = []; this.segs = next; this._edl = null; this.modified = Date.now();
  }
  /** bed change: one history step, the voice list stays the same object */
  commitBed(label, nb){ this.commitState(label, this.segs, nb); }
  /** one history step changing voice and bed together ("Orijinale dön") */
  commitState(label, segs, nb){
    this.undo.push({label, segs: this.segs, bed: this.bed}); while(this.undo.length > MAX_UNDO) this.undo.shift();
    this.redo = [];
    if(segs !== this.segs){ this.segs = segs; this._edl = null; }
    this.bed = nb; this.modified = Date.now();
  }
  doUndo(){ const s = this.undo.pop(); if(!s) return false; this.redo.push({label: s.label, segs: this.segs, bed: this.bed, kinds: s.kinds || null}); this.segs = s.segs; this.bed = s.bed || null; this._edl = null; this.modified = Date.now(); return true; }
  doRedo(){ const s = this.redo.pop(); if(!s) return false; this.undo.push({label: s.label, segs: this.segs, bed: this.bed, kinds: s.kinds || null}); this.segs = s.segs; this.bed = s.bed || null; this._edl = null; this.modified = Date.now(); return true; }
  /** at the "original recording" state: voice is first and bed is firstBed */
  /** 0.10.0: no music on the main page (Project.stripMusic); history labels stay */
  stripMusic(){ this.bed = null; this.firstBed = null; for(const u of this.undo) u.bed = null; for(const u of this.redo) u.bed = null; }
  atFirst(){ return !!this.first && this.segs === this.first && bedSame(this.bed, this.firstBed); }
  undoLabel(){ return this.undo.length ? this.undo[this.undo.length - 1].label : ''; }
  redoLabel(){ return this.redo.length ? this.redo[this.redo.length - 1].label : ''; }
  // ---- cues / marks (stored on sources, so they survive edits) ----
  lineAt(pos){
    const e = this.edl(); if(!e.s.length || !this.cues.length) return -1;
    if(pos >= e.total) pos = e.total - 1; if(pos < 0) pos = 0;
    const i = e.find(pos);
    for(let j = i; j >= 0 && j >= i - 400; j--){
      const g = e.s[j], so = (j === i) ? g.start + (pos - e.off[i]) : g.start + g.len - 1;
      let bestOff = -Infinity, best = -1;
      for(const q of this.cues) if(q[0] === g.src && q[1] <= so && q[1] > bestOff){ bestOff = q[1]; best = q[2]; }
      if(best >= 0) return best;
    }
    return -1;
  }
  remapCues(a, b, A, ns){
    this.remapMarks(a, b, A, ns);
    if(!this.cues.length) return;
    const e = this.edl(), add = [];
    const l0 = this.lineAt(a); if(l0 >= 0) add.push([ns, a - A, l0]);
    if(e.s.length){
      for(let j = e.find(Math.max(0, a)); j < e.s.length && e.off[j] < b; j++){
        const g = e.s[j], ts = e.off[j], st0 = Math.max(ts, a), lj = this.lineAt(st0);
        if(lj >= 0) add.push([ns, st0 - A, lj]);
        for(const q of this.cues){ if(q[0] !== g.src || q[1] < g.start || q[1] >= g.start + g.len) continue; const tp = ts + (q[1] - g.start); if(tp < a || tp >= b) continue; add.push([ns, tp - A, q[2]]); }
      }
    }
    this.cues.push(...add);
  }
  markPositions(){
    const e = this.edl(), out = [];
    if(this.marks.length) for(let j = 0; j < e.s.length; j++){
      const g = e.s[j];
      for(const m of this.marks){
        if(m[0] === g.src && m[1] >= g.start && m[1] < g.start + g.len) out.push(e.off[j] + (m[1] - g.start));
        else if(m[0] === g.src && m[1] === g.start + g.len && j === e.s.length - 1) out.push(e.off[j] + g.len);
      }
    }
    out.sort((x, y) => x - y);
    const u = []; for(const v of out) if(!u.length || v - u[u.length - 1] > this.sr / 20) u.push(v);
    return u;
  }
  addMarkAt(pos){ const e = this.edl(); if(!e.s.length) return; if(pos >= e.total) pos = e.total - 1; if(pos < 0) pos = 0; const i = e.find(pos), g = e.s[i]; this.marks.push([g.src, g.start + (pos - e.off[i])]); }
  removeMarksNear(pos, tol){
    const e = this.edl();
    this.marks = this.marks.filter(m => { for(let j = 0; j < e.s.length; j++){ const g = e.s[j]; if(m[0] === g.src && m[1] >= g.start && m[1] <= g.start + g.len){ if(Math.abs(e.off[j] + (m[1] - g.start) - pos) <= tol) return false; } } return true; });
  }
  remapMarks(a, b, A, ns){
    if(!this.marks.length) return;
    const e = this.edl(), add = [];
    if(e.s.length) for(let j = e.find(Math.max(0, a)); j < e.s.length && e.off[j] < b; j++){
      const g = e.s[j];
      for(const m of this.marks){ if(m[0] !== g.src || m[1] < g.start || m[1] >= g.start + g.len) continue; const tp = e.off[j] + (m[1] - g.start); if(tp >= a && tp < b) add.push([ns, tp - A]); }
    }
    this.marks.push(...add);
  }
  // ---- storage ----
  referenced(withHistory, withFirst){
    const s = new Set(); const addL = l => { if(l) for(const g of l) s.add(g.src); };
    addL(this.segs); if(withFirst) addL(this.first);
    bedAddSrcs(this.bed, s); if(withFirst) bedAddSrcs(this.firstBed, s);
    if(withHistory){ for(const u of this.undo){ addL(u.segs); bedAddSrcs(u.bed, s); } for(const r of this.redo){ addL(r.segs); bedAddSrcs(r.bed, s); } }
    if(clip && clipProject === this.id) addL(clip);
    if(bedBoard && bedBoardProject === this.id) for(const c of bedBoard.clips) s.add(c.src);
    if(this.recSrc >= 0) s.add(this.recSrc);
    if(this.montage) for(const k of this.montage.refs()) s.add(k);   // 0.10.0: every montage state
    if(mtBoardM && mtBoardProject === this.id) for(const c of mtBoardM.clips) s.add(c.src);
    this.monRefs(s, false);
    return s;
  }
  reclaimable(){
    const cur = new Set(this.segs.map(g => g.src)), orig = new Set((this.first || []).map(g => g.src));
    bedAddSrcs(this.bed, cur); if(this.first) bedAddSrcs(this.firstBed, orig);
    if(this.montage) for(const k of this.montage.refs()) cur.add(k);
    let keepOrig = 0, all = 0;
    for(const [k, s] of this.sources){ if(cur.has(k)) continue; all += s.bytes(); if(!orig.has(k)) keepOrig += s.bytes(); }
    return [keepOrig, all];
  }
  bytes(){ let b = 0; for(const s of this.sources.values()) b += s.bytes(); return b; }
  gc(){
    const keep = this.referenced(true, true); this.monRefs(keep, true);
    for(const k of [...this.sources.keys()]) if(!keep.has(k)){ this.sources.delete(k); deleteChunks(this.id, k); }
  }
  meta(){
    const flat = l => l ? l.flatMap(g => [g.src, g.start, g.len, g.gain]) : null;
    const saveU = this.undo.slice(-MAX_SAVED_UNDO), snap = u => u.kinds ? [u.label, flat(u.segs), u.bed ? bedSave(u.bed) : null, u.kinds] : u.bed ? [u.label, flat(u.segs), bedSave(u.bed)] : [u.label, flat(u.segs)];   // 3rd item: music track (0.9.0 form, "clips"); 4th: kinds (0.10.0, Android "k")
    const m = {id:this.id, name:this.name, sr:this.sr, created:this.created, modified:this.modified, nextSrc:this.nextSrc, store:this.store,
      segs:flat(this.segs), first:flat(this.first), undo:saveU.map(snap), redo:this.redo.slice(-MAX_SAVED_UNDO).map(snap),
      script:this.script, cues:this.cues, marks:this.marks, recSrc:this.recSrc, recA:this.recA, recB:this.recB,
      noise:this.noise ? Array.from(this.noise) : null, noiseA:this.noiseA, noiseB:this.noiseB, roomDb:this.roomDb,
      sources:[...this.sources.values()].map(s => [s.id, s.len]), len:this.length()};
    // 0.9.0: same field names as Android's project.json ("music", "firstMusic", "clipSeq"; 0.8.0 wrote "bed"/"firstBed");
    // a project without music is written exactly as before
    if(this.bed) m.music = bedSave(this.bed);
    if(this.firstBed) m.firstMusic = bedSave(this.firstBed);
    if(this.bed || this.firstBed || this.clipSeq > 1) m.clipSeq = this.clipSeq;
    if(!this.bedListen) m.bedListen = false;
    if(this.montage) m.montage = 1;   // 0.10.0 (Android project.json "montage":1); the montage itself is kv "mt:<id>"
    if(this.monMusic) m.mon = deep(this.monMusic);   // 0.11.0 (Android "mon", "recSync"; written only when present)
    if(Object.keys(this.recSync).length) m.recSync = deep(this.recSync);
    return m;
  }
  saveSoon(){ clearTimeout(this.saveT); this.saveT = setTimeout(() => this.save(), 400); }
  /** writes completed (full) dirty chunks only, without touching the index (long imports) */
  async flushAudio(){
    const list = [];
    for(const s of this.sources.values()) for(const ci of [...s.dirty]) if(s.chunks[ci] && (ci + 1) * CH <= s.len){ list.push([s, ci]); s.dirty.delete(ci); }
    for(let i = 0; i < list.length; i += 32)
      await storeOf(this).put(this.id, list.slice(i, i + 32).map(([s, ci]) => [s.id, ci, s.chunks[ci].slice(0).buffer]));
  }
  /** Saves are queued one after another (the index must never be overwritten by an older one); a save
   *  requested while another waits joins it. Audio goes out in small batches so the page stays responsive. */
  save(){
    clearTimeout(this.saveT);
    if(this.deleted) return Promise.resolve();
    upsertMeta(this.meta());
    if(this.saveQueued) return this.saveQueued;
    const run = (this.saveChain || Promise.resolve()).then(() => { this.saveQueued = null; return this._save(); });
    this.saveQueued = run; this.saveChain = run.catch(() => {});
    return run;
  }
  async _save(){
    if(this.deleted) return;
    const m = this.meta(); upsertMeta(m);
    const list = [];
    for(const s of this.sources.values()){ for(const ci of s.dirty) list.push([s, ci]); s.dirty.clear(); }
    try {
      // audio first, then the index: after a crash the index never points past stored audio
      for(let i = 0; i < list.length; i += 32){
        const writes = [];
        for(const [s, ci] of list.slice(i, i + 32)) if(s.chunks[ci]) writes.push([s.id, ci, s.chunks[ci].slice(0).buffer]);
        if(writes.length) await storeOf(this).put(this.id, writes);
      }
      if(this.deleted){ storeOf(this).remove(this.id).catch(() => {}); return; }
      const mt = this.montage, mdoc = mt && mt.dirty ? mt.toDoc() : null; if(mdoc) mt.dirty = false;
      try { await tx(['proj', 'kv'], 'readwrite', t => { if(mdoc) t.objectStore('kv').put(mdoc, mtKv(this.id)); t.objectStore('proj').put(m, this.id); }); }
      catch(e){ if(mdoc) mt.dirty = true; throw e; }
      if(cur === this) this.trim();
    } catch(e){
      for(const [s, ci] of list) s.dirty.add(ci);   // try again with the next save
      console.error(e); emit('saved', {ok:false, error:'Kaydedilemedi: ' + (e && e.message || e)});
    }
  }

}
function segsFrom(a){ const r = []; if(!a) return r; for(let i = 0; i + 3 < a.length; i += 4) r.push(seg(a[i], a[i+1], a[i+2], a[i+3])); return r; }
const sameSegs = (x, y) => x.length === y.length && x.every((g, i) => g.src === y[i].src && g.start === y[i].start && g.len === y[i].len && g.gain === y[i].gain);

// =====================================================================================
// project index (all metas kept in memory so list calls stay synchronous)
// =====================================================================================
const metas = new Map();   // id -> meta
const pendingCopy = new Map();
function upsertMeta(m){ metas.set(m.id, m); }
function deleteChunks(pid, src){ const m = (cur && cur.id === pid) ? cur : metas.get(pid); Promise.resolve().then(() => storeOf(m).remove(pid, src)).catch(()=>{}); }

let cur = null, clip = null, clipLen = 0, clipProject = null;
let bedBoard = null, bedBoardProject = null, bedImportAt = null;   // 0.9.0 music clipboard (separate from the voice one); AX.bedImport({at})
let busy = false, cancel = false, busyLabel = '', progress = 0;
let player = null, rec = null, keysOn = false;
let lastExport = null;
let storageEst = {usage:0, quota:0}, persisted = false;
function refreshStorage(){ try { navigator.storage && navigator.storage.estimate && navigator.storage.estimate().then(e => { storageEst = e || storageEst; }); } catch(e){} }

const prog0 = async f => { progress = Math.max(0, Math.min(1, f)); await sleep0(); };
async function loadProject(id){
  if(pendingCopy.has(id)) await pendingCopy.get(id);
  if(closingSaves.has(id)) await closingSaves.get(id).catch(() => {});
  const m = metas.get(id); if(!m) throw new Error('Proje bulunamadı');
  const p = new Project(m);
  p.segs = segsFrom(m.segs);
  const known = new Set((m.sources || []).map(x => x[0]));
  // clips whose audio is missing are dropped (none left: no music) (Project.bedFrom)
  const bedFrom = b => { if(!b) return null; const ok = b.clips.filter(c => known.has(c.src)); return ok.length === b.clips.length ? b : bedWithClips(b, ok); };
  // history item: 0.9.0 track ("clips") or a web 0.8.0 bed, which becomes one clip with that state's own voice length
  const snapBed = (o, segs) => bedFrom(isObj(o) && 'clips' in o ? bedFromJson(o) : bedFromLegacy(o, total(segs), p.sr));
  p.undo = (m.undo || []).map(u => { const segs = segsFrom(u[1]); return {label: u[0], segs, bed: snapBed(u[2], segs), kinds: typeof u[3] === 'string' ? u[3] : null}; });
  p.redo = (m.redo || []).map(u => { const segs = segsFrom(u[1]); return {label: u[0], segs, bed: snapBed(u[2], segs), kinds: typeof u[3] === 'string' ? u[3] : null}; });
  p.clipSeq = Math.max(1, jInt(m.clipSeq, 1));
  if('music' in m || 'firstMusic' in m){ p.bed = bedFrom(bedFromJson(m.music)); p.firstBed = bedFrom(bedFromJson(m.firstMusic)); }
  else if('bed' in m || 'firstBed' in m){   // web 0.8.0 project: one bed -> one clip
    p.bed = bedFrom(bedFromLegacy(m.bed, total(p.segs), p.sr));
    p.firstBed = bedFrom(bedFromLegacy(m.firstBed, m.first ? total(segsFrom(m.first)) : 0, p.sr));
  }
  p.bedListen = m.bedListen !== false;
  p.monMusic = isObj(m.mon) ? deep(m.mon) : null;
  if(isObj(m.recSync)) for(const k of Object.keys(m.recSync)) p.recSync[k] = deep(m.recSync[k]);
  p.bumpClipSeq();
  if(m.first){
    const f0 = segsFrom(m.first); const all = [p.segs, ...p.undo.map(u => u.segs), ...p.redo.map(u => u.segs)]; const f = p.first = all.find(l => sameSegs(l, f0)) || f0;
    // bed steps share the voice list (same object); after loading every state with the same content points to first again,
    // so "Orijinale dön" (identity + bed comparison) finds the right step (Project.load)
    if(p.segs !== f && sameSegs(f, p.segs)) p.segs = f;
    for(const u of p.undo) if(u.segs !== f && sameSegs(f, u.segs)) u.segs = f;
    for(const u of p.redo) if(u.segs !== f && sameSegs(f, u.segs)) u.segs = f;
  }
  p.script = m.script || ''; p.cues = m.cues || []; p.marks = m.marks || [];
  p.recSrc = m.recSrc == null ? -1 : m.recSrc; p.recA = m.recA; p.recB = m.recB;
  if(m.noise){ p.noise = Float32Array.from(m.noise); p.noiseA = m.noiseA; p.noiseB = m.noiseB; p.roomDb = m.roomDb; }
  // the index holds each source's length as of the last save (a recording saves every second);
  // audio is read only for the sources the timeline uses, the rest on demand (undo, history)
  for(const [sid, len] of (m.sources || [])){
    const s = new Source(sid); s.len = Math.max(0, len); s.loaded = false; p.sources.set(sid, s);
    if(p.nextSrc <= sid) p.nextSrc = sid + 1;
  }
  const mtSave = await mtAttach(p, m);   // 0.10.0: montage (or old music -> montage)
  await p.ensureResident(f => prog0(f));
  for(const s of p.sources.values()) if(s.loaded){ s.len = Math.min(s.len, s.chunks.length * CH); s.rebuildPeaks(); }
  // a recording that was interrupted (tab closed, crash): keep what reached storage
  if(p.recSrc >= 0){
    const s = p.sources.get(p.recSrc);
    if(s && s.len > 0){
      const a = Math.max(0, Math.min(p.length(), p.recA)), b = Math.max(a, Math.min(p.length(), p.recB));
      p.commit('Kurtarılan kayıt', p.replaced(a, b, [seg(s.id, 0, s.len, 1)]));
    }
    p.recSrc = -1; await p.save();
  }
  if(mtSave) await p.save();
  p.loaded = true;
  return p;
}

// =====================================================================================
// 0.10.0: Montaj sayfası. Port of Montage / MtOps / MontageMix / MtPeaks and the "0.10.0: Montaj sayfası" part of
// Engine (docs/KOPRU-YENI.md "0.10.0"): one montage per project (a copy of the voice at "Müziğe oturt" time + voice and
// music tracks, 0.9.0 clip model), its own undo/redo history, a live voice effect chain (EQ / Dinamik / Sert S / LUFS),
// music EQ, ducking, "Son ses" (loudness target + true-peak limiter). Playback and export read the same mixer, so they
// are identical. The main page is voice only (no music); old web 0.8.0/0.9.x projects with music become a montage.
// Stored in IndexedDB 'kv' under "mt:<project>" (Android: montage.json); the project index has "montage": 1.
// =====================================================================================
let legacyMusic = false;   // test hook only (Android Project.legacyMusic): the 0.9.x main page with music
const MT_VOICE_SRC = 0, MT_MAX_HIST = 100, MT_SAVED_HIST = 50, MT_VGAIN_MIN = -40, MT_VGAIN_MAX = 12;
const mtKv = id => 'mt:' + id;
const MT_LOCKED_MSG = 'Müzik artık Montaj sayfasında';

/** SHA-1 (synchronous; measurement cache keys, like Montage.sha: first 12 bytes in hex) */
function sha1hex(bytes){
  const ml = bytes.length, nb = ((ml + 9 + 63) >> 6) << 6, m = new Uint8Array(nb); m.set(bytes); m[ml] = 0x80;
  const dv = new DataView(m.buffer), bits = ml * 8; dv.setUint32(nb - 4, bits >>> 0); dv.setUint32(nb - 8, Math.floor(bits / 4294967296));
  let h0 = 0x67452301, h1 = 0xEFCDAB89 | 0, h2 = 0x98BADCFE | 0, h3 = 0x10325476, h4 = 0xC3D2E1F0 | 0; const w = new Int32Array(80);
  for(let o = 0; o < nb; o += 64){
    for(let i = 0; i < 16; i++) w[i] = dv.getInt32(o + i * 4);
    for(let i = 16; i < 80; i++){ const x = w[i-3] ^ w[i-8] ^ w[i-14] ^ w[i-16]; w[i] = (x << 1) | (x >>> 31); }
    let a = h0, b = h1, c = h2, d = h3, e = h4;
    for(let i = 0; i < 80; i++){
      let f, k;
      if(i < 20){ f = (b & c) | (~b & d); k = 0x5A827999; } else if(i < 40){ f = b ^ c ^ d; k = 0x6ED9EBA1; }
      else if(i < 60){ f = (b & c) | (b & d) | (c & d); k = 0x8F1BBCDC | 0; } else { f = b ^ c ^ d; k = 0xCA62C1D6 | 0; }
      const t = (((a << 5) | (a >>> 27)) + f + e + k + w[i]) | 0; e = d; d = c; c = (b << 30) | (b >>> 2); b = a; a = t;
    }
    h0 = (h0 + a) | 0; h1 = (h1 + b) | 0; h2 = (h2 + c) | 0; h3 = (h3 + d) | 0; h4 = (h4 + e) | 0;
  }
  return [h0, h1, h2, h3, h4].map(v => (v >>> 0).toString(16).padStart(8, '0')).join('');
}
const mtSha = s => sha1hex(new TextEncoder().encode(s)).slice(0, 24);
/** canonical JSON (sorted keys): content keys must not depend on key order */
function canon(v){
  if(Array.isArray(v)) return '[' + v.map(canon).join(',') + ']';
  if(isObj(v)) return '{' + Object.keys(v).sort().filter(k => v[k] !== undefined).map(k => J(k) + ':' + canon(v[k])).join(',') + '}';
  return v === undefined ? 'null' : J(v);
}
const deep = v => v == null ? v : JSON.parse(J(v));
/** Project.segsHash: content key of a segment list (String.hashCode of the list text + its length) */
const segsHashCache = new WeakMap();
function segsHash(l){
  let h = segsHashCache.get(l); if(h) return h;
  let s = '[';
  for(let i = 0; i < l.length; i++){ const g = l[i]; if(i) s += ','; s += g.src + ',' + g.start + ',' + g.len + ',' + (g.gain === 1 ? '1' : String(g.gain)); }
  s += ']';
  let x = 0; for(let i = 0; i < s.length; i++) x = (Math.imul(31, x) + s.charCodeAt(i)) | 0;
  h = (x >>> 0).toString(16) + ':' + s.length; segsHashCache.set(l, h); return h;
}
/** voice clip: src 0 = the voice copy (snap), no loop */
const mtVClip = (id, snapLen, srcStart, pos, len, g, fi, fo) => makeClip(id, MT_VOICE_SRC, 'Ses', snapLen, srcStart, pos, len, false, g, fi, fo);
const mtVClipJson = c => ({id:c.id, srcStart:c.srcStart, len:c.len, pos:c.pos, gainDb:c.gainDb, fadeIn:c.fadeIn, fadeOut:c.fadeOut});
const mtEnd = cs => cs.length ? clipEnd(cs[cs.length - 1]) : 0;

/** montage state (Montage.St); treated as immutable once committed (copy() to change) */
class MtSt {
  constructor(){
    this.snap = []; this.snapKey = ''; this.snapLen = 0; this.voice = []; this.music = [];
    this.vLock = false; this.vMute = false; this.vSolo = false; this.vGain = 0;
    this.mLock = false; this.mMute = false; this.mSolo = false; this.mGain = BED_GAIN_DEF;
    this.fx = []; this.eq = {on:false, bands:[]};
    this.duckOn = true; this.duckAmt = -10; this.duckThr = -40; this.duckAtk = 80; this.duckRel = 600; this.duckLook = 120;
    this.masterOn = false; this.mLufs = -16; this.mTp = -1; this._key = null;
  }
  copy(){ const c = new MtSt(); Object.assign(c, this); c._key = null; return c; }
  voiceEnd(){ return mtEnd(this.voice); }
  musicEnd(){ return mtEnd(this.music); }
  len(){ return Math.max(this.voiceEnd(), this.musicEnd()); }
  musicBed(){ return makeBed(this.mGain, this.duckOn, this.duckAmt, this.duckThr, this.duckAtk, this.duckRel, this.duckLook, this.music); }
  eqActive(){ const e = this.eq; return isObj(e) && jBool(e.on, false) && Array.isArray(e.bands) && e.bands.length > 0; }
  untouched(){ if(this.voice.length !== 1) return false; const c = this.voice[0]; return c.pos === 0 && c.srcStart === 0 && c.len === this.snapLen && c.gainDb === 0 && c.fadeIn === 0 && c.fadeOut === 0; }
  voiceAudible(){ return !this.vMute && (!(this.vSolo || this.mSolo) || this.vSolo); }
  musicAudible(){ return !this.mMute && (!(this.vSolo || this.mSolo) || this.mSolo); }
  duckJson(){ return {on:this.duckOn, amountDb:this.duckAmt, thrDb:this.duckThr, atk:this.duckAtk, rel:this.duckRel, look:this.duckLook}; }
  setDuck(d){
    this.duckOn = jBool(d.on, this.duckOn);
    this.duckAmt = bclamp(jNum(d.amountDb, this.duckAmt), -40, 0, -10); this.duckThr = bclamp(jNum(d.thrDb, this.duckThr), -80, 0, -40);
    this.duckAtk = bclamp(jNum(d.atk, this.duckAtk), 1, 2000, 80); this.duckRel = bclamp(jNum(d.rel, this.duckRel), 10, 5000, 600);
    this.duckLook = bclamp(jNum(d.look, this.duckLook), 0, 500, 120);
  }
  /** stored form (montage document); the content key is its canonical text */
  toJson(){
    return {snap:this.snapKey, snapLen:this.snapLen,
      voice:{lock:this.vLock, mute:this.vMute, solo:this.vSolo, gainDb:this.vGain, fx:deep(this.fx), clips:this.voice.map(mtVClipJson)},
      music:{lock:this.mLock, mute:this.mMute, solo:this.mSolo, gainDb:this.mGain, eq:deep(this.eq), duck:this.duckJson(), clips:this.music.map(clipJson)},
      master:{on:this.masterOn, lufs:this.mLufs, tp:this.mTp}};
  }
  key(){ if(this._key == null) this._key = canon(this.toJson()); return this._key; }
  static fromJson(o, snaps){
    if(!isObj(o)) return null;
    const s = new MtSt(); s.snapKey = jStr(o.snap, '');
    const sg = snaps.get(s.snapKey); if(!sg) return null;
    s.snap = sg; s.snapLen = total(sg);
    const v = isObj(o.voice) ? o.voice : null, m = isObj(o.music) ? o.music : null, ms = isObj(o.master) ? o.master : null;
    if(v){
      s.vLock = jBool(v.lock, false); s.vMute = jBool(v.mute, false); s.vSolo = jBool(v.solo, false);
      s.vGain = bclamp(jNum(v.gainDb, 0), MT_VGAIN_MIN, MT_VGAIN_MAX, 0);
      s.fx = Array.isArray(v.fx) ? deep(v.fx) : [];
      const cs = [];
      for(const c of (Array.isArray(v.clips) ? v.clips : [])) if(isObj(c) && jInt(c.len, 0) > 0)
        cs.push(mtVClip(jInt(c.id, 0), s.snapLen, jInt(c.srcStart, 0), jInt(c.pos, 0), jInt(c.len, 0), jNum(c.gainDb, 0), jNum(c.fadeIn, 0), jNum(c.fadeOut, 0)));
      s.voice = MtSt.sane(cs, true);
    }
    if(m){
      s.mLock = jBool(m.lock, false); s.mMute = jBool(m.mute, false); s.mSolo = jBool(m.solo, false);
      s.mGain = bclamp(jNum(m.gainDb, BED_GAIN_DEF), BED_GAIN_MIN, BED_GAIN_MAX, BED_GAIN_DEF);
      if(isObj(m.eq)) s.eq = deep(m.eq);
      if(isObj(m.duck)) s.setDuck(m.duck);
      const cs = []; for(const x of (Array.isArray(m.clips) ? m.clips : [])){ const c = clipFromJson(x); if(c) cs.push(c); }
      s.music = MtSt.sane(cs, false);
    }
    if(ms){ s.masterOn = jBool(ms.on, false); s.mLufs = bclamp(jNum(ms.lufs, -16), -40, -5, -16); s.mTp = bclamp(jNum(ms.tp, -1), -9, 0, -1); }
    return s;
  }
  /** sorted, no overlap (a damaged file loses the overlapping clip); a voice clip lies inside the copy */
  static sane(cs, voice){
    cs.sort((x, y) => x.pos - y.pos);
    const ok = []; let end = 0;
    for(const c of cs){
      if(c.pos < end || c.len <= 0) continue;
      if(voice && (c.srcStart < 0 || c.srcStart + c.len > c.srcLen)) continue;
      ok.push(c); end = clipEnd(c);
    }
    return ok;
  }
}

class Montage {
  constructor(p){ this.p = p; this.cur = null; this.undo = []; this.redo = []; this.seq = 1; this.meas = new Map(); this.dirty = false; this.edls = new Map(); }
  nextId(){ return this.seq++; }
  /** a copy of the voice as it is now: voice track one clip (pos 0, whole), no music */
  static create(p){
    const m = new Montage(p), s = new MtSt();
    s.snap = p.segs; s.snapKey = segsHash(p.segs); s.snapLen = total(p.segs);
    if(s.snapLen > 0) s.voice = [mtVClip(m.nextId(), s.snapLen, 0, 0, s.snapLen, 0, 0, 0)];
    m.cur = s; m.dirty = true; return m;
  }
  /** old (0.8.0/0.9.x) project with music: voice copy = the project's voice now, music track = the old clips as they are */
  static fromLegacy(p, bed){
    const m = new Montage(p); m.seq = Math.max(p.clipSeq, bedMaxId(bed) + 1);
    const s = new MtSt(); s.snap = p.segs; s.snapKey = segsHash(p.segs); s.snapLen = total(p.segs);
    if(s.snapLen > 0) s.voice = [mtVClip(m.nextId(), s.snapLen, 0, 0, s.snapLen, 0, 0, 0)];
    s.music = bed.clips.slice(); s.mGain = bed.gainDb; s.duckOn = bed.duckOn; s.duckAmt = bed.duckAmountDb; s.duckThr = bed.duckThrDb;
    s.duckAtk = bed.duckAtkMs; s.duckRel = bed.duckRelMs; s.duckLook = bed.duckLookMs;
    m.cur = s; m.dirty = true; return m;
  }
  commit(label, n){
    if(n.key() === this.cur.key()) return false;
    this.undo.push({label, st: this.cur}); while(this.undo.length > MT_MAX_HIST) this.undo.shift();
    this.redo = []; this.cur = n; this.dirty = true; return true;
  }
  undoStep(){ const h = this.undo.pop(); if(!h) return null; this.redo.push({label: h.label, st: this.cur}); this.cur = h.st; this.dirty = true; return h.label; }
  redoStep(){ const h = this.redo.pop(); if(!h) return null; this.undo.push({label: h.label, st: this.cur}); this.cur = h.st; this.dirty = true; return h.label; }
  undoLabel(){ return this.undo.length ? this.undo[this.undo.length - 1].label : ''; }
  redoLabel(){ return this.redo.length ? this.redo[this.redo.length - 1].label : ''; }
  stale(){ return segsHash(this.p.segs) !== this.cur.snapKey; }
  snapEdl(s){
    let e = this.edls.get(s.snapKey);
    if(!e){ if(this.edls.size > 6) this.edls.clear(); e = new Edl(this.p.sources, s.snap, this.p.sr); this.edls.set(s.snapKey, e); }
    return e;
  }
  states(){ return [this.cur, ...this.undo.map(h => h.st), ...this.redo.map(h => h.st)]; }
  /** sources of every state (current, undo, redo): gc keeps them */
  refs(){ const r = new Set(); for(const s of this.states()){ for(const g of s.snap) r.add(g.src); for(const c of s.music) r.add(c.src); } return r; }
  /** sources needed right now (current state) */
  curRefs(){ const r = new Set(); for(const g of this.cur.snap) r.add(g.src); for(const c of this.cur.music) r.add(c.src); return r; }
  /** states whose sources are gone (damaged project) are repaired / dropped (Montage.repair) */
  repair(){
    const p = this.p, segsOk = l => l.every(g => g.src === SIL || p.sources.has(g.src)), ok = s => segsOk(s.snap) && s.music.every(c => p.sources.has(c.src));
    const curBad = !ok(this.cur); let any = curBad;
    const nu = this.undo.filter(h => ok(h.st)), nr = this.redo.filter(h => ok(h.st));
    if(nu.length !== this.undo.length || nr.length !== this.redo.length) any = true;
    this.undo = nu; this.redo = nr;
    if(curBad){
      const n = this.cur.copy();
      if(!segsOk(n.snap)){
        n.snap = p.segs; n.snapKey = segsHash(p.segs); n.snapLen = total(p.segs);
        n.voice = n.snapLen > 0 ? [mtVClip(this.nextId(), n.snapLen, 0, 0, n.snapLen, 0, 0, 0)] : [];
      }
      n.music = n.music.filter(c => { const s = p.sources.get(c.src); return s && s.len > 0; });
      this.cur = n; this.undo = []; this.redo = [];
    }
    if(any) this.dirty = true;
    return any;
  }
  // ---- measurement cache (LinkedHashMap in access order, at most 24)
  measGet(k){ const v = this.meas.get(k); if(v !== undefined){ this.meas.delete(k); this.meas.set(k, v); } return v; }
  measPut(k, v){ this.meas.delete(k); this.meas.set(k, v); while(this.meas.size > 24) this.meas.delete(this.meas.keys().next().value); this.dirty = true; }
  // ---- stored form (Android montage.json fields; segment lists in the web's flat form)
  toDoc(){
    const flat = l => l.flatMap(g => [g.src, g.start, g.len, g.gain]), snaps = {};
    const u = this.undo.slice(-MT_SAVED_HIST), rd = this.redo.slice(-MT_SAVED_HIST);
    snaps[this.cur.snapKey] = flat(this.cur.snap);
    const ua = u.map(h => { snaps[h.st.snapKey] = flat(h.st.snap); return {l: h.label, s: h.st.toJson()}; });
    const ra = rd.map(h => { snaps[h.st.snapKey] = flat(h.st.snap); return {l: h.label, s: h.st.toJson()}; });
    const mo = {}; for(const [k, v] of this.meas) mo[k] = v;
    return {v:1, seq:this.seq, snaps, cur:this.cur.toJson(), undo:ua, redo:ra, meas:mo};
  }
  static load(p, o){
    if(!isObj(o)) return null;
    const snaps = new Map(); if(isObj(o.snaps)) for(const k of Object.keys(o.snaps)) snaps.set(k, segsFrom(o.snaps[k]));
    // a copy with the same content as the main page's list is that very list (memory; Edl cache is by key anyway)
    const mk = segsHash(p.segs); if(snaps.has(mk)) snaps.set(mk, p.segs);
    const m = new Montage(p); m.cur = MtSt.fromJson(o.cur, snaps); if(!m.cur) return null;
    m.seq = Math.max(1, jInt(o.seq, 1));
    for(const h of (Array.isArray(o.undo) ? o.undo : [])){ const s = isObj(h) ? MtSt.fromJson(h.s, snaps) : null; if(s) m.undo.push({label: jStr(h.l, ''), st: s}); }
    for(const h of (Array.isArray(o.redo) ? o.redo : [])){ const s = isObj(h) ? MtSt.fromJson(h.s, snaps) : null; if(s) m.redo.push({label: jStr(h.l, ''), st: s}); }
    if(isObj(o.meas)) for(const k of Object.keys(o.meas)) if(isObj(o.meas[k])) m.meas.set(k, o.meas[k]);
    let mx = 0; for(const s of m.states()){ for(const c of s.voice) mx = Math.max(mx, c.id); for(const c of s.music) mx = Math.max(mx, c.id); }
    m.seq = Math.max(m.seq, mx + 1);
    return m;
  }
  // ---- measured gains (LUFS steps, Son ses); a missing measurement -> ok false
  gains(s){
    const fx = s.fx, sr = this.p.sr, g = {lufs: new Array(fx.length).fill(NaN), lufsInfo: new Array(fx.length).fill(null), ok: true, master: false, masterLin: 1, ceilLin: 1, masterInfo: null};
    for(let k = 0; k < fx.length; k++){
      const st = fx[k];
      if(isObj(st) && jBool(st.on, true) && st.t === 'lufs'){
        const v = this.measGet(mtVoiceKey(s, k, sr));
        if(!v) g.ok = false; else { g.lufs[k] = undb(jNum(v.gainDb, 0)); g.lufsInfo[k] = v; }
      }
    }
    if(s.masterOn){
      const v = this.measGet(mtMasterKey(s, sr));
      if(!v) g.ok = false; else { g.master = true; g.masterInfo = v; g.masterLin = undb(jNum(v.gainDb, 0)); g.ceilLin = jNum(v.ceilLin, 1); }
    }
    return g;
  }
  uiJson(boards){
    const s = this.cur, g = this.gains(s);
    const fx = deep(s.fx);
    for(let k = 0; k < fx.length; k++) if(g.lufsInfo[k]){ const mi = g.lufsInfo[k], x = {gainDb: jNum(mi.gainDb, 0)}; if('from' in mi) x.from = jNum(mi.from, NaN); fx[k].meas = x; }
    const ms = {on:s.masterOn, lufs:s.mLufs, tp:s.mTp};
    if(g.masterInfo){ const mi = g.masterInfo; ms.measured = mi.silent ? {silent:true} : {lufs:jNum(mi.lufs, NaN), tp:jNum(mi.tp, NaN), gainDb:jNum(mi.gainDb, NaN), limited:jBool(mi.limited, false)}; }
    return {len:s.len(), sr:this.p.sr, voiceLen:s.snapLen, stale:this.stale(), untouched:s.untouched(),
      canUndo:this.undo.length > 0, canRedo:this.redo.length > 0, undoLabel:this.undoLabel(), redoLabel:this.redoLabel(),
      clip: boards || {voice:0, music:0}, fresh:g.ok,
      tracks:{voice:{lock:s.vLock, mute:s.vMute, solo:s.vSolo, gainDb:s.vGain, end:s.voiceEnd(), fx, clips:s.voice.map(mtVClipJson)},
        music:{lock:s.mLock, mute:s.mMute, solo:s.mSolo, gainDb:s.mGain, end:s.musicEnd(), eq:deep(s.eq), duck:s.duckJson(), clips:s.music.map(clipJson)}},
      master:ms};
  }
}
/** content of the voice track up to step k (copy + voice clips + steps [0..k]) */
function mtVoiceKey(s, k, sr){
  let b = 'v1|' + sr + '|' + s.snapKey + '|';
  for(const c of s.voice) b += canon(mtVClipJson(c));
  const fx = s.fx;
  for(let i = 0; i <= k && i < fx.length; i++){ const st = fx[i]; if(isObj(st) && jBool(st.on, true)) b += '|' + i + ':' + canon(st); }
  return mtSha(b);
}
/** the mix before Son ses (no Lock/Mute/Solo) + the Son ses settings */
function mtMasterKey(s, sr){ const c = s.copy(); c.vLock = c.vMute = c.vSolo = false; c.mLock = c.mMute = c.mSolo = false; c.masterOn = true; return mtSha('m1|' + sr + '|' + c.key()); }

// ---- MtOps: clip operations on one track (pure; errors thrown as BedErr, Turkish)
const MtOps = {
  box: cs => cs.length ? bedFresh(cs) : null,
  unbox: b => b ? b.clips.slice() : [],
  /** BedOps messages are written for music; the voice track says "Ses …" */
  msg: (m, voice) => !voice || m == null ? m : m.split('Panodaki müziğin dosyası').join('Panodaki ses').split('Müzik').join('Ses').split('müzik').join('ses'),
  index(cs, id){ for(let i = 0; i < cs.length; i++) if(cs[i].id === id) return i; return -1; },
  ids(j){
    if(Array.isArray(j.clips)) return j.clips.map(v => jInt(v, 0));
    const id = jInt(j.clip, 0); return id > 0 ? [id] : [];
  },
  need(cs, ids, voice){
    if(!ids.length) throw bErr(voice ? 'Ses parçası seçili değil' : 'Müzik parçası seçili değil');
    for(const id of ids) if(MtOps.index(cs, id) < 0) throw bErr(voice ? 'Ses parçası bulunamadı' : 'Müzik parçası bulunamadı');
  },
  res: cs => ({cs, changed: true, ids: [], extra: {}}),
  wrap(fn, voice){ try { return fn(); } catch(e){ if(e instanceof BedErr) throw bErr(MtOps.msg(e.message, voice)); throw e; } },
  split(cs, ids, at, sr, gen, voice){
    const targets = [];
    if(!ids.length){
      for(const c of cs) if(c.pos < at && at < clipEnd(c)) targets.push(c.id);
      if(!targets.length) throw bErr(voice ? 'İmleçte ses parçası yok' : 'İmleçte müzik parçası yok');
    } else {
      MtOps.need(cs, ids, voice);
      for(const id of ids){ const c = cs[MtOps.index(cs, id)]; if(c.pos < at && at < clipEnd(c)) targets.push(id); }
      if(!targets.length) throw bErr('İmleç seçili parçanın içinde değil');
    }
    let b = MtOps.box(cs); const res = MtOps.res(cs);
    MtOps.wrap(() => { for(const id of targets){ const r = BedOps.split(b, id, at, sr, gen); b = r.bed; res.ids.push(...r.ids); } }, voice);
    res.cs = MtOps.unbox(b); return res;
  },
  deleteClips(cs, ids, voice){
    MtOps.need(cs, ids, voice); const del = new Set(ids);
    const res = MtOps.res(cs.filter(c => !del.has(c.id))); res.ids.push(...ids); return res;
  },
  deleteRange(cs, a, e, sr, gen, voice){
    return MtOps.wrap(() => { const r = BedOps.deleteRange(MtOps.box(cs), a, e, sr, gen), res = MtOps.res(MtOps.unbox(r.bed)); res.ids.push(...r.ids); return res; }, voice);
  },
  copyClips(cs, ids, voice){
    MtOps.need(cs, ids, voice); const sel = new Set(ids), ps = cs.filter(c => sel.has(c.id)), p0 = ps[0].pos;
    const out = ps.map(c => clipAt(c, c.pos - p0, c.len, c.srcStart, c.fadeIn, c.fadeOut, 0));
    return {clips: out, span: clipEnd(out[out.length - 1])};
  },
  copyRange(cs, a, e, sr, voice){ return MtOps.wrap(() => BedOps.copyRange(MtOps.box(cs), a, e, sr), voice); },
  paste(cs, bd, at, sr, gen, voice){
    return MtOps.wrap(() => { const r = BedOps.paste(MtOps.box(cs), bd, at, sr, gen), res = MtOps.res(MtOps.unbox(r.bed)); res.ids.push(...r.ids); res.extra.shrunk = !!r.extra.shrunk; return res; }, voice);
  },
  /** the selected clips move together by delta; a clip outside the group stops the whole group (no jumping), not left of 0.
   *  ripple (0.10.3): every clip after the first selected one joins the group; a clamp gives extra.reason */
  move(cs, ids, delta, voice, ripple){
    MtOps.need(cs, ids, voice); const sel = new Set(ids);
    if(ripple){ const first = cs.findIndex(c => sel.has(c.id)); if(first >= 0) for(let i = first + 1; i < cs.length; i++) sel.add(cs[i].id); }
    let maxR = BED_INF, maxL = BED_INF, maxL0 = BED_INF;
    for(let i = 0; i < cs.length; i++){
      const g = cs[i]; if(!sel.has(g.id)) continue;
      maxL0 = Math.min(maxL0, g.pos);
      for(let k = i + 1; k < cs.length; k++) if(!sel.has(cs[k].id)){ maxR = Math.min(maxR, cs[k].pos - clipEnd(g)); break; }
      for(let k = i - 1; k >= 0; k--) if(!sel.has(cs[k].id)){ maxL = Math.min(maxL, g.pos - clipEnd(cs[k])); break; }
    }
    const lim = Math.min(maxL, maxL0);
    const d = Math.max(-Math.max(0, lim), Math.min(Math.max(0, maxR), delta)) + 0;
    const res = MtOps.res(cs); res.ids.push(...ids); res.extra.delta = d;
    if(ripple) res.extra.ripple = true;
    if(d !== delta) res.extra.reason = delta > 0 ? 'Sağdaki parçaya değiyor' : maxL < maxL0 ? 'Soldaki parçaya değiyor' : 'Başlangıçtan öteye gidemez';
    if(d === 0){ res.changed = false; return res; }
    const out = cs.map(c => sel.has(c.id) ? clipAt(c, c.pos + d, c.len, c.srcStart, c.fadeIn, c.fadeOut, c.id) : c);
    out.sort((x, y) => x.pos - y.pos); res.cs = out; return res;
  },
  trim(cs, id, edge, to, sr, voice){
    if(MtOps.index(cs, id) < 0) throw bErr(voice ? 'Ses parçası bulunamadı' : 'Müzik parçası bulunamadı');
    return MtOps.wrap(() => { const r = BedOps.trim(MtOps.box(cs), id, edge, to, sr), res = MtOps.res(MtOps.unbox(r.bed)); res.changed = r.changed; res.ids.push(id); return res; }, voice);
  },
  clipSet(cs, ids, j, sr, voice){
    MtOps.need(cs, ids, voice);
    // org.json: put(NaN) throws inside the try, so the remaining keys are not taken
    const q = {}; let okq = true;
    for(const k of ['gainDb', 'fadeIn', 'fadeOut']) if(okq && k in j){ const v = jNum(j[k], NaN); if(!isFinite(v)){ okq = false; break; } q[k] = v; }
    if(okq && !voice && 'loop' in j) q.loop = jBool(j.loop, false);
    let b = MtOps.box(cs), any = false; const res = MtOps.res(cs);
    MtOps.wrap(() => { for(const id of ids){ const r = BedOps.clip(b, id, q, sr); if(r.changed){ b = r.bed; any = true; } res.ids.push(id); } }, voice);
    res.cs = MtOps.unbox(b); res.changed = any; return res;
  },
  /** music file: on an empty track at `at`, loop on, len = (voice end − at) or the file, fades 1 s / 2 s; else BedOps.add */
  add(cs, src, name, srcLen, at, voiceEnd, sr, gen){
    at = Math.max(0, at);
    if(!cs.length){
      const len = voiceEnd > at ? voiceEnd - at : srcLen;
      const c = makeClip(gen(), src, name, srcLen, 0, at, len, true, 0, 1, 2), res = MtOps.res([c]); res.ids.push(c.id); return res;
    }
    const r = BedOps.add(MtOps.box(cs), src, name, srcLen, at, sr, gen), res = MtOps.res(MtOps.unbox(r.bed)); res.ids.push(...r.ids);
    res.extra.shrunk = !!r.extra.shrunk; return res;
  },
  /** 10 ms frame RMS (dBFS) of the clip's raw voice */
  frames(snap, c, sr){
    const hop = Math.max(1, jround(0.01 * sr)), nf = Math.trunc(c.len / hop), db = new Float64Array(nf), buf = new Float32Array(hop * 100);
    for(let f0 = 0; f0 < nf; f0 += 100){
      const nfc = Math.min(100, nf - f0);
      snap.read(c.srcStart + f0 * hop, buf, 0, nfc * hop);
      for(let f = 0; f < nfc; f++){ let s = 0; for(let i = f * hop; i < (f + 1) * hop; i++) s += buf[i] * buf[i]; db[f0 + f] = 10 * Math.log10(s / hop + 1e-20); }
    }
    return db;
  },
  pct: (a, q) => a.length ? a[Math.min(a.length - 1, Math.max(0, jround(q * (a.length - 1))))] : -200,
  autoThresh(all){
    const a = [], act = [];
    for(const d of all) for(const v of d){ a.push(v); if(v > -60) act.push(v); }
    if(!act.length) return NaN;
    a.sort((x, y) => x - y); act.sort((x, y) => x - y);
    const speech = MtOps.pct(act, 0.75), noise = MtOps.pct(a, 0.10);
    let t = Math.max(speech - 20, noise + 6); t = Math.min(t, speech - 6);
    return Math.max(-70, Math.min(-20, t));
  },
  /** 0.10.3: every sentence clip covers its voiced part + ~80 ms pad each side (≤ half the silence); the silence between
   *  sentences stays OUTSIDE the clips (a real gap); the source is unchanged, so extending an edge brings it back.
   *  Edge silences ≥ minSilMs are trimmed the same way; a piece < 50 ms merges with its neighbour. ids: the new pieces */
  sentences(cs, ids, snap, threshDb, minSilMs, sr, gen){
    let targets;
    if(!ids.length) targets = cs.slice();
    else { MtOps.need(cs, ids, true); targets = ids.map(id => cs[MtOps.index(cs, id)]); }
    if(!targets.length) throw bErr('Ses izinde parça yok');
    const fr = targets.map(c => MtOps.frames(snap, c, sr));
    const thr = isFinite(threshDb) ? Math.max(-100, Math.min(0, threshDb)) : MtOps.autoThresh(fr);
    const hop = Math.max(1, jround(0.01 * sr)), minF = Math.max(1, jround(Math.max(50, minSilMs) / 1000 / 0.01)), m = bMinLen(sr);
    const pad = jround(0.08 * sr), tix = new Map(), plan = [];
    let splits = 0, any = false;
    for(let t = 0; t < targets.length; t++){
      const c = targets[t], d = fr[t]; tix.set(c.id, t);
      let segs = [];
      if(thr === thr){
        let s0 = 0, voiced = false, i = 0;
        while(i < d.length){
          if(d[i] >= thr){ voiced = true; i++; continue; }
          let j = i; while(j < d.length && d[j] < thr) j++;
          if(j - i >= minF){
            const a0 = i * hop, a1 = j * hop;
            if(i === 0 && j === d.length){ s0 = -1; break; }
            else if(i === 0) s0 = Math.max(0, a1 - pad);
            else if(j === d.length){ segs.push([s0, Math.min(c.len, a0 + pad)]); s0 = -2; break; }
            else { const p = Math.min(pad, Math.floor((a1 - a0) / 2)); segs.push([s0, a0 + p]); s0 = a1 - p; }
          }
          i = j;
        }
        if(s0 === -1 || !voiced) segs = [];
        else if(s0 >= 0) segs.push([s0, c.len]);
      }
      let merged = true;
      while(merged && segs.length > 1){
        merged = false;
        for(let k = 0; k < segs.length; k++){
          const g = segs[k];
          if(g[1] - g[0] < m){
            const o = k + 1 < segs.length ? k + 1 : k - 1, h = segs[o];
            segs[Math.min(k, o)] = [Math.min(g[0], h[0]), Math.max(g[1], h[1])]; segs.splice(Math.max(k, o), 1);
            merged = true; break;
          }
        }
      }
      if(segs.length === 1 && segs[0][1] - segs[0][0] < m) segs = [];
      const same = !segs.length || (segs.length === 1 && segs[0][0] === 0 && segs[0][1] === c.len);
      if(same) plan.push(null); else { any = true; splits += segs.length - 1; plan.push(segs); }
    }
    const res = MtOps.res(cs); res.extra.splits = splits; res.extra.threshDb = thr === thr ? jround(thr * 10) / 10 : null;
    if(!any){ res.changed = false; return res; }
    const out = [];
    for(const c of cs){
      const t = tix.get(c.id), f = t !== undefined ? plan[t] : null;
      if(!f){ out.push(c); continue; }
      const n = f.length;
      for(let k = 0; k < n; k++){
        const [s0, e0] = f[k], fi = k === 0 && s0 === 0 ? c.fadeIn : 0, fo = k === n - 1 && e0 === c.len ? c.fadeOut : 0;
        const nid = k === 0 ? c.id : gen();
        out.push(clipAt(c, c.pos + s0, e0 - s0, c.srcStart + s0, fi, fo, nid));
        if(k > 0) res.ids.push(nid);
      }
    }
    res.cs = out; return res;
  },
  check: cs => cs.length ? BedOps.check(bedFresh(cs)) : null,
};

// ---- MontageMix: the montage mixer (playback, measurement, export read the same one)
const MM_MIX = 0, MM_VOICE = 1, MM_MUSIC = 2, MM_CAP = 1 << 16, MM_CH = 4096;
/** voice lane: the source is the voice copy's reader */
class VLane extends Lane {
  constructor(c, rd, sr, mL, mR){ super(c, null, sr, mL, mR); this.rd = rd; }
  read(p, out, off, n){ this.rd.read(this.c.srcStart + (p - this.pos), out, off, n); }
}
/** micro fades only on an edge cut from inside the copy (not the copy's start/end, not a seamless split) */
function mtVoiceLanes(cs, snap, sr){
  const l = [];
  for(let i = 0; i < cs.length; i++){
    const c = cs[i];
    const mL = !(i > 0 && bedSmooth(cs[i - 1], c, sr)) && c.srcStart !== 0;
    const mR = !(i + 1 < cs.length && bedSmooth(c, cs[i + 1], sr)) && c.srcStart + c.len !== c.srcLen;
    l.push(new VLane(c, snap, sr, mL, mR));
  }
  return l;
}
/** streaming EQ / Dinamik / Sert S step (Engine.streamProc: the same core objects as the main page tools) */
function mtStreamProc(st, sr){
  const t = st.t;
  if(t === 'eq') return new D.FxNative('eq', sr, {bands: flatBands(st.bands)});
  if(t === 'comp') return new D.FxNative('comp', sr, compParams(st));
  return new D.FxNative('deess', sr, deessParams(st));
}
class MontageMix {
  /** fxLimit: only the first fxLimit voice steps (measurement; −1 = all); g: measured gains; master: Son ses (MIX only);
   *  allAudible: Mute/Solo ignored (measurement, track exports) */
  constructor(st, srcs, snap, sr, mode, fxLimit, g, master, allAudible){
    this.st = st; this.sr = sr; this.mode = mode; this.len = st.len();
    this.vAud = allAudible || st.voiceAudible(); this.mAud = allAudible || st.musicAudible();
    this.h = bedMicro(sr); this.vl = mtVoiceLanes(st.voice, snap, sr);
    const fx = st.fx, n = fxLimit < 0 ? fx.length : Math.min(fxLimit, fx.length);
    this.steps = []; this.gk = [];
    for(let k = 0; k < n; k++){
      const s = fx[k]; if(!isObj(s) || !jBool(s.on, true)) continue;
      const t = jStr(s.t, '');
      if(t === 'lufs'){ this.steps.push(s); this.gk.push(g && k < g.lufs.length && g.lufs[k] === g.lufs[k] ? g.lufs[k] : 1.0); }
      else if(t === 'eq' || t === 'comp' || t === 'deess'){ this.steps.push(s); this.gk.push(NaN); }
    }
    this.vgOn = fxLimit < 0 && st.vGain !== 0;   // measurement: the track gain comes after the LUFS step
    this.vg = axExp(st.vGain * LN10_20);
    this.bed = st.musicBed(); this.gm = bedGainLin(this.bed);
    this.musicOn = st.music.length > 0 && mode !== MM_VOICE;
    this.ml = bedLanes(this.bed, srcs, sr);
    let eb = null; if(st.eqActive()){ try { eb = flatBands(st.eq.bands); } catch(e){ eb = null; } }
    this.eqBands = eb;
    let lk = 0; if(this.musicOn && st.duckOn){ const d = this.newDuck(); lk = d.lookahead(); d.free(); }
    this.look = lk;
    this.useMaster = !!(master && mode === MM_MIX && g && g.master);
    this.mGain = this.useMaster ? g.masterLin : 1; this.mCeil = this.useMaster ? g.ceilLin : 1;
    this.la = Math.max(8, Math.floor(sr * 0.0015 + 0.5));
    this.warm = Math.max(2 * sr, jround(8.0 * st.duckRel * sr / 1000.0)) + this.look + this.la;
    const C = MM_CH;
    this.vb = new Float32Array(this.look + C); this.oq = new Float32Array(2 * C + this.la + 8); this.oqN = 0;
    this.raw = new Float32Array(C); this.tmp = new Float32Array(C); this.gbuf = new Float32Array(C); this.dbuf = new Float32Array(C);
    this.zero = new Float32Array(C); this.pm = new Float32Array(C); this.lo = new Float32Array(C); this.env = new Float64Array(C);
    this.scratch = new Float32Array(C); this.ring = new Float32Array(MM_CAP);
    this.validLo = Infinity; this.next = -Infinity; this.procs = null; this.eq = null; this.duck = null; this.lim = null;
    this.vPos = 0; this.qPos = 0;
  }
  newDuck(){ const s = this.st; return new D.DuckNative(this.sr, s.duckAmt, s.duckThr, s.duckAtk, s.duckRel, s.duckLook); }
  get total(){ return this.len; }
  length(){ return this.len; }
  free(){
    if(this.procs) for(const p of this.procs) if(p) p.free();
    this.procs = null;
    if(this.eq) this.eq.free(); this.eq = null;
    if(this.duck) this.duck.free(); this.duck = null;
    if(this.lim) this.lim.free(); this.lim = null;
    this.validLo = Infinity;
  }
  /** all state rebuilt from scratch at s */
  restart(s){
    this.free();
    this.procs = this.steps.map((st, k) => this.gk[k] !== this.gk[k] ? mtStreamProc(st, this.sr) : null);
    if(this.musicOn && this.eqBands) this.eq = new D.FxNative('eq', this.sr, {bands: this.eqBands});
    if(this.musicOn && this.st.duckOn) this.duck = this.newDuck();
    if(this.useMaster) this.lim = new D.LimiterNative(this.sr, this.mGain, this.mCeil);
    this.oqN = 0; this.vPos = s; this.qPos = s;
    // vb[0, look) = pv[s, s + look); the ducker is fed with them (its output belongs to s − look .. s − 1, dropped)
    for(let k = 0; k < this.look; k += MM_CH){
      const m = Math.min(MM_CH, this.look - k);
      this.voice(this.vb, k, m);
      if(this.duck) this.duck.gain(this.vb, k, this.dbuf, 0, m);
    }
  }
  /** processed voice pv[vPos, vPos + n) -> out[off..] (n ≤ CH) */
  voice(out, off, n){
    const raw = this.raw, env = this.env;
    readTrack(this.vl, this.h, this.vPos, raw, env, n);
    for(let i = 0; i < n; i++) out[off + i] = raw[i] * env[i];
    for(let k = 0; k < this.steps.length; k++){
      const p = this.procs[k];
      if(p) p.run(out, off, n);
      else { const g = this.gk[k]; for(let i = off; i < off + n; i++) out[i] = out[i] * g; }
    }
    if(this.vgOn){ const g = this.vg; for(let i = off; i < off + n; i++) out[i] = out[i] * g; }
    this.vPos += n;
  }
  /** mix before Son ses [qPos, qPos + n) -> out[off..] (n ≤ CH) */
  mix(out, off, n){
    const needV = this.mode !== MM_MUSIC || !!this.duck;
    if(needV) this.voice(this.vb, this.look, n);
    if(this.mode === MM_VOICE) out.set(this.vb.subarray(0, n), off);
    else {
      const vIn = (this.mode === MM_MIX && this.vAud) ? this.vb : this.zero;
      if(!this.musicOn) out.set(vIn.subarray(0, n), off);
      else {
        const raw = this.raw, env = this.env, gb = this.gbuf;
        readTrack(this.ml, this.h, this.qPos, raw, env, n);
        if(this.duck) this.duck.gain(this.vb, this.look, this.dbuf, 0, n);
        let bs = raw;
        if(this.eq){
          for(let i = 0; i < n; i++) this.tmp[i] = raw[i] * env[i];
          this.eq.run(this.tmp, 0, n); bs = this.tmp;
          if(this.duck) gb.set(this.dbuf.subarray(0, n), 0); else gb.fill(1, 0, n);
        } else if(this.duck){ const d = this.dbuf; for(let i = 0; i < n; i++) gb[i] = d[i] * env[i]; }
        else for(let i = 0; i < n; i++) gb[i] = env[i];
        if(this.mode === MM_MUSIC || this.mAud) D.mixBed(vIn, 0, bs, 0, gb, 0, this.gm, out, off, n);
        else out.set(vIn.subarray(0, n), off);
      }
    }
    if(needV && this.look > 0) this.vb.copyWithin(0, n, n + this.look);
    this.qPos += n;
  }
  /** the next n output samples (n ≤ CH) */
  produce(out, off, n){
    if(!this.useMaster){ this.mix(out, off, n); return; }
    while(this.oqN < n){
      this.mix(this.pm, 0, MM_CH);
      const w = this.lim.push(this.pm, MM_CH, this.lo);
      this.oq.set(this.lo.subarray(0, w), this.oqN); this.oqN += w;
    }
    out.set(this.oq.subarray(0, n), off);
    this.oq.copyWithin(0, n, this.oqN); this.oqN -= n;
  }
  reset(j){
    const s = j - this.warm <= 0 ? 0 : j - this.warm;
    this.restart(s);
    for(let p = s; p < j;){ const m = Math.min(MM_CH, j - p); this.produce(this.scratch, 0, m); p += m; }
    this.next = j; this.validLo = j;
  }
  step(m){
    const j = this.next; this.produce(this.scratch, 0, m);
    const r = bmIdx(j), first = Math.min(m, MM_CAP - r);
    this.ring.set(this.scratch.subarray(0, first), r); if(first < m) this.ring.set(this.scratch.subarray(first, m), 0);
    this.next = j + m;
  }
  read(j, out, off, n){
    if(j < 0){ const z = Math.min(n, -j); out.fill(0, off, off + z); off += z; n -= z; j = 0; }
    let done = 0;
    while(done < n){
      const m = Math.min(n - done, MM_CAP / 2), p = j + done, lo0 = Math.max(this.validLo, this.next - MM_CAP);
      if(this.validLo === Infinity || p < lo0 || p > this.next + this.warm) this.reset(p);
      while(this.next < p + m) this.step(Math.min(MM_CH, p + m - this.next));
      const r = bmIdx(p), first = Math.min(m, MM_CAP - r);
      out.set(this.ring.subarray(r, r + first), off + done); if(first < m) out.set(this.ring.subarray(0, m - first), off + done + first);
      done += m;
    }
  }
}

// ---- MtPeaks: drawing data of a track (clips × fades × micro fades × clip gain × track gain; no fx, EQ, ducking)
const mtTrackGain = (s, voice) => voice ? axExp(s.vGain * LN10_20) : bedGainLin(s.musicBed());
function mtMinmax(x, i0, i1, lo, hi, res, c){
  let mn = 1e9, mx = -1e9;
  for(let p = Math.max(i0, lo), e = Math.min(i1, hi); p < e; p++){ const v = x[p]; if(v < mn) mn = v; if(v > mx) mx = v; }
  if(mn > mx){ mn = 0; mx = 0; }
  res[c * 2] = clip16j(Math.fround(mn * 32767)); res[c * 2 + 1] = clip16j(Math.fround(mx * 32767));
}
function mtPeaksTrack(s, voice, srcs, snap, sr, start, spp, cols){
  const res = new Int16Array(Math.max(0, cols) * 2); if(cols <= 0) return res;
  const ln = voice ? mtVoiceLanes(s.voice, snap, sr) : bedLanes(s.musicBed(), srcs, sr); if(!ln.length) return res;
  const h = bedMicro(sr), g = mtTrackGain(s, voice), end = ln[ln.length - 1].end;
  if(spp * cols <= BM_EXACT_MAX){
    const a = Math.floor(start), len = Math.max(1, Math.min(BM_EXACT_MAX + 2, Math.ceil(cols * spp + start) + 1 - a));
    const x = new Float32Array(len), raw = new Float32Array(4096), env = new Float64Array(4096);
    for(let k = 0; k < len; k += 4096){
      const n = Math.min(4096, len - k), t = a + k;
      if(t + n <= 0 || t >= end) continue;
      const t0 = Math.max(0, t), skip = t0 - t;
      readTrack(ln, h, t0, raw, env, n - skip);
      for(let i = 0; i < n - skip; i++) x[k + skip + i] = raw[i] * env[i] * g;
    }
    for(let c = 0; c < cols; c++){
      const p0 = Math.floor(c * spp + start); let p1 = Math.floor((c + 1) * spp + start); if(p1 <= p0) p1 = p0 + 1;
      mtMinmax(x, p0 - a, p1 - a, Math.max(0, -a), Math.min(len, end - a), res, c);
    }
    return res;
  }
  for(const l of ln){   // approximate: the clip at each column's middle
    const c0 = Math.max(0, Math.ceil((l.pos - start) / spp - 0.5)), c1 = Math.min(cols, Math.ceil((l.end - start) / spp - 0.5));
    if(c1 <= c0) continue;
    const pk = voice ? snap.peaks(l.c.srcStart + (c0 * spp + start - l.pos), spp, c1 - c0) : null;
    for(let c = c0; c < c1; c++){
      const r0 = Math.floor(c * spp + start) - l.pos, r1 = Math.floor((c + 1) * spp + start) - l.pos;
      let lo, hi;
      if(voice){ lo = Math.fround(pk[(c - c0) * 2] / 32767); hi = Math.fround(pk[(c - c0) * 2 + 1] / 32767); }
      else { const mm = laneSrcPeak(l, l.c.srcStart + r0, Math.max(1, r1 - r0)); if(!mm) continue; lo = Math.fround(mm[0] / 32767); hi = Math.fround(mm[1] / 32767); }
      const mid = Math.max(0, Math.min(l.c.len - 1, Math.trunc((r0 + r1) / 2))), f = g * l.env(l.pos + mid, h);
      res[c * 2] = clip16j(Math.fround(lo * f * 32767)); res[c * 2 + 1] = clip16j(Math.fround(hi * f * 32767));
    }
  }
  return res;
}
function mtPeaksClip(s, voice, idx, srcs, snap, sr, from, spp, cols){
  if(!voice) return bedClipPeaksOf(s.musicBed(), idx, srcs, sr, from, spp, cols);
  const res = new Int16Array(Math.max(0, cols) * 2); if(cols <= 0) return res;
  const l = mtVoiceLanes(s.voice, snap, sr)[idx], h = bedMicro(sr), g = mtTrackGain(s, true);
  if(spp * cols <= BM_EXACT_MAX){
    const a = Math.floor(from), len = Math.max(1, Math.min(BM_EXACT_MAX + 2, Math.ceil(cols * spp + from) + 1 - a));
    const x = new Float32Array(len); snap.read(l.c.srcStart + a, x, 0, len);
    for(let k = 0; k < len; k++){ const r = a + k, e = r >= 0 && r < l.c.len ? l.env(l.pos + r, h) : l.cg; x[k] = x[k] * g * e; }
    for(let c = 0; c < cols; c++){
      const p0 = Math.floor(c * spp + from); let p1 = Math.floor((c + 1) * spp + from); if(p1 <= p0) p1 = p0 + 1;
      mtMinmax(x, p0 - a, p1 - a, 0, len, res, c);
    }
    return res;
  }
  const pk = snap.peaks(l.c.srcStart + from, spp, cols);
  for(let c = 0; c < cols; c++){
    const mid = Math.floor((c + 0.5) * spp + from), f = g * (mid >= 0 && mid < l.c.len ? l.env(l.pos + mid, h) : l.cg);
    res[c * 2] = clip16j(Math.fround(pk[c * 2] * f)); res[c * 2 + 1] = clip16j(Math.fround(pk[c * 2 + 1] * f));
  }
  return res;
}

// ---- engine side (Engine "0.10.0: Montaj sayfası")
let mtBoardV = null, mtBoardM = null, mtBoardProject = null, mtBoardSnap = null;
const mtBoards = p => { const mine = p.id === mtBoardProject; return {voice: mine && mtBoardV ? mtBoardV.span : 0, music: mine && mtBoardM ? mtBoardM.span : 0}; };
const mtJson = p => p.montage ? p.montage.uiJson(mtBoards(p)) : null;
function mtDone(p, o){ o = o || {}; o.ok = true; o.mt = mtJson(p); p.saveSoon(); return J(o); }
const mtPlaying = () => !!player && player.e instanceof MontageMix;
const mtLockedErr = voice => J({ok:false, locked: voice ? 'voice' : 'music', error: voice ? 'Ses izi kilitli' : 'Müzik izi kilitli', reason: 'İz kilitli'});
/** voice effect chain: only eq/comp/deess/lufs; the others are dropped */
function mtFxChain(inp, dropped){
  const out = [];
  for(const st of (Array.isArray(inp) ? inp : [])){
    if(!isObj(st)) continue;
    const t = jStr(st.t, '');
    if(!(t === 'eq' || t === 'comp' || t === 'deess' || t === 'lufs')){ dropped.push(t); continue; }
    const c = deep(st); delete c.meas; c.on = jBool(st.on, true);
    if(t === 'eq') flatBands(c.bands);
    if(t === 'lufs') c.target = bclamp(jNum(c.target, -16), -40, -5, -16);
    out.push(c);
  }
  return out;
}
/** the voice copy follows the main page's voice now. keep: clips stay; each clip's start is mapped to the same recording
 *  place in the new voice (else the same time position); cut to fit, < 50 ms dropped. reset: one clip (pos 0, whole). */
function mtVoiceUpdate(p, m, s, keep){
  const n = s.copy(); n.snap = p.segs; n.snapKey = segsHash(p.segs); n.snapLen = total(p.segs);
  const L = n.snapLen, mn = bMinLen(p.sr), out = [];
  if(!keep){ if(L > 0) out.push(mtVClip(s.voice.length ? s.voice[0].id : m.nextId(), L, 0, 0, L, 0, 0, 0)); }
  else {
    const oldE = new Edl(p.sources, s.snap, p.sr), newE = new Edl(p.sources, n.snap, p.sr);
    let prevEnd = 0;
    for(let i = 0; i < s.voice.length; i++){
      const c = s.voice[i];
      let q = mtMapPos(oldE, newE, c.srcStart); if(q < 0) q = c.srcStart;
      let len = Math.min(c.len, L - q);
      const pos = Math.max(c.pos, prevEnd);
      if(pos > c.pos){ const cut = pos - c.pos; q += cut; len -= cut; }
      if(i + 1 < s.voice.length) len = Math.min(len, s.voice[i + 1].pos - pos);
      if(q < 0 || len < mn) continue;
      out.push(mtVClip(c.id, L, q, pos, len, c.gainDb, c.fadeIn, c.fadeOut)); prevEnd = pos + len;
    }
  }
  n.voice = MtSt.sane(out, true); return n;
}
function mtMapPos(o, nw, t){
  if(!o.s.length || t < 0 || t >= o.total) return -1;
  const i = o.find(t), sg = o.s[i], sp = sg.start + (t - o.off[i]);
  for(let k = 0; k < nw.s.length; k++){ const g = nw.s[k]; if(g.src === sg.src && sp >= g.start && sp < g.start + g.len) return nw.off[k] + (sp - g.start); }
  return -1;
}
/** missing measurements (LUFS steps in order, then Son ses) into the cache (Engine.mtMeasureRun) */
async function mtMeasureRun(p, m, s, pr){
  const sr = p.sr, snap = m.snapEdl(s), fx = s.fx;
  const needMaster = s.masterOn && m.gains(s).masterInfo == null, share = needMaster ? 0.3 : 1.0;
  for(let k = 0; k < fx.length; k++){
    const st = fx[k]; if(!isObj(st) || !jBool(st.on, true) || st.t !== 'lufs') continue;
    const key = mtVoiceKey(s, k, sr); if(m.meas.has(key)) continue;
    busyLabel = 'Ses izi ölçülüyor…';
    const mm = new MontageMix(s, p.sources, snap, sr, MM_VOICE, k, m.gains(s), false, true);
    let L; try { L = await D.loudness(mm, 0, Math.max(1, s.voiceEnd()), sr, 1, subP(pr, 0, share)); } finally { mm.free(); }
    const target = bclamp(jNum(st.target, -16), -40, -5, -16);
    m.measPut(key, !isFinite(L.integrated) ? {gainDb:0, silent:true} : {from: jround(L.integrated * 100) / 100, gainDb: Math.max(-40, Math.min(40, target - L.integrated))});
  }
  if(!s.masterOn) return;
  const mkey = mtMasterKey(s, sr); if(m.meas.has(mkey)) return;
  busyLabel = 'Son ses ölçülüyor…';
  const n = s.len(); let v;
  if(n <= 0) v = {silent:true, gainDb:0, ceilLin: undb(s.mTp - 0.3)};
  else {
    // the whole mix before Son ses (Mute/Solo ignored) once into memory, then measured like the main page LUFS tool
    const tmp = new FxTmp(0), sink = tmp.sink(), lm = new D.LoudMeter(sr);
    try {
      const mm = new MontageMix(s, p.sources, snap, sr, MM_MIX, -1, m.gains(s), false, true), buf = new Float32Array(32768);
      try {
        for(let q = 0; q < n;){ const k = Math.min(buf.length, n - q); mm.read(q, buf, 0, k); sink(buf, 0, k); lm.push(buf, 0, k); q += k; await pr(share + (1 - share) * 0.4 * q / n); }
      } finally { mm.free(); }
      const L = lm.result(), rd = tmp.reader();
      if(!isFinite(L.integrated)) v = {silent:true, gainDb:0, ceilLin: undb(s.mTp - 0.3)};
      else {
        let gain = s.mLufs - L.integrated, ceilLin = undb(s.mTp - 0.3);
        const lim = L.truePeak + gain > s.mTp - 0.3;
        if(lim){
          const c = {lin: ceilLin};
          gain = await solveLimitedGain(rd, 0, n, sr, s.mLufs, s.mTp, gain, c, subP(pr, share + (1 - share) * 0.4, share + (1 - share) * 0.9));
          ceilLin = await tpSafeCeil(rd, 0, n, sr, undb(gain), s.mTp, c.lin, subP(pr, share + (1 - share) * 0.9, 1));
        }
        v = {lufs: jround(L.integrated * 100) / 100, tp: jround(L.truePeak * 100) / 100, gainDb: gain, ceilLin, limited: lim};
      }
    } finally { tmp.dispose(); }
  }
  m.measPut(mkey, v);
}
function mtReader(p, mode){ const m = p.montage, s = m.cur; return new MontageMix(s, p.sources, m.snapEdl(s), p.sr, mode, -1, m.gains(s), mode === MM_MIX, false); }
function mtStartPlay(p, from, to){
  stopPlay();
  const r = mtReader(p, MM_MIX); let end = r.len;
  const a = Math.max(0, Math.trunc(from)); if(to > 0) end = Math.min(end, Math.trunc(to));
  if(a >= end){ r.free(); return err('Çalınacak ses yok'); }
  const pl = player = new Player(r, p.sr, a, end, playDone); pl.start();
  return J({ok:true});
}
/** music file -> mono source at the project rate (not yet in the project); WAV read as is + the core's resampler
 *  (like Android), other formats the browser decoder at the project rate */
async function decodeMusicFile(p, file, pr){
  const sr = p.sr, info = await wavProbe(file).catch(() => null);
  const tmp = new Source(p.nextSrc++);
  let fileSr;
  if(info){ fileSr = info.sr; await wavRead(file, info, (x, n) => tmp.append(x, 0, n), f => pr(0.7 * f)); }
  else {
    let d; try { d = await decodeFile(file, sr); } catch(e){ throw new Error('Dosya çözülemedi'); }
    fileSr = d.sr; await pr(0.5);
    for(let o = 0; o < d.x.length; o += 1 << 18){ tmp.append(d.x, o, Math.min(1 << 18, d.x.length - o)); await pr(0.5 + 0.2 * o / d.x.length); }
  }
  tmp.finish();
  if(tmp.len <= 0) throw new Error('Dosya çözülemedi');
  let fin = tmp;
  if(fileSr !== sr){
    fin = new Source(p.nextSrc++);
    await D.resampleStream({read: (pos, o, off, n) => tmp.read(pos, o, off, n, 1)}, 0, tmp.len, fileSr, sr, (y, off, k) => fin.append(y, off, k), f => pr(0.7 + 0.3 * f));
    fin.finish(); tmp.chunks = [];
  }
  return fin;
}
/** before the picker opens (Engine.mtImportCheck): error JSON or null */
function mtImportCheck(at){
  const p = cur; if(!p) return err('Proje açık değil');
  const m = p.montage; if(!m) return err('Montaj yok');
  if(busy || rec) return err('Şu an yapılamaz');
  if(m.cur.mLock) return mtLockedErr(false);
  if(!Premium.has('altlik')) return Premium.locked('altlik');
  if(m.cur.music.length > 0 && BedOps.room(MtOps.box(m.cur.music), Math.max(0, at)) < jround(BED_PASTE_MIN_SEC * p.sr)) return err('Burada müzik eklemeye yer yok (en az 0,1 sn boşluk gerekir)');
  return null;
}
/** main page undo steps that changed the voice the montage copied, with the kinds (Engine.warnMatch) */
function mtWarnMatch(op, want){
  if(op.kinds != null) return op.kinds.split(',').some(k => want.has(k));
  const l = op.label || '';
  if(l === 'EQ') return want.has('eq');
  if(l.startsWith('Dinamik')) return want.has('comp');
  if(l.startsWith('Sert S')) return want.has('deess');
  if(l.startsWith('Ses yüksekliği')) return want.has('lufs');
  return l.startsWith('Zincir');
}
/** kinds of the montage-relevant steps of a chain (eq, comp, deess, lufs), comma separated, or null (Engine.stepKinds) */
function stepKinds(steps){
  const k = [];
  for(const st of (steps || [])){ if(!isObj(st) || st.on === false) continue; const t = st.t; if((t === 'eq' || t === 'comp' || t === 'deess' || t === 'lufs') && !k.includes(t)) k.push(t); }
  return k.length ? k.join(',') : null;
}
/** old main page with music -> montage at load (Project.load); returns true if the project must be saved */
async function mtAttach(p, m){
  if(legacyMusic) return false;
  let doc = null;
  try { doc = await tx(['kv'], 'readonly', t => rq(t.objectStore('kv').get(mtKv(p.id)))); } catch(e){ doc = null; }
  let save = false;
  if(doc) p.montage = Montage.load(p, doc);
  if(p.montage){ if(p.montage.repair()) save = true; }
  else if(p.bed){ p.montage = Montage.fromLegacy(p, p.bed); save = true; }   // 0.8.0/0.9.x project with music: music moves to the montage
  if(p.montage){
    // the main page has no music; old history steps keep their labels but no longer carry music (Project.stripMusic)
    if(p.bed || p.firstBed || p.undo.some(u => u.bed) || p.redo.some(u => u.bed)) save = true;
    p.stripMusic();
  }
  return save;
}

// =====================================================================================
// audio context, playback
// =====================================================================================
let actx = null;
function ctx(){
  if(!actx){
    const AC = window.AudioContext || window.webkitAudioContext;
    try { actx = new AC({latencyHint:'interactive', sampleRate: +settings.sr || 48000}); } catch(e){ actx = new AC(); }
  }
  if(actx.state === 'suspended') actx.resume().catch(()=>{});
  return actx;
}
class Player {
  constructor(edl, sr, a, b, onDone, base){ this.e = edl; this.sr = sr; this.a = a; this.b = b; this.onDone = onDone; this.nodes = []; this.next = a; this.stopped = false; this.base = base || 0; this.hist = []; }
  start(){
    const c = ctx(); this.t0 = c.currentTime + 0.06;
    const pump = () => {
      if(this.stopped) return;
      const c = actx;
      while(this.next < this.b && this.t0 + (this.next - this.a) / this.sr < c.currentTime + 1.2){
        const n = Math.min(Math.floor(this.sr / 2), this.b - this.next), f = new Float32Array(n);
        this.e.read(this.next, f, 0, n);
        this.hist.push([this.next, f]); if(this.hist.length > 8) this.hist.shift();
        const buf = c.createBuffer(1, n, this.sr); buf.getChannelData(0).set(f);
        const s = c.createBufferSource(); s.buffer = buf; s.connect(c.destination);
        const when = this.t0 + (this.next - this.a) / this.sr; s.start(Math.max(when, c.currentTime));
        this.nodes.push({s, end: when + n / this.sr}); this.next += n;
      }
      const t = c.currentTime; this.nodes = this.nodes.filter(x => x.end > t - 0.5);
      if(this.next >= this.b && t >= this.t0 + (this.b - this.a) / this.sr){ this.stop(); this.onDone && this.onDone(this); }
    };
    pump(); this.iv = setInterval(pump, 60);
  }
  lat(){ return actx ? (actx.outputLatency || actx.baseLatency || 0) : 0; }
  rel(){ if(!actx) return this.a; return Math.min(this.b, this.a + Math.max(0, actx.currentTime - this.t0 - this.lat()) * this.sr); }
  position(){ return this.rel() + this.base; }
  stop(){ this.stopped = true; clearInterval(this.iv); for(const x of this.nodes){ try { x.s.stop(); } catch(e){} } this.nodes = []; }
}
const mixReader = e => e instanceof BedMix || e instanceof MontageMix;
function stopPlay(){ const p = player; player = null; if(p){ p.stop(); if(mixReader(p.e)) p.e.free(); } }
function setBedListen(on){
  const p = cur; if(!p) return;
  if(p.bedListen !== on){ p.bedListen = on; p.saveSoon(); }
  const pl = player;
  if(pl && pl.e instanceof BedMix && pl.e.listen !== on){ pl.e.listen = on; replayFromHere(); }
}
function playDone(who){ if(player === who){ player = null; if(mixReader(who.e)) who.e.free(); emit('play', {end:true}); } }
/** the bed was switched on/off while playing: the player schedules ~1 s ahead, so restart it where it is now
 *  (Android's player reads the flag sample by sample) */
function replayFromHere(){
  const pl = player; if(!pl || !mixReader(pl.e) || pl.stopped) return;
  const at = Math.max(pl.a, Math.floor(pl.rel())); if(at >= pl.b) return;
  pl.stop(); const np = player = new Player(pl.e, pl.sr, at, pl.b, playDone, pl.base); np.start();
}
/** what the player has produced around pos (relative position), for the level meter */
const histReader = pl => ({read(pos, out, o, n){ out.fill(0, o, o + n); for(const [a, f] of pl.hist){ const s0 = Math.max(pos, a), s1 = Math.min(pos + n, a + f.length); for(let x = s0; x < s1; x++) out[o + x - pos] = f[x - a]; } }});
function levelAt(e, pos){
  const n = 1024, f = new Float32Array(n); e.read(Math.max(0, Math.floor(pos) - n), f, 0, n);
  let pk = 0, s = 0; for(let i = 0; i < n; i++){ const v = Math.abs(f[i]); if(v > pk) pk = v; s += f[i] * f[i]; }
  return [pk, Math.sqrt(s / n)];
}

// =====================================================================================
// recording
// =====================================================================================
// Capture runs on the audio thread: picks the input channel (mix / left / right), collects ~21 ms blocks and posts
// them with their frame number. Messages queue up while the page is busy, so nothing is dropped; a jump in the
// frame counter (should never happen) is reported so the take keeps its timing (filled with silence).
const WORKLET = `class Cap extends AudioWorkletProcessor{
constructor(){super();this.ch='mix';this.b=new Float32Array(2048);this.n=0;this.f0=0;
this.port.onmessage=e=>{if(e.data&&e.data.ch)this.ch=e.data.ch;};}
flush(){if(this.n){const o=this.b.slice(0,this.n);this.port.postMessage({d:o,f:this.f0},[o.buffer]);this.n=0;}}
process(i){const c=i[0];if(!c||!c.length)return true;const L=c[0].length,f=currentFrame;
if(this.n&&(this.f0+this.n!==f||this.n+L>this.b.length))this.flush();if(!this.n)this.f0=f;
const b=this.b,o=this.n,m=c.length,ch=this.ch;
if(m===1||ch==='l'){b.set(c[0],o);}else if(ch==='r'){b.set(c[1],o);}
else{for(let j=0;j<L;j++){let v=0;for(let k=0;k<m;k++)v+=c[k][j];b[o+j]=v/m;}}
this.n+=L;if(this.n>=1024)this.flush();return true;}}
registerProcessor('cap',Cap);`;
const MIC = {stream:null, node:null, srcNode:null, sink:null, granted:false, devs:[], key:''};
let workletReady = null;
function biquadHP(f0, sr){ const w = 2*Math.PI*f0/sr, cs = Math.cos(w), al = Math.sin(w)/(2*Math.SQRT1_2), a0 = 1 + al;
  return {b0:(1+cs)/2/a0, b1:-(1+cs)/a0, b2:(1+cs)/2/a0, a1:-2*cs/a0, a2:(1-al)/a0, x1:0, x2:0, y1:0, y2:0}; }
function bq(f, x){ const y = f.b0*x + f.b1*f.x1 + f.b2*f.x2 - f.a1*f.y1 - f.a2*f.y2; f.x2 = f.x1; f.x1 = x; f.y2 = f.y1; f.y1 = y; return y; }
const supported = (() => { try { return navigator.mediaDevices.getSupportedConstraints() || {}; } catch(e){ return {}; } })();
/** Voice-over capture: no echo cancellation, noise suppression or automatic gain (the browser's voice processing
 *  pumps the room tone and colours the voice). Only the explicit "Ses tanıma" setting turns them on. */
function micConstraints(){
  const proc = settings.src === 'voice', stereo = settings.ch === 'l' || settings.ch === 'r';
  const c = {echoCancellation:proc, noiseSuppression:proc, autoGainControl:proc, channelCount:{ideal: stereo ? 2 : 1}};
  if(supported.voiceIsolation) c.voiceIsolation = proc;
  if(supported.sampleRate) c.sampleRate = {ideal: +settings.sr || 48000};
  if(supported.sampleSize) c.sampleSize = {ideal: 24};
  const d = micDevice(); if(d && d.deviceId) c.deviceId = {exact: d.deviceId};
  return c;
}
/** chosen input: by its id (stable across plugging other devices), else by list position */
function micDevice(){
  if(!(+settings.dev)) return null;
  return (settings.devId && MIC.devs.find(d => d.deviceId === settings.devId)) || MIC.devs[(+settings.dev || 0) - 1] || null;
}
async function refreshDevices(){
  try {
    const l = await navigator.mediaDevices.enumerateDevices();
    MIC.devs = l.filter(d => d.kind === 'audioinput' && d.deviceId !== 'default' && d.deviceId !== 'communications');
    if(+settings.dev && settings.devId){ const i = MIC.devs.findIndex(d => d.deviceId === settings.devId); if(i >= 0 && i + 1 !== +settings.dev){ settings.dev = i + 1; saveSettings(); } }
  } catch(e){}
}
try { navigator.mediaDevices.addEventListener('devicechange', () => { refreshDevices().then(() => emit('devices', {n: MIC.devs.length})); }); } catch(e){}
async function openMic(){
  const key = J(micConstraints());
  if(MIC.stream && MIC.key === key && MIC.stream.getAudioTracks().some(t => t.readyState === 'live')) return;
  closeMic();
  const c = ctx();
  MIC.stream = await navigator.mediaDevices.getUserMedia({audio: micConstraints(), video:false});
  MIC.key = key; MIC.granted = true; refreshDevices();
  MIC.srcNode = c.createMediaStreamSource(MIC.stream);
  if(c.audioWorklet){
    if(!workletReady) workletReady = c.audioWorklet.addModule(URL.createObjectURL(new Blob([WORKLET], {type:'application/javascript'})));
    await workletReady;
    MIC.node = new AudioWorkletNode(c, 'cap', {numberOfInputs:1, numberOfOutputs:1, outputChannelCount:[1]});
    MIC.worklet = true; MIC.node.port.postMessage({ch: settings.ch || 'mix'});
    MIC.node.port.onmessage = e => onMic(e.data.d, e.data.f);
  } else {
    MIC.worklet = false; MIC.node = c.createScriptProcessor(2048, 1, 1);
    MIC.node.onaudioprocess = e => onMic(new Float32Array(e.inputBuffer.getChannelData(0)), Math.round((e.playbackTime || c.currentTime) * c.sampleRate));
  }
  MIC.sink = c.createGain(); MIC.sink.gain.value = 0;
  MIC.srcNode.connect(MIC.node); MIC.node.connect(MIC.sink); MIC.sink.connect(c.destination);
  const tr = MIC.stream.getAudioTracks()[0];
  tr.onended = () => { if(rec){ rec.error = 'Mikrofon bağlantısı kesildi'; finishRec(rec); } };
  MIC.label = tr.label || '';
}
function closeMic(){
  try { MIC.stream && MIC.stream.getTracks().forEach(t => t.stop()); } catch(e){}
  try { MIC.srcNode && MIC.srcNode.disconnect(); MIC.node && MIC.node.disconnect(); MIC.sink && MIC.sink.disconnect(); } catch(e){}
  MIC.stream = MIC.node = MIC.srcNode = MIC.sink = null;
}
let wake = null;
async function keepAwake(on){
  try { if(on && navigator.wakeLock && !wake){ wake = await navigator.wakeLock.request('screen'); } else if(!on && wake){ wake.release(); wake = null; } } catch(e){ wake = null; }
}

function latEstimate(){
  // output (scheduled -> audible) + input (sound -> worklet) latency the browser reports, in seconds
  const c = actx; let t = c ? (c.baseLatency || 0) + (c.outputLatency || 0) : 0;
  try { const st = MIC.stream && MIC.stream.getAudioTracks()[0].getSettings(); if(st && st.latency) t += st.latency; } catch(e){}
  return t;
}
/** context frame at which the take must start so it lines up with what the listener heard at output time tOut */
function alignFrameFor(tOut){ return Math.round((tOut + latEstimate() + (+settings.latMs || 0) / 1000) * actx.sampleRate); }
function onMic(f, frame){
  if(cal){ calInput(f, frame); return; }
  const r = rec; if(!r || r.done) return;
  const c = actx, p = cur;
  // (the first moments are skipped: some inputs deliver a few empty blocks while they start)
  if(MIC.worklet && r.nextFrame != null && frame > r.nextFrame && !r.testing && r.alignFrame == null && !r.paused && r.src.len > p.sr / 4){
    const gap = Math.min(frame - r.nextFrame, c.sampleRate * 5); r.gaps = (r.gaps || 0) + gap;
    console.warn('Auxera: ses girişinde ' + gap + ' örnek boşluk, ' + (r.src.len / p.sr).toFixed(3) + ' sn konumunda (sessizlikle dolduruldu)');
    const z = new Float32Array(gap); if(c.sampleRate === p.sr) r.src.append(z, 0, gap);
  }
  r.nextFrame = frame + f.length;
  if(r.alignFrame != null && !r.testing){
    // punch-in: drop everything captured before the aligned start (counted on the audio clock)
    if(frame + f.length <= r.alignFrame){ meterOnly(r, f); return; }
    if(frame < r.alignFrame){ f = f.slice(r.alignFrame - frame); }
    r.alignFrame = null;
  }
  // resample to the project rate if the context runs at another rate (linear, phase-continuous)
  if(c.sampleRate !== p.sr){
    const ratio = c.sampleRate / p.sr, out = []; let ph = r.rph || 0, last = r.rlast || 0;
    while(ph < f.length){ const i = Math.floor(ph), u = ph - i; const x0 = i === 0 ? last : f[i-1], x1 = f[i]; out.push(x0 + (x1 - x0) * u); ph += ratio; }
    r.rph = ph - f.length; r.rlast = f[f.length - 1]; f = Float32Array.from(out);
  }
  r.started = true;
  // gain (ramped per block) + 80 Hz low cut
  const g0 = r.curGain, g1 = r.gainLin, n = f.length;
  for(let i = 0; i < n; i++){
    let x = f[i] * (g0 + (g1 - g0) * (i + 1) / n);
    if(r.lowCut){ x = bq(r.hp2, bq(r.hp1, x)); }
    f[i] = x;
  }
  r.curGain = g1;
  let pk = 0, s = 0; for(let i = 0; i < n; i++){ const v = Math.abs(f[i]); if(v > pk) pk = v; s += f[i]*f[i]; }
  r.level = pk; r.rms = Math.sqrt(s / Math.max(1, n));
  if(pk >= 0.999 && !r.testing) r.clipped = true;
  if(r.testing) return;
  let off = 0;
  if(r.roomLen > 0 && !r.roomDone){
    if(!r.roomBuf) r.roomBuf = new Float32Array(r.roomLen);
    const c = Math.min(n, r.roomLen - r.roomFill); r.roomBuf.set(f.subarray(0, c), r.roomFill); r.roomFill += c; off = c;
    if(r.roomFill >= r.roomLen) finishRoom(r, p.sr);
    if(off >= n) return;
  }
  if(r.paused) return;
  if(r.discard > 0){ const d = Math.min(r.discard, n - off); r.discard -= d; off += d; if(off >= n) return; }
  if(r.mon) monPart(r, frame, off, p.sr);
  r.src.append(f, off, n - off);
  const now = performance.now();
  if(now - r.lastFlush > 1000){ r.lastFlush = now; p.save(); }
}

function finishRoom(r, sr){
  const b = r.roomBuf, a0 = Math.min(r.roomSkip, b.length >> 1); let ss = 0;
  for(let i = a0; i < b.length; i++) ss += b[i] * b[i];
  r.roomDb = 10 * Math.log10(ss / Math.max(1, b.length - a0) + 1e-24);
  try { r.roomProfile = D.noiseProfile({read:(pos, o, off, n) => { for(let i = 0; i < n; i++){ const x = pos + i; o[off + i] = x >= 0 && x < b.length ? b[x] : 0; } }}, a0, b.length, sr); } catch(e){}
  r.roomDone = true; r.roomBuf = null;
}
function meterOnly(r, f){ let pk = 0, s = 0; for(let i = 0; i < f.length; i++){ const v = Math.abs(f[i] * r.gainLin); if(v > pk) pk = v; s += v * v; } r.level = pk; r.rms = Math.sqrt(s / Math.max(1, f.length)); r.started = true; }
function recStartImpl(mode, aD, bD, test){
  const p = cur;
  if(!p) return err('Proje açık değil');
  if(rec) return err('Kayıt zaten sürüyor');
  if(busy) return err('Bir işlem sürüyor');
  stopPlay();
  const len = p.length();
  let a = Math.max(0, Math.min(len, Math.floor(aD)));
  const punch = mode === 'punch';
  const b = punch ? (bD < 0 ? -1 : Math.max(a, Math.min(len, Math.floor(bD)))) : a;
  if(punch) a = snap(p, a);
  const pre = punch ? Math.min(a, Math.floor((+settings.preroll || 3) * p.sr)) : 0;
  const s = p.newSource();
  p.recSrc = s.id; p.recA = a; p.recB = punch ? (b < 0 ? len : b) : a;
  const r = rec = {src:s, punch, insA:a, insB:p.recB, pre, discard:pre, testing:!!test, started:false, paused:false, clipped:false,
    level:0, rms:0, alignFrame: pre > 0 ? Infinity : null, gainLin:undb(recGain0()), curGain:undb(recGain0()), lowCut: settings.lowCut !== false,
    hp1:biquadHP(80, p.sr), hp2:biquadHP(80, p.sr), lastFlush:performance.now(), error:null, done:false,
    roomLen:0, roomSkip:0, roomFill:0, roomBuf:null, roomDone:false, roomDb:-999, roomProfile:null};
  const room = settings.room || 'off';
  if(!punch && !test && (room === 'each' || (room === 'first' && !p.noise))){ r.roomSkip = Math.floor(0.3 * p.sr); r.roomLen = r.roomSkip + 3 * p.sr; }
  p.save();
  keepAwake(true);
  if(actx && actx.sampleRate !== p.sr && !player){
    // the project's rate differs from the running context (setting changed): restart the context at the
    // project's rate so the browser converts in its own resampler instead of the linear fallback in onMic
    closeMic(); try { actx.close(); } catch(e){} actx = null; workletReady = null;
  }
  ctx();
  if(!test) monBegin(r, p);
  openMic().then(() => {
    if(rec !== r) return;
    monMicReady(r);
    if(pre > 0){ player = new Player(p.edl(), p.sr, a - pre, a, null); player.start(); r.alignFrame = alignFrameFor(player.t0 + pre / p.sr); r.discard = 0; }
  }).catch(e => {
    if(rec !== r) return;
    r.error = (e && e.name === 'NotAllowedError') ? 'Mikrofon izni verilmedi' : ('Mikrofon açılamadı: ' + (e && e.message || e));
    finishRec(r);
  });
  return J({ok:true, a, pre});
}
async function finishRec(r){
  if(r.done) return; r.done = true;
  if(rec === r) rec = null;
  stopPlay(); closeMic(); keepAwake(false);
  const p = cur;
  if(!p || !p.sources.has(r.src.id)){ monFinish(r, null, 0); return; }
  r.src.finish();
  const n = r.src.len;
  p.recSrc = -1;
  const sync = monFinish(r, r.testing ? null : p, n);
  const roomNew = r.roomDone && !!r.roomProfile;
  if(roomNew){ p.noise = r.roomProfile; p.noiseA = -1; p.noiseB = -1; p.roomDb = r.roomDb; }
  if(n > 0 && !r.testing){
    p.commit(r.punch ? 'Düzeltme kaydı' : 'Kayıt', p.replaced(r.insA, r.insB, [seg(r.src.id, 0, n, 1)]));
  } else { p.sources.delete(r.src.id); deleteChunks(p.id, r.src.id); }
  await p.save();
  let auto = false;
  if(!r.testing && n > p.sr / 5 && settings.autoNr && Premium.has('gurultu') && p.noise){
    const res = nrJob('autoNR', r.insA, r.insA + n, +settings.autoNrDb || 10, settings.nrSens != null ? +settings.nrSens : 6, 'Gürültü azalt (otomatik)');
    auto = res.indexOf('"busy":true') >= 0;
  }
  emit('rec', {done:true, a:r.testing ? 0 : r.insA, b:r.testing ? 0 : r.insA + n, error:r.error || '', punch:r.punch, left:!!r.left,
    room:roomNew, roomDb: roomNew ? r.roomDb : -999, auto, lowSpace:false, ...(sync ? {sync} : {})});
}
/** both ends to zero crossings; if that would empty the range (both ends on the same crossing), keep the selection
 *  unsnapped (Engine.snapRange: otherwise crop would delete everything, cut/delete/mute add an empty step) */
function snapRange(p, r){ const a = snap(p, r[0]), b = snap(p, r[1]); return b > a ? [a, b] : r; }
/** 0.6.0: nearest zero crossing within ±2 ms (setting zeroSnap, default on), same rule as Engine.snap */
function snap(p, pos){
  const e = p.edl(); if(pos <= 0 || pos >= e.total) return Math.max(0, Math.min(e.total, pos));
  if(settings.zeroSnap === false) return pos;
  const W = Math.max(8, Math.floor(p.sr * 2 / 1000)), b = new Float32Array(2 * W + 1); e.read(pos - W, b, 0, b.length);
  let best = -1;
  for(let d = 0; d <= W && best < 0; d++) for(const sg of [-1, 1]){ const i = W + sg * d; if(i <= 0 || i >= b.length) continue; if((b[i-1] <= 0 && b[i] >= 0) || (b[i-1] >= 0 && b[i] <= 0)){ best = i; break; } }
  return best < 0 ? pos : Math.max(0, Math.min(e.total, pos - W + best));
}

// latency calibration: a punch-in whose "pre-roll" is a click track played through the speaker
let cal = null;
function calInput(f, frame){
  const k = cal; if(!k || k.done) return;
  if(k.alignFrame == null) return;
  if(frame + f.length <= k.alignFrame) return;
  if(frame < k.alignFrame) f = f.subarray(k.alignFrame - frame);
  const n = Math.min(f.length, k.buf.length - k.n); k.buf.set(f.subarray(0, n), k.n); k.n += n;
  if(k.n >= k.buf.length) calFinish(k);
}
function calFinish(k, error){
  if(k.done) return; k.done = true; cal = null; clearTimeout(k.timer);
  stopPlay(); if(!rec) closeMic();
  if(k.mon){ monMeasureDone(k, error); return; }   // 0.11.0 headphone path: Ayarlar › Hizalama values stay
  if(error){ emit('lat', {ok:false, error}); return; }
  const off = D.latencyMeasure(k.buf, k.n, k.sr, k.expect);
  if(isNaN(off)){ emit('lat', {ok:false, error:'Test sesleri duyulamadı. Telefonun sesini açın, kulaklığı çıkarın ve sessiz bir yerde tekrar deneyin.'}); return; }
  const fix = Math.max(-200, Math.min(800, (+settings.latMs || 0) + off));
  settings.latMs = Math.round(fix * 1000) / 1000;
  const auto = Math.round(k.est * 10000) / 10;
  // round trip as reported by the browser (output + input) plus what that report missed (the residual)
  const c = actx, outMs = c ? ((c.baseLatency || 0) + (c.outputLatency || 0)) * 1000 : 0;
  let inMs = 0; try { const st = MIC.stream && MIC.stream.getAudioTracks()[0].getSettings(); if(st && st.latency) inMs = st.latency * 1000; } catch(e){}
  const rtt = Math.round((outMs + inMs + off) * 10) / 10;
  settings.latMeasured = Math.round((auto + settings.latMs) * 10) / 10; settings.rtt = rtt;
  settings.latEngine = 'Web Audio · ' + (c ? c.sampleRate : 0) + ' Hz'; saveSettings();
  emit('lat', {ok:true, residual: Math.round(off * 100) / 100, fix: settings.latMs, key:'latMs', sfx:'', auto, timestamps:false, total: settings.latMeasured,
    out: Math.round(outMs * 10) / 10, in: Math.round(inMs * 10) / 10, rtt, engineOut: settings.latEngine, engineIn: settings.latEngine, aa:false});
}

// =====================================================================================
// 0.11.0: kayıtta kulaklıktan dinleme (docs/KULAKLIK-0110.md §3 Web, köprü docs/KOPRU-YENI.md "0.11.0").
// Web: only "Yalnız müzik". The recording graph is untouched (getUserMedia -> worklet -> project source); the music
// plays through its own AudioBufferSource -> GainNode -> destination chain in the same AudioContext and is never
// connected to the capture path, so the take stays microphone only. A browser cannot tell whether headphones are
// plugged in: the user confirms it once per session ("Kulaklık takılı mı?"). Unplugging is detected only on a best
// effort basis (devicechange + an audio output that disappeared from enumerateDevices): the music then stops at once.
// Alignment: music frame mA is scheduled at context time tA; the microphone sample of context frame F was sung while
// the listener heard the music scheduled at F/sr - L, L = baseLatency + outputLatency + input track latency (what the
// browser reports) + the residual measured with AX.monMeasure ("ölçüm"), else 0 ("sistem"). The result is stored as
// recSync (same JSON as Android) and placed into the montage with the same rules as Engine.placeSync.
// =====================================================================================
const MON_GAIN_MIN = -40, MON_GAIN_MAX = 6, MON_MUSIC_DEF = -6, MON_VOICE_DEF = 0, MON_LAT_WARN_MS = 40;
const MON_BOTH_WEB = "Web'de yalnız müzik dinlenebilir", MON_CONFIRM = 'Kulaklık onayı gerekli';
const MON_DEV_WEB = {id:0, type:0, kind:'web', name:'Tarayıcı'};
const monModeOf = m => m === 'music' || m === 'both' ? m : 'off';
const monGainDb = (db, def) => (typeof db !== 'number' || !isFinite(db)) ? def : Math.max(MON_GAIN_MIN, Math.min(MON_GAIN_MAX, db));
const monLin = db => db <= MON_GAIN_MIN ? 0 : Math.fround(Math.pow(10, db / 20));
const monSd = (k, def) => { const v = settings[k]; return typeof v === 'number' && isFinite(v) ? v : def; };
let monConfirmed = false;
/** a real take is running (the level screen's test take does not count: music can still be chosen there) */
const monLive = () => !!rec && !rec.testing;   // "Kulaklık takılı" confirmed in this page session (never stored)
let monSes = null, monStopped = null, monFor = null;
const monTaps = [];         // test hook: extra destinations of the monitor output (loopback in tools/wasm/webtest/kulaklik.js)
const monMode = () => Premium.has('kulaklik') ? monModeOf(settings.monMode) : 'off';   // locked: the old choice is kept but not used
const monGainSet = music => music ? monGainDb(settings.monMusicDb, MON_MUSIC_DEF) : monGainDb(settings.monVoiceDb, MON_VOICE_DEF);
/** web: music only, and only once the user said headphones are plugged in */
const monEffective = mode => mode === 'music' && monConfirmed ? 'music' : 'off';
/** {correction ms, source, measured round trip, system round trip} (Engine.monLat, one route "web") */
function monLat(){
  const fix = monSd('monFix_web', NaN), rtt = monSd('monRtt_web', NaN), sys = monSd('monSys_web', NaN), measured = !isNaN(fix);
  return [measured ? fix : 0, measured ? 'ölçüm' : 'sistem', rtt, sys];
}
/** what the browser reports now (output + input), seconds */
function monSysLat(){ return latEstimate(); }

/** Plays a mono reader (project rate) from frame `from` through the monitor output: buffers scheduled ~1.5 s ahead
 *  on the AudioContext clock (pages playing audio are not timer-throttled). Each (re)start is an anchor
 *  [context time, reader frame]. */
class MonPlay {
  constructor(rd, len, sr, from, gainLin){
    const c = ctx(); this.rd = rd; this.len = len; this.sr = sr; this.pos0 = Math.max(0, Math.min(len, from)); this.nodes = []; this.stopped = true;
    this.out = c.createGain(); this.out.gain.value = gainLin; this.out.connect(c.destination);
    for(const t of monTaps){ try { this.out.connect(t); } catch(e){} }
    this.anchors = []; this.played = 0;
  }
  setGain(lin){ const c = actx; if(!c || !this.out) return; try { this.out.gain.setTargetAtTime(lin, c.currentTime, 0.015); } catch(e){ this.out.gain.value = lin; } }
  /** starts (or resumes) at context time `when` from frame this.pos0 */
  start(when){
    const c = ctx(); this.stopped = false; this.tA = Math.max(when, c.currentTime + 0.02); this.mA = this.pos0; this.next = this.pos0;
    this.anchors.push([this.tA, this.mA]);
    const pump = () => {
      if(this.stopped) return;
      const c = actx; if(!c) return;
      while(this.next < this.len && this.tA + (this.next - this.mA) / this.sr < c.currentTime + 1.5){
        const n = Math.min(Math.floor(this.sr / 2), this.len - this.next), f = new Float32Array(n);
        this.rd.read(this.next, f, 0, n);
        const buf = c.createBuffer(1, n, this.sr); buf.getChannelData(0).set(f);
        const s = c.createBufferSource(); s.buffer = buf; s.connect(this.out);
        // late (main thread was blocked): start inside the buffer so every frame keeps its scheduled time (alignment)
        const at = this.tA + (this.next - this.mA) / this.sr, now = c.currentTime;
        if(at >= now) s.start(at); else if(now - at < n / this.sr) s.start(now, now - at);
        this.nodes.push({s, end: at + n / this.sr}); this.next += n; this.played += n;
      }
      const t = c.currentTime; this.nodes = this.nodes.filter(x => x.end > t - 0.5);
    };
    pump(); clearInterval(this.iv); this.iv = setInterval(pump, 50);
  }
  /** reader frame heard (scheduled) at context time t */
  at(t){ return this.stopped ? this.pos0 : Math.max(this.mA, Math.min(this.len, Math.round(this.mA + (t - this.tA) * this.sr))); }
  pause(){ if(this.stopped) return; const c = actx; this.pos0 = this.at(c ? c.currentTime : this.tA); this.halt(); }
  halt(){ this.stopped = true; clearInterval(this.iv); for(const x of this.nodes){ try { x.s.stop(); x.s.disconnect(); } catch(e){} } this.nodes = []; }
  close(){ this.halt(); try { this.out.gain.value = 0; this.out.disconnect(); } catch(e){} }
}

/** audio outputs listed by the browser (ids), or null when it lists none (no permission / not supported) */
async function monOutputs(){
  try { const l = await navigator.mediaDevices.enumerateDevices(); const o = l.filter(d => d.kind === 'audiooutput' && d.deviceId).map(d => d.deviceId); return o.length ? o : null; }
  catch(e){ return null; }
}
try {
  navigator.mediaDevices.addEventListener('devicechange', async () => {
    const s = monSes;
    if(s && s.active && s.outs){
      const now = await monOutputs();
      // an output that was there when the music started has gone: treat it as the headphones (music stops, take goes on)
      if(now && s.outs.some(id => id !== 'default' && id !== 'communications' && !now.includes(id))) monKill(s, 'unplugged');
      else if(now) s.outs = now;
    }
    emit('monitor', {state:'devices'});
  });
} catch(e){}

function monKill(s, why){
  if(!s || !s.active) return;
  s.active = false; s.stopped = why; if(s.play) s.play.close();
  if(monFor && monSes === s && why !== 'end') monStopped = why;
  emit('monitor', {state:'stopped', reason: why});
}

function monState(){
  const p = cur, mode = monMode(), s = monSes, L = monLat();
  const latMs = !isNaN(L[2]) ? L[2] : L[3], measured = !isNaN(L[2]);
  const warn = [];
  if(mode === 'both' && !isNaN(latMs) && latMs > MON_LAT_WARN_MS) warn.push('lat');
  const o = {ok:true, mode, effective: monEffective(mode), active: !!(s && s.active), allowed:{music:true, both:false},
    reason:null, bothReason: MON_BOTH_WEB, warn, device: MON_DEV_WEB,
    latMs: isNaN(latMs) ? null : Math.round(latMs * 10) / 10, latSource: isNaN(latMs) ? null : measured ? 'ölçüm' : 'sistem'};
  const mm = p ? p.monMusic : null, ms = mm ? p.sources.get(jInt(mm.src, -1)) : null;
  o.music = ms ? {src:ms.id, name: jStr(mm.name, 'Müzik'), len:ms.len, start: Math.max(0, Math.min(ms.len, jInt(mm.start, 0))), montage: jBool(mm.montage, false)} : null;
  const mc = monMontageClip(p);
  o.montageMusic = mc ? {name:mc.name, len:mc.srcLen, start:mc.srcStart} : null;
  o.gains = {music: monGainSet(true), voice: monGainSet(false)};
  o.stopped = monStopped; o.measuring = !!(cal && cal.mon);
  o.needConfirm = !monConfirmed;   // web only (docs/KULAKLIK-0110.md "Arayüz notları"): ask "Kulaklık takılı mı?"
  return o;
}
function monMontageClip(p){
  const m = p ? p.montage : null; if(!m || !m.cur.music.length) return null;
  const c = m.cur.music[0]; return p.sources.has(c.src) ? c : null;
}
function monSet(json){
  let j; try { j = JSON.parse(json); } catch(e){ j = null; } if(!isObj(j)) return err('Geçersiz istek');
  const s = monSes, recording = !!rec && !rec.testing;
  if('mode' in j){
    const want = monModeOf(jStr(j.mode, ''));
    if(want === 'both') return err(MON_BOTH_WEB);
    if(want === 'music' && !Premium.has('kulaklik')) return Premium.locked('kulaklik');
    if(want === 'music' && !monConfirmed){ if(jBool(j.confirmed, false)) monConfirmed = true; else return err(MON_CONFIRM); }
    if(recording && want !== 'off' && !(s && s.active)) return err('Kayıt sürerken açılamaz');
    settings.monMode = want; saveSettings();
    if(s && s.active && want === 'off') monKill(s, 'user');
  } else if(jBool(j.confirmed, false)) monConfirmed = true;
  if('musicGainDb' in j){ const g = monGainDb(jNum(j.musicGainDb, NaN), MON_MUSIC_DEF); settings.monMusicDb = g; saveSettings(); if(s && s.play) s.play.setGain(monLin(g)); }
  if('voiceGainDb' in j){ const g = monGainDb(jNum(j.voiceGainDb, NaN), MON_VOICE_DEF); settings.monVoiceDb = g; saveSettings(); }
  if('start' in j){
    const p = cur; if(!p || !p.monMusic) return err('Önce müzik seçin');
    if(recording) return err('Kayıt sürerken değiştirilemez');
    const ms = p.sources.get(jInt(p.monMusic.src, -1)), len = ms ? ms.len : 0;
    p.monMusic.start = Math.max(0, Math.min(len, jround(jNum(j.start, 0)))); p.saveSoon();
  }
  return J(monState());
}

/** red button (recGo / recStart): the session starts once the microphone is open. Off: nothing at all. */
function monBegin(r, p){
  if(r.punch || r.testing || r.mon || monMode() === 'off') return;
  if(monEffective(monMode()) === 'off') return;   // not confirmed in this session: same as off
  const mm = p.monMusic, ms = mm ? p.sources.get(jInt(mm.src, -1)) : null;
  if(!ms || ms.len <= 0) return;   // no music chosen: the take goes on without monitoring
  monFor = r; monStopped = null;
  const L = monLat();
  const s = r.mon = monSes = {active:false, stopped:null, mode:'music', src:ms, musicSrc:ms.id, musicName: jStr(mm.name, 'Müzik'),
    musicStart: Math.max(0, Math.min(ms.len, jInt(mm.start, 0))), fix:L[0], corrSource:L[1], measuredRtt:L[2], parts:[], needPart:true, outs:null, play:null};
  const go = () => {
    if(monSes !== s || r.done || s.play) return;
    if(!ms.loaded){ p.ensureResident().then(go, () => {}); return; }
    const c = ctx();
    s.play = new MonPlay({read:(pos, o, off, n) => ms.read(pos, o, off, n, 1)}, ms.len, p.sr, s.musicStart, monLin(monGainSet(true)));
    s.sysL = monSysLat(); s.L = s.sysL + s.fix / 1000;
    s.play.start(c.currentTime + 0.08); s.active = true;
    if(r.paused) s.play.pause();
    monOutputs().then(o => { s.outs = o; });
    emit('monitor', {state:'started', mode:'music', device: MON_DEV_WEB});
  };
  if(MIC.stream) go(); else s.go = go;
}
function monMicReady(r){ const s = r && r.mon; if(s && s.go){ const g = s.go; s.go = null; g(); } }
function monPause(r, on){
  const s = r && r.mon; if(!s || !s.active || !s.play) return;
  if(on) s.play.pause();
  else { s.needPart = true; s.play.start(ctx().currentTime + 0.05); }
}
/** onMic: the first sample appended after a start or a resume begins a part: [file sample, context time] */
function monPart(r, frame, off, psr){
  const s = r.mon; if(!s || !s.needPart || !s.play || !s.play.anchors.length) return;
  s.needPart = false;
  s.parts.push([r.src.len, frame / actx.sampleRate + off / psr, s.play.anchors.length - 1]);
}
/** recording end: closes the session, writes recSync (only if the music played). The "rec" event's "sync" or null. */
function monFinish(r, p, len){
  if(monFor !== r) return null;
  monFor = null;
  const s = monSes; monSes = null;
  if(!s) return null;
  const was = s.stopped; monKill(s, 'end'); s.stopped = was;
  if(s.sysL != null && isFinite(s.sysL)){ settings.monSys_web = Math.round(s.sysL * 10000) / 10; saveSettings(); }
  if(!p || !s.play || len <= 0 || !s.parts.length) return null;
  const sr = p.sr, parts = [];
  for(const [s0, t, k] of s.parts){
    const a = s.play.anchors[k];
    parts.push([s0, Math.round(a[1] + (t - s.L - a[0]) * sr) - s0 - s.musicStart]);
  }
  const sys = s.sysL * 1000, latMs = !isNaN(s.measuredRtt) ? s.measuredRtt : sys;
  const e = {src:r.src.id, musicSrc:s.musicSrc, musicName:s.musicName, musicStart:s.musicStart, source:s.corrSource, bt:false,
    latMs: isFinite(latMs) ? Math.round(latMs * 10) / 10 : -1, mode:'music', kind:'web', applied:false,
    offsetSamples: parts[0][1], parts, ts: !!MIC.worklet};
  if(was && was !== 'end') e.stopped = was;
  p.recSync[String(r.src.id)] = e;
  return e;
}

/** AX.monMeasure: click track through the monitor output, microphone records (headphone held to it); the residual
 *  between where the alignment formula (correction 0) puts the clicks and where they are heard = correction */
function monMeasure(){
  if(rec || cal) return err('Kayıt sürerken ölçülemez');
  if(busy) return err('Bir işlem sürüyor');
  if(!monConfirmed) return err('Önce kulaklığın takılı olduğunu onaylayın (Yalnız müzik)');
  stopPlay();
  const c = ctx(), sr = c.sampleRate, pre = sr, sig = D.latencySignal(sr, pre), expect = D.latencyClicks(sr);
  const k = cal = {mon:true, sr, expect, buf: new Float32Array(Math.floor(expect[expect.length - 1] + 1.3 * sr)), n:0, alignFrame:null, done:false, est:0, play:null};
  openMic().then(() => {
    if(cal !== k) return;
    k.play = new MonPlay({read:(pos, o, off, n) => { for(let i = 0; i < n; i++){ const x = pos + i; o[off + i] = x >= 0 && x < sig.length ? sig[x] : 0; } }}, sig.length, sr, 0, 1);
    k.play.start(c.currentTime + 0.06);
    k.est = monSysLat(); k.alignFrame = Math.round((k.play.tA + pre / sr + k.est) * sr);
    k.timer = setTimeout(() => calFinish(k), (sig.length / sr + 2.5) * 1000);
  }).catch(e => calFinish(k, (e && e.name === 'NotAllowedError') ? 'Mikrofon izni verilmedi' : 'Mikrofon açılamadı'));
  emit('monitor', {state:'devices'});
  return J({ok:true});
}
function monMeasureDone(k, error){
  if(k.play) k.play.close();
  if(error){ emit('lat', {ok:false, mon:true, error}); return; }
  const off = D.latencyMeasure(k.buf, k.n, k.sr, k.expect);
  if(isNaN(off)){ emit('lat', {ok:false, mon:true, error:'Test sesleri duyulamadı. Kulaklığın bir tekini mikrofona yaklaştırın ve sessiz bir yerde tekrar deneyin.'}); return; }
  const fix = Math.max(-200, Math.min(800, off)), sys = k.est * 1000, rtt = Math.round((sys + fix) * 10) / 10;
  settings.monFix_web = Math.round(fix * 1000) / 1000; settings.monRtt_web = rtt; settings.monSys_web = Math.round(sys * 10) / 10; saveSettings();
  emit('lat', {ok:true, mon:true, residual: Math.round(off * 100) / 100, fix: settings.monFix_web, latMs: rtt, latSource:'ölçüm', kind:'web', timestamps:false});
}

/** Engine.placeSync: the music of the last take recorded with headphone music goes into the montage
 *  (docs/KULAKLIK-0110.md "Montaja yerleştirme"). New montage (untouched voice): the voice may move right (split at
 *  pause parts); existing montage: the voice stays, the music's start is cut. The same music + start is never added
 *  twice. Returns the new state or null; info gets {placed, reason | music, voiceShift}. */
function placeSync(p, m, s, fresh, info){
  let e = null; const ks = Object.keys(p.recSync);
  for(const k of ks){ const x = p.recSync[k]; if(isObj(x) && !jBool(x.applied, false) && 'musicSrc' in x && (e == null || jInt(x.src, 0) > jInt(e.src, 0))) e = x; }
  if(e == null) return null;
  const take = jInt(e.src, 0);
  let off = 0, tSnap = -Infinity, first = null, nSegs = 0;
  for(const g of s.snap){ if(g.src === take){ if(first == null){ tSnap = off - g.start; first = g; } nSegs++; } off += g.len; }
  if(first == null){ info.placed = false; info.reason = 'Kulaklıklı kayıt montajın sesinde yok'; return null; }
  for(const k of ks){ const x = p.recSync[k]; if(isObj(x)) x.applied = true; }   // older ones are not pending either (only the last take)
  p.saveSoon();
  const ms = p.sources.get(jInt(e.musicSrc, -1));
  if(!ms || ms.len <= 0){ info.placed = false; info.reason = 'Müzik dosyası yok'; return null; }
  const mStart = jInt(e.musicStart, 0), Dd = jInt(e.offsetSamples, 0);
  for(const c of s.music) if(c.src === ms.id && c.srcStart === mStart){ info.placed = false; info.reason = 'Müzik zaten montajda'; return null; }
  const q = tSnap + first.start;
  let vc = null; for(const c of s.voice) if(c.srcStart <= q && q < c.srcStart + c.len){ vc = c; break; }
  if(vc == null){ info.placed = false; info.reason = 'Kaydın sesi montajda kullanılmıyor'; return null; }
  const vt0 = vc.pos + (tSnap - vc.srcStart);
  const n = s.copy();
  let shift = 0, pm = vt0 - Dd, srcStart = mStart;
  const moveVoice = fresh && s.untouched();
  if(pm < 0){ if(moveVoice) shift = -pm; else srcStart += -pm; pm = 0; }
  if(moveVoice) n.voice = shiftedVoice(m, s, Array.isArray(e.parts) ? e.parts : null, tSnap, nSegs === 1 ? first : null, q, shift, p.sr);
  const len = Math.min(ms.len - srcStart, BedOps.room(MtOps.box(n.music), pm));
  if(len < jround(BED_PASTE_MIN_SEC * p.sr)){ info.placed = false; info.reason = 'Müzik izinde yer yok'; return null; }
  const c = makeClip(m.nextId(), ms.id, jStr(e.musicName, 'Müzik'), ms.len, srcStart, pm, len, false, 0, 0, 0);
  n.music = MtSt.sane([...n.music, c], false);
  info.placed = true; info.music = c.id; info.voiceShift = shift;
  return n;
}
/** Engine.shiftedVoice: untouched voice (one clip) -> shifted clips (before the take shift0, after each pause its own
 *  offset difference; ≤ 1 ms differences ignored). An overlap shortens the previous clip's end. */
function shiftedVoice(m, s, parts, tSnap, sg, segPos, shift0, sr){
  const v = s.voice[0], L = s.snapLen, regs = [[0, shift0]];
  if(parts && parts.length > 1 && sg){
    const off0 = jInt((parts[0] || [])[1], 0), tol = Math.max(1, Math.trunc(sr / 1000));
    for(let k = 1; k < parts.length; k++){
      const pk = parts[k] || [], b = tSnap + jInt(pk[0], 0), sh = shift0 + (jInt(pk[1], 0) - off0);
      if(b <= segPos || b >= segPos + sg.len) continue;
      if(Math.abs(sh - regs[regs.length - 1][1]) <= tol) continue;
      regs.push([b, sh]);
    }
  }
  const out = []; let prevEnd = 0;
  for(let k = 0; k < regs.length; k++){
    const a = regs[k][0], sh = regs[k][1], b = k + 1 < regs.length ? regs[k + 1][0] : L, pos = a + sh;
    if(pos < prevEnd && out.length){ const pc = out.pop(), nl = pos - pc.pos; if(nl > 0) out.push(mtVClip(pc.id, L, pc.srcStart, pc.pos, nl, 0, 0, 0)); }
    if(b > a) out.push(mtVClip(k === 0 ? v.id : m.nextId(), L, a, Math.max(0, pos), b - a, 0, 0, 0));
    prevEnd = Math.max(0, pos) + (b - a);
  }
  return MtSt.sane(out, true);
}

// keys during recording: Bluetooth pedal / keyboard (volume keys are not available to web pages)
document.addEventListener('keydown', e => {
  if(!keysOn || e.repeat) return;
  const t = e.target; if(t && (t.tagName === 'TEXTAREA' || t.tagName === 'INPUT' || t.isContentEditable)) return;
  let k = null;
  switch(e.key){
    // pedal / presenter keys only; Space, R, Esc (stop) and M (mark) belong to the desktop shortcuts in the UI
    case 'PageDown': case 'ArrowDown': case 'ArrowRight': case 'MediaTrackNext': k = 'next'; break;
    case 'PageUp': case 'ArrowUp': case 'ArrowLeft': case 'MediaTrackPrevious': k = 'prev'; break;
    case 'Tab': case 'MediaPlayPause': k = 'mark'; break;
  }
  if(k){ e.preventDefault(); emit('key', {k}); }
}, true);
const MOBILE = /Android|iPhone|iPad|iPod/i.test(navigator.userAgent) || (navigator.maxTouchPoints > 1 && /Mac/.test(navigator.platform || ''));
// Phones/tablets: the system silences the microphone of a hidden page, so the take is closed cleanly.
// Desktop: recording keeps running while the user reads the script in another window or tab.
document.addEventListener('visibilitychange', () => { if(document.hidden && rec && MOBILE){ rec.left = true; finishRec(rec); } });
window.addEventListener('pagehide', () => { if(cur) cur.save(); });

// =====================================================================================
// jobs
// =====================================================================================
class Cancelled extends Error {}
const prog = async (f) => { progress = Math.max(0, Math.min(1, f)); if(cancel) throw new Cancelled(); await sleep0(); };
function guard(){ if(!cur) return 'Proje açık değil'; if(rec) return 'Kayıt sürerken düzenleme yapılamaz'; if(busy) return 'Bir işlem sürüyor'; if(!cur.loaded || cur.loading || cur.needsLoad()) return 'Proje yükleniyor'; return null; }
function startJob(op, label, fn, noProject, after){
  if(!noProject){ const g = guard(); if(g) return err(g); }
  stopPlay();
  busy = true; cancel = false; progress = 0; busyLabel = label;
  (async () => {
    const ev = {op};
    try { const res = await fn(); ev.ok = true; if(res != null) ev.result = res; if(op === 'bedImport' && res && 'bed' in res) ev.bed = res.bed; }
    catch(e){ ev.ok = false; if(e instanceof Cancelled) ev.cancelled = true; else ev.error = (e && e.message) || String(e); if(!(e instanceof Cancelled)) console.error(e); }
    finally { busy = false; }
    try { ev.state = JSON.parse(state()); } catch(e){}
    emit('job', ev);
    if(after) try { after(ev); } catch(e){ console.error(e); }
  })();
  return J({ok:true, busy:true});
}
function range(a, b){ const len = cur.length(); return [Math.max(0, Math.min(len, Math.floor(Math.min(a, b)))), Math.max(0, Math.min(len, Math.floor(Math.max(a, b))))]; }
function fullIfEmpty(a, b){ const r = range(a, b); return r[1] > r[0] ? r : [0, cur.length()]; }
/** mix range: inside [0, mixLen]; empty -> all (Engine.mixRange) */
/** before the picker opens: is there room at `at` (error JSON) (Engine.bedImportCheck) */
function bedImportCheck(at){
  const p = cur; if(!p || at == null || !p.bed) return null;
  return BedOps.room(p.bed, Math.max(0, at)) < jround(BED_PASTE_MIN_SEC * p.sr) ? err('Burada müzik eklemeye yer yok (en az 0,1 sn boşluk gerekir)') : null;
}
function mixRange(d, d2){ const n = cur.mixLen(), a = Math.max(0, Math.min(n, Math.trunc(Math.min(d, d2)))), b = Math.max(0, Math.min(n, Math.trunc(Math.max(d, d2)))); return b <= a ? [0, n] : [a, b]; }
function done(extra){ cur.saveSoon(); kickResident(); return J(Object.assign(JSON.parse(state()), extra || {})); }
/** After undo / history jumps the timeline may use sources that were dropped from memory: read them back
 *  (shown as a short job; editing and playback wait for it). */
function kickResident(){
  const p = cur; if(!p || !p.needsLoad() || busy) return;
  busy = true; busyLabel = 'Ses yükleniyor'; progress = 0; cancel = false; emit('busy', {});
  p.ensureResident(f => prog0(f)).then(() => { busy = false; emit('job', {op:'load', ok:true, state: cur === p ? JSON.parse(state()) : undefined}); })
    .catch(e => { busy = false; emit('job', {op:'load', ok:false, error:'Ses yüklenemedi: ' + (e && e.message || e)}); });
}
async function scanPeak(e, a, b){ const buf = new Float32Array(1 << 15); let pk = 0; for(let p = a; p < b;){ const c = Math.min(buf.length, b - p); e.read(p, buf, 0, c); for(let i = 0; i < c; i++){ const v = Math.abs(buf[i]); if(v > pk) pk = v; } p += c; await prog((p - a) / Math.max(1, b - a)); } return pk; }
async function frameEnergy(e, a, nf, H, withProg){
  const out = new Float32Array(nf), CHN = 4096, buf = new Float32Array(CHN * H);
  for(let i0 = 0; i0 < nf; i0 += CHN){
    const m = Math.min(CHN, nf - i0); e.read(a + i0 * H, buf, 0, m * H);
    for(let i = 0; i < m; i++){ let s = 0; const o = i * H; for(let k = 0; k < H; k++) s += buf[o + k] * buf[o + k]; out[i0 + i] = s / H; }
    if(withProg) await prog(i0 / nf); else if((i0 / CHN) % 8 === 7) await sleep0();
  }
  return out;
}
/** 0.10.0: kinds of the running processing job for its history step (Engine.procKinds; AX.mtWarn) */
let procKinds = null;
async function replaceProcessed(label, a, b, ctxLen, body){
  const p = cur, e = p.edl(), A = a - ctxLen, B = b + ctxLen, out = p.newSource();
  try { await body(e, A, B, out); out.finish(); }
  catch(x){ p.sources.delete(out.id); throw x; }
  p.remapCues(a, b, A, out.id);
  const kinds = procKinds; procKinds = null;
  p.commit(label, p.replaced(a, b, [seg(out.id, a - A, b - a, 1)]), kinds);
  p.saveSoon();
}
async function copyRange(e, a, b, out){ const buf = new Float32Array(1 << 15); for(let p = a; p < b;){ const c = Math.min(buf.length, b - p); e.read(p, buf, 0, c); out.append(buf, 0, c); p += c; } }
const D = window.AXDSP;
let previewOrig = false;

// =====================================================================================
// 0.6.0: EQ, Dinamik (kompresör + expander), Sert S, DC ofset, Kırpılma onarımı, Zincir.
// Port of Engine.Fx (docs/KOPRU-YENI.md): steps run in order on [s,e) (s = target − warm-up, e = target + margin);
// streaming steps (dehum, dc, eq, comp, deess) share one pass, dc always starts a new pass (its mean is measured on
// the pass input); declick/declip run as context chunks on the worker pool; norm/lufs measure first, then gain
// (limiter pass if needed). Intermediate results live in chunked memory buffers (at most two). One job = one
// replaceProcessed = one history step.
// =====================================================================================
const FX_HOP = 1024;
const fin = v => (isFinite(v) ? v : -240);
const r2 = v => Math.round(v * 100) / 100;
/** sub-range progress: f in [0,1] -> [lo,hi] of p; yields to the page at most every ~30 ms */
let lastYield = 0;
const subP = (p, lo, hi) => async f => { if(p) await p(lo + (hi - lo) * Math.max(0, Math.min(1, f))); };
async function fxTick(f){
  progress = Math.max(0, Math.min(1, f)); if(cancel) throw new Cancelled();
  const t = performance.now(); if(t - lastYield > 30){ lastYield = t; await sleep0(); lastYield = performance.now(); }
}
/** growing float buffer in 64 K chunks, absolute positions from `start` */
class FxTmp {
  constructor(start){ this.start = start; this.c = []; this.len = 0; }
  sink(){ return (f, o, n) => { let i = 0; while(i < n){ const ci = Math.floor(this.len / CH), co = this.len % CH; if(!this.c[ci]) this.c[ci] = new Float32Array(CH); const m = Math.min(CH - co, n - i); this.c[ci].set(f.subarray(o + i, o + i + m), co); this.len += m; i += m; } }; }
  reader(){ const t = this; return {read(p, f, o, n){ for(let k = 0; k < n;){ const q = p + k - t.start; if(q < 0 || q >= t.len){ f[o + k] = 0; k++; continue; }
    const ci = Math.floor(q / CH), co = q % CH, m = Math.min(n - k, CH - co, t.len - q); f.set(t.c[ci].subarray(co, co + m), o + k); k += m; } }}; }
  dispose(){ this.c = []; }
}
const gainReader = (r, g) => ({read(p, f, o, n){ r.read(p, f, o, n); const gf = Math.fround(g); for(let i = 0; i < n; i++) f[o + i] *= gf; }});
const STREAM_STEPS = new Set(['dehum', 'dc', 'eq', 'comp', 'deess']);
const DECLIP_MISSING = 'Kırpılma onarımı web sürümüne henüz gelmedi (yakında).';

class Fx {
  constructor(sr, r0, r1, s, e, mem){ Object.assign(this, {sr, r0, r1, s, e, mem}); this.info = {}; this.tmps = []; this.grA = -Infinity; this.grComp = null; this.grDeess = null; this.scanOnly = false; }
  newTmp(){ const t = new FxTmp(this.s); this.tmps.push(t); while(this.tmps.length > 2) this.tmps.shift().dispose(); return t; }
  dispose(){ for(const t of this.tmps) t.dispose(); this.tmps = []; }
  async run(steps, input, out, pr){
    const ops = []; let group = null;
    for(const st of steps){
      if(!st || st.on === false) continue;
      const t = st.t;
      if(STREAM_STEPS.has(t)){ if(!group || t === 'dc'){ group = []; ops.push(group); } group.push(st); }
      else if(t === 'declick' || t === 'declip' || t === 'norm' || t === 'lufs'){ group = null; ops.push(st); }
      else throw new Error('Bilinmeyen adım: ' + t);
    }
    const w = 1 / (ops.length + 1);
    try {
      let curR = input;
      for(let k = 0; k < ops.length; k++){
        const p = subP(pr, k * w, (k + 1) * w), op = ops[k];
        if(Array.isArray(op)) curR = await this.streamPass(curR, op, p);
        else if(op.t === 'declick') curR = await this.declickPass(curR, op, p);
        else if(op.t === 'declip') curR = await this.declipPass(curR, op, p);
        else if(op.t === 'norm') curR = await this.normStep(curR, op, p);
        else curR = await this.lufsStep(curR, op, p);
      }
      if(out) await this.copy(curR, out, subP(pr, ops.length * w, 1));
    } finally { this.dispose(); }
  }
  async copy(r, out, p){ const buf = new Float32Array(32768); for(let pos = this.s; pos < this.e;){ const m = Math.min(buf.length, this.e - pos); r.read(pos, buf, 0, m); out(buf, 0, m); pos += m; await p((pos - this.s) / Math.max(1, this.e - this.s)); } }
  async mean(r, p){ const buf = new Float32Array(32768); let sum = 0; for(let pos = this.r0; pos < this.r1;){ const m = Math.min(buf.length, this.r1 - pos); r.read(pos, buf, 0, m); for(let i = 0; i < m; i++) sum += buf[i]; pos += m; if(p) await p((pos - this.r0) / Math.max(1, this.r1 - this.r0)); } return sum / Math.max(1, this.r1 - this.r0); }
  async makeProc(st, r, p){
    const sr = this.sr, t = st.t;
    if(t === 'dc'){
      const dc = Math.fround(st.mean != null ? +st.mean : await this.mean(r, p));
      this.info.dc = dc; this.info.dcDb = fin(db(Math.abs(dc)));
      return {run(x, off, n){ for(let i = off; i < off + n; i++) x[i] -= dc; }, free(){}};
    }
    if(t === 'dehum'){
      const harm = st.harm != null ? +st.harm : 8, dh = harm > 0 ? new D.Dehum(sr, st.f0 != null ? +st.f0 : 50, harm, 3.0) : null;
      const low = st.lowCut !== false, h1 = D.Biquad.highpass(80, sr), h2 = D.Biquad.highpass(80, sr);
      return {run(x, off, n){ if(dh) dh.process(x, off, n); if(low) for(let i = off; i < off + n; i++) x[i] = h2.run(h1.run(x[i])); }, free(){}};
    }
    if(t === 'eq') return new D.FxNative('eq', sr, {bands: flatBands(st.bands)});
    if(t === 'comp') return new D.FxNative('comp', sr, compParams(st));
    return new D.FxNative('deess', sr, deessParams(st));
  }
  async streamPass(r, g, p){
    const hasDc = g[0].t === 'dc' && g[0].mean == null;
    const pm = hasDc ? subP(p, 0, 0.25) : null, pw = hasDc ? subP(p, 0.25, 1) : p;
    const procs = [];
    try {
      for(const st of g) procs.push(await this.makeProc(st, r, pm));
      const t = this.scanOnly ? null : this.newTmp(), out = t ? t.sink() : () => {};
      const buf = new Float32Array(32768), gr = this.grComp || this.grDeess;
      for(let pos = this.s; pos < this.e;){
        const m = Math.min(buf.length, this.e - pos); r.read(pos, buf, 0, m);
        if(!gr){ for(const pr of procs) pr.run(buf, 0, m); }
        else for(let h = 0; h < m; h += FX_HOP){
          const hn = Math.min(FX_HOP, m - h);
          for(const pr of procs){
            pr.run(buf, h, hn);
            if(pr.kind === 'comp' || pr.kind === 'deess'){
              const arr = pr.kind === 'deess' ? this.grDeess : this.grComp, idx = Math.floor((pos + h - this.grA) / FX_HOP);
              if(arr && pos + h >= this.grA && idx < arr.length) arr[idx] = pr.gr();
            }
          }
        }
        out(buf, 0, m); pos += m; await pw((pos - this.s) / Math.max(1, this.e - this.s));
      }
      return t ? t.reader() : r;
    } finally { for(const pr of procs) pr.free(); }
  }
  /** context chunks (10 s, ±ctx) on the worker pool, results in order */
  async chunkPass(r, ctx, mk, onDone, p){
    const t = this.scanOnly ? null : this.newTmp(), out = t ? t.sink() : () => {};
    const chunk = this.sr * 10, ahead = Math.max(2, (window.AXCORE.threads() || 1) * 2), pend = [];
    let next = this.s, done = this.s;
    const submit = () => { const pos = next, n = Math.min(chunk, this.e - next), x = new Float32Array(n + 2 * ctx); r.read(pos - ctx, x, 0, x.length);
      pend.push(D.chunkJob(Object.assign(mk(), {x, ctx, n, sr: this.sr})).then(res => ({res, pos, n}))); next += n; };
    while(done < this.e){
      while(next < this.e && pend.length < ahead) submit();
      const {res, pos, n} = await pend.shift();
      onDone(res, pos, n); out(res.out, 0, n); done += n;
      await p((done - this.s) / Math.max(1, this.e - this.s));
    }
    return t ? t.reader() : r;
  }
  async declickPass(r, st, p){
    let cnt = 0; const sens = st.sens != null ? +st.sens : 0.5;
    const res = await this.chunkPass(r, 2048, () => ({op:'declick', sens}), x => { cnt += x.k; }, p);
    this.info.clicks = cnt; return res;
  }
  /** level (0 = auto): target scanned once; under 10 s one estimate of the whole target, otherwise the median of the
   *  non-zero estimates of its 10 s chunks (Engine.Fx.declipLevel) */
  async declipLevel(r, p){
    const buf = new Float32Array(Math.min(this.sr * 10, Math.max(1, this.r1 - this.r0))), lv = [];
    for(let pos = this.r0; pos < this.r1;){ const m = Math.min(buf.length, this.r1 - pos); r.read(pos, buf, 0, m); const v = D.declipLevel(buf, m); if(v > 0) lv.push(v); pos += m; await p((pos - this.r0) / Math.max(1, this.r1 - this.r0)); }
    if(!lv.length) return 0;
    lv.sort((x, y) => x - y); const k = lv.length;
    return (k & 1) ? lv[k >> 1] : 0.5 * (lv[k / 2 - 1] + lv[k / 2]);
  }
  async declipPass(r, st, p){
    if(!D.hasDeclip()) throw new Error(DECLIP_MISSING);
    const lv0 = +st.level || 0, lv = lv0 > 0 ? lv0 : await this.declipLevel(r, subP(p, 0, 0.3));
    this.info.level = lv; this.info.levelDb = fin(db(lv));
    if(lv <= 0){ this.info.runs = 0; this.info.peakDb = fin(db(await scanPeakR(r, this.r0, this.r1))); this.info.gainDb = 0; return r; }
    let runs = 0, peak = 0; const a = this.r0, b = this.r1;
    const res = await this.chunkPass(r, 4096, () => ({op:'declip', level: lv}), (x, pos, n) => {
      runs += x.k; for(let i = 0; i < n; i++){ const q = pos + i; if(q >= a && q < b){ const v = Math.abs(x.out[i]); if(v > peak) peak = v; } }
    }, lv0 > 0 ? p : subP(p, 0.3, 1));
    this.info.runs = runs; this.info.peakDb = fin(db(peak));
    // repaired peaks above −0.3 dBFS: the whole target is lowered so the peak sits at −1 dBFS (UI tells the user)
    const g = db(peak) > -0.3 ? undb(-1) / peak : 1;
    this.info.gainDb = r2(db(g));
    return g < 1 ? gainReader(res, g) : res;
  }
  async normStep(r, st, p){
    const pk = await scanPeakR(r, this.r0, this.r1, p);
    if(pk < 1e-6){ if(this.mem) return r; throw new Error('Seçimde ses yok'); }
    const g = undb(st.db != null ? +st.db : -3) / pk; this.info.normGainDb = db(g);
    return gainReader(r, g);
  }
  async lufsStep(r, st, p){
    const sr = this.sr, target = st.target != null ? +st.target : -16, ceil = st.ceil != null ? +st.ceil : -1;
    const L = await D.loudness(r, this.r0, this.r1, sr, 1, subP(p, 0, 0.3));
    if(!isFinite(L.integrated)){ if(this.mem) return r; throw new Error('Ölçülecek kadar ses yok (en az 0,4 sn konuşma gerekli)'); }
    let gain = target - L.integrated; const lim = L.truePeak + gain > ceil - 0.3;
    let ceilLin = undb(ceil - 0.3);
    if(lim){
      const c = {lin: ceilLin};
      gain = await solveLimitedGain(r, this.r0, this.r1, sr, target, ceil, gain, c, subP(p, 0.3, 0.6));
      ceilLin = c.lin;
    }
    this.info.lufsFrom = fin(L.integrated); this.info.lufsGainDb = r2(gain); this.info.limited = lim;
    if(!lim) return gainReader(r, undb(gain));
    ceilLin = await tpSafeCeil(r, this.r0, this.r1, sr, undb(gain), ceil, ceilLin, subP(p, 0.6, 0.7));
    const t = this.newTmp();
    await D.gainLimit(r, this.s, this.e, sr, undb(gain), ceilLin, t.sink(), subP(p, 0.7, 1));
    return t.reader();
  }
}
/** Engine.solveLimitedGain: gain that reaches the target LUFS through the limiter (secant search, at most 8 passes,
 *  ±0.1 LU and true peak ≤ ceiling). With a working limiter 1 dB of gain gives less than 1 LU, so the slope is
 *  measured each pass (clamped to 0.1…1) and the step to ±12 dB. A true peak above the ceiling lowers the limiter
 *  ceiling by the excess + 0.05 dB (ceil.lin is read and updated). Returns the best true-peak-safe gain (dB). */
async function solveLimitedGain(r, a, b, sr, target, ceilDb, g0, ceil, p){
  const maxIt = 8;
  // Sınırlayıcının telafisi için ek kazanç en çok +12 dB (KARARLAR.md): daha fazlası malzemeyi ezer, sessizliği yükseltir.
  const gMax = g0 + 12;
  let g = g0, best = g0, bestErr = Number.MAX_VALUE, prevG = NaN, prevL = NaN;
  for(let it = 0; it < maxIt; it++){
    const lm = new D.LoudMeter(sr);
    await D.gainLimit(r, a, b, sr, undb(g), ceil.lin, (f, o, n) => lm.push(f, o, n), subP(p, it / maxIt, (it + 1) / maxIt));
    const got = lm.result();
    if(!isFinite(got.integrated) || isNaN(got.integrated)) break;
    const tpOk = !(got.truePeak > ceilDb);
    if(!tpOk) ceil.lin *= undb((ceilDb - got.truePeak) - 0.05);
    const e = target - got.integrated;
    if(tpOk && Math.abs(e) < bestErr){ bestErr = Math.abs(e); best = g; }
    if(Math.abs(e) < 0.1 && tpOk) return g;
    let slope = 1;
    if(!isNaN(prevG) && Math.abs(g - prevG) > 1e-6){ slope = (got.integrated - prevL) / (g - prevG); slope = Math.max(0.1, Math.min(1, slope)); }
    prevG = g; prevL = got.integrated;
    if(tpOk || Math.abs(e) >= 0.1) g = Math.min(gMax, g + Math.max(-12, Math.min(12, e / slope)));
    if(g === prevG) break;   // tavana dayandı
  }
  return bestErr < Number.MAX_VALUE ? best : g;
}
/** Engine.tpSafeCeil: the limiter holds sample peaks; inter-sample (true) peaks can still exceed the ceiling. With the
 *  final gain the limited result's true peak is measured; above ceilDb the ceiling drops by the excess + 0.05 dB (max 3). */
async function tpSafeCeil(r, a, b, sr, gain, ceilDb, ceilLin, p){
  let c = ceilLin;
  for(let it = 0; it < 3; it++){
    const lm = new D.LoudMeter(sr);
    await D.gainLimit(r, a, b, sr, gain, c, (f, o, n) => lm.push(f, o, n), subP(p, it / 3, (it + 1) / 3));
    const tp = lm.result().truePeak;
    if(!(tp > ceilDb)) break;
    c *= undb(ceilDb - tp - 0.05);
  }
  return c;
}
async function scanPeakR(r, a, b, p){ const buf = new Float32Array(32768); let pk = 0; for(let pos = a; pos < b;){ const c = Math.min(buf.length, b - pos); r.read(pos, buf, 0, c); for(let i = 0; i < c; i++){ const v = Math.abs(buf[i]); if(v > pk) pk = v; } pos += c; if(p) await p((pos - a) / Math.max(1, b - a)); } return pk; }
function flatBands(a){
  if(!Array.isArray(a) || !a.length) throw new Error('EQ bandı yok');
  const b = []; for(const x of a){ for(let k = 0; k < 4; k++){ const v = +x[k]; if(!isFinite(v)) throw new Error('EQ bandı geçersiz'); b.push(v); } } return b;
}
const dflt = (v, d) => (v == null || v === '' || !isFinite(+v)) ? d : +v;
const compParams = st => ({thr: dflt(st.thr, -20), ratio: dflt(st.ratio, 2), knee: dflt(st.knee, 6), atk: dflt(st.atk, 10), rel: dflt(st.rel, 120),
  makeup: dflt(st.makeup, 0), rms: st.rms !== false, expThr: dflt(st.expThr, -60), expRatio: dflt(st.expRatio, 1)});
const deessParams = st => ({thr: dflt(st.thr, -28), center: dflt(st.center, 6000), bw: dflt(st.bw, 4000), multi: st.multi !== false, maxRed: dflt(st.maxRed, 8)});
const warmup = sr => Math.ceil(sr / FX_HOP) * FX_HOP;
const parseJ = j => { try { const o = JSON.parse(j || '{}'); return o && typeof o === 'object' ? o : {}; } catch(e){ return {}; } };
const fxUsesDeclip = steps => steps.some(st => st && st.on !== false && st.t === 'declip');

/** one tool or a chain on the target (selection / whole take): one history step */
function fxJob(op, busyLbl, label, a, b, steps){
  if(!cur) return err('Proje açık değil');
  const r = fullIfEmpty(a, b); if(r[1] <= r[0]) return err('İşlenecek ses yok');
  if(fxUsesDeclip(steps) && !D.hasDeclip()) return err(DECLIP_MISSING);
  const sr = cur.sr, kinds = stepKinds(steps);
  return startJob(op, busyLbl, async () => {
    let info = null;
    procKinds = kinds;
    try { await replaceProcessed(label, r[0], r[1], Math.floor(sr / 20), async (e, A, B, out) => {
      const pre = warmup(sr), fx = new Fx(sr, r[0], r[1], A - pre, B, false);
      let skip = pre;
      await fx.run(steps, e, (f, o, n) => { const k = Math.min(n, skip); skip -= k; if(n > k) out.append(f, o + k, n - k); }, fxTick);
      info = fx.info;
    }); } finally { procKinds = null; }
    return info;
  });
}
/** preview of [a, a+n): steps in memory; level steps measure only this window; gain reduction per FX_HOP */
async function fxPreview(op, prm, e, a, out, n, sr){
  let steps;
  if(op === 'chain') steps = Array.isArray(prm.steps) ? prm.steps : [];
  else steps = [Object.assign({}, prm, {t: op})];
  if(fxUsesDeclip(steps) && !D.hasDeclip()) throw new Error(DECLIP_MISSING);
  const pre = warmup(sr), fx = new Fx(sr, a, a + n, a - pre, a + n + 4096, true), gn = Math.ceil(n / FX_HOP);
  fx.grA = a;
  for(const st of steps){ if(!st || st.on === false) continue; if(st.t === 'comp' && !fx.grComp) fx.grComp = new Float32Array(gn); if(st.t === 'deess' && !fx.grDeess) fx.grDeess = new Float32Array(gn); }
  let skip = pre, w = 0;
  await fx.run(steps, e, (f, o, m) => { const k = Math.min(m, skip); skip -= k; const c = Math.min(m - k, n - w); if(c > 0){ out.set(f.subarray(o + k, o + k + c), w); w += c; } }, fxTick);
  const res = {info: fx.info};
  if(fx.grComp || fx.grDeess){
    const arr = g => Array.from(g, v => Math.round(Math.max(0, v) * 10) / 10);
    res.gr = {hop: FX_HOP, sr}; if(fx.grComp) res.gr.comp = arr(fx.grComp); if(fx.grDeess) res.gr.deess = arr(fx.grDeess);
  }
  return res;
}
const FX_OPS = new Set(['eq', 'comp', 'deess', 'dc', 'declip', 'chain']);

/** mmse: "Müzikal gürültüyü azalt" (setting nrMmse, default off) -> ax_noise_reduce2 */
const nrMmse = j => { const v = j && j.mmse; return v != null ? !!v : settings.nrMmse === true; };
function nrJob(op, a, b, redDb, sensDb, label, mmse){
  const prof = cur.noise; if(mmse == null) mmse = nrMmse(null) && Premium.has('mmse');   // auto clean runs without MMSE when locked
  return startJob(op, 'Gürültü azaltılıyor', async () => {
    const sr = cur.sr;
    // all cores: chunks with context go to the Web Worker pool (C core in WebAssembly), results kept in order
    await replaceProcessed(label, a, b, Math.floor(sr / 20), async (e, A, B, out) => {
      await D.parallelNR(e, A, B, sr, prof, redDb, sensDb, out, prog, mmse);
    });
    return {a, b, db:redDb, mmse};
  });
}
/** Processes [A,B) in chunks (fn fills buf with processed samples of [c0,c0+n)), appending to out, yielding between chunks. */
async function chunked(A, B, chunk, fn, out){
  for(let c0 = A; c0 < B;){ const n = Math.min(chunk, B - c0), buf = new Float32Array(n); fn(buf, c0, n); out.append(buf, 0, n); c0 += n; await prog((c0 - A) / Math.max(1, B - A)); }
}

// =====================================================================================
// state
// =====================================================================================
function state(){
  const p = cur; if(!p) return J({open:false});
  return J({ok:true, open:true, id:p.id, name:p.name, sr:p.sr, bps:4, len:p.length(), canUndo:p.undo.length > 0, canRedo:p.redo.length > 0,
    undoLabel:p.undoLabel(), redoLabel:p.redoLabel(), clip: clip && clipProject === p.id ? clipLen : 0, noise:!!p.noise, noiseSrc: p.noise ? (p.noiseA < 0 ? 'room' : 'sel') : '',
    noiseA:p.noiseA, noiseB:p.noiseB, segs:p.segs.length, roomDb: p.roomDb != null ? p.roomDb : -999,
    // 0.10.0: the main page is voice only; music lives in the montage (state().montage: null | {stale})
    bed: legacyMusic ? bedOut(p.bed, p.bedListen) : null, mixLen: legacyMusic ? p.mixLen() : p.length(),
    bedClip: legacyMusic && bedBoard && bedBoardProject === p.id ? bedBoard.span : 0,
    montage: p.montage ? {stale: p.montage.stale()} : null});
}
const closingSaves = new Map();   // id -> last save of a closed project (a quick reopen waits for it: montage kv)
function closeProject(){
  stopPlay();
  if(cur){ const p = cur, sv = p.save(); closingSaves.set(p.id, sv); sv.finally(() => { if(closingSaves.get(p.id) === sv) closingSaves.delete(p.id); }); }
  cur = null; clip = null;
}

// =====================================================================================
// export / import
// =====================================================================================
async function renderRange(e, a, b){ const n = b - a, out = new Float32Array(n); const C = 1 << 18; for(let p = 0; p < n; p += C){ e.read(a + p, out, p, Math.min(C, n - p)); await prog(0.3 * p / n); } return out; }
/** Sample-rate conversion with the core's windowed-sinc resampler (identical to the Android export). */
async function resample(x, sr, outSr){ return D.resample(x, sr, outSr); }
function wav(x, sr, bits){
  const bps = bits / 8, n = x.length, data = n * bps, ab = new ArrayBuffer(44 + data), v = new DataView(ab);
  const s = (o, t) => { for(let i = 0; i < t.length; i++) v.setUint8(o + i, t.charCodeAt(i)); };
  s(0, 'RIFF'); v.setUint32(4, 36 + data, true); s(8, 'WAVE'); s(12, 'fmt '); v.setUint32(16, 16, true); v.setUint16(20, 1, true); v.setUint16(22, 1, true);
  v.setUint32(24, sr, true); v.setUint32(28, sr * bps, true); v.setUint16(32, bps, true); v.setUint16(34, bits, true); s(36, 'data'); v.setUint32(40, data, true);
  let o = 44, seed = 22222;
  const rnd = () => { seed = (seed * 16807) % 2147483647; return seed / 2147483647; };
  if(bits === 16){ for(let i = 0; i < n; i++){ const d = (rnd() - rnd()); v.setInt16(o, clip16(Math.max(-1, Math.min(1, x[i])) * 32767 + d), true); o += 2; } }
  else { for(let i = 0; i < n; i++){ const q = Math.round(Math.max(-1, Math.min(1, x[i])) * 8388607); v.setUint8(o, q & 255); v.setUint8(o+1, (q >> 8) & 255); v.setUint8(o+2, (q >> 16) & 255); o += 3; } }
  return new Blob([ab], {type:'audio/wav'});
}
/** WAV writer for long takes: the range is rendered, (re)sampled and converted block by block into small Blob
 *  parts, so a 60-minute export never needs the whole take as one float array. bits: 16 (TPDF dither), 24, 32 (float). */
async function wavStream(e, a, b, sr, outSr, bits){
  const fl = bits === 32, bps = bits / 8, parts = [];
  let seed = 22222, n = 0;
  const rnd = () => { seed = (seed * 16807) % 2147483647; return seed / 2147483647; };
  const sink = (y, off, k) => {
    const ab = new ArrayBuffer(k * bps), v = new DataView(ab);
    if(fl){ const f = new Float32Array(ab); f.set(y.subarray(off, off + k)); }
    else if(bits === 16){ for(let i = 0; i < k; i++){ const d = (rnd() - rnd()); v.setInt16(i * 2, clip16(Math.max(-1, Math.min(1, y[off + i])) * 32767 + d), true); } }
    else { for(let i = 0, o = 0; i < k; i++, o += 3){ const q = Math.round(Math.max(-1, Math.min(1, y[off + i])) * 8388607); v.setUint8(o, q & 255); v.setUint8(o+1, (q >> 8) & 255); v.setUint8(o+2, (q >> 16) & 255); } }
    parts.push(ab); n += k;
  };
  await D.resampleStream(e, a, b, sr, outSr, sink, f => prog(0.95 * f));
  const data = n * bps, hl = fl ? 58 : 44, h = new ArrayBuffer(hl), v = new DataView(h);
  const t = (o, x) => { for(let i = 0; i < x.length; i++) v.setUint8(o + i, x.charCodeAt(i)); };
  t(0, 'RIFF'); v.setUint32(4, hl - 8 + data, true); t(8, 'WAVE'); t(12, 'fmt ');
  v.setUint32(16, fl ? 18 : 16, true); v.setUint16(20, fl ? 3 : 1, true); v.setUint16(22, 1, true);
  v.setUint32(24, outSr, true); v.setUint32(28, outSr * bps, true); v.setUint16(32, bps, true); v.setUint16(34, bits, true);
  let o = 36;
  if(fl){ v.setUint16(36, 0, true); t(38, 'fact'); v.setUint32(42, 4, true); v.setUint32(46, n, true); o = 50; }
  t(o, 'data'); v.setUint32(o + 4, data, true);
  return new Blob([h, ...parts], {type:'audio/wav'});
}
async function mp3(x, sr, kbps){
  if(!window.lamejs) throw new Error('MP3 kodlayıcı yüklenemedi');
  const enc = new lamejs.Mp3Encoder(1, sr, kbps), parts = [], B = 1152 * 16, i16 = new Int16Array(B);
  for(let p = 0; p < x.length; p += B){
    const n = Math.min(B, x.length - p);
    for(let i = 0; i < n; i++) i16[i] = clip16(Math.max(-1, Math.min(1, x[p + i])) * 32767);
    const o = enc.encodeBuffer(n === B ? i16 : i16.subarray(0, n)); if(o.length) parts.push(new Uint8Array(o));
    if((p / B) % 8 === 0) await prog(0.4 + 0.6 * p / x.length);
  }
  const f = enc.flush(); if(f.length) parts.push(new Uint8Array(f));
  return new Blob(parts, {type:'audio/mpeg'});
}
async function m4a(x, sr, kbps){
  if(!window.AudioEncoder || !window.Mp4Muxer) throw new Error('Bu tarayıcı M4A (AAC) kodlayamıyor. MP3 ya da WAV seçin.');
  const outSr = [48000, 44100].includes(sr) ? sr : 48000;
  if(outSr !== sr) x = await resample(x, sr, outSr);
  const cfg = {codec:'mp4a.40.2', sampleRate:outSr, numberOfChannels:1, bitrate:kbps * 1000};
  const sup = await AudioEncoder.isConfigSupported(cfg); if(!sup || !sup.supported) throw new Error('Bu tarayıcı M4A (AAC) kodlayamıyor. MP3 ya da WAV seçin.');
  const muxer = new Mp4Muxer.Muxer({target: new Mp4Muxer.ArrayBufferTarget(), audio:{codec:'aac', sampleRate:outSr, numberOfChannels:1}, fastStart:'in-memory'});
  let failure = null;
  const enc = new AudioEncoder({output:(c, m) => muxer.addAudioChunk(c, m), error: e => { failure = e; }});
  enc.configure(cfg);
  const F = 4096;
  for(let p = 0; p < x.length; p += F){
    const n = Math.min(F, x.length - p);
    enc.encode(new AudioData({format:'f32', sampleRate:outSr, numberOfFrames:n, numberOfChannels:1, timestamp: Math.round(p / outSr * 1e6), data: x.slice(p, p + n)}));
    if((p / F) % 32 === 0) await prog(0.4 + 0.6 * p / x.length);
  }
  await enc.flush(); if(failure) throw failure;
  muxer.finalize();
  return new Blob([muxer.target.buffer], {type:'audio/mp4'});
}
/** reader [a, b) -> lastExport (WAV streamed; MP3/M4A rendered); returns {name, bytes, mime} */
async function exportReader(er, a, b, sr, outSr, fmt, kbps, name){
  const f32 = fmt === 'wav32' || fmt === 'wav32f';
  if(/^wav/.test(fmt)){
    const blob = await wavStream(er, a, b, sr, outSr, f32 ? 32 : fmt === 'wav24' ? 24 : 16);
    lastExport = {blob, name: name + '.wav', mime: blob.type};
    return {name: lastExport.name, bytes: blob.size, mime: blob.type};
  }
  let x = await renderRange(er, a, b);
  x = await resample(x, sr, outSr); await prog(0.4);
  let blob, ext;
  if(fmt === 'mp3'){ blob = await mp3(x, outSr, kbps || 192); ext = 'mp3'; }
  else if(fmt === 'm4a'){ blob = await m4a(x, outSr, Math.min(256, kbps || 192)); ext = 'm4a'; }
  else { blob = wav(x, outSr, fmt === 'wav24' ? 24 : 16); ext = 'wav'; }
  lastExport = {blob, name: name + '.' + ext, mime: blob.type};
  return {name: lastExport.name, bytes: blob.size, mime: blob.type};
}
const safeName = s => (String(s || 'Auxera').replace(/[\\/:*?"<>|]+/g, '-').trim() || 'Auxera').slice(0, 80);

function filePicker(accept, cb, onCancel){
  const i = document.createElement('input'); i.type = 'file'; i.accept = accept; i.style.display = 'none';
  i.onchange = () => { const f = i.files && i.files[0]; i.remove(); if(f) cb(f); else if(onCancel) onCancel(); };
  if(onCancel) i.addEventListener('cancel', () => { i.remove(); onCancel(); });
  document.body.appendChild(i); i.click();
}
async function decodeFile(file, sr){
  const ab = await file.arrayBuffer();
  const OAC = window.OfflineAudioContext || window.webkitOfflineAudioContext;
  const oc = new OAC(1, 1, sr);
  const buf = await new Promise((res, rej) => { const p = oc.decodeAudioData(ab, res, rej); if(p && p.then) p.then(res, rej); });
  const n = buf.length, ch = buf.numberOfChannels, out = new Float32Array(n);
  for(let c = 0; c < ch; c++){ const d = buf.getChannelData(c); for(let i = 0; i < n; i++) out[i] += d[i] / ch; }
  return {x: out, sr: buf.sampleRate};
}
/** RIFF/RF64 WAVE header: {sr, ch, bits, fmt (1 int / 3 float), align, data offset, data bytes} or null */
async function wavProbe(file){
  const rd = async (a, n) => new DataView(await file.slice(a, a + n).arrayBuffer());
  const h = await rd(0, 12); if(h.byteLength < 12) return null;
  const id = String.fromCharCode(h.getUint8(0), h.getUint8(1), h.getUint8(2), h.getUint8(3));
  if((id !== 'RIFF' && id !== 'RF64') || h.getUint32(8, false) !== 0x57415645) return null;   // 'WAVE'
  let pos = 12, fmt = null, ds64 = 0;
  while(pos + 8 <= file.size){
    const c = await rd(pos, 8), cid = String.fromCharCode(c.getUint8(0), c.getUint8(1), c.getUint8(2), c.getUint8(3)), size = c.getUint32(4, true);
    if(cid === 'ds64'){ const d = await rd(pos + 8, 28); ds64 = d.getUint32(16, true) + d.getUint32(20, true) * 4294967296; }
    else if(cid === 'fmt '){
      const f = await rd(pos + 8, Math.min(size, 40));
      let tag = f.getUint16(0, true); if(tag === 0xFFFE && size >= 26) tag = f.getUint16(24, true);
      fmt = {tag, ch: f.getUint16(2, true), sr: f.getUint32(4, true), align: f.getUint16(12, true), bits: f.getUint16(14, true)};
    } else if(cid === 'data'){
      if(!fmt) return null;
      const ok = (fmt.tag === 1 && [8, 16, 24, 32].includes(fmt.bits)) || (fmt.tag === 3 && (fmt.bits === 32 || fmt.bits === 64));
      if(!ok || !fmt.ch || !fmt.sr || fmt.align !== fmt.ch * fmt.bits / 8) return null;
      let bytes = (id === 'RF64' && size === 0xFFFFFFFF) ? ds64 : size;
      bytes = Math.min(bytes || Infinity, file.size - (pos + 8));
      return Object.assign(fmt, {off: pos + 8, bytes: bytes - bytes % fmt.align});
    }
    pos += 8 + size + (size & 1);
  }
  return null;
}
/** Streams the WAV data as mono float (channels averaged, like the decoder path) to emit(x, n). */
async function wavRead(file, w, emit, tick, checkpoint){
  const frames = Math.floor(w.bytes / w.align), F = 1 << 18, out = new Float32Array(F), bps = w.bits / 8;
  let lastSave = performance.now();
  for(let f0 = 0; f0 < frames; f0 += F){
    const n = Math.min(F, frames - f0), v = new DataView(await file.slice(w.off + f0 * w.align, w.off + (f0 + n) * w.align).arrayBuffer());
    for(let i = 0; i < n; i++){
      let acc = 0;
      for(let c = 0, o = i * w.align; c < w.ch; c++, o += bps){
        let x;
        if(w.tag === 3) x = w.bits === 32 ? v.getFloat32(o, true) : v.getFloat64(o, true);
        else if(w.bits === 16) x = v.getInt16(o, true) / 32768;
        else if(w.bits === 24){ const q = v.getUint8(o) | (v.getUint8(o + 1) << 8) | (v.getInt8(o + 2) << 16); x = q / 8388608; }
        else if(w.bits === 32) x = v.getInt32(o, true) / 2147483648;
        else x = (v.getUint8(o) - 128) / 128;
        acc = Math.fround(acc + Math.fround(x));
      }
      out[i] = w.ch === 1 ? acc : Math.fround(acc / w.ch);
    }
    emit(out, n);
    await tick((f0 + n) / frames);
    // long files: write what we have every few seconds so memory holds only the take, not a backlog
    if(checkpoint && performance.now() - lastSave > 4000){ lastSave = performance.now(); await checkpoint(); }
  }
}
function decodeText(buf){
  let off = 0; const u = new Uint8Array(buf);
  if(u[0] === 0xEF && u[1] === 0xBB && u[2] === 0xBF) off = 3;
  try { return new TextDecoder('utf-8', {fatal:true}).decode(u.subarray(off)); }
  catch(e){ try { return new TextDecoder('windows-1254').decode(u.subarray(off)); } catch(e2){ return new TextDecoder().decode(u.subarray(off)); } }
}

let specLatest = 0;

// =====================================================================================
// the bridge
// =====================================================================================
const AX = window.AX = {
  // ---- settings / platform ----
  settings: () => J(settings),
  setSettings: j => { try { const o = JSON.parse(j); if('fxChains' in o && !Premium.has('mastering')) delete o.fxChains; Object.assign(settings, o);
    if('dev' in o){ const d = MIC.devs[(+o.dev || 0) - 1]; settings.devId = d ? d.deviceId : ''; }
    if('ch' in o && MIC.node && MIC.node.port) MIC.node.port.postMessage({ch: settings.ch || 'mix'});
    saveSettings(); } catch(e){} },
  resetSettings: () => { const intro = !!settings.introDone; settings = Object.assign({}, DEF, {introDone:intro}); saveSettings(); return J(settings); },
  busy: () => busy,
  version: () => "web 0.12.0",
  hasMic: () => MIC.granted,
  askMic: () => {
    ctx();
    navigator.mediaDevices.getUserMedia({audio:true}).then(s => { s.getTracks().forEach(t => t.stop()); MIC.granted = true; refreshDevices(); emit('perm', {mic:true}); })
      .catch(() => emit('perm', {mic:false}));
  },
  devices: () => J(MIC.devs.map((d, i) => ({id: i + 1, kind: d.label ? d.label.replace(/\s*\([0-9a-f]{4}:[0-9a-f]{4}\)\s*$/i, '') : 'Mikrofon ' + (i + 1), name:'', type:0}))),
  orient: () => {}, exitApp: () => {},
  // ---- projects ----
  projects: () => J([...metas.values()].sort((a, b) => b.modified - a.modified).map(m => ({id:m.id, name:m.name, len:m.len || 0, sr:m.sr, modified:m.modified,
    bytes:(m.sources || []).reduce((t, s) => t + s[1] * 4, 0)}))),
  create: name => {
    closeProject();
    const id = 'p' + Date.now();
    const p = new Project({id, name: (name && name.trim()) || 'Yeni kayıt', sr: +settings.sr || 48000, store: newStoreKind()});
    p.loaded = true; cur = p; p.save();
    return state();
  },
  open: id => {
    if(cur && cur.id === id) return state();
    closeProject();
    const m = metas.get(id); if(!m) return err('Proje açılamadı');
    // structure is known from the index; audio streams in from storage
    const p = new Project(m); p.segs = segsFrom(m.segs); cur = p;
    busy = true; busyLabel = 'Proje yükleniyor'; progress = 0; emit('busy', {});
    loadProject(id).then(lp => { if(cur === p){ cur = lp; } busy = false; emit('job', {op:'load', ok:true, state:JSON.parse(state())}); })
      .catch(e => { busy = false; cur = null; emit('job', {op:'load', ok:false, error:'Proje açılamadı: ' + (e && e.message || e)}); });
    return state();
  },
  close: () => closeProject(),
  rename: (id, n) => {
    if(!n || !n.trim()) return err('Ad boş olamaz');
    if(cur && cur.id === id){ cur.name = n.trim(); cur.save(); return state(); }
    const m = metas.get(id); if(!m) return err('Proje bulunamadı');
    m.name = n.trim(); tx(['proj'], 'readwrite', t => { t.objectStore('proj').put(m, id); });
    return J({ok:true});
  },
  remove: id => {
    if(cur && cur.id === id){ stopPlay(); clearTimeout(cur.saveT); cur.deleted = true; cur = null; }
    const m = metas.get(id); metas.delete(id);
    tx(['proj', 'chunk', 'kv'], 'readwrite', t => { t.objectStore('proj').delete(id); t.objectStore('chunk').delete(crange(id)); t.objectStore('kv').delete(mtKv(id)); })
      .then(() => m && m.store === 'opfs' ? OPFS.remove(id) : null).catch(e => console.error(e)).then(refreshStorage);
    return J({ok:true});
  },
  duplicate: id => {
    if(rec || busy) return err('Önce kayıt ya da işlemin bitmesini bekleyin');
    const m = metas.get(id); if(!m) return err('Proje bulunamadı');
    const save = (cur && cur.id === id) ? cur.save() : Promise.resolve();
    const nid = 'p' + Date.now(), nm = JSON.parse(J(m)); nm.id = nid; nm.name = m.name + ' (kopya)'; nm.modified = nm.created = Date.now();
    metas.set(nid, nm);
    const job = save.then(async () => {
      await storeOf(m).copy(id, nid);
      const md = await tx(['kv'], 'readonly', t => rq(t.objectStore('kv').get(mtKv(id)))).catch(() => null);
      await tx(['proj', 'kv'], 'readwrite', t => { if(md) t.objectStore('kv').put(md, mtKv(nid)); t.objectStore('proj').put(nm, nid); });
    }).finally(() => pendingCopy.delete(nid));
    pendingCopy.set(nid, job);
    return J({ok:true});
  },
  state,
  importFile: () => filePicker('audio/*,.wav,.mp3,.m4a,.aac,.flac,.ogg,.opus,.aif,.aiff,.caf', file => AX.importBlob(file)),
  /** import a File (picker, drag and drop, "Open with" from the desktop) */
  importBlob: file => {
    if(busy || rec || !file) return err('Şu an dosya açılamaz');
    closeProject();
    setTimeout(() => emit('busy', {}), 0);
    return startJob('import', 'Dosya içe aktarılıyor', async () => {
      await prog(0.02);
      const id = 'p' + Date.now(), name = (file.name || '').replace(/\.[A-Za-z0-9]{2,5}$/, '') || 'İçe aktarılan';
      const info = await wavProbe(file).catch(() => null);
      let p, s;
      if(info){
        // WAV/RF64/BWF: read straight from the file in blocks at its own rate (no decode of the whole file)
        p = new Project({id, name, sr: info.sr, store: newStoreKind()}); s = p.newSource();
        try { await wavRead(file, info, (x, n) => s.append(x, 0, n), f => prog(0.02 + 0.9 * f), () => p.flushAudio()); }
        catch(e){ storeOf(p).remove(id).catch(() => {}); throw e; }
      } else {
        const d = await decodeFile(file, +settings.sr || 48000);
        p = new Project({id, name, sr: d.sr, store: newStoreKind()}); s = p.newSource();
        for(let o = 0; o < d.x.length; o += 1 << 18){ s.append(d.x, o, Math.min(1 << 18, d.x.length - o)); await prog(0.1 + 0.8 * o / d.x.length); if((o >> 18) % 32 === 31) await p.flushAudio(); }
      }
      s.finish();
      if(s.len <= 0) throw new Error('Dosyada ses yok');
      p.segs = [seg(s.id, 0, s.len, 1)]; p.first = p.segs; p.loaded = true;
      await p.save(); cur = p; refreshStorage();
      return {id};
    }, true);
  },
  // ---- waveform data ----
  peaks: (start, spp, cols) => cur ? b64i16(cur.edl().peaks(start, Math.max(1e-3, spp), Math.min(cols, 8192))) : '',
  samples: (start, n) => {
    if(!cur || n <= 0) return '';
    n = Math.min(n, 1 << 16); const f = new Float32Array(n); cur.edl().read(Math.floor(start), f, 0, n);
    const s = new Int16Array(n); for(let i = 0; i < n; i++) s[i] = clip16(f[i] * 32767); return b64i16(s);
  },
  spectrum: (id, start, spp, cols, rows) => {
    const p = cur; if(!p || cols <= 0 || rows <= 0) return '';
    cols = Math.min(cols, 1024); rows = Math.min(rows, 256); specLatest = id;
    setTimeout(async () => {
      if(specLatest !== id || cur !== p) return;
      const out = await D.spectrogramPar(p.edl(), p.length(), start, Math.max(1e-3, spp), cols, rows, p.sr);
      if(specLatest === id) emit('spec', {id, cols, rows, data: b64Bytes(out)});
    }, 0);
    return J({ok:true});
  },
  // ---- playback ----
  play: (from, to) => {
    stopPlay();
    const p = cur; if(!p || rec) return err('Şu an çalınamaz');
    if(!p.loaded || p.loading || p.needsLoad()){ kickResident(); return err('Ses yükleniyor, birazdan tekrar deneyin'); }
    // 0.9.0: with music (and listening on) playback runs to the mix end (music may go on after the voice)
    const lm = legacyMusic && p.bed, len = lm && p.bedListen ? p.mixLen() : p.length(), a = Math.max(0, Math.floor(from)), b = to <= 0 ? len : Math.min(len, Math.floor(to));
    if(a >= b) return err('Çalınacak ses yok');
    const pl = player = new Player(lm ? playReader(p) : p.edl(), p.sr, a, b, playDone);   // 0.10.0: voice only (legacy test mode: the 0.9.x mix)
    pl.start();
    return J({ok:true});
  },
  stop: () => stopPlay(),
  pos: () => player ? player.position() : -1,
  level: () => {
    if(rec) return rec.level + ',' + rec.rms;
    if(!player || !cur) return '';
    const v = levelAt(mixReader(player.e) ? histReader(player) : player.e, player.rel()); return v[0] + ',' + v[1];
  },
  // ---- recording ----
  recPrepare: a => recStartImpl('insert', a, a, true),
  recStart: (mode, a, b) => recStartImpl(mode, a, b, false),
  recGo: () => { if(rec){ rec.clipped = false; rec.testing = false; if(cur) monBegin(rec, cur); if(MIC.stream) monMicReady(rec); } },
  recGain: d => { if(!Premium.has('gain')) return; if(rec) rec.gainLin = undb(d); settings.inGain = d; saveSettings(); },
  recStop: () => { if(rec) finishRec(rec); stopPlay(); },
  recPause: on => { if(rec){ const was = rec.paused; rec.paused = !!on; if(was !== rec.paused) monPause(rec, rec.paused); } },
  recState: () => {
    const r = rec; if(!r) return J({on:false});
    const free = Math.max(0, (storageEst.quota || 0) - (storageEst.usage || 0));
    return J({on:true, t:r.src.len, lvl:r.level, rms:r.rms, clip:r.clipped, paused:r.paused, pre:r.discard > 0 || r.alignFrame != null, started:r.started,
      blocks:r.src.nBlocks, srcMode: settings.src === 'voice' ? 'voice' : 'unprocessed', ext:false, fmt:'32-bit float',
      room: r.roomLen > 0 && !r.roomDone, roomLen:r.roomLen, roomPos:r.roomFill, test:r.testing, gaps:r.gaps || 0, roomDb: r.roomDone ? r.roomDb : -999, free: free || 5e9, bytesPerSec: cur.sr * 4, low:false,
      ...(r.mon ? {mon:{active:r.mon.active, mode:r.mon.mode, stopped:r.mon.stopped && r.mon.stopped !== 'end' ? r.mon.stopped : null, musicPos: r.mon.play && actx ? r.mon.play.at(actx.currentTime) : r.mon.musicStart}} : {})});
  },
  recPeaks: from => {
    const r = rec; if(!r) return '';
    const s = r.src, nb = s.nBlocks; if(from < 0) from = 0; if(from >= nb) return '';
    if(nb - from > 4096) from = nb - 4096;
    return b64i16(s.pk.slice(from * 2, nb * 2));
  },
  // ---- editing ----
  copy: (a, b) => { const g = guard(); if(g) return err(g); let r = range(a, b); if(r[1] <= r[0]) return err('Seçim yok'); r = snapRange(cur, r);
    clip = cur.slice(r[0], r[1]); clipLen = r[1] - r[0]; clipProject = cur.id; return done(); },
  cut: (a, b) => { const g = guard(); if(g) return err(g); stopPlay(); let r = range(a, b); if(r[1] <= r[0]) return err('Seçim yok'); r = snapRange(cur, r);
    clip = cur.slice(r[0], r[1]); clipLen = r[1] - r[0]; clipProject = cur.id; cur.commit('Kes', cur.replaced(r[0], r[1], null)); return done({cursor:r[0]}); },
  del: (a, b) => { const g = guard(); if(g) return err(g); stopPlay(); let r = range(a, b); if(r[1] <= r[0]) return err('Seçim yok'); r = snapRange(cur, r);
    cur.commit('Sil', cur.replaced(r[0], r[1], null)); return done({cursor:r[0]}); },
  crop: (a, b) => { const g = guard(); if(g) return err(g); stopPlay(); let r = range(a, b); if(r[1] <= r[0]) return err('Seçim yok'); r = snapRange(cur, r);
    cur.commit('Kırp', cur.slice(r[0], r[1])); return done({cursor:0}); },
  paste: (a, b) => { const g = guard(); if(g) return err(g); if(!clip || clipProject !== cur.id) return err('Pano boş'); stopPlay();
    let r = range(a, b); if(r[1] > r[0]) r = snapRange(cur, r); else { r[0] = snap(cur, r[0]); r[1] = r[0]; }
    cur.commit('Yapıştır', cur.replaced(r[0], r[1], clip)); return done({selA:r[0], selB:r[0] + clipLen}); },
  mute: (a, b) => { const g = guard(); if(g) return err(g); let r = range(a, b); if(r[1] <= r[0]) return err('Seçim yok'); r = snapRange(cur, r);
    cur.commit('Sustur', cur.withRegions([r], 0)); return done(); },
  insertSilence: (pos, ms) => { const g = guard(); if(g) return err(g); const r = range(pos, pos), n = Math.max(1, Math.floor(ms / 1000 * cur.sr)), at = snap(cur, r[0]);
    cur.commit('Sessizlik ekle', cur.replaced(at, at, [seg(SIL, 0, n, 1)])); return done({selA:at, selB:at + n}); },
  gain: (a, b, d) => { const g = guard(); if(g) return err(g); let r = range(a, b); if(r[1] <= r[0]) r = [0, cur.length()];
    cur.commit('Gain ' + (d >= 0 ? '+' : '') + d.toFixed(1) + ' dB', cur.withRegions([r], undb(d))); return done(); },
  undo: () => { if(rec || busy || !cur) return err('Şu an geri alınamaz'); stopPlay(); cur.doUndo(); return done(); },
  redo: () => { if(rec || busy || !cur) return err('Şu an yinelenemez'); stopPlay(); cur.doRedo(); return done(); },
  history: () => {
    const p = cur; if(!p) return err('Proje açık değil');
    const n = p.undo.length, states = [], labels = [], beds = [];
    for(let k = 0; k <= n; k++){ states.push(k < n ? p.undo[k].segs : p.segs); beds.push(k < n ? p.undo[k].bed : p.bed); labels.push(k === 0 ? 'Başlangıç' : p.undo[k-1].label); }
    for(let j = p.redo.length - 1; j >= 0; j--){ states.push(p.redo[j].segs); beds.push(p.redo[j].bed); labels.push(p.redo[j].label); }
    let orig = -1; const items = [];
    for(let k = 0; k < states.length; k++){ const len = total(states[k]); if(orig < 0 && len > 0) orig = k; const l = labels[k];
      items.push({l, t: k < n ? 'u' : k === n ? 'c' : 'r', len, rec: /^(Kayıt|Düzeltme kaydı|Kurtarılan)/.test(l), bed: !!beds[k]}); }
    const firstIn = p.first && orig >= 0 && states[orig] === p.first && bedSame(beds[orig] || null, p.firstBed);
    return J({ok:true, items, cur:n, orig: firstIn ? orig : -1, hasFirst: !!p.first, atFirst: p.atFirst()});
  },
  historyJump: k => {
    if(rec || busy || !cur) return err('Şu an yapılamaz'); stopPlay();
    const p = cur, max = p.undo.length + p.redo.length; if(k < 0 || k > max) return err('Geçersiz adım');
    while(p.undo.length > k) p.doUndo(); while(p.undo.length < k && p.redo.length) p.doRedo();
    return done();
  },
  revertOriginal: () => {
    if(rec || busy || !cur) return err('Şu an yapılamaz');
    const p = cur; if(!p.first) return err('Orijinal kayıt yok'); if(p.atFirst()) return done();
    // the original state is voice first AND bed firstBed (no bed in a normal project: reverting removes the bed)
    const isFirst = u => u.segs === p.first && bedSame(u.bed || null, p.firstBed);
    for(let k = 0; k < p.undo.length; k++) if(isFirst(p.undo[k])) return AX.historyJump(k);
    for(let j = p.redo.length - 1; j >= 0; j--) if(isFirst(p.redo[j])) return AX.historyJump(p.undo.length + (p.redo.length - j));
    stopPlay(); p.commitState('Orijinale dön', p.first, p.firstBed); return done();
  },
  // ---- processing ----
  normalize: (a, b, target) => { if(!cur) return err('Proje açık değil'); const r = fullIfEmpty(a, b);
    return startJob('normalize', 'Normalleştiriliyor', async () => {
      const pk = await scanPeak(cur.edl(), r[0], r[1]); if(pk < 1e-6) throw new Error('Seçimde ses yok');
      const f = undb(target) / pk; cur.commit('Normalleştir ' + target.toFixed(1) + ' dB', cur.withRegions([r], f)); cur.saveSoon();
      return {gainDb: db(f), peakDb: db(pk)};
    }); },
  fade: (a, b, inn) => { if(!cur) return err('Proje açık değil'); const r = range(a, b); if(r[1] <= r[0]) return err('Önce bir bölüm seçin'); const sr = cur.sr;
    return startJob('fade', inn ? 'Giriş yumuşatılıyor' : 'Çıkış yumuşatılıyor', async () => {
      await replaceProcessed(inn ? 'Yumuşak giriş' : 'Yumuşak çıkış', r[0], r[1], Math.floor(sr / 20), async (e, A, B, out) => {
        await copyRange(e, A, r[0], out);
        const buf = new Float32Array(1 << 15), n = r[1] - r[0];
        for(let pos = r[0]; pos < r[1];){
          const c = Math.min(buf.length, r[1] - pos); e.read(pos, buf, 0, c);
          for(let i = 0; i < c; i++){ const t = (pos - r[0] + i + 0.5) / n; let w = 0.5 - 0.5 * Math.cos(Math.PI * t); if(!inn) w = 1 - w; buf[i] *= w; }
          out.append(buf, 0, c); pos += c; await prog((pos - r[0]) / n);
        }
        if(inn) await copyRange(e, r[1], B, out); else out.append(new Float32Array(B - r[1]));
      });
      return null;
    }); },
  truncSilence: (a, b, thrDb, minMs, keepMs) => { if(!cur) return err('Proje açık değil'); const r = fullIfEmpty(a, b);
    return startJob('truncSilence', 'Sessizlikler kısaltılıyor', async () => {
      const sr = cur.sr, minLen = Math.floor(minMs / 1000 * sr), keep = Math.floor(keepMs / 1000 * sr), H = Math.max(1, Math.floor(sr / 100));
      const nf = Math.floor((r[1] - r[0]) / H); if(nf <= 0) return {count:0, removed:0};
      const e = await frameEnergy(cur.edl(), r[0], nf, H, true), thr = Math.pow(10, thrDb / 10), need = Math.max(minLen, keep + Math.floor(sr / 50));
      const cut = []; let removed = 0;
      for(let i = 0; i < nf;){
        if(e[i] >= thr){ i++; continue; }
        let j = i; while(j < nf && e[j] < thr) j++;
        const s0 = r[0] + i * H, s1 = r[0] + j * H;
        if(s1 - s0 >= need){ const drop = (s1 - s0) - keep; if(drop > 0){ const c0 = s0 + Math.floor(keep / 2); cut.push([c0, c0 + drop]); removed += drop; } }
        i = j;
      }
      if(!cut.length) return {count:0, removed:0};
      cur.commit('Sessizlikleri kısalt', cur.withRegions(cut, -1)); cur.save();
      return {count:cut.length, removed};
    }); },
  analyze: (a, b) => { if(!cur) return err('Proje açık değil'); const r = fullIfEmpty(a, b);
    return startJob('analyze', 'Seviyeler ölçülüyor', async () => {
      const sr = cur.sr, H = Math.max(1, Math.floor(sr / 100)), n = r[1] - r[0];
      if(n <= 0) return {peak:-240, rms:-240, floor:-240, speech:-240, digital:false, a:r[0], b:r[1]};
      const nf = Math.ceil(n / H), e = new Float32Array(nf), buf = new Float32Array(H * 4096), ed = cur.edl();
      let pk = 0, sum = 0;
      for(let i0 = 0; i0 < nf; i0 += 4096){
        const m = Math.min(4096, nf - i0), cnt = Math.min(m * H, n - i0 * H); ed.read(r[0] + i0 * H, buf, 0, cnt);
        for(let i = 0; i < m; i++){ const o = i * H, c = Math.min(H, cnt - o); let s = 0; for(let k = 0; k < c; k++){ const x = buf[o + k], ax = Math.abs(x); if(ax > pk) pk = ax; s += x * x; } sum += s; e[i0 + i] = s / Math.max(1, c); }
        await prog(0.5 * i0 / nf);
      }
      const L = {peak: db(pk), rms: 10 * Math.log10(sum / n + 1e-24), floor:-240, speech:-240, digital:false, a:r[0], b:r[1]};
      const win = Math.min(50, nf); let best = 1e30, ws = 0, zeros = 0;
      for(let i = 0; i < nf; i++){ ws += e[i]; if(e[i] < 1e-13) zeros++; if(i >= win){ ws -= e[i - win]; if(e[i - win] < 1e-13) zeros--; }
        if(i >= win - 1){ if(zeros === win) L.digital = true; else if(zeros === 0 && ws < best) best = ws; } }
      if(best < 1e29) L.floor = 10 * Math.log10(best / win + 1e-24);
      const srt = Float32Array.from(e).sort(), ref = srt[Math.min(nf - 1, Math.floor(nf * 0.95))], cutv = ref * 1e-3; let ss = 0, cn = 0;
      for(const v of e) if(v > cutv){ ss += v; cn++; }
      L.speech = cn ? 10 * Math.log10(ss / cn + 1e-24) : -240;
      const U = await D.loudness(cur.edl(), r[0], r[1], cur.sr, 1, f => prog(0.5 + 0.5 * f));
      const fin = v => isFinite(v) ? v : -240;
      Object.assign(L, {lufs: fin(U.integrated), lra: U.lra, mMax: fin(U.momentaryMax), sMax: fin(U.shortMax), tp: U.truePeak});
      return L;
    }); },
  noiseProfile: (a, b) => { if(!cur) return err('Proje açık değil'); const r = range(a, b);
    return startJob('noiseProfile', 'Gürültü örneği alınıyor', async () => {
      const p = cur, auto = r[1] - r[0] < p.sr / 4; let x = r[0], y = r[1];
      await prog(0.1);
      if(auto){ const q = D.quietestRegion(p.edl(), 0, p.length(), p.sr); if(!q) throw new Error("Sessiz bir bölüm bulunamadı. En az 0,3 sn'lik oda sesi seçin."); x = q[0]; y = q[1]; }
      p.noise = D.noiseProfile(p.edl(), x, y, p.sr); p.noiseA = x; p.noiseB = y; p.roomDb = null; p.save();
      return {a:x, b:y, auto};
    }); },
  noiseReduce: (a, b, redDb, sensDb, json) => {
    if(!Premium.has('gurultu')) return Premium.locked('gurultu');
    if(!cur) return err('Proje açık değil'); if(!cur.noise) return err('Önce gürültü örneği alın');
    const r = fullIfEmpty(a, b), mm = nrMmse(parseJ(json));
    if(mm && !Premium.has('mmse')) return Premium.locked('mmse');
    return nrJob('noiseReduce', r[0], r[1], redDb, sensDb, 'Gürültü azalt ' + Math.round(redDb) + ' dB' + (mm ? ' (müzikal gürültü azaltılmış)' : ''), mm);
  },
  breathDetect: (a, b, sens) => { if(!Premium.has('nefes')) return Premium.locked('nefes'); if(!cur) return err('Proje açık değil'); const r = fullIfEmpty(a, b);
    return startJob('breathDetect', 'Nefesler aranıyor', async () => {
      const out = [], ed = cur.edl();
      // whole-range statistics matter, so detect in one pass over the range; yield before/after
      await prog(0.05);
      const l = D.detectBreaths(ed, r[0], r[1], cur.sr, sens);
      for(const x of l){ out.push(x[0], x[1]); }
      await prog(1);
      return out;
    }); },
  breathApply: (regionsJson, dbv) => {
    if(!Premium.has('nefes')) return Premium.locked('nefes');
    const g = guard(); if(g) return err(g);
    let a; try { a = JSON.parse(regionsJson); } catch(e){ return err('Geçersiz bölge listesi'); }
    const l = []; for(let i = 0; i + 1 < a.length; i += 2) l.push([Math.floor(a[i]), Math.floor(a[i + 1])]);
    if(!l.length) return err('Seçili nefes yok');
    l.sort((x, y) => x[0] - y[0]);
    const f = dbv <= -90 ? 0 : undb(dbv);
    cur.commit(dbv <= -90 ? 'Nefesleri sustur' : 'Nefesleri kıs ' + Math.round(dbv) + ' dB', cur.withRegions(l, f));
    return done({count:l.length});
  },
  heal: (a, b) => {
    // Auto heal: the selection itself is rebuilt from the sound around it (AR fill up to 100 ms, else full-band spectral repair)
    if(!cur) return err('Proje açık değil');
    const r = range(a, b), sr = cur.sr;
    if(r[1] <= r[0]) return err('Önce onarılacak bölümü seçin');
    if(r[1] - r[0] > 30 * sr) return err('Onarım için en fazla 30 sn seçin');
    const shortGap = r[1] - r[0] <= Math.floor(0.1 * sr);
    return startJob('heal', 'Onarılıyor', async () => {
      if(shortGap){
        await replaceProcessed('Onar', r[0], r[1], Math.floor(sr / 10), async (e, A, B, out) => {
          const n = B - A, x = new Float32Array(n); e.read(A, x, 0, n); await prog(0.2);
          D.healGap(x, r[0] - A, r[1] - A, Math.max(32, Math.round(sr / 94))); out.append(x, 0, n);
        });
        return {fixed:1, mode:'ar'};
      }
      const N = D.nrSize(sr), f = Math.max(1, Math.floor(sr / 200)), len = cur.length();
      const ra = Math.max(0, r[0] - f), rb = Math.min(len, r[1] + f);
      await replaceProcessed('Onar', ra, rb, N, async (e, A, B, out) => {
        await prog(0.1);
        const n = B - A, y = new Float32Array(n); let wp = 0;
        const put = (bb, o, k) => { const c = Math.min(k, n - wp); if(c > 0) y.set(bb.subarray(o, o + c), wp); wp += k; };
        // rebuilt from the surrounding sound (spectral fill); level reduction only when there is no reference
        if(!D.spectralFill(e, A, B, r[0], r[1], sr, 20, sr / 2, put)){ wp = 0; D.spectralRepair(e, A, B, r[0], r[1], sr, 20, sr / 2, false, 0, put, null); }
        const x = new Float32Array(n); e.read(A, x, 0, n);
        const g0 = r[0] - A, g1 = r[1] - A;
        for(let i = Math.max(0, g0 - f); i < Math.min(n, g1 + f); i++){
          const t = i < g0 ? (i - (g0 - f) + 0.5) / f : i >= g1 ? (g1 + f - i - 0.5) / f : 1, wv = 0.5 - 0.5 * Math.cos(Math.PI * t);
          x[i] = x[i] * (1 - wv) + y[i] * wv;
        }
        out.append(x, 0, n);
      });
      return {fixed:1, mode:'spectral'};
    });
  },
  declick: (a, b, sens) => { if(!Premium.has('klik')) return Premium.locked('klik'); if(!cur) return err('Proje açık değil'); const r = fullIfEmpty(a, b), sr = cur.sr;
    return startJob('declick', 'Klikler temizleniyor', async () => {
      let fixed = 0;
      await replaceProcessed('Klik temizle', r[0], r[1], Math.floor(sr / 20), async (e, A, B, out) => {
        await copyRange(e, A, r[0], out);
        const pad = 2048;
        await chunked(r[0], r[1], 2 * sr, (buf, c0, n) => {
          const x = new Float32Array(n + 2 * pad); e.read(c0 - pad, x, 0, n + 2 * pad);
          fixed += D.declick(x, pad, pad + n, sr, sens); buf.set(x.subarray(pad, pad + n));
        }, out);
        await copyRange(e, r[1], B, out);
      });
      return {fixed};
    }); },
  humDetect: (a, b) => { if(!cur) return err('Proje açık değil'); const r = fullIfEmpty(a, b); const h = D.humDetect(cur.edl(), r[0], r[1], cur.sr);
    return J({ok:true, f0: Math.round(h[0] * 100) / 100, prom: Math.round(h[1] * 10) / 10}); },
  dehum: (a, b, f0, harm, lowCut) => { if(!Premium.has('ugultu')) return Premium.locked('ugultu'); if(!cur) return err('Proje açık değil'); const r = fullIfEmpty(a, b), sr = cur.sr;
    return startJob('dehum', 'Uğultu gideriliyor', async () => {
      await replaceProcessed('Uğultu giderme', r[0], r[1], Math.floor(sr / 20), async (e, A, B, out) => {
        const d = harm > 0 ? new D.Dehum(sr, f0, harm, 3.0) : null;
        const h1 = lowCut ? D.Biquad.highpass(80, sr) : null, h2 = lowCut ? D.Biquad.highpass(80, sr) : null;
        const buf = new Float32Array(1 << 15); let pos = A - sr;
        while(pos < B){
          const n = Math.min(buf.length, (pos < A ? A : B) - pos); e.read(pos, buf, 0, n);
          if(d) d.process(buf, 0, n);
          if(h1) for(let i = 0; i < n; i++) buf[i] = h2.run(h1.run(buf[i]));
          if(pos < A){ pos += n; continue; }
          out.append(buf, 0, n); pos += n; await prog((pos - A) / Math.max(1, B - A));
        }
      });
      return {f0};
    }); },
  preview: (op, a, b, paramsJson) => { if(!cur) return err('Proje açık değil'); const r = fullIfEmpty(a, b), sr = cur.sr, end = Math.min(r[1], r[0] + 8 * sr);
    if(FX_PREMIUM[op] && !Premium.has(FX_PREMIUM[op])) return Premium.locked(FX_PREMIUM[op]);
    if(op === 'noiseReduce' && !Premium.has('mmse') && nrMmse(parseJ(paramsJson))) return Premium.locked('mmse');
    return startJob('preview', 'Önizleme hazırlanıyor', async () => {
      let prm = {}; try { prm = JSON.parse(paramsJson || '{}'); } catch(e){}
      const n = end - r[0], out = new Float32Array(n), orig = new Float32Array(n), e = cur.edl(); let fxExtra = null;
      e.read(r[0], orig, 0, n); previewOrig = false;
      if(op === 'noiseReduce'){
        if(!cur.noise) throw new Error('Önce gürültü örneği alın');
        let wp = 0;
        D.noiseReduce(e, r[0], end, sr, cur.noise, prm.red != null ? prm.red : 12, prm.sens != null ? prm.sens : 6, (bb, off, c) => { const m = Math.min(c, n - wp); if(m > 0) out.set(bb.subarray(off, off + m), wp); wp += c; }, nrMmse(prm));
      } else if(op === 'dehum'){
        const hm = prm.harm != null ? prm.harm : 8, d = hm > 0 ? new D.Dehum(sr, prm.f0 || 50, hm, 3.0) : null, lc = prm.lowCut !== false;
        const h1 = D.Biquad.highpass(80, sr), h2 = D.Biquad.highpass(80, sr), warm = new Float32Array(sr);
        e.read(r[0] - sr, warm, 0, sr); if(d) d.process(warm, 0, sr); if(lc) for(let i = 0; i < sr; i++) h2.run(h1.run(warm[i]));
        e.read(r[0], out, 0, n); if(d) d.process(out, 0, n); if(lc) for(let i = 0; i < n; i++) out[i] = h2.run(h1.run(out[i]));
      } else if(op === 'declick'){
        const pad = 2048, x = new Float32Array(n + 2 * pad); e.read(r[0] - pad, x, 0, x.length);
        D.declick(x, pad, pad + n, sr, prm.sens != null ? prm.sens : 0.5); out.set(x.subarray(pad, pad + n));
      } else if(FX_OPS.has(op)){
        fxExtra = await fxPreview(op, prm, e, r[0], out, n, sr);
      } else e.read(r[0], out, 0, n);
      await prog(1);
      let br = {read: (pos, o, off, c) => { const src = previewOrig ? orig : out; for(let i = 0; i < c; i++){ const x = pos + i; o[off + i] = x >= 0 && x < n ? src[x] : 0; } }};
      // with music the preview plays the mix too (voice only while listening is off)
      const pb = cur.bed;
      if(pb){ const bm = new BedMix(br, r[0], pb, new Map(cur.sources), sr, false); bm.listen = cur.bedListen; br = bm; }
      // playback starts once the job has finished (startJob stops playback on entry)
      setTimeout(() => {
        stopPlay();
        const pl = player = new Player(br, sr, 0, n, playDone, r[0]);
        pl.start();
      }, 0);
      return fxExtra ? {a:r[0], b:end, fx:fxExtra} : {a:r[0], b:end};
    }); },
  // ---- 0.6.0 effects (docs/KOPRU-YENI.md) ----
  eqCurve: json => {
    try {
      const o = parseJ(json), bands = flatBands(o.bands), sr = cur ? cur.sr : (+settings.sr || 48000);
      const n = Math.max(8, Math.min(1024, Math.floor(dflt(o.n, 200)))), f0 = Math.max(10, dflt(o.fmin, 20)), f1 = Math.min(sr * 0.5 * 0.999, dflt(o.fmax, 20000));
      const fr = new Float64Array(n); for(let i = 0; i < n; i++) fr[i] = f0 * Math.pow(f1 / f0, i / (n - 1));
      const d = D.eqCurve(bands, sr, fr);
      return J({ok:true, sr, f: Array.from(fr, v => Math.round(v * 10) / 10), db: Array.from(d, v => Math.round(v * 100) / 100)});
    } catch(e){ return err(e && e.message || String(e)); }
  },
  eq: (a, b, json) => { if(!Premium.has('mastering')) return Premium.locked('mastering'); const st = parseJ(json); st.t = 'eq'; try { flatBands(st.bands); } catch(e){ return err(e.message); } return fxJob('eq', 'EQ uygulanıyor', 'EQ', a, b, [st]); },
  comp: (a, b, json) => { if(!Premium.has('mastering')) return Premium.locked('mastering'); const st = parseJ(json); st.t = 'comp'; const ratio = dflt(st.ratio, 2);
    return fxJob('comp', 'Dinamik işleniyor', ratio > 1.001 ? 'Dinamik ' + ratio.toFixed(1).replace('.', ',') + ':1' : 'Dinamik (expander)', a, b, [st]); },
  deess: (a, b, json) => { if(!Premium.has('mastering')) return Premium.locked('mastering'); const st = parseJ(json); st.t = 'deess'; return fxJob('deess', 'Sert S azaltılıyor', 'Sert S azaltma', a, b, [st]); },
  dcOffset: (a, b) => {
    if(!Premium.has('mastering')) return Premium.locked('mastering');
    if(!cur) return err('Proje açık değil');
    const r = fullIfEmpty(a, b); if(r[1] <= r[0]) return err('İşlenecek ses yok');
    const sr = cur.sr;
    return startJob('dc', 'DC ofset ölçülüyor', async () => {
      const m = new Fx(sr, r[0], r[1], r[0], r[1], true), mean = await m.mean(cur.edl(), subP(fxTick, 0, 0.3)), mdb = fin(db(Math.abs(mean)));
      if(Math.abs(mean) < undb(-90)) return {dc: mean, dcDb: mdb, unchanged: true};
      let info = null; busyLabel = 'DC ofset gideriliyor';
      await replaceProcessed('DC ofset giderme', r[0], r[1], Math.floor(sr / 20), async (e, A, B, out) => {
        const fx = new Fx(sr, r[0], r[1], A, B, false);
        await fx.run([{t:'dc', mean}], e, (f, o, n) => out.append(f, o, n), subP(fxTick, 0.3, 1));
        info = fx.info;
      });
      return info;
    });
  },
  declipScan: (a, b) => {
    if(!Premium.has('kirpilma')) return Premium.locked('kirpilma');
    if(!cur) return err('Proje açık değil');
    if(!D.hasDeclip()) return err(DECLIP_MISSING);
    const r = fullIfEmpty(a, b), sr = cur.sr;
    return startJob('declipScan', 'Kırpılmalar aranıyor', async () => {
      const fx = new Fx(sr, r[0], r[1], r[0] - Math.floor(sr / 20), r[1] + Math.floor(sr / 20), false); fx.scanOnly = true;
      await fx.run([{t:'declip'}], cur.edl(), null, fxTick);
      return fx.info;
    });
  },
  declip: (a, b, level) => !Premium.has('kirpilma') ? Premium.locked('kirpilma') : fxJob('declip', 'Kırpılmalar onarılıyor', 'Kırpılma onarımı', a, b, [{t:'declip', level: +level || 0}]),
  hasDeclip: () => D.hasDeclip(),
  chain: (a, b, json) => {
    if(!Premium.has('mastering')) return Premium.locked('mastering');
    const c = parseJ(json), steps = c.steps;
    if(!Array.isArray(steps)) return err('Zincirde adım yok');
    if(!steps.some(st => st && st.on !== false)) return err('Zincirde açık adım yok');
    const name = String(c.name || '').trim();
    return fxJob('chain', 'Zincir uygulanıyor', name ? 'Zincir: ' + name : 'Zincir', a, b, steps);
  },
  importDrop: file => AX.importBlob(file),
  // ---- müzik izi (docs/KOPRU-YENI.md "0.8.0" and "0.9.0") ----
  /** no argument / no "at": the picked file replaces the track (like 0.8.0). '{"at":T}': the file becomes a new clip at T
   *  (with no music yet: the first-import rule); no room there -> {ok:false} before the picker opens */
  bedImport: json => {
    if(!legacyMusic) return err(MT_LOCKED_MSG);
    let j = null;
    if(json != null && json !== ''){ try { j = JSON.parse(json); } catch(e){ j = null; } }
    const withAt = isObj(j) && 'at' in j;
    if(!Premium.has('altlik')) return Premium.locked('altlik');
    if(!cur) return err('Proje açık değil');
    if(withAt){ if(busy || rec) return err('Şu an yapılamaz'); }
    else { const g = guard(); if(g) return err(g); }
    const at = withAt ? Math.max(0, jround(jNum(j.at, 0))) : null;
    const pre = bedImportCheck(at); if(pre) return pre;
    bedImportAt = at;
    filePicker('audio/*,.wav,.mp3,.m4a,.aac,.flac,.ogg,.opus,.aif,.aiff,.caf', file => { const a = bedImportAt; bedImportAt = null; AX.bedImportBlob(file, a); },
      () => { bedImportAt = null; emit('job', {op:'bedImport', ok:false, cancelled:true}); });
    return J({ok:true});
  },
  /** music file -> mono at the project rate (WAV: read as is, then the core's resampler like Android; other formats:
   *  the browser decoder at the project rate), stored as a project source; one history step. at == null: the track is
   *  replaced ("Müzik eklendi"); else a new clip at `at` ("Müzik parçası eklendi"; no music yet: first-import rule) */
  bedImportBlob: (file, at) => {
    if(!legacyMusic) return err(MT_LOCKED_MSG);
    if(!Premium.has('altlik')) return Premium.locked('altlik');
    if(!cur) return err('Proje açık değil');
    if(!file) return err('Dosya yok');
    at = at == null ? null : Math.max(0, jround(+at || 0));
    const pre = bedImportCheck(at); if(pre) return pre;
    setTimeout(() => emit('busy', {}), 0);
    const p = cur;
    return startJob('bedImport', 'Müzik içe aktarılıyor', async () => {
      await prog(0.01);
      const sr = p.sr, info = await wavProbe(file).catch(() => null);
      const tmp = new Source(p.nextSrc++);   // like Project.newBedSource (ids shared with voice sources)
      let fileSr;
      if(info){ fileSr = info.sr; await wavRead(file, info, (x, n) => tmp.append(x, 0, n), f => prog(0.7 * f)); }
      else {
        let d; try { d = await decodeFile(file, sr); } catch(e){ throw new Error('Dosya çözülemedi'); }
        fileSr = d.sr; await prog(0.5);
        for(let o = 0; o < d.x.length; o += 1 << 18){ tmp.append(d.x, o, Math.min(1 << 18, d.x.length - o)); await prog(0.5 + 0.2 * o / d.x.length); }
      }
      tmp.finish();
      if(tmp.len <= 0) throw new Error('Dosya çözülemedi');
      let fin = tmp;
      if(fileSr !== sr){
        fin = new Source(p.nextSrc++);
        await D.resampleStream({read: (pos, o, off, n) => tmp.read(pos, o, off, n, 1)}, 0, tmp.len, fileSr, sr, (y, off, k) => fin.append(y, off, k), f => prog(0.7 + 0.3 * f));
        fin.finish(); tmp.chunks = [];
      }
      if(cur !== p) throw new Cancelled();
      const nm = file.name || 'Müzik', out = {};
      let nb, label;
      if(at != null && p.bed){
        let r; try { r = BedOps.add(p.bed, fin.id, nm, fin.len, at, p.sr, () => p.nextClipId()); } catch(e){ throw new Error(e.message); }
        nb = r.bed; label = 'Müzik parçası eklendi'; out.ids = r.ids; out.shrunk = !!r.extra.shrunk;
      } else { nb = bedFirst(p.nextClipId(), fin.id, nm, fin.len, p.length()); label = 'Müzik eklendi'; out.ids = [nb.clips[0].id]; }
      stopPlay();
      p.sources.set(fin.id, fin);
      p.commitBed(label, nb); p.saveSoon(); refreshStorage();
      return Object.assign({bed: bedOut(p.bed, p.bedListen)}, out);
    });
  },
  bedImportDrop: file => AX.bedImportBlob(file),
  /** track-level settings (gainDb, duck); one history step "Müzik izi ayarı" only if a value really changed; "listen"
   *  stays out of history; clip fields (offset, loop, fades) are ignored -> bedOp clip/move */
  bedSet: json => {
    if(!legacyMusic) return err(MT_LOCKED_MSG);
    const g = guard(); if(g) return err(g);
    const p = cur; if(!p.bed) return err('Müzik yok');
    if(!Premium.has('altlik')) return Premium.locked('altlik');
    let j; try { j = JSON.parse(json); } catch(e){ j = null; }
    if(!isObj(j)) return err('Geçersiz ayar');
    if('listen' in j) setBedListen(jBool(j.listen, p.bedListen));
    const nb = bedWith(p.bed, j);
    if(!bedSame(nb, p.bed)){ stopPlay(); p.commitBed('Müzik izi ayarı', nb); }
    return done({bed: bedOut(p.bed, p.bedListen)});
  },
  bedRemove: () => {
    if(!legacyMusic) return err(MT_LOCKED_MSG);
    const g = guard(); if(g) return err(g);
    const p = cur; if(!p.bed) return err('Müzik yok');
    stopPlay(); p.commitBed('Müzik izi kaldırıldı', null);
    return done({bed: null});
  },
  /** 0.9.0 clip operations (split/delete/copy/paste/move/trim/clip), Engine.bedOp: every change is one history step;
   *  the same result -> "changed": false and no step. Reply: state() + {ok, op, changed, ids, bed, ...} */
  bedOp: json => {
    if(!legacyMusic) return err(MT_LOCKED_MSG);
    const g = guard(); if(g) return err(g);
    const p = cur;
    let j; try { j = JSON.parse(json == null || json === '' ? '{}' : json); } catch(e){ j = null; }
    if(!isObj(j)) j = {};
    const op = jStr(j.op, '');
    if(!(op === 'delete' || op === 'copy') && !Premium.has('altlik')) return Premium.locked('altlik');
    const sr = p.sr, id = jInt(j.clip, 0), hasRange = 'a' in j && 'b' in j, ids = () => p.nextClipId();
    let a = jround(jNum(j.a, 0)), b = jround(jNum(j.b, 0));
    if(hasRange && b < a){ const t = a; a = b; b = t; }
    let r, label;
    try {
      switch(op){
        case 'split': r = BedOps.split(p.bed, id, jround(jNum(j.at, -1)), sr, ids); label = 'Müzik böl'; break;
        case 'delete': r = (id > 0 || !hasRange) ? BedOps.deleteClip(p.bed, id) : BedOps.deleteRange(p.bed, a, b, sr, ids); label = 'Müzik sil'; break;
        case 'copy': {
          const bd = (id > 0 || !hasRange) ? BedOps.copyClip(p.bed, id) : BedOps.copyRange(p.bed, a, b, sr);
          bedBoard = bd; bedBoardProject = p.id;
          return done({op: 'copy', changed: false, n: bd.clips.length, span: bd.span, bed: bedOut(p.bed, p.bedListen)});
        }
        case 'paste': {
          const bd = p.id === bedBoardProject ? bedBoard : null;
          if(bd) for(const c of bd.clips) if(!p.sources.get(c.src)) throw bErr('Panodaki müziğin dosyası artık yok');
          r = BedOps.paste(p.bed, bd, jround(jNum(j.at, 0)), sr, ids); label = 'Müzik yapıştır'; break;
        }
        case 'move': r = BedOps.move(p.bed, id, jround(jNum(j.pos, 0))); label = 'Müzik taşı'; break;
        case 'trim': r = BedOps.trim(p.bed, id, jStr(j.edge, ''), jround(jNum(j.to, 0)), sr); label = 'Müzik kırp'; break;
        case 'clip': r = BedOps.clip(p.bed, id, j, sr); label = 'Müzik parça ayarı'; break;
        default: return err('Bilinmeyen müzik işlemi');
      }
    } catch(e){ if(e instanceof BedErr) return err(e.message); throw e; }
    if(r.changed && !bedSame(r.bed, p.bed)){ stopPlay(); p.commitBed(label, r.bed); }
    else r.changed = false;
    return done(Object.assign(r.extra, {op, changed: r.changed, ids: r.ids, bed: bedOut(p.bed, p.bedListen)}));
  },
  bedGet: () => cur ? J({bed: legacyMusic ? bedOut(cur.bed, cur.bedListen) : null, ok:true}) : err('Proje açık değil'),
  bedListen: on => { if(!legacyMusic) return err(MT_LOCKED_MSG); if(!cur) return err('Proje açık değil'); setBedListen(!!on); return J({ok:true, listen: !!on}); },
  /** heard track sum (clip gain, fades, micro fades, track gain, ducking; no voice), AX.peaks format; 0 outside [0, mixLen) */
  bedPeaks: (start, spp, cols) => {
    const p = cur; if(!p || cols <= 0 || !p.bed || !legacyMusic) return '';
    return b64i16(bedPeaksOf(p.edl(), p.bed, p.sources, p.sr, start, Math.max(0.001, spp), Math.min(cols, 8192), p.mixLen()));
  },
  /** one clip's content (no ducking) from `from` samples after the clip start; "" if there is no such clip */
  bedClipPeaks: (clipId, from, spp, cols) => {
    const p = cur; if(!p || cols <= 0 || !legacyMusic) return '';
    const i = p.bed ? bedIndexOf(p.bed, clipId) : -1; if(i < 0) return '';
    return b64i16(bedClipPeaksOf(p.bed, i, p.sources, p.sr, from, Math.max(0.001, spp), Math.min(cols, 8192)));
  },
  // ---- 0.10.0: Montaj sayfası (docs/KOPRU-YENI.md "0.10.0") ----
  mtOpen: () => {
    const p = cur; if(!p) return err('Proje açık değil');
    if(rec) return err('Kayıt sürerken açılamaz');
    if(!p.loaded || p.loading) return err('Proje yükleniyor');
    let created = false;
    if(!p.montage){
      if(p.length() <= 0) return err('Önce ses kaydedin');
      stopPlay(); p.montage = Montage.create(p); created = true;
      const info = {};
      try { const n = placeSync(p, p.montage, p.montage.cur, true, info); if(n){ p.montage.cur = n; p.montage.dirty = true; } } catch(e){ console.error(e); }   // part of the set-up (no history step)
      p.saveSoon();
      const r = mtDone(p, Object.keys(info).length ? {created, sync: info} : {created}); kickResident(); return r;
    }
    const r = mtDone(p, {created}); kickResident(); return r;
  },
  mtState: () => { const p = cur; if(!p) return err('Proje açık değil'); return J({ok:true, mt: mtJson(p)}); },
  mtClose: () => { if(mtPlaying()) stopPlay(); const p = cur; if(p && p.montage) p.saveSoon(); return J({ok:true}); },
  /** one montage history step per change (the same result: "changed": false, no step) */
  mtOp: json => {
    const g = guard(); if(g) return err(g);
    const p = cur, m = p.montage; if(!m) return err('Montaj yok');
    const j = parseJ(json), op = jStr(j.op, ''), track = jStr(j.track, '');
    let voice = track !== 'music';
    const needTrack = ['split', 'delete', 'copy', 'paste', 'move', 'trim', 'clip', 'track', 'fx'].includes(op);
    if(needTrack && track !== 'voice' && track !== 'music') return err('İz belirtilmedi (voice ya da music)');
    if(op === 'sentences' || op === 'voiceUpdate') voice = true; else if(op === 'duck') voice = false;
    const sr = p.sr, s = m.cur, cs = voice ? s.voice : s.music, lockedTrack = voice ? s.vLock : s.mLock, gen = () => m.nextId();
    let n = s.copy(), r = null, label, liveOnly = false;
    const extra = {}, hasRange = 'a' in j && 'b' in j;
    let a = jround(jNum(j.a, 0)), b = jround(jNum(j.b, 0)); if(hasRange && b < a){ const t = a; a = b; b = t; }
    const kind = voice ? 'Ses' : 'Müzik', rangeOp = hasRange && !('clips' in j) && !('clip' in j);
    try {
      if(lockedTrack && op !== 'copy' && op !== 'track' && op !== 'master') return mtLockedErr(voice);
      switch(op){
        case 'split': r = MtOps.split(cs, MtOps.ids(j), jround(jNum(j.at, -1)), sr, gen, voice); label = kind + ' böl'; break;
        case 'delete': r = rangeOp ? MtOps.deleteRange(cs, a, b, sr, gen, voice) : MtOps.deleteClips(cs, MtOps.ids(j), voice); label = kind + ' sil'; break;
        case 'copy': {
          const bd = rangeOp ? MtOps.copyRange(cs, a, b, sr, voice) : MtOps.copyClips(cs, MtOps.ids(j), voice);
          if(p.id !== mtBoardProject){ mtBoardV = null; mtBoardM = null; }
          mtBoardProject = p.id;
          if(voice){ mtBoardV = bd; mtBoardSnap = s.snapKey; } else mtBoardM = bd;
          return mtDone(p, {op: 'copy', changed: false, n: bd.clips.length, span: bd.span, ids: []});
        }
        case 'paste': {
          const bd = p.id === mtBoardProject ? (voice ? mtBoardV : mtBoardM) : null;
          if(bd && voice && s.snapKey !== mtBoardSnap) throw bErr('Panodaki ses artık yok (ses güncellendi)');
          if(bd && !voice) for(const c of bd.clips) if(!p.sources.get(c.src)) throw bErr('Panodaki müziğin dosyası artık yok');
          r = MtOps.paste(cs, bd, jround(jNum(j.at, 0)), sr, gen, voice); label = kind + ' yapıştır'; break;
        }
        case 'move': {
          const ids = MtOps.ids(j); let d;
          if('delta' in j) d = jround(jNum(j.delta, 0));
          else {
            const ix = ids.length === 1 ? MtOps.index(cs, ids[0]) : -1;
            if(ix < 0) throw bErr(voice ? 'Ses parçası bulunamadı' : 'Müzik parçası bulunamadı');
            d = jround(jNum(j.pos, cs[ix].pos)) - cs[ix].pos;
          }
          r = MtOps.move(cs, ids, d, voice, jBool(j.ripple, false)); label = kind + ' taşı'; break;
        }
        case 'trim': r = MtOps.trim(cs, jInt(j.clip, 0), jStr(j.edge, ''), jround(jNum(j.to, 0)), sr, voice); label = kind + ' kırp'; break;
        case 'clip': r = MtOps.clipSet(cs, MtOps.ids(j), j, sr, voice); label = kind + ' parça ayarı'; break;
        case 'sentences':
          r = MtOps.sentences(cs, MtOps.ids(j), m.snapEdl(s), jNum(j.threshDb, NaN), jNum(j.minSilMs, 350), sr, gen); label = 'Cümlelere ayır'; break;
        case 'track': {
          const lk = jBool(j.lock, lockedTrack), mu = jBool(j.mute, voice ? s.vMute : s.mMute), so = jBool(j.solo, voice ? s.vSolo : s.mSolo);
          const g0 = voice ? s.vGain : s.mGain;
          const gv = 'gainDb' in j ? (voice ? bclamp(jNum(j.gainDb, NaN), MT_VGAIN_MIN, MT_VGAIN_MAX, 0) : bclamp(jNum(j.gainDb, NaN), BED_GAIN_MIN, BED_GAIN_MAX, BED_GAIN_DEF)) : g0;
          if(lockedTrack && gv !== g0) return mtLockedErr(voice);
          if(voice){ n.vLock = lk; n.vMute = mu; n.vSolo = so; n.vGain = gv; } else { n.mLock = lk; n.mMute = mu; n.mSolo = so; n.mGain = gv; }
          liveOnly = gv === g0 && lk === lockedTrack; label = kind + ' izi ayarı'; break;
        }
        case 'fx':
          if(voice){ const dropped = []; n.fx = mtFxChain(j.fx, dropped); if(dropped.length) extra.dropped = dropped; label = 'Ses efektleri'; }
          else {
            const e = isObj(j.eq) ? j.eq : null; if(!e) throw bErr('EQ ayarı yok');
            const bd = Array.isArray(e.bands) ? deep(e.bands) : [];
            if(bd.length) flatBands(bd);
            n.eq = {on: jBool(e.on, bd.length > 0), bands: bd}; label = 'Müzik EQ';
          }
          break;
        case 'duck': n.setDuck(isObj(j.duck) ? j.duck : j); label = 'Otomatik kısma'; break;
        case 'master':
          n.masterOn = jBool(j.on, s.masterOn); n.mLufs = bclamp(jNum(j.lufs, s.mLufs), -40, -5, -16); n.mTp = bclamp(jNum(j.tp, s.mTp), -9, 0, -1);
          label = 'Son ses'; break;
        case 'voiceUpdate': {
          let mode = jStr(j.mode, 'auto');
          if(!m.stale()) return mtDone(p, {op, changed: false, ids: []});
          if(mode === 'auto'){
            if(!s.untouched() && s.voice.length > 0) return J({ok:false, ask:true, error:'Ses izi düzenlenmiş'});
            mode = 'reset';
          }
          n = mtVoiceUpdate(p, m, s, mode === 'keep'); label = 'Ses güncellendi';
          const info = {}, n2 = placeSync(p, m, n, false, info);   // 0.11.0: a take recorded with headphone music comes in aligned
          if(n2) n = n2;
          if(Object.keys(info).length) extra.sync = info;
          break;
        }
        default: return err('Bilinmeyen montaj işlemi');
      }
    } catch(e){ if(e instanceof BedErr) return err(e.message); return err((e && e.message) || String(e)); }
    if(r){ if(voice) n.voice = r.cs; else n.music = r.cs; }
    const changed = (!r || r.changed) && m.commit(label, n);
    if(changed){
      if(liveOnly && mtPlaying()){
        // Mute / Solo while playing: live (the web player schedules ~1 s ahead, so it restarts where it is now)
        const mm = player.e; mm.vAud = n.voiceAudible(); mm.mAud = n.musicAudible(); mm.validLo = Infinity; replayFromHere();
      } else if(player) stopPlay();
    }
    const o = Object.assign(r ? r.extra : {}, extra, {op, changed, ids: r ? r.ids : []});
    if(changed) o.label = label;
    const res = mtDone(p, o); kickResident(); return res;
  },
  mtUndo: () => AX._mtHist(true),
  mtRedo: () => AX._mtHist(false),
  _mtHist: undo => {
    const g = guard(); if(g) return err(g);
    const p = cur, m = p.montage; if(!m) return err('Montaj yok');
    const l = undo ? m.undoStep() : m.redoStep();
    if(l == null) return err(undo ? 'Geri alınacak işlem yok' : 'Yinelenecek işlem yok');
    stopPlay();
    const r = mtDone(p, {label: l}); kickResident(); return r;
  },
  /** opens the file picker (inside the click); the job "mtImport" follows */
  mtImport: json => {
    const j = parseJ(json), at = Math.max(0, jround(jNum(j.at, 0)));
    const pre = mtImportCheck(at); if(pre) return pre;
    filePicker('audio/*,.wav,.mp3,.m4a,.aac,.flac,.ogg,.opus,.aif,.aiff,.caf', file => AX.mtImportBlob(file, at),
      () => emit('job', {op:'mtImport', ok:false, cancelled:true}));
    return J({ok:true});
  },
  /** web: a File (picker or drag and drop on the montage page) -> new music clip at `at` ("Müzik eklendi") */
  mtImportBlob: (file, at) => {
    if(!file) return err('Dosya yok');
    at = Math.max(0, jround(+at || 0));
    const pre = mtImportCheck(at); if(pre) return pre;
    setTimeout(() => emit('busy', {}), 0);
    const p = cur;
    return startJob('mtImport', 'Müzik içe aktarılıyor', async () => {
      await prog(0.01);
      const fin = await decodeMusicFile(p, file, prog);
      if(cur !== p || !p.montage) throw new Error('Proje kapandı');
      const m = p.montage, s = m.cur;
      let r; try { r = MtOps.add(s.music, fin.id, file.name || 'Müzik', fin.len, at, s.voiceEnd(), p.sr, () => m.nextId()); } catch(e){ throw new Error(e.message); }
      const n = s.copy(); n.music = r.cs;
      p.sources.set(fin.id, fin);
      m.commit('Müzik eklendi', n); p.saveSoon(); refreshStorage();
      const o = {ids: r.ids}; if('shrunk' in r.extra) o.shrunk = r.extra.shrunk;
      o.mt = mtJson(p); return o;
    });
  },
  mtImportDrop: file => AX.mtImportBlob(file, 0),
  /** to <= 0: up to mt.len. Measurements missing: {busy, measuring} (job "mtMeasure"), then playback starts by itself */
  mtPlay: (from, to) => {
    stopPlay();
    const p = cur; if(!p || !p.montage || rec) return err('Şu an çalınamaz');
    if(!p.loaded || p.loading || p.needsLoad()){ kickResident(); return err('Ses yükleniyor, birazdan tekrar deneyin'); }
    const m = p.montage;
    if(m.gains(m.cur).ok) return mtStartPlay(p, from, to);
    const s = m.cur;
    const r = startJob('mtMeasure', 'Son ses ölçülüyor…', async () => { await mtMeasureRun(p, m, s, fxTick); p.saveSoon(); return {mt: mtJson(p)}; }, false,
      ev => { if(ev.ok && cur === p && p.montage === m && m.cur === s && m.gains(s).ok) mtStartPlay(p, from, to); });
    const o = JSON.parse(r); if(o.ok) o.measuring = true; return J(o);
  },
  mtMeasure: () => {
    const p = cur; if(!p || !p.montage) return err('Montaj yok');
    const m = p.montage, s = m.cur;
    return startJob('mtMeasure', 'Son ses ölçülüyor…', async () => { await mtMeasureRun(p, m, s, fxTick); p.saveSoon(); return {mt: mtJson(p)}; });
  },
  mtPeaks: (track, start, spp, cols) => {
    const p = cur, m = p && p.montage; if(!m || cols <= 0) return '';
    const s = m.cur;
    return b64i16(mtPeaksTrack(s, track !== 'music', p.sources, m.snapEdl(s), p.sr, start, Math.max(0.001, spp), Math.min(cols, 8192)));
  },
  mtClipPeaks: (track, clipId, from, spp, cols) => {
    const p = cur, m = p && p.montage; if(!m || cols <= 0) return '';
    const s = m.cur, voice = track !== 'music', i = MtOps.index(voice ? s.voice : s.music, clipId); if(i < 0) return '';
    return b64i16(mtPeaksClip(s, voice, i, p.sources, m.snapEdl(s), p.sr, from, Math.max(0.001, spp), Math.min(cols, 8192)));
  },
  /** what: mix (as heard: Mute/Solo + Son ses) | voice | music (the track in the mix, before Son ses); same length */
  mtExport: json => {
    const p = cur; if(!p || !p.montage) return err('Montaj yok');
    const j = parseJ(json), fmt = jStr(j.fmt, 'wav16'), f32 = fmt === 'wav32' || fmt === 'wav32f';
    if(f32 && !Premium.has('wav32')) return Premium.locked('wav32');
    const what = jStr(j.what, 'mix'), mode = what === 'voice' ? MM_VOICE : what === 'music' ? MM_MUSIC : MM_MIX;
    const m = p.montage, s = m.cur, n = s.len();
    const ja = jNum(j.a, 0), jb = jNum(j.b, 0);
    let a = Math.max(0, Math.min(n, Math.trunc(Math.min(ja, jb)))), b = Math.max(0, Math.min(n, Math.trunc(Math.max(ja, jb))));
    if(b <= a){ a = 0; b = n; }
    if(b <= a) return err('Dışa aktarılacak ses yok');
    return startJob('mtExport', 'Dışa aktarılıyor', async () => {
      const measured = m.gains(s).ok;
      if(!measured){ await mtMeasureRun(p, m, s, subP(fxTick, 0, 0.5)); p.saveSoon(); busyLabel = 'Dışa aktarılıyor'; }
      const name = safeName(jStr(j.name, p.name + (mode === MM_VOICE ? ' ses' : mode === MM_MUSIC ? ' muzik' : ' montaj')));
      const outSr = jInt(j.outSr, jInt(j.sr, 0)) > 0 ? jInt(j.outSr, jInt(j.sr, 0)) : p.sr;
      const r = new MontageMix(s, p.sources, m.snapEdl(s), p.sr, mode, -1, m.gains(s), mode === MM_MIX, false);
      try {
        const o = await exportReader(r, a, b, p.sr, outSr, fmt, jInt(j.kbps, 192), name);
        o.what = what; return o;
      } finally { r.free(); }
    });
  },
  mtWarn: t => {
    const p = cur, m = p && p.montage; if(!m) return J({applied:false, label:''});
    const want = new Set(t === 'chain' ? ['eq', 'comp', 'deess', 'lufs'] : [t]);
    const states = [], ops = [];
    for(const u of p.undo){ states.push(u.segs); ops.push(u); }
    states.push(p.segs);
    for(let k = p.redo.length - 1; k >= 0; k--){ states.push(p.redo[k].segs); ops.push(p.redo[k]); }
    const key = m.cur.snapKey; let idx = -1;
    for(let k = states.length - 1; k >= 0; k--) if(segsHash(states[k]) === key){ idx = k; break; }
    if(idx < 0) idx = p.undo.length;
    for(let k = Math.min(idx, ops.length) - 1; k >= 0; k--) if(mtWarnMatch(ops[k], want)) return J({applied:true, label: ops[k].label});
    return J({applied:false, label:''});
  },
  // ---- 0.8.0: premium layer (PREMIUM_ON / UYELIK at the top; ?premiumtest=1 = developer test toggle) ----
  premium: () => J(Premium.state()),
  premiumTest: on => Premium.setTest(!!on),
  /** one-time code from the account page; answer: event "premium" {ok, activated?, error?, unlocked} */
  premiumActivate: kod => { if(!UYELIK.site) return err('Üyelik henüz açılmadı'); if(!String(kod || '').trim()) return err('Kodu yazın'); Licence.activate(String(kod)); return J({ok:true}); },
  /** the UI is up: check the signature and renew if due */
  premiumStart: () => { Licence.refresh(false); },
  premiumRefresh: () => { Licence.refresh(true); return J({ok:true}); },
  /** forgets the membership on this device only; projects are untouched */
  premiumDrop: () => { Licence.drop(); return J(Premium.state()); },
  previewAB: orig => { previewOrig = !!orig; },
  job: () => J({busy, label:busyLabel, p:progress}),
  cancelJob: () => { cancel = true; },
  // ---- teleprompter ----
  getScript: () => cur ? (cur.script || '') : '',
  setScript: t => {
    if(!cur) return err('Proje açık değil');
    const nt = t || ''; if(nt.trim() && nt !== cur.script && !Premium.has('teleprompter')) return Premium.locked('teleprompter');   // old text stays and can be cleared
    if(nt !== cur.script){ cur.script = nt; cur.cues = []; }
    cur.save(); if(nt.trim()) try { localStorage.setItem('ax_last_script', nt); } catch(e){}
    return J({ok:true});
  },
  lastScript: () => { try { return localStorage.getItem('ax_last_script') || ''; } catch(e){ return ''; } },
  pickScript: () => filePicker('.txt,text/plain', f => f.arrayBuffer().then(b => emit('script', {ok:true, text: decodeText(b)})).catch(() => emit('script', {ok:false, error:'Metin okunamadı'}))),
  cue: line => { const r = rec; if(!r || !cur || line < 0) return; cur.cues.push([r.src.id, r.src.len, line]); },
  lineAt: pos => cur ? cur.lineAt(Math.floor(pos)) : -1,
  keys: on => { keysOn = !!on; },
  // ---- marks ----
  mark: () => { const r = rec; if(!r || !cur || r.testing || !Premium.has('bayrak')) return; cur.marks.push([r.src.id, Math.max(0, r.src.len)]); },
  marks: () => J(cur ? cur.markPositions() : []),
  addMark: pos => { if(cur && !rec && Premium.has('bayrak')){ cur.addMarkAt(Math.floor(pos)); cur.saveSoon(); } return AX.marks(); },
  delMark: (pos, tol) => { if(cur){ cur.removeMarksNear(Math.floor(pos), Math.max(1, Math.floor(tol))); cur.saveSoon(); } return AX.marks(); },
  clearMarks: () => { if(cur){ cur.marks = []; cur.saveSoon(); } return AX.marks(); },
  markRegion: posD => {
    const p = cur; if(!p) return err('Proje açık değil');
    const pos = Math.max(0, Math.min(p.length(), Math.floor(posD))), sr = p.sr, H = Math.max(1, Math.floor(sr / 100));
    const s0 = Math.max(0, pos - 30 * sr), nf = Math.floor((pos - s0) / H);
    if(nf < 10) return J({ok:true, a:s0, b:pos});
    const e = new Float32Array(nf), buf = new Float32Array(nf * H); p.edl().read(s0, buf, 0, nf * H);
    for(let i = 0; i < nf; i++){ let s = 0; for(let k = 0; k < H; k++){ const v = buf[i * H + k]; s += v * v; } e[i] = s / H; }
    const srt = Float32Array.from(e).sort(), floor = srt[Math.floor(nf * 0.1)], loud = srt[Math.floor(nf * 0.95)];
    const thr = Math.max(Math.max(floor * undb(24), loud * undb(-70)), 1e-10);
    let i = nf - 1; while(i >= 0 && e[i] < thr) i--;
    let quiet = 0, start = -1;
    for(; i >= 0; i--){ if(e[i] < thr){ quiet++; if(quiet >= 25){ start = i + Math.floor(quiet / 2); break; } } else quiet = 0; }
    if(start < 0 && quiet >= 10) start = Math.floor(quiet / 2);
    let a = start < 0 ? Math.max(s0, pos - 5 * sr) : s0 + start * H;
    if(start >= 0){ let j = start; while(j > 0 && e[j-1] < thr) j--; let k = start; while(k < nf - 1 && e[k+1] < thr) k++; a = s0 + Math.floor((j + k + 1) / 2) * H; }
    return J({ok:true, a, b:pos});
  },
  // ---- storage ----
  spectralRepair: (aD, bD, f0, f1, mode, dbv) => {
    if(!Premium.has('spektral')) return Premium.locked('spektral');
    if(!cur) return err('Proje açık değil');
    const r = range(aD, bD), sr = cur.sr;
    if(r[1] <= r[0]) return err('Spektrumda onarılacak bölgeyi seçin');
    if(r[1] - r[0] > 30 * sr) return err('Spektral onarım için en fazla 30 sn seçin');
    const N = D.nrSize(sr), len = cur.length(), ra = Math.max(0, r[0] - N), rb = Math.min(len, r[1] + N), att = mode === 'attenuate';
    return startJob('spectral', 'Spektral onarım', async () => {
      await replaceProcessed(att ? 'Spektral kıs ' + Math.round(dbv) + ' dB' : 'Spektral onar', ra, rb, N, async (e, A, B, out) => {
        await prog(0.1);
        const lo = Math.max(20, Math.min(f0, f1)), hi = Math.min(sr / 2, Math.max(f0, f1)), sk = (bb, o, n) => out.append(bb, o, n);
        // "Onar": the band is rebuilt from the sound around the box; "Kıs": lowered by dbv
        if(att || !D.spectralFill(e, A, B, r[0], r[1], sr, lo, hi, sk)) D.spectralRepair(e, A, B, r[0], r[1], sr, lo, hi, att, dbv, sk, null);
      });
      return {a:r[0], b:r[1]};
    });
  },
  loudness: (a, b, target, ceilDb) => { if(!Premium.has('mastering')) return Premium.locked('mastering'); if(!cur) return err('Proje açık değil'); const r = fullIfEmpty(a, b), sr = cur.sr;
    return startJob('loudness', 'Ses yüksekliği eşitleniyor', async () => {
      const U = await D.loudness(cur.edl(), r[0], r[1], sr, 1, f => prog(0.35 * f));
      if(!isFinite(U.integrated)) throw new Error('Ölçülecek kadar ses yok (en az 0,4 sn konuşma gerekli)');
      let gd = target - U.integrated, ceil = undb(ceilDb - 0.3); const limit = U.truePeak + gd > ceilDb - 0.3;
      // limiting lowers loudness: the gain is searched through the limiter (Engine.solveLimitedGain, nothing written),
      // a true peak above the target lowers the limiter ceiling; tpSafeCeil then verifies with the final gain
      if(limit){ const c = {lin: ceil}; gd = await solveLimitedGain(cur.edl(), r[0], r[1], sr, target, ceilDb, gd, c, subP(prog, 0.35, 0.78)); ceil = c.lin; }
      const gainDb = gd, g = undb(gainDb);
      const label = ('Ses yüksekliği ' + target.toFixed(1) + ' LUFS').replace('.', ',');
      if(Math.abs(gainDb) < 0.05 && !limit) return {from:U.integrated, to:U.integrated, gainDb:0, limited:false, tp:U.truePeak, unchanged:true};
      if(!limit){ cur.commit(label, cur.withRegions([r], g), 'lufs'); cur.saveSoon(); }
      else {
        const cUse = await tpSafeCeil(cur.edl(), r[0], r[1], sr, g, ceilDb, ceil, f => prog(0.78 + 0.02 * f));
        procKinds = 'lufs';
        await replaceProcessed(label, r[0], r[1], 0, async (e, A, B, out) => { await D.gainLimit(e, A, B, sr, g, cUse, (bb, o, n) => out.append(bb, o, n), f => prog(0.8 + 0.15 * f)); });
      }
      const V = await D.loudness(cur.edl(), r[0], r[1], sr, 1, f => prog(0.9 + 0.1 * f));
      return {from:U.integrated, to: isFinite(V.integrated) ? V.integrated : -240, gainDb, limited:limit, tp:V.truePeak};
    }); },
  // ---- 0.11.0: kayıtta kulaklıktan dinleme (docs/KOPRU-YENI.md "0.11.0"; web: music only, confirmation) ----
  monState: () => J(monState()),
  monSet: json => monSet(json),
  /** opens the file picker (inside the click); job "monPick" follows ({result:{mon}}) */
  monPickMusic: () => {
    const p = cur; if(!p) return err('Proje açık değil');
    if(busy || monLive()) return err('Şu an yapılamaz');
    filePicker('audio/*,.wav,.mp3,.m4a,.aac,.flac,.ogg,.opus,.aif,.aiff,.caf', file => AX.monPickBlob(file),
      () => emit('job', {op:'monPick', ok:false, cancelled:true}));
    return J({ok:true});
  },
  /** web: a File -> mono source at the project rate (same decoder as the montage music), chosen for listening */
  monPickBlob: file => {
    const p = cur; if(!p) return err('Proje açık değil');
    if(!file) return err('Dosya yok');
    if(busy || monLive()) return err('Şu an yapılamaz');
    if(!p.loaded || p.loading) return err('Proje yükleniyor');
    setTimeout(() => emit('busy', {}), 0);
    return startJob('monPick', 'Müzik içe aktarılıyor', async () => {
      await prog(0.01);
      const fin = await decodeMusicFile(p, file, prog);
      if(cur !== p) throw new Error('Proje kapandı');
      p.sources.set(fin.id, fin);
      p.monMusic = {src: fin.id, name: file.name || 'Müzik', start: 0, montage: false};
      p.saveSoon(); refreshStorage();
      return {mon: monState()};
    }, true);   // also on the level screen (the test take is running; the sheet is opened from the recording screen)
  },
  monUseMontageMusic: () => {
    const p = cur, c = monMontageClip(p);
    if(!c) return err('Montajda müzik yok');
    if(monLive()) return err('Kayıt sürerken değiştirilemez');
    p.monMusic = {src: c.src, name: c.name, start: c.srcStart, montage: true}; p.saveSoon();
    return J(monState());
  },
  monClearMusic: () => { const p = cur; if(p && !monLive()){ p.monMusic = null; p.saveSoon(); } return J(monState()); },
  monMeasure: () => monMeasure(),
  latencyTest: () => {
    if(rec || cal) return err('Kayıt sürerken ölçülemez');
    if(busy) return err('Bir işlem sürüyor');
    stopPlay();
    const c = ctx(), sr = c.sampleRate, pre = sr, sig = D.latencySignal(sr, pre), expect = D.latencyClicks(sr);
    const k = cal = {sr, expect, buf: new Float32Array(Math.floor(expect[expect.length - 1] + 1.3 * sr)), n:0, alignFrame:null, done:false, est:0};
    openMic().then(() => {
      if(cal !== k) return;
      const rd = {read:(pos, o, off, n) => { for(let i = 0; i < n; i++){ const x = pos + i; o[off + i] = x >= 0 && x < sig.length ? sig[x] : 0; } }};
      player = new Player(rd, sr, 0, sig.length, null); player.start();
      k.est = latEstimate(); k.alignFrame = alignFrameFor(player.t0 + pre / sr);
      k.timer = setTimeout(() => calFinish(k), (sig.length / sr + 2.5) * 1000);
    }).catch(e => calFinish(k, (e && e.name === 'NotAllowedError') ? 'Mikrofon izni verilmedi' : 'Mikrofon açılamadı'));
    return J({ok:true});
  },
  storage: () => {
    refreshStorage();
    const o = {free: Math.max(0, (storageEst.quota || 0) - (storageEst.usage || 0)), used: storageEst.usage || 0};
    o.store = OPFS.ok ? 'opfs' : 'idb'; o.persisted = persisted;
    if(cur){ const r = cur.reclaimable(); o.project = cur.bytes(); o.mem = cur.residentBytes(); o.reclaim = r[0]; o.reclaimAll = r[1]; o.hasOrig = !!cur.first; }
    return J(o);
  },
  clearHistory: keep => {
    const g = guard(); if(g) return err(g); stopPlay();
    const before = cur.bytes(); cur.undo = []; cur.redo = []; if(!keep){ cur.first = cur.segs.length ? cur.segs : null; cur.firstBed = cur.first ? cur.bed : null; } cur.gc(); cur.save(); refreshStorage();
    return done({freed: Math.max(0, before - cur.bytes())});
  },
  // ---- export ----
  export: optsJson => {
    if(!cur) return err('Proje açık değil');
    let o; try { o = JSON.parse(optsJson); } catch(e){ return err('Geçersiz seçenek'); }
    const f32 = o.fmt === 'wav32' || o.fmt === 'wav32f';   // "wav32" (Android name) = "wav32f": 32-bit float, never clipped
    if(f32 && !Premium.has('wav32')) return Premium.locked('wav32');
    // 0.9.0: with music the range goes up to the mix length (music may go on after the voice)
    const withBed = legacyMusic && !!cur.bed && jBool(o.bed, true);   // 0.10.0: "bed" ignored, the main page is voice only
    const r = withBed ? mixRange(+o.a || 0, +o.b || 0) : fullIfEmpty(o.a || 0, o.b || 0); if(r[1] <= r[0]) return err('Dışa aktarılacak ses yok');
    return startJob('export', 'Dışa aktarılıyor', async () => {
      const fmt = o.fmt || 'wav16', name = safeName(o.name || cur.name), outSr = +o.outSr > 0 ? +o.outSr : cur.sr;
      const ep = cur, eb = ep.bed, ebm = eb && withBed ? new BedMix(ep.edl(), 0, eb, ep.sources, ep.sr, false) : null;
      try { return await exportReader(ebm || ep.edl(), r[0], r[1], ep.sr, outSr, fmt, +o.kbps || 192, name); }
      finally { if(ebm) ebm.free(); }
    });
  },
  saveExport: () => {
    const f = lastExport; if(!f){ emit('saved', {ok:false, error:'Önce dışa aktarın'}); return; }
    // desktop Chrome/Edge: real "Save as" dialog (folder + name); must be called inside the click
    if(window.showSaveFilePicker && !MOBILE){
      const ext = f.name.slice(f.name.lastIndexOf('.'));
      let picker;
      try { picker = window.showSaveFilePicker({suggestedName: f.name, id: 'auxera-export', types: [{description: ext.slice(1).toUpperCase() + ' ses', accept: {[f.mime]: [ext]}}]}); }
      catch(e){ picker = Promise.reject(e); }
      picker.then(async h => { const w = await h.createWritable(); await w.write(f.blob); await w.close(); emit('saved', {ok:true, name:h.name}); })
        .catch(e => { if(e && e.name === 'AbortError') return; AX.downloadExport(); });
      return;
    }
    AX.downloadExport();
  },
  downloadExport: () => {
    const f = lastExport; if(!f) return;
    const a = document.createElement('a'); a.href = URL.createObjectURL(f.blob); a.download = f.name; document.body.appendChild(a); a.click();
    setTimeout(() => { URL.revokeObjectURL(a.href); a.remove(); }, 8000);
    emit('saved', {ok:true, name:f.name});
  },
  shareExport: () => {
    const f = lastExport; if(!f){ emit('saved', {ok:false, error:'Önce dışa aktarın'}); return; }
    const file = new File([f.blob], f.name, {type: f.mime});
    if(navigator.canShare && navigator.canShare({files:[file]})) navigator.share({files:[file], title:f.name}).catch(e => { if(!e || e.name !== 'AbortError') AX.saveExport(); });
    else AX.saveExport();
  },
};

// test hook (tools/wasm/webtest/bed.js): only with ?axtest=1 in the address
try { if(/[?&]axtest=1(&|$)/.test(location.search)) AX.__t = {BedMix, BedOps, playReader: () => playReader(cur), cur: () => cur, axExp, player: () => player, sinHalfPi, bedMicro, bedSmooth, bedFromLegacy, bedFromJson, bedOut,
  legacyMusic: v => { if(v !== undefined) legacyMusic = !!v; return legacyMusic; }, Montage, MtSt, MtOps, MontageMix, segsHash, sha1hex, mtSha, mtVoiceKey, mtMasterKey,
  mtReader: mode => mtReader(cur, mode), Source, Edl, seg, mtMeasureRun,
  ctx: () => ctx(), monTaps, monSes: () => monSes, monConfirmed: v => { if(v !== undefined) monConfirmed = !!v; return monConfirmed; }, placeSync, shiftedVoice, MIC}; } catch(e){}

// =====================================================================================
// boot: load the project index, then start the UI
// =====================================================================================
AX.ready = (async () => {
  await Promise.all([window.AXCORE.ready, OPFS.init()]);   // C core (WebAssembly) + worker pool; audio store
  try {
    const all = await tx(['proj'], 'readonly', t => rq(t.objectStore('proj').getAll()));
    for(const m of all) if(m && m.id) metas.set(m.id, m);
  } catch(e){ console.error('index', e); }
  refreshStorage();
  try { if(navigator.permissions && navigator.permissions.query){ const s = await navigator.permissions.query({name:'microphone'}); if(s.state === 'granted'){ MIC.granted = true; refreshDevices(); } } } catch(e){}
  try { if(navigator.storage && navigator.storage.persist) navigator.storage.persist(); } catch(e){}
  try { persisted = navigator.storage && navigator.storage.persisted ? await navigator.storage.persisted() : false; } catch(e){}
})();
})();
