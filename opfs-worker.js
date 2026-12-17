// Auxera web: ses deposu (Origin Private File System). Her kaynak (kayıt/işlem sonucu) tek dosya:
//   auxera/<proje>/<kaynak>.f32  — 32-bit float örnekler, parça i dosyada i * CHUNK_BYTES konumunda.
// Eşzamanlı erişim tutamaçları (createSyncAccessHandle) yalnızca Worker'da çalışır; bu yüzden tüm dosya
// işlemleri burada, sırayla yapılır. Ana iş parçacığı yalnızca mesaj gönderir.
'use strict';
let root = null;
const handles = new Map();   // "pid/src" -> FileSystemSyncAccessHandle
const ROOT = 'auxera';

async function dirOf(pid, create){
  if(!root) root = await (await navigator.storage.getDirectory()).getDirectoryHandle(ROOT, {create:true});
  try { return await root.getDirectoryHandle(pid, {create}); } catch(e){ if(create) throw e; return null; }
}
async function handle(pid, src, create){
  const k = pid + '/' + src;
  let h = handles.get(k);
  if(h) return h;
  const d = await dirOf(pid, create); if(!d) return null;
  let f; try { f = await d.getFileHandle(src + '.f32', {create}); } catch(e){ if(create) throw e; return null; }
  h = await f.createSyncAccessHandle();
  handles.set(k, h);
  return h;
}
function closeAll(pid){
  for(const [k, h] of handles) if(pid == null || k.startsWith(pid + '/')){ try { h.flush(); h.close(); } catch(e){} handles.delete(k); }
}

const ops = {
  async probe(){ await dirOf('_probe', true); await root.removeEntry('_probe', {recursive:true}); return true; },
  // writes: [[src, byteOffset, ArrayBuffer], ...]
  async write({pid, writes}){
    const touched = new Set();
    for(const [src, off, buf] of writes){
      const h = await handle(pid, src, true);
      const n = h.write(new Uint8Array(buf), {at: off});
      if(n !== buf.byteLength) throw new Error('Depoya yazılamadı (disk dolu olabilir)');
      touched.add(h);
    }
    for(const h of touched) h.flush();
    return writes.length;
  },
  // bytes: okunacak en çok bayt (kaynağın kayıtlı uzunluğu); dönüş ArrayBuffer (dosya kısaysa daha kısa)
  async read({pid, src, bytes}){
    const h = await handle(pid, src, false); if(!h) return null;
    const n = Math.min(h.getSize(), bytes == null ? Infinity : bytes);
    const buf = new ArrayBuffer(n);
    h.read(new Uint8Array(buf), {at: 0});
    return buf;
  },
  async truncate({pid, src, bytes}){ const h = await handle(pid, src, false); if(h && h.getSize() > bytes){ h.truncate(bytes); h.flush(); } return true; },
  async remove({pid, src}){
    const d = await dirOf(pid, false); if(!d) return true;
    if(src == null){ closeAll(pid); await root.removeEntry(pid, {recursive:true}).catch(() => {}); return true; }
    const k = pid + '/' + src, h = handles.get(k); if(h){ try { h.close(); } catch(e){} handles.delete(k); }
    await d.removeEntry(src + '.f32').catch(() => {});
    return true;
  },
  async copy({pid, nid}){
    const d = await dirOf(pid, false); if(!d) return 0;
    const nd = await dirOf(nid, true); let n = 0;
    for await (const [name, fh] of d.entries()){
      if(fh.kind !== 'file') continue;
      const src = name.replace(/\.f32$/, ''), h = await handle(pid, src, false);
      const size = h.getSize(), dst = await (await nd.getFileHandle(name, {create:true})).createSyncAccessHandle();
      const B = 1 << 22, buf = new Uint8Array(B);
      for(let at = 0; at < size; at += B){ const m = Math.min(B, size - at), v = buf.subarray(0, m); h.read(v, {at}); dst.write(v, {at}); }
      dst.flush(); dst.close(); n++;
    }
    return n;
  },
  async list(){
    if(!root) await dirOf('_x', false);
    const out = []; for await (const [name] of root.entries()) out.push(name); return out;
  },
};

// işlemler sırayla: aynı dosyaya iki tutamaç açılamaz, yazma/okuma araya girmemeli
let queue = Promise.resolve();
onmessage = (ev) => { queue = queue.then(() => run(ev.data)); };
async function run(m){
  try {
    const r = await ops[m.op](m);
    if(r instanceof ArrayBuffer) postMessage({id:m.id, ok:true, r}, [r]); else postMessage({id:m.id, ok:true, r});
  } catch(e){ postMessage({id:m.id, ok:false, error: (e && (e.name + ': ' + e.message)) || String(e)}); }
}
