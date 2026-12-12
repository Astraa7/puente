import { $, fmtBytes, showView, wsUrl, sleep, Meter, b64u, IV, seal } from "./common.js";

const CHUNK = 64 * 1024;       // tamaño de fragmento
const MAX_BUFFERED = 1 << 20;  // límite de ws.bufferedAmount
const WINDOW = 16 << 20;       // bytes máximos sin confirmar por el receptor

if (location.pathname === "/") init();

function randomId() {
  const abc = "abcdefghijklmnopqrstuvwxyz0123456789";
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => abc[b % 36]).join("");
}

function init() {
  const drop = $("dropzone");
  const input = $("file-input");
  input.addEventListener("change", () => input.files[0] && start(input.files[0]));
  ["dragenter", "dragover"].forEach((t) =>
    drop.addEventListener(t, (e) => { e.preventDefault(); drop.classList.add("over"); }));
  ["dragleave", "drop"].forEach((t) =>
    drop.addEventListener(t, (e) => { e.preventDefault(); drop.classList.remove("over"); }));
  drop.addEventListener("drop", (e) => { const f = e.dataTransfer.files[0]; if (f) start(f); });
}

async function start(file) {
  if (!window.crypto?.subtle) { alert("El cifrado requiere HTTPS (o localhost)."); return; }
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, true, ["encrypt"]);
  const keyB64 = b64u.enc(await crypto.subtle.exportKey("raw", key));
  const id = randomId();
  // La clave va en el fragmento (#): el navegador nunca lo envía al servidor.
  const link = `${location.origin}/s/${id}#${keyB64}`;
  const status = (text, kind = "") => { const el = $("s-status"); el.textContent = text; el.className = `status ${kind}`; };

  $("s-name").textContent = file.name;
  $("s-size").textContent = fmtBytes(file.size);
  $("share-link").value = link;
  new QRCode($("qr"), { text: link, width: 168, height: 168, correctLevel: QRCode.CorrectLevel.M });
  showView("share");

  const meter = new Meter(file.size, $("s-bar"), $("s-pct"), $("s-speed"));
  const ws = new WebSocket(wsUrl(id, "sender"));
  ws.binaryType = "arraybuffer";
  let acked = 0, run = 0, finished = false, failed = false;

  window.addEventListener("beforeunload", (e) => { if (!finished) { e.preventDefault(); e.returnValue = ""; } });

  $("copy-btn").addEventListener("click", async () => {
    try { await navigator.clipboard.writeText(link); }
    catch { $("share-link").select(); document.execCommand("copy"); }
    const b = $("copy-btn"); b.textContent = "¡Copiado!";
    setTimeout(() => (b.textContent = "Copiar enlace"), 1600);
  });

  ws.onopen = async () => {
    const info = JSON.stringify({ name: file.name, size: file.size, mime: file.type });
    ws.send(JSON.stringify({ type: "META", enc: b64u.enc(await seal(key, IV.META, 0, info)) }));
    status("Esperando al receptor…");
  };

  ws.onmessage = (ev) => {
    if (typeof ev.data !== "string") return;
    let m; try { m = JSON.parse(ev.data); } catch { return; }
    switch (m.type) {
      case "PEER": status("Receptor conectado. Espera a que pulse «Descargar ahora»."); break;
      case "READY": stream(); break;
      case "PROGRESS": if (Number.isFinite(m.bytes)) { acked = m.bytes; meter.update(acked); } break;
      case "COMPLETE":
        finished = true; meter.update(file.size);
        status("Transferencia completada. Ya puedes cerrar esta pestaña.", "ok"); break;
      case "PEER_LEFT":
        if (!finished) { run++; acked = 0; meter.reset(); status("El receptor se desconectó. El enlace sigue activo para otro intento.", "bad"); }
        break;
      case "ERROR": fail("No se pudo crear la sala. Recarga la página e inténtalo de nuevo."); break;
    }
  };

  ws.onclose = () => { if (!finished && !failed) fail("Se perdió la conexión con el servidor. El enlace ha expirado."); };

  function fail(text) { failed = true; run++; status(text, "bad"); }

  async function stream() {
    const my = ++run;
    acked = 0; meter.reset();
    status("Enviando…");
    const reader = file.stream().getReader();
    let sent = 0, n = 0;
    try {
      while (my === run) {
        const { value, done } = await reader.read();
        if (done) break;
        for (let o = 0; o < value.length; o += CHUNK) {
          while (my === run && (ws.bufferedAmount > MAX_BUFFERED || sent - acked > WINDOW)) await sleep(15);
          if (my !== run || ws.readyState !== WebSocket.OPEN) return;
          const part = value.subarray(o, o + CHUNK);
          const ct = await seal(key, IV.DATA, n, part);
          if (my !== run || ws.readyState !== WebSocket.OPEN) return;
          ws.send(ct);
          n++; sent += part.length;
        }
      }
      if (my === run) { const fin = await seal(key, IV.FINAL, 0, JSON.stringify({ chunks: n, size: sent }));
        ws.send(JSON.stringify({ type: "DONE", enc: b64u.enc(fin) })); status("Datos enviados. Esperando confirmación del receptor…"); }
    } finally {
      reader.cancel().catch(() => {});
    }
  }
}
