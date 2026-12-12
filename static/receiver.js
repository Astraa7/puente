import { $, fmtBytes, showView, wsUrl, Meter, b64u, IV, open } from "./common.js";

const match = location.pathname.match(/^\/s\/([A-Za-z0-9]+)$/);
if (match) init(match[1]);

async function init(id) {
  showView("recv");
  const fail = (text) => { $("error-text").textContent = text; showView("error"); };

  let key;
  try {
    if (!location.hash.slice(1)) return fail("Falta la clave de cifrado. Pide al emisor el enlace completo, incluida la parte después del #.");
    if (!window.crypto?.subtle) return fail("El descifrado requiere HTTPS (o localhost).");
    key = await crypto.subtle.importKey("raw", b64u.dec(location.hash.slice(1)), "AES-GCM", false, ["decrypt"]);
  } catch { return fail("La clave del enlace no es válida. Pide al emisor que lo copie de nuevo."); }

  const btn = $("download-btn");
  const status = (text, kind = "") => { const el = $("r-status"); el.textContent = text; el.className = `status ${kind}`; };
  const send = (obj) => ws.readyState === WebSocket.OPEN && ws.send(JSON.stringify(obj));

  const ws = new WebSocket(wsUrl(id, "receiver"));
  ws.binaryType = "arraybuffer";

  let meta = null, meter = null, writable = null, chunks = null;
  let written = 0, lastReported = -1, n = 0, queue = Promise.resolve();
  let timer = null, finished = false, errored = false, broken = false;

  status("Conectando…");
  btn.disabled = true;
  if (!("showSaveFilePicker" in window)) $("fallback-note").hidden = false;

  ws.onmessage = (ev) => {
    if (typeof ev.data !== "string") return onChunk(ev.data);
    let m; try { m = JSON.parse(ev.data); } catch { return; }
    switch (m.type) {
      case "META": queue = queue.then(() => onMeta(m)); break;
      case "DONE": queue = queue.then(() => finalize(m)); break;
      case "ABORT": if (!finished) showError("El emisor cerró su pestaña. La transferencia se canceló y el enlace expiró."); break;
      case "ERROR":
        showError(m.reason === "occupied" ? "Este enlace ya lo está usando otro receptor." : "Este enlace expiró o no existe.");
        break;
    }
  };

  ws.onclose = () => { if (!finished && !errored) showError("Se perdió la conexión. Pide al emisor que mantenga su pestaña abierta."); };

  async function onMeta(m) {
    try {
      meta = JSON.parse(new TextDecoder().decode(await open(key, IV.META, 0, b64u.dec(m.enc))));
    } catch { return showError("No se pudo descifrar. La clave del enlace es incorrecta o los datos fueron alterados."); }
    $("r-name").textContent = meta.name;
    $("r-size").textContent = fmtBytes(meta.size);
    meter = new Meter(meta.size, $("r-bar"), $("r-pct"), $("r-speed"));
    btn.disabled = false;
    status("Todo listo para descargar. El archivo viaja cifrado de extremo a extremo.");
  }

  btn.addEventListener("click", async () => {
    btn.disabled = true;
    // El selector debe abrirse directamente desde el clic (gesto del usuario).
    try {
      if ("showSaveFilePicker" in window) {
        const handle = await window.showSaveFilePicker({ suggestedName: meta.name });
        writable = await handle.createWritable();
      } else {
        chunks = [];
      }
    } catch (e) {
      if (e.name === "AbortError") { btn.disabled = false; return; }
      chunks = []; // cualquier otro fallo: usar Blob
    }
    $("r-progress").hidden = false;
    timer = setInterval(report, 200);
    send({ type: "READY" });
    status("Descargando… no cierres esta pestaña.");
  });

  function onChunk(buf) {
    if (!meta || (!writable && !chunks)) return;
    const idx = n++; // el contador fija el orden: un fragmento reordenado o repetido no descifra
    queue = queue.then(async () => {
      if (broken) return;
      const plain = new Uint8Array(await open(key, IV.DATA, idx, buf));
      if (writable) await writable.write(plain); else chunks.push(plain);
      written += plain.length;
    }).catch(() => { broken = true; showError("No se pudo descifrar o guardar un fragmento. Los datos pudieron alterarse."); });
  }

  function report() {
    if (written === lastReported) return;
    lastReported = written;
    meter.update(written);
    send({ type: "PROGRESS", bytes: written });
  }

  async function finalize(m) {
    if (broken) return;
    clearInterval(timer);
    try {
      const fin = JSON.parse(new TextDecoder().decode(await open(key, IV.FINAL, 0, b64u.dec(m.enc))));
      if (fin.chunks !== n || fin.size !== written || written !== meta.size) throw new Error("incompleto");
    } catch { return showError("El archivo llegó incompleto o alterado. Vuelve a intentarlo."); }
    try {
      if (writable) {
        await writable.close();
      } else {
        const blob = new Blob(chunks, { type: meta.mime || "application/octet-stream" });
        const a = document.createElement("a");
        a.href = URL.createObjectURL(blob);
        a.download = meta.name;
        document.body.appendChild(a); a.click(); a.remove();
        setTimeout(() => URL.revokeObjectURL(a.href), 60000);
        chunks = [];
      }
    } catch (e) { return showError(`No se pudo guardar el archivo: ${e.message}`); }
    finished = true;
    meter.update(written);
    send({ type: "PROGRESS", bytes: written });
    send({ type: "COMPLETE" });
    status("Descarga completada.", "ok");
  }

  function showError(text) {
    errored = true;
    clearInterval(timer);
    fail(text);
  }
}
