export const $ = (id) => document.getElementById(id);

export function fmtBytes(n) {
  if (n < 1024) return `${n} B`;
  const units = ["KB", "MB", "GB", "TB"];
  let i = -1;
  do { n /= 1024; i++; } while (n >= 1024 && i < units.length - 1);
  return `${n.toFixed(n >= 100 ? 0 : 1)} ${units[i]}`;
}

export function showView(name) {
  document.querySelectorAll("[data-view]").forEach((el) => { el.hidden = el.dataset.view !== name; });
}

export function wsUrl(id, role) {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  return `${proto}//${location.host}/ws/${id}?role=${role}`;
}

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** Barra de progreso con porcentaje y velocidad suavizada (MB/s). */
export class Meter {
  constructor(total, bar, pct, speed) {
    Object.assign(this, { total, bar, pct, speed, lastT: performance.now(), lastB: 0, rate: 0 });
  }
  reset() { this.lastT = performance.now(); this.lastB = 0; this.rate = 0; this.update(0); }
  update(bytes) {
    const now = performance.now();
    if (now - this.lastT >= 500) {
      const inst = ((bytes - this.lastB) / (now - this.lastT)) * 1000;
      this.rate = this.rate ? this.rate * 0.6 + inst * 0.4 : inst;
      this.lastT = now; this.lastB = bytes;
    }
    const p = this.total ? Math.min(100, (bytes / this.total) * 100) : 100;
    this.bar.style.width = `${p}%`;
    this.bar.parentElement.setAttribute("aria-valuenow", p.toFixed(0));
    this.pct.textContent = `${p.toFixed(p === 100 ? 0 : 1)} %`;
    this.speed.textContent = `${(Math.max(0, this.rate) / 1048576).toFixed(1)} MB/s`;
  }
}

/* ---- Cifrado de extremo a extremo (AES-GCM, clave solo en el fragmento #) ---- */
export const b64u = {
  enc(buf) {
    let s = ""; for (const b of new Uint8Array(buf)) s += String.fromCharCode(b);
    return btoa(s).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
  },
  dec(str) {
    str = str.replace(/-/g, "+").replace(/_/g, "/");
    return Uint8Array.from(atob(str + "=".repeat((4 - (str.length % 4)) % 4)), (c) => c.charCodeAt(0));
  },
};
// IV de 12 bytes = tipo (4 B) + contador (8 B). La clave es única por transferencia,
// así que ningún IV se repite; el contador además autentica el orden de los fragmentos.
export const IV = { DATA: 0, META: 1, FINAL: 2 };
function ivFor(kind, counter) {
  const iv = new Uint8Array(12), dv = new DataView(iv.buffer);
  dv.setUint32(0, kind); dv.setBigUint64(4, BigInt(counter));
  return iv;
}
export const seal = (key, kind, counter, data) =>
  crypto.subtle.encrypt({ name: "AES-GCM", iv: ivFor(kind, counter) }, key,
    typeof data === "string" ? new TextEncoder().encode(data) : data);
export const open = (key, kind, counter, data) =>
  crypto.subtle.decrypt({ name: "AES-GCM", iv: ivFor(kind, counter) }, key, data);
