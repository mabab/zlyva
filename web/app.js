// Library, torrent page and settings. Names come from strangers: everything is put on the page
// as text, never as markup.
import { play, stopPlayer } from "/player.js";

const backLink = () => h("a", { class: "back", href: "#/" }, "← Бібліотека");

export function h(tag, attributes = {}, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes || {})) {
    if (value === false || value === null || value === undefined) continue;
    if (name.startsWith("on")) node.addEventListener(name.slice(2), value);
    else if (name === "class") node.className = value;
    else if (name in node && typeof value !== "string") node[name] = value;
    else node.setAttribute(name, value === true ? "" : value);
  }
  for (const child of children.flat()) {
    if (child === false || child === null || child === undefined) continue;
    node.append(child);
  }
  return node;
}

export async function api(path, body, options) {
  const response = await fetch(path, body === undefined ? {} : {
    ...options,
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  const text = await response.text();
  if (!response.ok) throw Object.assign(new Error(text.trim() || `HTTP ${response.status}`), { status: response.status });
  return text ? JSON.parse(text) : null;
}

export function toast(text, ...actions) {
  const node = h("div", { class: "toast" }, h("span", {}, text), ...actions);
  document.getElementById("toasts").append(node);
  node.addEventListener("click", () => node.remove());
  setTimeout(() => node.remove(), actions.length ? 9000 : 5000);
  return node;
}

export function bytes(n) {
  if (!n) return "0 Б";
  const units = ["Б", "КБ", "МБ", "ГБ", "ТБ"];
  const i = Math.min(units.length - 1, Math.floor(Math.log2(Math.max(1, n)) / 10));
  const value = n / 1024 ** i;
  return `${value.toLocaleString("uk", { maximumFractionDigits: value < 10 && i > 1 ? 1 : 0 })} ${units[i]}`;
}

export function clock(seconds) {
  const s = Math.max(0, Math.floor(seconds || 0));
  const tail = `${String(Math.floor(s / 60) % 60).padStart(s >= 3600 ? 2 : 1, "0")}:${String(s % 60).padStart(2, "0")}`;
  return s >= 3600 ? `${Math.floor(s / 3600)}:${tail}` : tail;
}

export function plural(n, one, few, many) {
  const tens = n % 100, ones = n % 10;
  if (tens >= 11 && tens <= 14) return many;
  return ones === 1 ? one : ones >= 2 && ones <= 4 ? few : many;
}

export const peers = (n) => `${n} ${plural(n, "пір", "піри", "пірів")}`;

const VIDEO = /\.(mkv|mp4|m4v|webm|avi|mov|ts|m2ts|mpg|mpeg|wmv|flv)$/i;
export const isVideo = (path) => VIDEO.test(path);
export const fileName = (path) => path.slice(path.lastIndexOf("/") + 1);

// A file or release name as a title: no extension, and spaces where the name uses dots.
export function pretty(title) {
  const bare = title.replace(VIDEO, "");
  return bare.includes(" ") ? bare : bare.replace(/[._]+/g, " ");
}

// "S01E02" or "1x02" in the name, to head the row with something readable.
export function episode(path) {
  const name = fileName(path);
  const match = /s(\d{1,2})[ ._-]?e(\d{1,3})/i.exec(name) || /\b(\d{1,2})x(\d{2,3})\b/i.exec(name);
  return match ? { season: Number(match[1]), episode: Number(match[2]) } : null;
}

export function quality(name) {
  const tags = [];
  const found = (re, tag) => re.test(name) && tags.push(tag);
  found(/2160p|\b4k\b|uhd/i, "4K");
  found(/1080p/i, "1080p");
  found(/720p/i, "720p");
  found(/\bhdr(10)?\b/i, "HDR");
  found(/\bdv\b|dolby.?vision/i, "Dolby Vision");
  found(/hevc|x265|h\.?265/i, "HEVC");
  return tags;
}

// A poster of our own, stable for each torrent: nothing is loaded from elsewhere.
function artwork(hash, title) {
  const hue = parseInt(hash.slice(0, 4), 16) % 360;
  const words = pretty(title).replace(/[[(].*$/, "").trim().split(/\s+/);
  const stop = words.findIndex((w) => /^(\d{3,4}p|web.*|bd.*|blu.*|hdr.*|uhd|s\d+(e\d+)?)$/i.test(w));
  const short = words.slice(0, stop > 0 ? stop : 5).join(" ");
  const node = h("div", { class: "art", "aria-hidden": "true" }, h("span", {}, short || title));
  node.style.setProperty("--hue", hue);
  return node;
}

const STATE = { 1: "Шукаю відомості про файли", 2: "Готую початок" };

function activity(torrent) {
  if (torrent.stat === 5) return h("p", { class: "state" }, h("i", { class: "dot" }), "Спить");
  const busy = torrent.download_speed > 1024;
  const parts = [peers(torrent.active_peers || 0)];
  if (busy) parts.push(`${bytes(torrent.download_speed)}/с`);
  const label = [STATE[torrent.stat], ...parts].filter(Boolean).join(" · ");
  return h("p", { class: "state" }, h("i", { class: busy ? "dot busy" : "dot on" }), label);
}

const view = document.getElementById("view");
let timer = null;
let generation = 0;

// Redraws every `every` ms while the page is shown.
function refresh(draw, every) {
  const mine = generation;
  const run = async () => {
    try {
      if (!document.hidden) await draw(() => mine === generation);
    } catch (error) {
      if (mine === generation) view.replaceChildren(backLink(), h("p", { class: "empty" }, `Не вдалося отримати дані: ${error.message}`));
    }
    if (mine === generation && every) timer = setTimeout(run, every);
  };
  run();
}

function library() {
  let shown = "";
  refresh(async (current) => {
    const list = await api("/torrents", { action: "list" });
    if (!current()) return;
    list.sort((a, b) => b.timestamp - a.timestamp);
    // Rebuild only when something visible changed, so hover and focus survive.
    const signature = JSON.stringify(list.map((t) => [t.hash, t.title, t.stat, t.active_peers, Math.round((t.download_speed || 0) / 1e5), (t.file_stats || []).length]));
    if (signature === shown) return;
    shown = signature;
    if (!list.length) {
      view.replaceChildren(h("div", { class: "empty" },
        h("img", { src: "/favicon.svg", alt: "", width: "88", height: "88" }),
        h("h1", {}, "Тут поки порожньо"),
        h("p", {}, "Вставте magnet-посилання вгорі або перетягніть .torrent файл у вікно.")));
      return;
    }
    const focused = document.activeElement?.getAttribute?.("href");
    view.replaceChildren(h("ul", { class: "grid" }, list.map((t) => {
      const videos = (t.file_stats || []).filter((f) => isVideo(f.path)).length;
      const meta = [t.torrent_size ? bytes(t.torrent_size) : null, videos > 1 ? `${videos} відео` : null];
      return h("li", {}, h("a", { class: "card", href: `#/t/${t.hash}` },
        artwork(t.hash, t.title),
        h("h2", { title: t.title }, pretty(t.title)),
        h("p", { class: "meta" }, meta.filter(Boolean).join(" · ") || "Розмір ще невідомий"),
        activity(t)));
    })));
    if (focused) view.querySelector(`a[href="${focused}"]`)?.focus();
  }, 2000);
}

function pieceMap(canvas, cache) {
  const width = Math.round(canvas.clientWidth * devicePixelRatio);
  const height = Math.round(canvas.clientHeight * devicePixelRatio);
  if (!width || !cache.PiecesCount) return;
  canvas.width = width;
  canvas.height = height;
  const g = canvas.getContext("2d");
  const style = getComputedStyle(canvas);
  const x = (piece) => (piece / cache.PiecesCount) * width;
  for (const piece of Object.values(cache.Pieces || {})) {
    g.fillStyle = style.getPropertyValue(piece.Completed ? "--accent" : "--pending");
    g.globalAlpha = piece.Completed ? 1 : 0.35 + 0.65 * (piece.Size / piece.Length);
    const left = x(piece.Id);
    g.fillRect(left, 0, Math.max(1, x(piece.Id + 1) - left), height);
  }
  g.globalAlpha = 1;
  g.fillStyle = style.getPropertyValue("--text");
  for (const reader of cache.Readers || []) g.fillRect(x(reader.Reader), 0, 2 * devicePixelRatio, height);
}

function torrentPage(hash) {
  let files = "";
  let headShown = "";
  let state;
  const head = h("div", { class: "head" });
  const stats = h("dl", { class: "stats" });
  const map = h("canvas", { class: "map", role: "img", "aria-label": "Які частини торента зараз у пам'яті" });
  const list = h("ul", { class: "files" });
  const others = h("details", { class: "others", hidden: true });
  view.replaceChildren(backLink(), head, list, others,
    h("section", { class: "panel" }, h("h3", {}, "Що зараз відбувається"), stats, map));

  const stat = (term, value) => h("div", {}, h("dt", {}, term), h("dd", {}, value));

  async function positions(videos) {
    const found = {};
    await Promise.all(videos.slice(0, 200).map(async (f) => {
      found[f.id] = await api("/position", { action: "get", hash, file_index: f.id }).catch(() => null);
    }));
    return found;
  }

  refresh(async (current) => {
    const cache = await api("/cache", { action: "get", hash });
    if (!current()) return;
    const t = cache.Torrent;
    // The buttons are rebuilt only when they change, or they would lose the keyboard.
    const signature = JSON.stringify([t.title, t.name, t.stat === 5, t.torrent_size]);
    if (signature === headShown) {
      const fresh = activity(t);
      state.replaceWith(fresh);
      state = fresh;
    } else {
      headShown = signature;
      head.replaceChildren(
        artwork(t.hash, t.title),
        h("div", {},
          h("h1", { title: t.title }, pretty(t.title)),
          h("p", { class: "meta" }, [t.torrent_size ? bytes(t.torrent_size) : "Розмір ще невідомий", ...quality(t.name)].join(" · ")),
          state = activity(t),
          h("div", { class: "actions" },
            t.stat !== 5 && h("button", { onclick: stopTorrent }, "Зупинити"),
            h("button", { class: "danger", onclick: remove }, "Видалити"))));
    }
    stats.replaceChildren(...[
      stat("Завантаження", `${bytes(t.download_speed)}/с`),
      stat("Віддача", `${bytes(t.upload_speed)}/с`),
      stat("Піри", `${t.active_peers || 0} з ${t.total_peers || 0}`),
      stat("У пам'яті", `${bytes(cache.Filled)} з ${bytes(cache.Capacity)}`),
      stat("Отримано", bytes(t.loaded_size)),
      t.pieces_dirtied_bad ? stat("Пошкоджені шматки", String(t.pieces_dirtied_bad)) : null,
    ].filter(Boolean));
    pieceMap(map, cache);

    const all = t.file_stats || [];
    const listed = JSON.stringify(all.map((f) => f.id));
    if (listed === files) return;
    if (!all.length) {
      list.replaceChildren(h("li", { class: "waiting" }, "Отримую список файлів від пірів…"));
      return;
    }
    files = listed;
    const videos = all.filter((f) => isVideo(f.path));
    const seen = await positions(videos);
    if (!current()) return;
    list.replaceChildren(...videos.map((f) => {
      const number = episode(f.path);
      const at = seen[f.id];
      const share = at && at.duration ? Math.min(1, at.seconds / at.duration) : 0;
      const bar = share > 0.01 && h("span", { class: "progress" }, h("i"));
      if (bar) bar.firstChild.style.width = `${share * 100}%`;
      const name = encodeURIComponent(fileName(f.path));
      const url = `/stream/${name}?link=${hash}&index=${f.id}&play`;
      return h("li", {},
        h("a", { class: "file", href: `#/play/${hash}/${f.id}` },
          h("span", { class: "go" }, "▶"),
          h("span", { class: "names" },
            number && h("strong", {}, `Сезон ${number.season} · серія ${number.episode}`),
            h("span", { class: number ? "path" : "path lead" }, fileName(f.path)),
            bar),
          h("span", { class: "size" }, share > 0.95 ? "Переглянуто · " : "", bytes(f.length))),
        h("button", { title: "Скопіювати посилання для VLC та інших плеєрів", onclick: () => copy(new URL(url, location.href).href) }, "Посилання"),
        h("a", { class: "button", title: "Плейлист для зовнішнього плеєра", href: `/stream/${name}.m3u?link=${hash}&index=${f.id}&m3u` }, "M3U"));
    }));
    if (!videos.length) list.replaceChildren(h("li", { class: "waiting" }, "У цьому торенті немає відео."));
    const rest = all.filter((f) => !isVideo(f.path));
    others.hidden = !rest.length;
    others.replaceChildren(h("summary", {}, `Інші файли: ${rest.length}`), h("ul", {}, rest.map((f) =>
      h("li", {}, h("a", { href: `/play/${hash}/${f.id}` }, f.path), h("span", { class: "size" }, bytes(f.length))))));
  }, 1000);

  async function stopTorrent() {
    await api("/torrents", { action: "drop", hash });
    toast("Торент зупинено");
  }
  async function remove() {
    if (!confirm("Видалити торент зі списку разом із кешем?")) return;
    await api("/torrents", { action: "rem", hash });
    location.hash = "#/";
  }
}

async function copy(text) {
  try {
    await navigator.clipboard.writeText(text);
  } catch {
    // Without HTTPS the clipboard API is off; the old way still works.
    const area = h("textarea", {}, text);
    document.body.append(area);
    area.select();
    document.execCommand("copy");
    area.remove();
  }
  toast("Посилання скопійовано");
}

const SETTINGS = [
  ["CacheSize", "Кеш, МБ", "Пам'ять під торенти. З диском — розмір кешу на диску.", "megabytes"],
  ["UseDisk", "Тримати кеш на диску", "Переглянуте переживає перезапуск і не завантажується вдруге.", "flag"],
  ["TorrentsSavePath", "Тека кешу", "Порожньо — тека даних сервера.", "text"],
  ["PreloadCache", "Підготовка перед стартом, % кешу", "Скільки завантажити, коли плеєр просить підготувати фільм.", "number"],
  ["ResponsiveMode", "Віддавати дані одразу", "Швидша перемотка: дані йдуть у плеєр до перевірки шматка.", "flag"],
  ["ConnectionsLimit", "Пірів на торент", "", "number"],
  ["TorrentDisconnectTimeout", "Засинати після, с", "Через скільки секунд без перегляду відключати пірів.", "number"],
  ["DownloadRateLimit", "Межа завантаження, КБ/с", "0 — без межі.", "number"],
  ["UploadRateLimit", "Межа віддачі, КБ/с", "0 — без межі.", "number"],
  ["DisableUpload", "Не віддавати іншим", "", "flag"],
  ["ForceEncrypt", "Лише шифровані з'єднання", "Частина пірів стане недоступною.", "flag"],
  ["DisableDHT", "Вимкнути DHT", "Набуде чинності після перезапуску.", "flag"],
  ["DisablePEX", "Вимкнути обмін пірами (PEX)", "", "flag"],
  ["DisableUTP", "Вимкнути uTP", "З'єднання поверх UDP — для пірів, недоступних по TCP.", "flag"],
];

function settingsPage() {
  refresh(async (current) => {
    const now = await api("/settings", { action: "get" });
    if (!current()) return;
    const inputs = SETTINGS.map(([key, label, hint, kind]) => {
      const input = kind === "flag"
        ? h("input", { type: "checkbox", checked: Boolean(now[key]) })
        : h("input", { type: kind === "text" ? "text" : "number", min: "0", value: String(kind === "megabytes" ? Math.round(now[key] / 1048576) : now[key] ?? "") });
      const read = () => kind === "flag" ? input.checked : kind === "text" ? input.value.trim()
        : Math.max(0, Math.round(Number(input.value) || 0)) * (kind === "megabytes" ? 1048576 : 1);
      return { key, read, node: h("label", { class: kind }, h("span", {}, label, hint && h("small", {}, hint)), input) };
    });
    const form = h("form", { class: "settings" },
      h("h1", {}, "Налаштування"),
      inputs.map((i) => i.node),
      h("div", { class: "actions" },
        h("button", { class: "primary", type: "submit" }, "Зберегти"),
        h("button", { type: "button", onclick: async () => {
          if (!confirm("Повернути всі налаштування до початкових?")) return;
          await api("/settings", { action: "def" });
          toast("Повернено початкові");
          route();
        } }, "За замовчуванням")));
    form.addEventListener("submit", async (event) => {
      event.preventDefault();
      try {
        await api("/settings", { action: "set", sets: Object.fromEntries(inputs.map((i) => [i.key, i.read()])) });
        toast("Збережено");
      } catch (error) {
        toast(`Не збережено: ${error.message}`);
      }
    });
    view.replaceChildren(backLink(), form);
  }, 0);
}

function route() {
  generation += 1;
  clearTimeout(timer);
  stopPlayer();
  document.body.classList.remove("playing");
  view.replaceChildren();
  const parts = location.hash.replace(/^#\//, "").split("/");
  const hash = /^[0-9a-f]{40}$/i.test(parts[1] || "") ? parts[1] : null;
  if (parts[0] !== "play" && document.fullscreenElement) document.exitFullscreen().catch(() => {});
  if (parts[0] === "t" && hash) torrentPage(hash);
  else if (parts[0] === "play" && hash && /^\d+$/.test(parts[2])) play(view, hash, Number(parts[2]));
  else if (parts[0] === "settings") settingsPage();
  else library();
  window.scrollTo(0, 0);
}

document.getElementById("add").addEventListener("submit", async (event) => {
  event.preventDefault();
  const input = document.getElementById("link");
  const link = input.value.trim();
  if (!link) return input.focus();
  const button = event.target.querySelector(".primary");
  button.disabled = true;
  try {
    const status = await api("/torrents", { action: "add", link, save_to_db: true });
    input.value = "";
    location.hash = `#/t/${status.hash}`;
  } catch (error) {
    toast(error.status === 400 ? "Це не схоже на magnet-посилання, хеш чи адресу .torrent" : `Не вдалося додати: ${error.message}`);
  }
  button.disabled = false;
});

async function upload(files) {
  for (const file of files) {
    const form = new FormData();
    form.append("save", "true");
    form.append("file", file, file.name);
    try {
      const response = await fetch("/torrent/upload", { method: "POST", body: form });
      if (!response.ok) throw new Error(response.status === 400 ? "це не схоже на .torrent файл" : (await response.text()).trim());
      const status = await response.json();
      if (files.length === 1) location.hash = `#/t/${status.hash}`;
      else toast(`Додано: ${status.title}`);
    } catch (error) {
      toast(`${file.name}: ${error.message}`);
    }
  }
}

const picker = document.getElementById("file");
document.getElementById("pick").addEventListener("click", () => picker.click());
picker.addEventListener("change", () => { upload([...picker.files]); picker.value = ""; });

const drop = document.getElementById("drop");
let depth = 0;
const carriesFiles = (event) => event.dataTransfer?.types.includes("Files");
addEventListener("dragenter", (event) => { if (carriesFiles(event)) { depth += 1; drop.hidden = false; } });
addEventListener("dragleave", (event) => { if (carriesFiles(event) && --depth <= 0) drop.hidden = true; });
addEventListener("dragover", (event) => { if (carriesFiles(event)) event.preventDefault(); });
addEventListener("drop", (event) => {
  if (!carriesFiles(event)) return;
  event.preventDefault();
  depth = 0;
  drop.hidden = true;
  upload([...event.dataTransfer.files].filter((f) => f.name.toLowerCase().endsWith(".torrent")));
});

addEventListener("hashchange", route);
route();
