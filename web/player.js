// The player. MP4 and WebM are played as they are; Matroska comes from the server one track at
// a time as fragmented MP4 and is fed to Media Source Extensions here.
import { api, bytes, clock, episode, fileName, h, isVideo, peers, pretty, quality, toast } from "/app.js";

const AHEAD = 40; // seconds kept buffered in front of the playhead
const BEHIND = 30; // and behind it
const LANGUAGES = { ukr: "Українська", uk: "Українська", eng: "Англійська", en: "Англійська", rus: "Російська", ru: "Російська", jpn: "Японська", ger: "Німецька", deu: "Німецька", fre: "Французька", fra: "Французька", spa: "Іспанська", ita: "Італійська", pol: "Польська", und: "Невідома мова" };
const language = (code) => LANGUAGES[code?.toLowerCase?.()] || code || "Невідома мова";

const prefs = {
  get: (key, fallback) => { try { return JSON.parse(localStorage.getItem(`zlyva.${key}`)) ?? fallback; } catch { return fallback; } },
  set: (key, value) => { try { localStorage.setItem(`zlyva.${key}`, JSON.stringify(value)); } catch { /* private mode */ } },
};

let active = null;

export function stopPlayer() {
  active?.stop();
  active = null;
}

const MediaSourceType = window.ManagedMediaSource || window.MediaSource;

async function refused(response) {
  const error = new Error((await response.text()).trim() || `HTTP ${response.status}`);
  error.status = response.status;
  return error;
}

// A dropped connection, a restarting server or a swarm with nobody in it: worth another try.
const passing = (error) => error instanceof TypeError || error.name === "NetworkError" || error.status === 503;
const RETRY_AFTER = 2000;
// The keys step through them in order; the button cycles through the usual ones, faster first.
const KEY_SPEEDS = [0.5, 0.75, 1, 1.25, 1.5, 1.75, 2];
const BUTTON_SPEEDS = [1, 1.25, 1.5, 2, 0.75];

// ---- one track fed by segments, or by a converted stream ----

class Feed {
  // `buffer` is passed when the sound is switched: a SourceBuffer is reused, not added.
  constructor(source, player, track, mime, converted, buffer) {
    this.player = player;
    this.track = track;
    this.converted = converted;
    this.type = converted ? 'audio/mp4; codecs="mp4a.40.2"' : mime;
    this.buffer = buffer || source.addSourceBuffer(this.type);
    this.queue = Promise.resolve();
    this.have = new Set();
    this.busy = false;
    this.started = false;
    this.done = false; // nothing more will come
    this.retryAt = 0;
    this.failures = 0;
    this.head = 0; // how far a converted response has written
    this.partial = false; // a segment is half appended
    this.from = undefined; // where the running converted response started
    this.wake = null; // ends the wait of a converted stream that is far enough ahead
    this.abort = new AbortController();
  }

  // SourceBuffer does one thing at a time.
  operate(change) {
    const signal = this.abort.signal;
    const run = () => new Promise((resolve, reject) => {
      if (signal.aborted) return resolve();
      const done = () => { cleanup(); resolve(); };
      const failed = () => { cleanup(); reject(new Error("браузер не прийняв дані")); };
      const cleanup = () => { this.buffer.removeEventListener("updateend", done); this.buffer.removeEventListener("error", failed); };
      this.buffer.addEventListener("updateend", done);
      this.buffer.addEventListener("error", failed);
      try {
        change(this.buffer);
        if (!this.buffer.updating) done();
      } catch (error) {
        cleanup();
        reject(error);
      }
    });
    const result = this.queue.then(run);
    this.queue = result.catch(() => {});
    return result;
  }

  async append(data) {
    try {
      await this.operate((b) => b.appendBuffer(data));
    } catch (error) {
      if (error.name !== "QuotaExceededError") throw error;
      // The browser's buffer is full: drop what is behind and try once more.
      await this.trim(5);
      await this.operate((b) => b.appendBuffer(data));
    }
  }

  async trim(keep) {
    const before = this.player.video.currentTime - keep;
    const ranges = this.buffer.buffered;
    if (!ranges.length || ranges.start(0) >= before - 1) return;
    await this.operate((b) => b.remove(0, before));
    const parts = this.player.info.parts;
    for (const i of this.have) if ((parts[i] ?? 0) < before) this.have.delete(i);
  }

  // The end of the buffered range that holds `time`, allowing for rounding at part borders.
  reaches(time) {
    const ranges = this.buffer.buffered;
    for (let i = 0; i < ranges.length; i++) {
      if (time >= ranges.start(i) - 0.15 && time < ranges.end(i) - 0.05) return ranges.end(i);
    }
    return null;
  }

  async fetch(kind, extra = "") {
    const url = `${this.player.base}/${kind}?track=${this.track}${extra}`;
    const response = await fetch(url, { signal: this.abort.signal });
    if (!response.ok) throw await refused(response);
    return response;
  }

  async pump() {
    if (this.converted) return this.stream();
    if (this.busy || performance.now() < this.retryAt) return;
    this.busy = true;
    const signal = this.abort.signal;
    try {
      if (!this.started) {
        await this.append(await (await this.fetch("init")).arrayBuffer());
        this.started = true;
      }
      const { parts } = this.player.info;
      // A download cut short leaves half a fragment in the parser.
      if (this.partial) await this.reset();
      while (!signal.aborted) {
        const now = this.player.video.currentTime;
        let index = partAt(parts, now);
        // Skip what is there; a part that was appended but does not cover the playhead
        // (the browser may evict on its own) is fetched again.
        if (this.have.has(index) && this.reaches(now) === null && this.reaches(now - 0.5) === null && now - parts[index] > 0.5) this.have.delete(index);
        while (index < parts.length && this.have.has(index) && parts[index] < now + AHEAD) index++;
        if (index >= parts.length) {
          this.done = true;
          this.player.complete();
          break;
        }
        if (parts[index] >= now + AHEAD) break;
        this.done = false;
        // Appended as it arrives: the server sends a part in small fragments.
        const reader = (await this.fetch("segment", `&part=${index}`)).body.getReader();
        this.partial = true;
        for (;;) {
          const { value, done } = await reader.read();
          if (done || signal.aborted) break;
          await this.append(value);
        }
        if (signal.aborted) break;
        this.partial = false;
        this.failures = 0;
        this.have.add(index);
        this.player.progressed();
        await this.trim(BEHIND);
      }
    } catch (error) {
      if (!signal.aborted) this.recover(error);
    } finally {
      if (signal === this.abort.signal) this.busy = false;
    }
  }

  // The server may well answer the next time. It is the viewer's business only when the
  // playhead has run out of what is here, and fatal only when it goes on like that.
  recover(error) {
    if (!passing(error) && !error.status) return this.player.failed(error);
    const starved = this.reaches(this.player.video.currentTime) === null;
    this.failures++;
    if (!passing(error) && starved && this.failures > 3) return this.player.failed(error);
    this.retryAt = performance.now() + Math.min(4, this.failures) * RETRY_AFTER;
    if (starved) this.player.trouble(error);
  }

  async reset() {
    await this.operate((b) => {
      try { b.abort(); } catch { /* the source has ended: nothing to reset */ }
    });
    this.partial = false;
  }

  // Converted audio is one long response that starts wherever we ask.
  async stream() {
    if (performance.now() < this.retryAt) return;
    const now = this.player.video.currentTime;
    const end = this.reaches(now);
    if (this.from !== undefined) {
      // Is this response writing what the playhead plays now, or will play in a moment?
      const ours = end !== null
        ? this.head >= now - 0.5 && end >= this.head - 0.5
        : !this.done && now >= this.head - 1 && now <= this.head + 8;
      if (ours) {
        this.wake?.();
        return;
      }
    }
    // Sound from earlier with plenty left is played first; a converter writing elsewhere stops.
    if (end !== null && end - now > 10) {
      if (this.from !== undefined) this.restart();
      return;
    }
    const from = end ?? now;
    if (from >= this.player.info.duration - 0.5) {
      this.done = true;
      this.player.complete();
      return;
    }
    const restarted = this.restart();
    const signal = this.abort.signal;
    this.from = this.head = from;
    try {
      await restarted;
      const response = await this.fetch("audio", `&from=${from.toFixed(3)}`);
      await this.reset();
      // The converter starts on a frame of the file, a little before the place asked for.
      const start = Number(response.headers.get("x-start") ?? from);
      await this.operate((b) => { b.timestampOffset = start; });
      this.head = start + 0.1;
      const reader = response.body.getReader();
      while (!signal.aborted) {
        const { value, done } = await reader.read();
        if (done) {
          this.done = true;
          this.player.complete();
          break;
        }
        await this.append(value);
        this.head = this.reaches(this.head - 0.1) ?? this.head;
        this.failures = 0;
        this.player.progressed();
        await this.trim(BEHIND);
        // Far enough ahead: stop reading until the playhead catches up.
        while (!signal.aborted && this.head - this.player.video.currentTime > AHEAD) {
          await new Promise((resolve) => { this.wake = resolve; setTimeout(resolve, 1000); });
        }
      }
    } catch (error) {
      if (signal.aborted) return;
      this.from = undefined;
      this.recover(error);
    }
  }

  // Forgets what is in flight, e.g. on a seek outside the buffer.
  restart() {
    this.abort.abort();
    this.abort = new AbortController();
    this.wake?.();
    this.from = undefined;
    this.busy = false;
    this.done = false;
    return this.queue;
  }

  close() {
    this.abort.abort();
    this.wake?.();
  }
}

function partAt(parts, time) {
  let low = 0, high = parts.length - 1;
  while (low < high) {
    const middle = (low + high + 1) >> 1;
    if (parts[middle] <= time + 0.05) low = middle;
    else high = middle - 1;
  }
  return low;
}

// ---- the player ----

export function play(root, hash, file) {
  stopPlayer();
  document.body.classList.add("playing");

  const video = h("video", { playsInline: true, preload: "auto" });
  const overlay = h("div", { class: "subs", "aria-live": "off" });
  const spinner = h("div", { class: "spinner", hidden: true }, h("i"), h("span"));
  const message = h("div", { class: "message", hidden: true });
  const title = h("h1", {}, "…");
  const subtitle = h("p", {});
  const stats = h("div", { class: "overlay-stats", hidden: true });
  const flashNote = h("div", { class: "flash", role: "status", hidden: true });
  const upNext = h("div", { class: "up-next", hidden: true });
  const topSubtitles = h("div", { class: "subs top", "aria-live": "off" });
  const coarse = matchMedia("(pointer: coarse)").matches;

  const track = h("div", { class: "track" });
  const cachedLayer = h("canvas", { class: "cached" });
  const bufferedLayer = h("div", { class: "buffered" });
  const playedLayer = h("i", { class: "played" });
  const thumb = h("i", { class: "thumb" });
  const tip = h("output", { class: "tip", hidden: true });
  track.append(cachedLayer, bufferedLayer, playedLayer, thumb);
  const timeline = h("div", { class: "timeline", tabindex: "0", role: "slider", "aria-label": "Позиція у фільмі" }, track, tip);

  const button = (label, content, onclick, extra = "") => h("button", { class: `control ${extra}`, title: label, "aria-label": label, onclick }, content);
  const icon = (path) => {
    const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("viewBox", "0 0 24 24");
    const shape = document.createElementNS("http://www.w3.org/2000/svg", "path");
    shape.setAttribute("d", path);
    svg.append(shape);
    return svg;
  };
  const ICONS = {
    play: "M8 5v14l11-7z", pause: "M6 5h4v14H6zM14 5h4v14h-4z",
    back: "M12 5V2L7 6l5 4V7a6 6 0 1 1-6 6H4a8 8 0 1 0 8-8z", forward: "M12 5V2l5 4-5 4V7a6 6 0 1 0 6 6h2a8 8 0 1 1-8-8z",
    volume: "M4 9v6h4l5 5V4L8 9zm12.5 3A4.5 4.5 0 0 0 14 8v8a4.5 4.5 0 0 0 2.5-4zM14 3.2v2.1a7 7 0 0 1 0 13.4v2.1a9 9 0 0 0 0-17.6z",
    mute: "M4 9v6h4l5 5V4L8 9zm11 .4L16.4 8l2.6 2.6L21.6 8 23 9.4 20.4 12l2.6 2.6-1.4 1.4-2.6-2.6-2.6 2.6-1.4-1.4 2.6-2.6z",
    full: "M5 5h6v2H7v4H5zm8 0h6v6h-2V7h-4zM5 13h2v4h4v2H5zm12 0h2v6h-6v-2h4z",
    next: "M6 5v14l10-7zM17 5h2v14h-2z",
  };

  const playButton = button("Відтворити (пробіл)", icon(ICONS.play), () => toggle(), "main");
  const volume = h("input", { type: "range", min: "0", max: "1", step: "0.02", "aria-label": "Гучність", class: "volume" });
  const muteButton = button("Звук (M)", icon(ICONS.volume), () => { video.muted = !video.muted; }, "mute");
  const time = h("span", { class: "time" }, "0:00");
  const audioMenu = h("select", { class: "menu", title: "Звукова доріжка", "aria-label": "Звукова доріжка", hidden: true });
  const subtitleMenu = h("select", { class: "menu", title: "Субтитри (C)", "aria-label": "Субтитри", hidden: true });
  const nextButton = button("Наступна серія (N)", icon(ICONS.next), () => go(next));
  nextButton.hidden = true;
  const statsButton = button("Статистика (I)", "i", () => toggleStats(), "letter");
  const speedButton = button("Швидкість (, і .)", "1×", () => speed(BUTTON_SPEEDS[(BUTTON_SPEEDS.indexOf(video.playbackRate) + 1) % BUTTON_SPEEDS.length]), "speed");
  const fullButton = button("На весь екран (F)", icon(ICONS.full), () => fullscreen());

  const controls = h("div", { class: "controls" },
    timeline,
    h("div", { class: "row" },
      playButton,
      button("Назад на 10 с (←)", icon(ICONS.back), () => jump(-10)),
      button("Вперед на 10 с (→)", icon(ICONS.forward), () => jump(10)),
      nextButton, muteButton, volume, time,
      h("span", { class: "spacer" }),
      audioMenu, subtitleMenu, speedButton, statsButton, fullButton));
  const header = h("div", { class: "player-head" },
    h("a", { class: "control", href: `#/t/${hash}`, title: "Назад (Esc)", "aria-label": "Назад" }, "←"),
    h("div", {}, title, subtitle));
  const stage = h("div", { class: "stage" }, video, overlay, topSubtitles, spinner, flashNote, upNext, message, header, stats, controls);
  root.replaceChildren(stage);
  // Subtitles and notes keep clear of the controls, however many lines those take.
  const sizes = new ResizeObserver(() => stage.style.setProperty("--controls", `${controls.offsetHeight}px`));
  sizes.observe(controls);

  const listeners = new AbortController();
  const on = (target, type, handler, options) => target.addEventListener(type, handler, { signal: listeners.signal, ...options });
  const timers = [];
  const cues = new Map(); // key -> cue
  let cueParts = new Set();
  let feeds = [];
  let source = null;
  let sourceUrl = null;
  let cache = null;
  let next = null;
  let resumeAt = 0;
  let resumeNote;
  let saved = 0;
  let stopped = false;

  let troubled = false;
  const player = {
    video,
    info: null,
    base: `/remux/${hash}/${file}`,
    failed: (error) => fail(`Не вдалося відтворити: ${error.message}`),
    trouble: (error) => {
      troubled = true;
      busy(error.status === 503 ? error.message : "Немає зв'язку із сервером, пробую ще…");
    },
    // More of the film has arrived: whatever was wrong is over.
    progressed: () => {
      drawBuffered();
      if (!troubled) return;
      troubled = false;
      busy("");
    },
    // Both tracks have their end: tell the browser, or it waits for more for ever.
    complete: () => {
      if (source?.readyState === "open" && feeds.every((f) => f.done && !f.buffer.updating)) source.endOfStream();
    },
  };

  const duration = () => player.info?.duration || (Number.isFinite(video.duration) ? video.duration : 0);

  function fail(text, gone) {
    busy("");
    video.pause();
    feeds.forEach((f) => f.close());
    cancelNext();
    // Only the way back is left: the controls would act on a film that is not there.
    stage.classList.add("failed");
    stage.classList.remove("idle");
    if (title.textContent === "…") title.textContent = "Не вдалося відкрити";
    const external = `/stream/film.m3u?link=${hash}&index=${file}&m3u`;
    message.replaceChildren(h("p", {}, text),
      h("div", { class: "actions" },
        h("button", { class: "primary", onclick: () => play(root, hash, file) }, "Спробувати знову"),
        // Another player is no help when there is nothing to play.
        gone ? null : h("a", { class: "button", href: external }, "Відкрити в зовнішньому плеєрі (M3U)")));
    message.hidden = false;
  }

  // Shown only when the wait is long enough to notice: a jump within what is here must not flash.
  let busyText = "";
  let busyTimer;
  function busy(text) {
    busyText = text || "";
    spinner.lastChild.textContent = busyText;
    if (!busyText) {
      clearTimeout(busyTimer);
      busyTimer = undefined;
      spinner.hidden = true;
    } else if (spinner.hidden && !busyTimer) {
      busyTimer = setTimeout(() => {
        busyTimer = undefined;
        spinner.hidden = !busyText || !message.hidden;
      }, 350);
    }
  }

  // What a key or a button just did, said in the middle of the picture.
  let flashTimer;
  function flash(text) {
    flashNote.textContent = text;
    flashNote.hidden = false;
    clearTimeout(flashTimer);
    flashTimer = setTimeout(() => { flashNote.hidden = true; jumped = 0; }, 900);
  }

  let jumped = 0; // seconds added up while the note is on screen
  function jump(by) {
    seek(video.currentTime + by);
    jumped = Math.sign(jumped) === Math.sign(by) ? jumped + by : by;
    flash(`${jumped > 0 ? "+" : "−"}${Math.abs(jumped)} с`);
  }

  function loudness(value) {
    video.volume = Math.min(1, Math.max(0, value));
    video.muted = false;
    flash(`Гучність ${Math.round(video.volume * 100)}%`);
  }

  function speed(rate) {
    video.playbackRate = rate;
    speedButton.textContent = `${String(rate).replace(".", ",")}×`;
    flash(`Швидкість ${speedButton.textContent}`);
  }

  function toggleStats() {
    stats.hidden = !stats.hidden;
    drawStats();
  }

  // ---- position ----

  function save() {
    const at = video.currentTime;
    if (!duration() || at < 5 || Math.abs(at - saved) < 2) return;
    saved = at;
    // keepalive: it must get there even while the page is closing.
    api("/position", { action: "set", hash, file_index: file, seconds: at, duration: duration() }, { keepalive: true }).catch(() => {});
  }

  const buffered = (time) => {
    const ranges = video.buffered;
    for (let i = 0; i < ranges.length; i++) if (time >= ranges.start(i) && time < ranges.end(i) - 0.5) return true;
    return false;
  };

  // Where a jump by the timeline or a digit will really go: to the nearest keyframe, where
  // the picture starts at once, unless the exact place is already here. A few seconds are
  // within a pixel there, and the time over the pointer shows this very place.
  function landing(to) {
    const keys = player.info?.keyframes;
    if (!keys?.length || buffered(to)) return to;
    let i = partAt(keys, to);
    if (i + 1 < keys.length && keys[i + 1] - to < to - keys[i] && keys[i + 1] < duration() - 0.5) i++;
    return keys[i] + 0.01;
  }

  function seek(to, byTimeline) {
    let target = Math.min(Math.max(0, to), Math.max(0, duration() - 0.5));
    if (!Number.isFinite(target)) return;
    if (byTimeline) target = landing(target);
    video.currentTime = target;
    draw();
    show();
  }

  function toggle() {
    if (video.paused) video.play().catch(() => {});
    else video.pause();
  }

  function fullscreen() {
    if (document.fullscreenElement) document.exitFullscreen();
    // The whole page, not the stage: messages stay visible and the next episode stays full screen.
    else if (document.documentElement.requestFullscreen) document.documentElement.requestFullscreen().catch(() => {});
    else video.webkitEnterFullscreen?.();
  }

  function go(target) {
    if (target) location.hash = `#/play/${hash}/${target}`;
  }

  // ---- drawing ----

  let dragging = null; // the time under the pointer while the timeline is held
  function draw() {
    const at = dragging ?? video.currentTime;
    const share = duration() ? at / duration() : 0;
    playedLayer.style.width = `${share * 100}%`;
    thumb.style.left = `${share * 100}%`;
    time.textContent = `${clock(at)} / ${clock(duration())}`;
    timeline.setAttribute("aria-valuemin", "0");
    timeline.setAttribute("aria-valuemax", String(Math.round(duration())));
    timeline.setAttribute("aria-valuenow", String(Math.round(video.currentTime)));
    timeline.setAttribute("aria-valuetext", clock(video.currentTime));
    drawSubtitles();
  }

  function drawBuffered() {
    const ranges = video.buffered;
    const bars = [];
    for (let i = 0; i < ranges.length && duration(); i++) {
      const bar = h("i");
      bar.style.left = `${(ranges.start(i) / duration()) * 100}%`;
      bar.style.width = `${((ranges.end(i) - ranges.start(i)) / duration()) * 100}%`;
      bars.push(bar);
    }
    bufferedLayer.replaceChildren(...bars);
  }

  // What the server already holds, from the piece map. Bytes are taken as proportional to time,
  // which is close enough to see where a jump will be instant.
  function drawCached() {
    const info = player.info;
    const width = Math.round(cachedLayer.clientWidth * devicePixelRatio);
    if (!cache || !info?.length || !width) return;
    cachedLayer.width = width;
    cachedLayer.height = 1;
    const g = cachedLayer.getContext("2d");
    g.fillStyle = getComputedStyle(cachedLayer).color;
    for (const piece of Object.values(cache.Pieces || {})) {
      if (!piece.Completed) continue;
      const from = (piece.Id * cache.PiecesLength - info.offset) / info.length;
      const to = ((piece.Id + 1) * cache.PiecesLength - info.offset) / info.length;
      if (to <= 0 || from >= 1) continue;
      const left = Math.max(0, from) * width;
      g.fillRect(left, 0, Math.max(1, Math.min(1, to) * width - left), 1);
    }
  }

  function drawStats() {
    if (stats.hidden) return;
    const t = cache?.Torrent;
    const info = player.info;
    const held = [...Array(video.buffered.length).keys()].find((i) => video.currentTime >= video.buffered.start(i) - 0.2 && video.currentTime <= video.buffered.end(i));
    const ahead = held === undefined ? 0 : video.buffered.end(held) - video.currentTime;
    const frames = video.getVideoPlaybackQuality?.();
    const codec = (name) => name.replace(/^[AV]_/, "").replace("MPEG4/ISO/AVC", "H.264").replace("MPEGH/ISO/HEVC", "HEVC").split("/")[0];
    const sound = info?.audio?.find((a) => String(a.track) === audioMenu.value);
    const rows = [
      ["Відео", [info?.video && codec(info.video.codec), video.videoWidth ? `${video.videoWidth}×${video.videoHeight}` : null].filter(Boolean).join(" ") || "—"],
      sound ? ["Звук", `${codec(sound.codec)}, каналів: ${sound.channels}${playable(sound.mime) ? "" : " → AAC"}`] : null,
      info?.length && duration() ? ["Бітрейт файлу", `${((info.length * 8) / duration() / 1e6).toLocaleString("uk", { maximumFractionDigits: 1 })} Мбіт/с`] : null,
      ["Завантаження", t ? `${bytes(t.download_speed)}/с` : "—"],
      ["Піри", t ? `${t.active_peers || 0} з ${t.total_peers || 0}` : "—"],
      ["Пам'ять сервера", cache ? `${bytes(cache.Filled)} з ${bytes(cache.Capacity)}` : "—"],
      ["Буфер попереду", `${ahead.toFixed(0)} с`],
      ["Пропущено кадрів", frames ? `${frames.droppedVideoFrames} з ${frames.totalVideoFrames}` : "—"],
    ].filter(Boolean);
    stats.replaceChildren(...rows.map(([k, v]) => h("div", {}, h("span", {}, k), h("b", {}, v))));
  }

  // ---- subtitles ----

  function addCues(list, key) {
    for (const cue of list) cues.set(`${key}:${cue.start}:${cue.text}`, cue);
    drawSubtitles();
  }

  // The server leaves only <i> and <b> in a cue; they become elements, never markup.
  function styled(text) {
    const whole = document.createDocumentFragment();
    const open = [whole];
    for (const part of text.split(/(<\/?[ib]>)/)) {
      const tag = /^<(\/?)([ib])>$/.exec(part);
      if (!tag) open.at(-1).append(part);
      else if (tag[1]) { if (open.length > 1) open.pop(); }
      else {
        const node = document.createElement(tag[2]);
        open.at(-1).append(node);
        open.push(node);
      }
    }
    return whole;
  }

  let shownSubtitles = "";
  let subtitleShift = 0; // seconds added to every cue, for files cut a little differently
  function drawSubtitles() {
    const now = video.currentTime - subtitleShift;
    const current = [...cues.values()].filter((c) => c.start <= now && now < c.end).sort((a, b) => a.start - b.start);
    const joined = JSON.stringify(current);
    if (joined === shownSubtitles) return;
    shownSubtitles = joined;
    for (const [box, list] of [[overlay, current.filter((c) => !c.top)], [topSubtitles, current.filter((c) => c.top)]]) {
      const lines = list.flatMap((c, i) => [i ? "\n" : "", styled(c.text)]);
      box.replaceChildren(...(list.length ? [h("span", {}, ...lines)] : []));
    }
  }

  let subtitleSize = prefs.get("subsize", 1);
  function resizeSubtitles(step) {
    subtitleSize = Math.min(1.8, Math.max(0.6, Math.round((subtitleSize + step) * 10) / 10));
    prefs.set("subsize", subtitleSize);
    stage.style.setProperty("--sub-scale", subtitleSize);
    if (step) flash(`Розмір субтитрів ${Math.round(subtitleSize * 100)}%`);
  }
  resizeSubtitles(0);

  function shiftSubtitles(step) {
    subtitleShift = Math.round((subtitleShift + step) * 4) / 4;
    drawSubtitles();
    flash(`Субтитри ${subtitleShift > 0 ? "+" : ""}${String(subtitleShift).replace(".", ",")} с`);
  }

  // The server reads a whole part, picture and all, to get its few lines of text. So ask for
  // parts the video has already brought, or is bringing: then it costs nothing to download. The
  // one exception is the part before the current one: after a jump, a line that began there is
  // still on screen.
  let fetchingSubtitles = false;
  async function fetchSubtitles() {
    const choice = subtitleMenu.value;
    if (fetchingSubtitles || !choice.startsWith("e:") || !player.info || !feeds.length) return;
    const track = choice.slice(2);
    const current = partAt(player.info.parts, video.currentTime);
    const ahead = [...feeds[0].have].sort((a, b) => a - b).filter((part) => part >= current);
    const wanted = [current, ...ahead, ...(current > 0 ? [current - 1] : [])];
    fetchingSubtitles = true;
    try {
      for (const part of wanted) {
        const key = `${track}/${part}`;
        if (cueParts.has(key)) continue;
        const list = await api(`${player.base}/cues?track=${track}&part=${part}`);
        if (stopped || subtitleMenu.value !== choice) break;
        cueParts.add(key);
        addCues(list, choice);
      }
    } catch {
      // Asked again on the next turn of the loop.
    } finally {
      fetchingSubtitles = false;
    }
  }

  async function chooseSubtitles(value) {
    cues.clear();
    cueParts = new Set();
    subtitleShift = 0;
    drawSubtitles();
    const option = [...subtitleMenu.options].find((o) => o.value === value);
    prefs.set("subtitles", value ? option?.dataset.language || "on" : "off");
    if (value.startsWith("x:")) {
      const list = await api(`/remux/${hash}/${value.slice(2)}/cues?track=0`).catch((error) => { toast(`Субтитри: ${error.message}`); return []; });
      if (subtitleMenu.value === value) addCues(list, value);
    } else {
      fetchSubtitles();
    }
  }

  // ---- next episode ----

  let countdown;
  function cancelNext() {
    clearInterval(countdown);
    upNext.hidden = true;
  }
  function offerNext() {
    cancelNext();
    let left = 8;
    const label = h("p", {}, `Наступна серія за ${left} с`);
    upNext.replaceChildren(label, h("div", { class: "actions" },
      h("button", { class: "primary", onclick: () => go(next) }, "Дивитися зараз"),
      h("button", { onclick: cancelNext }, "Залишитися")));
    upNext.hidden = false;
    countdown = setInterval(() => {
      if (--left > 0) label.textContent = `Наступна серія за ${left} с`;
      else { cancelNext(); go(next); }
    }, 1000);
  }

  // ---- starting ----

  const playable = (mime) => Boolean(mime && MediaSourceType?.isTypeSupported(mime));

  // Playable as it is, or turned into AAC by the server.
  const playableOrConverted = (info, a) => playable(a.mime) || Boolean(info.convert && a.convertible);

  function audioChoice(info) {
    const usable = info.audio.filter((a) => playableOrConverted(info, a));
    const wanted = prefs.get("audio", "ukr");
    const name = prefs.get("audio-name", null);
    return usable.find((a) => a.language === wanted && a.name === name) || usable.find((a) => a.language === wanted) || usable.find((a) => /^uk/.test(a.language)) || usable.find((a) => a.default) || usable[0];
  }

  function fillMenus(info) {
    audioMenu.replaceChildren(...info.audio.map((a) => {
      const direct = playable(a.mime);
      const usable = playableOrConverted(info, a);
      const channels = a.channels > 2 ? `${a.channels - 1}.1` : a.channels === 2 ? "стерео" : "моно";
      const name = [language(a.language), a.name, `${a.codec.replace(/^A_/, "").split("/")[0]} ${channels}`, direct ? null : usable ? "перетворення" : "не підтримується"].filter(Boolean).join(" · ");
      return h("option", { value: String(a.track), disabled: !usable }, name);
    }));
    audioMenu.hidden = info.audio.length < 2;
    const options = [h("option", { value: "" }, "Без субтитрів")];
    for (const s of info.subtitles) options.push(h("option", { value: `e:${s.track}`, "data-language": s.language }, [language(s.language), s.name, s.forced ? "форсовані" : null].filter(Boolean).join(" · ")));
    for (const e of info.external) options.push(h("option", { value: `x:${e.file}`, "data-language": /ukr|\.uk\./i.test(e.name) ? "ukr" : /eng|\.en\./i.test(e.name) ? "eng" : /rus|\.ru\./i.test(e.name) ? "rus" : "und" }, e.name));
    subtitleMenu.replaceChildren(...options);
    subtitleMenu.hidden = options.length < 2;
    const wanted = prefs.get("subtitles", "off");
    const match = wanted !== "off" && options.find((o) => o.dataset.language === wanted);
    // Forced subtitles translate only what is not in the chosen language: show them by default.
    const forced = info.subtitles.find((s) => s.forced && s.language === prefs.get("audio", "ukr"));
    subtitleMenu.value = match ? match.value : forced ? `e:${forced.track}` : "";
  }

  function pump() {
    if (stopped || !source || source.readyState === "closed" || !message.hidden) return;
    if (source.readyState === "open" || feeds.some((f) => f.reaches(video.currentTime) === null)) {
      for (const feed of feeds) feed.pump();
    }
    fetchSubtitles();
  }

  // Nothing can be shown without the description, so wait out passing trouble here.
  async function describe() {
    for (let attempt = 1; ; attempt++) {
      try {
        const response = await fetch(player.base);
        if (!response.ok) throw await refused(response);
        return await response.json();
      } catch (error) {
        if (stopped || attempt >= 30 || !passing(error)) throw error;
        player.trouble(error);
        await new Promise((resolve) => setTimeout(resolve, RETRY_AFTER));
      }
    }
  }

  async function startRemux() {
    busy("Читаю зміст фільму…");
    const info = await describe();
    if (stopped) return;
    player.info = info;
    if (!MediaSourceType) return fail("Цей браузер не вміє Media Source Extensions.");
    if (!playable(info.video.mime)) return fail(`Браузер не декодує це відео (${info.video.codec}).`);
    const audio = audioChoice(info);
    if (info.audio.length && !audio) return fail("Звук цього фільму браузер не декодує, а ffmpeg на сервері немає.");
    fillMenus(info);
    if (audio) audioMenu.value = String(audio.track);

    source = new MediaSourceType();
    if (window.ManagedMediaSource) video.disableRemotePlayback = true;
    sourceUrl = URL.createObjectURL(source);
    video.src = sourceUrl;
    await new Promise((resolve) => on(source, "sourceopen", resolve, { once: true }));
    if (stopped) return;
    source.duration = info.duration;
    feeds = [new Feed(source, player, info.video.track, info.video.mime, false)];
    if (audio) feeds.push(new Feed(source, player, audio.track, audio.mime, !playable(audio.mime)));
    if (resumeAt) video.currentTime = resumeAt;
    busy("Завантажую…");
    pump();
    timers.push(setInterval(pump, 500));
    if (subtitleMenu.value) chooseSubtitles(subtitleMenu.value);
    video.play().catch(() => {});

    on(audioMenu, "change", async () => {
      const chosen = info.audio.find((a) => String(a.track) === audioMenu.value);
      if (!chosen || !feeds[1]) return;
      prefs.set("audio", chosen.language);
      prefs.set("audio-name", chosen.name);
      const old = feeds[1];
      old.close();
      // Not pumped until it is emptied: `busy` holds the loop off.
      const feed = new Feed(source, player, chosen.track, chosen.mime, !playable(chosen.mime), old.buffer);
      const converted = feed.converted;
      feed.converted = false;
      feed.busy = true;
      feeds[1] = feed;
      await old.queue;
      const at = video.currentTime;
      await feed.reset();
      await feed.operate((b) => b.remove(0, Infinity));
      await feed.operate((b) => { b.timestampOffset = 0; b.changeType?.(feed.type); });
      feed.converted = converted;
      feed.busy = false;
      video.currentTime = at; // flushes the old sound out of the decoder
      pump();
    });
  }

  async function startDirect(name) {
    busy("Завантажую…");
    video.src = `/stream/${encodeURIComponent(name)}?link=${hash}&index=${file}&play`;
    if (resumeAt) on(video, "loadedmetadata", () => { video.currentTime = resumeAt; }, { once: true });
    video.play().catch(() => {});
    const extra = await api(`${player.base}/external`).catch(() => null);
    if (!extra || stopped) return;
    player.info = { ...extra, audio: [], subtitles: [] };
    fillMenus(player.info);
    if (subtitleMenu.value) chooseSubtitles(subtitleMenu.value);
  }

  async function start() {
    busy("Чекаю на торент…");
    const status = await api("/torrents", { action: "get", hash });
    let files = status.file_stats;
    for (let i = 0; !files && i < 90 && !stopped; i++) {
      await new Promise((resolve) => setTimeout(resolve, 1000));
      files = (await api("/torrents", { action: "get", hash })).file_stats;
    }
    if (stopped) return;
    title.textContent = pretty(status.title);
    const entry = files?.find((f) => f.id === file);
    if (!entry) return fail("Такого файлу в торенті немає.", true);
    const number = episode(entry.path);
    if (navigator.mediaSession) navigator.mediaSession.metadata = new MediaMetadata({ title: title.textContent });
    const videos = files.filter((f) => isVideo(f.path));
    // What the title does not already say: which episode, or for a single film how good a copy.
    const which = number ? `Сезон ${number.season} · серія ${number.episode}` : videos.length > 1 ? fileName(entry.path) : null;
    subtitle.textContent = [which, ...(which ? [] : quality(`${status.title} ${entry.path}`)), bytes(entry.length)].filter(Boolean).join(" · ");
    next = videos[videos.findIndex((f) => f.id === file) + 1]?.id;
    nextButton.hidden = !next;

    const position = await api("/position", { action: "get", hash, file_index: file }).catch(() => null);
    if (position && position.seconds > 30 && position.seconds < position.duration - 60) {
      resumeAt = saved = position.seconds;
      resumeNote = toast(`Продовжуємо з ${clock(resumeAt)}`, h("button", { onclick: () => seek(0) }, "Спочатку"));
    }
    if (/\.(mkv|mka)$/i.test(entry.path)) await startRemux();
    else if (/\.(mp4|m4v|webm|mov)$/i.test(entry.path)) startDirect(fileName(entry.path));
    else fail("Браузер не відтворює цей формат.");
  }

  // ---- events ----

  let hideTimer;
  function show() {
    stage.classList.remove("idle");
    clearTimeout(hideTimer);
    hideTimer = setTimeout(() => {
      const inUse = [controls, header].some((part) => part.matches(":hover") || part.querySelector(":focus-visible"));
      if (!video.paused && !inUse && message.hidden) stage.classList.add("idle");
    }, 2800);
  }

  const timeAt = (event) => {
    const box = track.getBoundingClientRect();
    return Math.min(1, Math.max(0, (event.clientX - box.left) / box.width)) * duration();
  };
  // While dragging only the handle moves (and the picture, where that costs nothing): a jump
  // to every point passed over would fetch pieces nobody will watch.
  on(timeline, "pointerdown", (event) => {
    if (event.button) return;
    dragging = landing(timeAt(event));
    timeline.setPointerCapture(event.pointerId);
    draw();
  });
  on(timeline, "pointermove", (event) => {
    const at = landing(timeAt(event));
    tip.hidden = false;
    tip.textContent = clock(at);
    const box = timeline.getBoundingClientRect();
    tip.style.left = `${Math.min(box.width - 28, Math.max(28, event.clientX - box.left))}px`;
    if (dragging === null) return;
    dragging = at;
    if (buffered(at)) video.currentTime = at;
    draw();
  });
  on(timeline, "pointerup", (event) => {
    if (dragging === null) return;
    dragging = null;
    seek(timeAt(event), true);
    if (event.pointerType === "touch") tip.hidden = true;
  });
  on(timeline, "pointercancel", () => { dragging = null; draw(); });
  on(timeline, "pointerleave", () => { tip.hidden = true; });

  on(video, "play", () => { playButton.replaceChildren(icon(ICONS.pause)); cancelNext(); show(); });
  on(video, "pause", () => { playButton.replaceChildren(icon(ICONS.play)); stage.classList.remove("idle"); save(); });
  on(video, "timeupdate", draw);
  on(video, "durationchange", draw);
  on(video, "progress", drawBuffered);
  on(video, "waiting", () => busy(video.seeking ? "Перемотую…" : "Буферизація…"));
  for (const type of ["playing", "canplay", "seeked"]) on(video, type, () => busy(""));
  on(video, "seeking", () => {
    cancelNext();
    if (!feeds.length) return;
    for (const feed of feeds) {
      // Whatever is being downloaded for the old place is of no use now.
      if (!feed.converted && feed.reaches(video.currentTime) === null && feed.started) {
        busy("Перемотую…");
        feed.restart();
      }
    }
    pump();
  });
  on(video, "ended", () => {
    save();
    if (next) offerNext();
  });
  on(video, "error", () => { if (video.error && message.hidden) fail(`Помилка відтворення: ${video.error.message || video.error.code}`); });
  on(video, "volumechange", () => {
    prefs.set("volume", video.volume);
    prefs.set("muted", video.muted);
    volume.value = video.muted ? "0" : String(video.volume);
    muteButton.replaceChildren(icon(video.muted || !video.volume ? ICONS.mute : ICONS.volume));
  });
  video.volume = prefs.get("volume", 1);
  video.muted = prefs.get("muted", false);
  volume.value = video.muted ? "0" : String(video.volume);
  on(volume, "input", () => { video.volume = Number(volume.value); video.muted = false; });
  on(subtitleMenu, "change", () => chooseSubtitles(subtitleMenu.value));

  // A control clicked with the pointer must not keep the keyboard: Space stays play and
  // pause, and the arrows stay the timeline's.
  on(stage, "mousedown", (event) => { if (event.target.closest("button, a, .timeline")) event.preventDefault(); });
  on(volume, "pointerup", () => volume.blur());
  for (const menu of [audioMenu, subtitleMenu]) {
    let byPointer = false;
    on(menu, "pointerdown", () => { byPointer = true; });
    on(menu, "keydown", () => { byPointer = false; });
    on(menu, "change", () => { if (byPointer) menu.blur(); });
  }

  // With a mouse: click pauses, double click is full screen. By touch: tap shows or hides the
  // controls, double tap at a side jumps.
  let clickTimer;
  let lastTap = 0;
  function tap(event) {
    const side = event.clientX < innerWidth / 3 ? -10 : event.clientX > (innerWidth * 2) / 3 ? 10 : 0;
    const again = performance.now() - lastTap < 300;
    lastTap = performance.now();
    if (side && again) return jump(side);
    if (stage.classList.contains("idle")) show();
    else if (!video.paused) stage.classList.add("idle");
  }
  on(video, "click", (event) => {
    if (coarse) return tap(event);
    // A double click means full screen: wait to see that this is not one.
    clearTimeout(clickTimer);
    if (event.detail === 1) clickTimer = setTimeout(toggle, 220);
  });
  on(video, "dblclick", () => { if (!coarse) fullscreen(); });
  const awake = (event) => { if (!(event.pointerType === "touch" && event.target === video)) show(); };
  on(stage, "pointermove", awake);
  on(stage, "pointerdown", awake);
  on(stage, "focusin", show);
  on(window, "resize", drawCached);
  on(window, "pagehide", save);
  on(document, "keydown", (event) => {
    if (event.key === "Tab") return show();
    if (event.ctrlKey || event.metaKey || event.altKey || !message.hidden && event.key !== "Escape") return;
    if (event.target.id === "link") return;
    // A menu keeps the keys it works by; letters still go to the player.
    if (event.target instanceof HTMLSelectElement && (event.key.length > 1 || event.key === " ")) return;
    if (event.target instanceof HTMLInputElement && event.key.startsWith("Arrow")) return;
    const jumps = { ArrowLeft: -10, ArrowRight: 10, j: -30, l: 30 };
    if (event.target === timeline) Object.assign(jumps, { ArrowUp: 10, ArrowDown: -10, PageUp: duration() / 10, PageDown: -duration() / 10, Home: -duration(), End: duration() });
    // Letters by the physical key, so that they work on a Ukrainian layout too.
    const key = /^Key[A-Z]$/.test(event.code) ? event.code[3].toLowerCase() : event.key;
    // A button reached with the keyboard is pressed by Space.
    if (key === " " && event.target.matches?.("button:focus-visible, a:focus-visible")) return;
    if (key === " " || key === "k") toggle();
    else if (event.target === timeline && ["PageUp", "PageDown", "Home", "End"].includes(key)) seek(video.currentTime + jumps[key], true);
    else if (key in jumps) jump(jumps[key]);
    else if (key === "ArrowUp") loudness(video.volume + 0.05);
    else if (key === "ArrowDown") loudness(video.volume - 0.05);
    else if (key === "m") { video.muted = !video.muted; flash(video.muted ? "Без звуку" : "Звук увімкнено"); }
    else if (key === "f") fullscreen();
    else if (key === "i") toggleStats();
    else if (key === "n") go(next);
    else if (event.code === "Comma" || event.code === "Period") speed(KEY_SPEEDS[Math.min(KEY_SPEEDS.length - 1, Math.max(0, KEY_SPEEDS.indexOf(video.playbackRate) + (event.code === "Period" ? 1 : -1)))]);
    else if (event.code === "BracketLeft" || event.code === "BracketRight") shiftSubtitles(event.code === "BracketLeft" ? -0.25 : 0.25);
    else if (event.code === "Minus" || event.code === "Equal") resizeSubtitles(event.code === "Minus" ? -0.1 : 0.1);
    else if (key === "c" && subtitleMenu.options.length > 1) {
      subtitleMenu.selectedIndex = (subtitleMenu.selectedIndex + 1) % subtitleMenu.options.length;
      chooseSubtitles(subtitleMenu.value);
      flash(subtitleMenu.selectedOptions[0].textContent);
    } else if (/^\d$/.test(key)) seek((duration() * Number(key)) / 10, true);
    else if (key === "Escape" && !document.fullscreenElement) location.hash = `#/t/${hash}`;
    else return;
    event.preventDefault();
    show();
  });

  // Keys of a keyboard, a headset or the system's media panel.
  if (navigator.mediaSession) {
    const handlers = {
      play: () => video.play().catch(() => {}),
      pause: () => video.pause(),
      seekbackward: () => jump(-10),
      seekforward: () => jump(10),
      seekto: (details) => seek(details.seekTime, true),
      nexttrack: () => go(next),
    };
    for (const [action, handler] of Object.entries(handlers)) {
      try { navigator.mediaSession.setActionHandler(action, handler); } catch { /* not in this browser */ }
    }
  }

  timers.push(setInterval(save, 5000));
  timers.push(setInterval(async () => {
    cache = await api("/cache", { action: "get", hash }).catch(() => cache);
    if (stopped) return;
    drawCached();
    drawStats();
    if (!spinner.hidden && cache) spinner.lastChild.textContent = spinner.lastChild.textContent.replace(/( · .*)?$/, ` · ${peers(cache.Torrent.active_peers || 0)}, ${bytes(cache.Torrent.download_speed)}/с`);
  }, 1000));

  active = {
    stop() {
      save();
      stopped = true;
      listeners.abort();
      timers.forEach(clearInterval);
      cancelNext();
      clearTimeout(hideTimer);
      clearTimeout(busyTimer);
      clearTimeout(flashTimer);
      clearTimeout(clickTimer);
      resumeNote?.remove();
      sizes.disconnect();
      feeds.forEach((f) => f.close());
      video.pause();
      video.removeAttribute("src");
      video.load();
      if (sourceUrl) URL.revokeObjectURL(sourceUrl);
    },
  };

  const explain = (error) => {
    if (error.status === 404) return "Цього торента на сервері немає.";
    if (error.status === 401 || error.status === 403) return "Сервер не пускає: потрібен пароль.";
    if (error instanceof TypeError) return "Немає зв'язку із сервером.";
    return `Не вдалося відтворити: ${error.message}`;
  };
  start().catch((error) => { if (!stopped) fail(explain(error), error.status === 404); });
}
