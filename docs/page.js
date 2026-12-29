// A film as a line of pieces: what is ahead of the playhead gets filled first.
const line = document.getElementById('line');
const count = matchMedia('(max-width: 600px)').matches ? 48 : 96;
line.style.setProperty('--count', count);
const cells = Array.from({ length: count }, () => line.appendChild(document.createElement('i')));
const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
const held = new Set();
const window_ = Math.round(count / 4);
let head = Math.round(count * 0.18);

function draw() {
  cells.forEach((cell, i) => {
    const coming = i > head && i <= head + window_;
    cell.className = i === head ? 'now' : held.has(i) ? 'held' : coming ? 'coming' : '';
  });
  line.setAttribute('aria-valuenow', Math.round((head / (count - 1)) * 100));
}

function fetch_() {
  for (let i = head; i <= Math.min(count - 1, head + window_); i++) {
    if (held.has(i)) continue;
    held.add(i);
    if (!still) return;
  }
}

function seek(to) {
  head = Math.max(0, Math.min(count - 1, to));
  fetch_();
  draw();
}

line.addEventListener('click', (e) => {
  const box = line.getBoundingClientRect();
  seek(Math.floor(((e.clientX - box.left) / box.width) * count));
});
line.addEventListener('keydown', (e) => {
  const step = { ArrowLeft: -4, ArrowRight: 4, Home: -count, End: count }[e.key];
  if (step === undefined) return;
  e.preventDefault();
  seek(head + step);
});

let ticks = 0;
if (!still) {
  setInterval(() => {
    fetch_();
    if (++ticks % 8 === 0 && head < count - 1) head++;
    draw();
  }, 140);
}
fetch_();
draw();
