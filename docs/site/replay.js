// Same ten-second samples as src/demo.rs. Seven partitions stay at 200.
const sample = (tick) => {
  const stalled = Math.max(0, Math.min(tick - 2, 6));
  const recovered = Math.max(0, (tick - 8) * 2500);
  return 200 + Math.max(0, stalled * 3200 - recovered);
};
const slider = document.querySelector('#tick');
const last = Number(slider.max);
const prev = document.querySelector('#prev');
const next = document.querySelector('#next');
const play = document.querySelector('#play');
const active = document.querySelectorAll('.active td');
const rest = document.querySelectorAll('.rows tbody tr:last-child td');
const dot = document.querySelector('#plot circle');
const x = t => 420 * t / last;
const y = t => 106 - (sample(t) - 200) / 200;
const points = Array.from({length: last + 1}, (_, i) => x(i) + ' ' + y(i));
document.querySelector('.curve').setAttribute('d', 'M' + points.join('L'));
let timer;

function stop() {
  clearInterval(timer);
  timer = undefined;
  play.classList.remove('playing');
  play.setAttribute('aria-label', 'Play replay');
}

function render(t) {
  slider.value = t;
  slider.setAttribute('aria-valuetext', t * 10 + ' seconds');
  document.querySelector('output').textContent = t * 10 + 's';
  const lag = sample(t).toLocaleString('en-US');
  const rate = (sample(t) - sample(t - 1)) / 10;
  active[0].textContent = lag;
  active[1].textContent = !t ? '—' : (rate > 0 ? '+' : '') + rate;
  active[2].textContent = rate > 0 ? '100%' : '—';
  rest[1].textContent = t ? '0' : '—';
  rest[2].textContent = rate > 0 ? '0%' : '—';
  document.querySelector('#lag').textContent = lag + ' offsets';
  const line = 'M' + points.slice(0, t + 1).join('L');
  document.querySelector('#line').setAttribute('d', line);
  document.querySelector('#area').setAttribute('d', line + 'V106Z');
  dot.setAttribute('cx', x(t));
  dot.setAttribute('cy', y(t));
  prev.disabled = t === 0;
  next.disabled = t === last;
  if (t === last) stop();
  let note = 'The first sample sets a baseline. Rates need two samples.';
  if (t > 0) note = 'All eight partitions are keeping pace. Lag is steady at 200 offsets each.';
  if (t > 2) note = 'One partition accounts for all the growth. The other seven hold steady.';
  if (t > 8) note = 'Commits now advance faster than the log end. The backlog is shrinking.';
  if (t === last) note = 'Recovery complete. All eight partitions are back to 200 offsets of lag.';
  document.querySelector('#insight').textContent = note;
}

function seek(t) {
  stop();
  render(t);
}
prev.onclick = () => seek(slider.valueAsNumber - 1);
next.onclick = () => seek(slider.valueAsNumber + 1);
slider.oninput = () => seek(slider.valueAsNumber);
document.querySelector('.callout').onclick = () => seek(4);
play.onclick = () => {
  if (timer) return stop();
  if (slider.valueAsNumber === last) render(0);
  play.classList.add('playing');
  play.setAttribute('aria-label', 'Pause replay');
  timer = setInterval(() => render(slider.valueAsNumber + 1), 1000);
};
document.addEventListener('visibilitychange', () => {
  if (document.hidden) stop();
});
render(slider.valueAsNumber);
slider.disabled = false;
document.querySelector('.controls').hidden = false;

// Load the real terminal recording only on request. Its link also works without JS.
const recording = document.querySelector('dialog');
const watch = document.querySelector('.watch');
if (recording.showModal) {
  watch.onclick = event => {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    stop();
    recording.querySelector('img').src = watch.href;
    recording.showModal();
  };
  recording.querySelector('button').onclick = () => recording.close();
  recording.onclick = event => {
    if (event.target === recording) recording.close();
  };
  recording.onclose = () => recording.querySelector('img').removeAttribute('src');
}

const menu = document.querySelector('.mobile-nav');
document.addEventListener('click', event => {
  if (!event.target.closest('.mobile-nav summary')) menu.open = false;
});
document.addEventListener('keydown', event => {
  if (event.key === 'Escape' && menu.open) {
    menu.open = false;
    menu.querySelector('summary').focus();
  }
});
