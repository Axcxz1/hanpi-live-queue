// Optional frontend regression check: node tests/test_overlay_scroll.cjs
const fs = require('fs'), vm = require('vm'), assert = require('assert');
const path = require('path');
const html = fs.readFileSync(path.join(__dirname, '../static/overlay.html'), 'utf8');
const script = html.split('  <script>').pop().split('</script>')[0];
let directive, timer, removed = false;
const sheet = {textContent: '', remove() {removed = true;}};
vm.runInNewContext(script, {
  document: {createElement: () => sheet, head: {appendChild() {}}},
  // Deliberately omit ResizeObserver and requestAnimationFrame (older engines).
  setInterval: callback => {timer = callback; return 1;}, clearInterval() {},
  Vue: {createApp: options => {directive = options.directives.autoScroll; return {mount() {}};}}
});
const track = {offsetHeight: 1306, style: {}, firstElementChild: {getBoundingClientRect: () => ({height: 94})}};
const classes = new Set();
const el = {firstElementChild: track, style: {}, scrollTop: 0,
  classList: {toggle: (name, active) => active ? classes.add(name) : classes.delete(name)},
  get clientHeight() {return Math.min(track.offsetHeight, parseFloat(this.style.maxHeight) || 0);}};
const settings = {visible_count: 6, scroll_speed: 26};
directive.mounted(el, {value: settings});
assert.equal(el.style.maxHeight, '599px');
assert.equal(el.style.overflowY, 'hidden');
assert(classes.has('is-scrolling'));
assert(sheet.textContent.includes('translateY(-707px)'));
const animation = track.style.animation;
assert.equal(parseFloat(animation.split(' ')[1]), 2*707/26+3);
timer(); assert.equal(track.style.animation, animation);
directive.updated(el, {value: {...settings, scroll_speed: 1}});
assert.equal(parseFloat(track.style.animation.split(' ')[1]), 1417);
directive.updated(el, {value: {...settings, scroll_speed: 0}});
assert.equal(track.style.animation, 'none'); assert.equal(el.style.overflowY, 'auto');
assert(!classes.has('is-scrolling'));
directive.updated(el, {value: {...settings, visible_count: 20}});
assert.equal(track.style.animation, 'none');
assert(!classes.has('is-scrolling'));
track.offsetHeight = 600;
directive.updated(el, {value: {...settings, visible_count: 6, scroll_speed: 26}});
assert.equal(el.style.maxHeight, '599px');
assert.equal(track.style.animation, 'none');
assert(!classes.has('is-scrolling'));
track.firstElementChild = null; timer(); assert.equal(el.style.maxHeight, '');
directive.unmounted(el); assert(removed);
console.log('PASS: embedded-engine fallback, pixel speed, edge-fade toggle, complete list, pause, resize and cleanup');
