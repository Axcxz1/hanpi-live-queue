// Optional frontend regression check: node tests/test_overlay_scroll.cjs
const fs = require('fs'), vm = require('vm'), assert = require('assert');
const path = require('path');
const html = fs.readFileSync(path.join(__dirname, '../static/overlay.html'), 'utf8');
const script = html.split('  <script>').pop().split('</script>')[0];
let directive, announceDirective, timer, removed = false;
const sheet = {textContent: '', remove() {removed = true;}};
vm.runInNewContext(script, {
  document: {createElement: () => sheet, head: {appendChild() {}}},
  // Deliberately omit ResizeObserver and requestAnimationFrame (older engines).
  setInterval: callback => {timer = callback; return 1;}, clearInterval() {},
  Vue: {createApp: options => {
    directive = options.directives.autoScroll;
    announceDirective = options.directives.announcementScroll;
    return {mount() {}};
  }}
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

// 额外回归：顶部说明栏 auto / always / off 智能判断模式（含 off -> auto 先去 is-wrapped 再测量防首帧误判）
const annClasses = new Set();
const annTextEl = {
  singleLineWidth: 240,
  wrappedWidth: 320,
  getBoundingClientRect() {
    return {width: annClasses.has('is-wrapped') ? this.wrappedWidth : this.singleLineWidth};
  },
};
const annEl = {
  clientWidth: 500,
  firstElementChild: {firstElementChild: {firstElementChild: annTextEl}},
  classList: {toggle: (name, active) => active ? annClasses.add(name) : annClasses.delete(name)},
};
announceDirective.mounted(annEl, {value: {text: '短公告', mode: 'auto', font_size: 22}});
assert(annClasses.has('is-static'));
assert(!annClasses.has('is-wrapped'));
annTextEl.singleLineWidth = 620;
announceDirective.updated(annEl, {value: {text: '很长很长的公告文本', mode: 'auto', font_size: 22}});
assert(!annClasses.has('is-static'));
announceDirective.updated(annEl, {value: {text: '很长很长的公告文本', mode: 'off', font_size: 22}});
assert(annClasses.has('is-static'));
assert(annClasses.has('is-wrapped'));
// 从 off 切回 auto：必须先移除 is-wrapped 再测单行宽度 620，首帧即应开启滚动（!is-static）
announceDirective.updated(annEl, {value: {text: '很长很长的公告文本', mode: 'auto', font_size: 22}});
assert(!annClasses.has('is-wrapped'));
assert(!annClasses.has('is-static'));
announceDirective.updated(annEl, {value: {text: '短公告', mode: 'always', font_size: 22}});
assert(!annClasses.has('is-static'));
assert(!annClasses.has('is-wrapped'));
announceDirective.unmounted(annEl);

// 额外回归：混合行高（无备注与有备注混排）按前 count 行真实高度之和估算 maxHeight
const mixClasses = new Set();
const mixRows = [
  {getBoundingClientRect: () => ({height: 60})},
  {getBoundingClientRect: () => ({height: 90})},
  {getBoundingClientRect: () => ({height: 90})},
  {getBoundingClientRect: () => ({height: 90})},
];
const mixTrack = {offsetHeight: 351, style: {}, firstElementChild: mixRows[0], children: mixRows};
const mixEl = {
  firstElementChild: mixTrack, style: {}, scrollTop: 0,
  classList: {toggle: (name, active) => active ? mixClasses.add(name) : mixClasses.delete(name)},
  get clientHeight() {return Math.min(mixTrack.offsetHeight, parseFloat(this.style.maxHeight) || 0);},
};
directive.mounted(mixEl, {value: {visible_count: 3, scroll_speed: 24}});
assert.equal(mixEl.style.maxHeight, (60 + 90 + 90 + 7 * 2) + 'px');
directive.unmounted(mixEl);

console.log('PASS: embedded-engine fallback, pixel speed, edge-fade toggle, complete list, pause, resize and cleanup');
