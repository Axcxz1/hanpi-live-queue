// Frontend regression check for snapshot monotonic ordering (revision, live_seq): node tests/test_common_js.cjs
const fs = require('fs');
const vm = require('vm');
const assert = require('assert');
const path = require('path');

const code = fs.readFileSync(path.join(__dirname, '../static/common.js'), 'utf8');

async function main() {
  let mountedHook = null;
  let unmountedHook = null;
  let sockets = [];
  let pendingFetch = null;
  let timers = [];

  class MockWebSocket {
    constructor(url) {
      this.url = String(url);
      this.sent = [];
      sockets.push(this);
    }
    send(msg) { this.sent.push(msg); }
    close() { if (this.onclose) this.onclose({}); }
  }

  const context = {
    URL,
    URLSearchParams,
    AbortController,
    crypto: { randomUUID: () => '11111111-1111-1111-1111-111111111111' },
    window: null,
    location: { href: 'http://127.0.0.1:8000/admin?token=test-tok', search: '?token=test-tok', protocol: 'http:' },
    WebSocket: MockWebSocket,
    fetch: () => new Promise((resolve) => { pendingFetch = resolve; }),
    setTimeout: (fn, ms) => {
      const id = timers.length + 1;
      timers.push({ id, fn, ms, cleared: false });
      return id;
    },
    clearTimeout: (id) => {
      const t = timers.find((x) => x.id === id);
      if (t) t.cleared = true;
    },
    setInterval: () => 1,
    clearInterval: () => {},
    Vue: {
      ref: (val) => ({ value: val }),
      onMounted: (fn) => { mountedHook = fn; },
      onUnmounted: (fn) => { unmountedHook = fn; },
    },
  };
  context.window = context;

  vm.runInNewContext(code, context);
  assert(context.window.LiveQueue && typeof context.window.LiveQueue.useQueue === 'function');

  const q = context.window.LiveQueue.useQueue({ httpFallback: true });
  mountedHook();

  // First establish httpAvailable = true via a fresh HTTP response
  let p0 = q.refresh();
  pendingFetch({
    ok: true,
    status: 200,
    json: async () => ({
      instance_id: 'inst-1',
      revision: 2,
      live_seq: 1,
      adapter_status: { state: 'connected', label: '已连接（官方开放平台）', detail: '' },
      serving: null, main: [], hold: [],
    }),
  });
  await p0;
  assert.equal(q.httpAvailable.value, true);

  // 1) Start a slow HTTP refresh (returns live_seq=1, reconnecting), then WS pushes live_seq=2 (connected) and later disconnects
  const refreshPromise = q.refresh();
  const ws = sockets[0];
  assert(ws, 'WebSocket should be opened on mount');
  ws.onopen();
  ws.onmessage({
    data: JSON.stringify({
      type: 'snapshot',
      data: {
        instance_id: 'inst-1',
        revision: 3,
        live_seq: 2,
        adapter_status: { state: 'connected', label: '已连接（官方开放平台）', detail: '' },
        serving: null, main: [], hold: [],
      },
    }),
  });
  ws.onclose();
  assert.equal(q.connected.value, false);
  assert.equal(q.snapshot.value.live_seq, 2);
  assert.equal(q.snapshot.value.adapter_status.state, 'connected');

  // Late HTTP response arrives with same revision=3 but older live_seq=1: MUST NOT overwrite WS state AND MUST preserve httpAvailable=true without error
  pendingFetch({
    ok: true,
    status: 200,
    json: async () => ({
      instance_id: 'inst-1',
      revision: 3,
      live_seq: 1,
      adapter_status: { state: 'reconnecting', label: 'B站连接断开 · 重连中', detail: 'stale' },
      serving: null, main: [], hold: [],
    }),
  });
  await refreshPromise;
  assert.equal(q.snapshot.value.live_seq, 2);
  assert.equal(q.snapshot.value.adapter_status.state, 'connected');
  assert.equal(q.httpAvailable.value, true);
  assert.equal(q.error.value, '');

  // 2) Same (revision, live_seq) is accepted idempotently without regression
  assert.equal(q.apply({
    instance_id: 'inst-1',
    revision: 3,
    live_seq: 2,
    adapter_status: { state: 'connected' },
  }, false), true);

  // 3) Greater live_seq at same revision updates snapshot (e.g., mod failure feedback or status update)
  assert.equal(q.apply({
    instance_id: 'inst-1',
    revision: 3,
    live_seq: 3,
    adapter_status: { state: 'reconnecting', label: 'B站连接断开 · 重连中' },
    last_mod_action: { text: '未执行', ok: false, at: 123, seq: 9 },
  }, true), true);
  assert.equal(q.snapshot.value.live_seq, 3);
  assert.equal(q.snapshot.value.last_mod_action.ok, false);

  // 4) Older revision with higher fake live_seq still rejected; newer revision always accepted
  assert.equal(q.apply({ instance_id: 'inst-1', revision: 2, live_seq: 99 }, true), false);
  assert.equal(q.snapshot.value.revision, 3);
  assert.equal(q.apply({ instance_id: 'inst-1', revision: 4, live_seq: 4 }, true), true);
  assert.equal(q.snapshot.value.revision, 4);

  // 5) Malformed payload STILL sets error and clears httpAvailable
  const badRefresh = q.refresh();
  pendingFetch({ ok: true, status: 200, json: async () => ({ broken: true }) });
  await badRefresh;
  assert.equal(q.httpAvailable.value, false);
  assert(q.error.value.includes('未取得有效'));

  // 6) Stale HTTP initiated BEFORE WS snapshot MUST NOT overwrite newer instance across WS reconnect window
  const ws2 = sockets[sockets.length - 1];
  const stalePreReconnect = q.refresh();
  ws2.onopen();
  ws2.onmessage({
    data: JSON.stringify({
      type: 'snapshot',
      data: {
        instance_id: 'inst-2',
        revision: 1,
        live_seq: 1,
        adapter_status: { state: 'connected', label: '已连接', detail: '' },
        serving: null, main: [], hold: [],
      },
    }),
  });
  // Drop WS -> fire reconnect timer -> connect() resets sawSocketSnapshot=false before stalePreReconnect resolves with inst-1
  ws2.onclose();
  const reconnectTimer = [...timers].reverse().find((t) => !t.cleared && t.ms === 3000);
  assert(reconnectTimer, 'reconnect timer should be scheduled on close');
  reconnectTimer.fn();
  assert.equal(sockets.length, 2, 'connect() should have opened a new WebSocket on reconnect');
  pendingFetch({
    ok: true,
    status: 200,
    json: async () => ({
      instance_id: 'inst-1',
      revision: 99,
      live_seq: 99,
      adapter_status: { state: 'error', label: '旧实例滞留响应', detail: '' },
      serving: null, main: [], hold: [],
    }),
  });
  await stalePreReconnect;
  assert.equal(q.snapshot.value.instance_id, 'inst-2');
  assert.equal(q.snapshot.value.revision, 1);

  // A genuinely fresh HTTP poll started AFTER reconnect CAN adopt inst-3 while WS is down
  const freshAfterReconnect = q.refresh();
  pendingFetch({
    ok: true,
    status: 200,
    json: async () => ({
      instance_id: 'inst-3',
      revision: 2,
      live_seq: 1,
      adapter_status: { state: 'connected', label: '新实例恢复', detail: '' },
      serving: null, main: [], hold: [],
    }),
  });
  await freshAfterReconnect;
  assert.equal(q.snapshot.value.instance_id, 'inst-3');
  assert.equal(q.snapshot.value.revision, 2);

  if (unmountedHook) unmountedHook();
  console.log('PASS: common.js monotonic (revision, live_seq) and reconnect guard reject stale HTTP snapshots');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
