/* global Vue */
"use strict";

window.LiveQueue = (() => {
  const { ref, onMounted, onUnmounted } = Vue;
  const token = new URLSearchParams(location.search).get("token") || "";

  async function request(path, { method = "GET", body } = {}) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 10000);
    try {
      const response = await fetch(path, {
        method, cache: "no-store", signal: controller.signal,
        headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
      const data = await response.json().catch(() => ({}));
      if (!response.ok) {
        const detail = Array.isArray(data.detail)
          ? data.detail.map(item => item.msg).join("；") : data.detail;
        const error = new Error(detail || `请求失败（${response.status}）`);
        error.retryable = response.status >= 500;
        throw error;
      }
      return data;
    } catch (error) {
      if (error.name === "AbortError") {
        const timeoutError = new Error("请求超时，请检查后端连接");
        timeoutError.retryable = true;
        throw timeoutError;
      }
      if (error instanceof TypeError) error.retryable = true;
      throw error;
    } finally {
      clearTimeout(timeout);
    }
  }

  function requestId() {
    if (crypto.randomUUID) return crypto.randomUUID();
    return Array.from(crypto.getRandomValues(new Uint8Array(16)),
      value => value.toString(16).padStart(2, "0")).join("");
  }

  function useQueue({ httpFallback = false } = {}) {
    const snapshot = ref({
      instance_id: "", revision: -1, accepting: true, queue_requirement: "all", announcement: "",
      undo: { available: false, action: '', reason: '暂无可撤销的操作' },
      serving: null, main: [], hold: [], stats: { captain: 0, gift: 0 },
      guard_stats: { governor: 0, admiral: 0, captain: 0 },
      display: { max_note_length: 15, main_limit: 12, min_gift_price: "5",
        hold_title: "过号保留区",
        font_size: 23, visible_count: 12, hold_visible_count: 4, scroll_speed: 24,
        theme: "starlight", opacity: 90,
        show_hold_queue_on_overlay: true },
    });
    const connected = ref(false);
    const error = ref("");
    const ready = ref(false);
    const httpAvailable = ref(false);
    let socket, retryTimer, openTimer, watchdog, httpPollTimer, httpFreshTimer;
    let stopped = false, generation = 0, sawSocketSnapshot = false, lastMessage = 0;
    let refreshSequence = 0, minHttpSequence = 0;

    function apply(data, fromSocket = false) {
      if (!data || !Number.isInteger(data.revision) || !data.instance_id) return false;
      const previous = snapshot.value;
      if (!fromSocket && sawSocketSnapshot && data.instance_id !== previous.instance_id) return false;
      if (fromSocket) {
        sawSocketSnapshot = true;
        minHttpSequence = Math.max(minHttpSequence, refreshSequence);
      }
      if (data.instance_id === previous.instance_id) {
        if (data.revision < previous.revision) return false;
        if (data.revision === previous.revision) {
          const nextSeq = Number.isInteger(data.live_seq) ? data.live_seq : 0;
          const prevSeq = Number.isInteger(previous.live_seq) ? previous.live_seq : 0;
          if (nextSeq <= prevSeq) return nextSeq === prevSeq;
        }
      }
      snapshot.value = data;
      ready.value = true;
      return true;
    }

    async function refresh(epoch = generation) {
      const sequence = ++refreshSequence;
      try {
        const data = await request("/api/snapshot");
        if (stopped || sequence <= minHttpSequence || (httpFallback ? sequence !== refreshSequence : epoch !== generation)) return;
        const validShape = Boolean(data && Number.isInteger(data.revision) && data.instance_id);
        if (!validShape) {
          if (httpFallback) throw new Error("未取得有效的最新快照，正在重新获取");
          return;
        }
        const current = apply(data);
        if (!current) return;
        if (httpFallback) {
          httpAvailable.value = true;
          clearTimeout(httpFreshTimer);
          httpFreshTimer = setTimeout(() => {
            httpAvailable.value = false;
            if (!connected.value) error.value = "队列快照已过期，等待重新同步后再操作";
          }, 10000);
        }
        error.value = "";
      } catch (failure) {
        if (!stopped && sequence > minHttpSequence && (httpFallback ? sequence === refreshSequence : epoch === generation)) {
          if (httpFallback) httpAvailable.value = false;
          error.value = failure.message;
        }
      }
    }

    async function pollHttp() {
      if (stopped) return;
      if (!connected.value || !ready.value) await refresh();
      if (!stopped) httpPollTimer = setTimeout(pollHttp, 3000);
    }

    function connect() {
      if (stopped) return;
      clearTimeout(retryTimer);
      clearTimeout(openTimer);
      const epoch = ++generation;
      sawSocketSnapshot = false;
      minHttpSequence = Math.max(minHttpSequence, refreshSequence);
      if (!httpFallback) void refresh(epoch);
      const url = new URL("/ws", location.href);
      url.protocol = location.protocol === "https:" ? "wss:" : "ws:";
      url.searchParams.set("token", token);
      const current = new WebSocket(url);
      socket = current;
      openTimer = setTimeout(() => current.close(), 10000);
      current.onopen = () => {
        if (stopped || epoch !== generation) return;
        clearTimeout(openTimer);
        connected.value = true;
        error.value = "";
        lastMessage = Date.now();
        current.send("snapshot");
      };
      current.onmessage = event => {
        if (stopped || epoch !== generation) return;
        lastMessage = Date.now();
        try {
          const message = JSON.parse(event.data);
          if (message.type === "snapshot") apply(message.data, true);
        } catch {
          error.value = "收到无效快照，正在重新连接";
          current.close();
        }
      };
      current.onerror = () => current.close();
      current.onclose = () => {
        if (stopped || epoch !== generation) return;
        clearTimeout(openTimer);
        connected.value = false;
        retryTimer = setTimeout(connect, 3000);
      };
    }

    async function mutate(path, payload) {
      // 两次网络尝试复用一个 ID，避免超时重试重复完成或重复计费。
      const body = { ...payload, request_id: requestId() };
      let result;
      for (let attempt = 0; attempt < 2; attempt++) {
        try {
          result = await request(path, { method: "POST", body });
          break;
        } catch (failure) {
          if (attempt || !failure.retryable) {
            void refresh();
            throw failure;
          }
        }
      }
      if (result.snapshot) apply(result.snapshot);
      return result;
    }

    function stop() {
      stopped = true;
      generation++;
      clearTimeout(retryTimer);
      clearTimeout(openTimer);
      clearInterval(watchdog);
      clearTimeout(httpPollTimer);
      clearTimeout(httpFreshTimer);
      httpAvailable.value = false;
      connected.value = false;
      error.value = "";
      if (socket) socket.close();
    }

    onMounted(() => {
      connect();
      if (httpFallback) void pollHttp();
      watchdog = setInterval(() => {
        if (connected.value && Date.now() - lastMessage > 45000) socket.close();
      }, 10000);
    });
    onUnmounted(stop);

    return { snapshot, connected, httpAvailable, error, ready, refresh, stop, apply,
      act: (action, values = {}) => mutate("/api/admin/actions", { action, ...values }),
      simulate: values => mutate("/api/admin/simulate", values) };
  }

  async function copyText(text) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      const input = document.createElement("textarea");
      input.value = text;
      input.style.cssText = "position:fixed;left:-9999px;top:0";
      document.body.appendChild(input);
      input.select();
      let copied = false;
      try { copied = document.execCommand("copy"); } catch { /* 显示手动复制链接 */ }
      input.remove();
      return copied;
    }
  }

  const tierName = (tier, guardLevel = 0) => {
    if (tier === "captain") {
      if (guardLevel === 1) return "总督";
      if (guardLevel === 2) return "提督";
      return "舰长";
    }
    return { gift: "礼物插队", free: "粉丝" }[tier] || tier;
  };
  const tierClass = (tier, guardLevel = 0) => {
    if (tier === "captain") {
      if (guardLevel === 1) return "governor";
      if (guardLevel === 2) return "admiral";
      return "captain";
    }
    return tier;
  };
  const timeText = time => time ? new Date(time).toLocaleString("zh-CN", { hour12: false }) : "—";
  return { useQueue, request, copyText, tierName, tierClass, timeText };
})();
