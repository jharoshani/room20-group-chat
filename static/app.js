(() => {
  "use strict";

  const $ = (selector) => document.querySelector(selector);
  const els = {
    wake: $("#wake-screen"),
    lobby: $("#lobby"),
    chat: $("#chat"),
    lobbyError: $("#lobby-error"),
    lobbyInfo: $("#lobby-info"),
    create: $("#create-room"),
    joinForm: $("#join-form"),
    roomCode: $("#room-code"),
    roomLabel: $("#room-id-label"),
    userLabel: $("#user-id-label"),
    copyUser: $("#copy-user"),
    copyRoom: $("#copy-room"),
    leave: $("#leave-room"),
    connection: $("#connection-status"),
    membersToggle: $("#members-toggle"),
    membersPanel: $("#members-panel"),
    onlineCount: $("#online-count"),
    onlineListCount: $("#online-list-count"),
    offlineListCount: $("#offline-list-count"),
    onlineList: $("#online-list"),
    offlineList: $("#offline-list"),
    messages: $("#messages"),
    newMessages: $("#new-messages"),
    composer: $("#composer"),
    input: $("#message-input"),
    send: $("#send-message"),
    typing: $("#typing-indicator"),
    toast: $("#toast"),
  };

  const state = {
    roomId: null,
    userId: null,
    token: null,
    color: null,
    pusher: null,
    channel: null,
    connected: false,
    colorKey: getColorKey(),
    seenMessages: new Set(),
    typingUsers: new Map(),
    typingTimer: null,
    lastTypingAt: 0,
    pendingMessageKey: null,
    offlineMembers: [],
    toastTimer: null,
    typingFalseTimer: null,
    historyLoaded: false,
  };

  function getColorKey() {
    const storageKey = "room20-color-key";
    let value = localStorage.getItem(storageKey);
    if (!/^[0-9a-f]{32}$/.test(value || "")) {
      const bytes = new Uint8Array(16);
      crypto.getRandomValues(bytes);
      value = Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
      localStorage.setItem(storageKey, value);
    }
    return value;
  }

  async function api(path, options = {}) {
    const response = await fetch(path, {
      ...options,
      headers: {
        ...(options.body ? { "Content-Type": "application/json" } : {}),
        ...(state.token ? { Authorization: `Bearer ${state.token}` } : {}),
        ...options.headers,
      },
    });
    const body = await response.json().catch(() => ({}));
    if (!response.ok) {
      const error = new Error(body.detail || `Request failed (${response.status}).`);
      error.status = response.status;
      error.retryAfter = response.headers.get("Retry-After");
      throw error;
    }
    return body;
  }

  function showNotice(element, text) {
    element.textContent = text;
    element.hidden = false;
  }

  function clearLobbyNotices() {
    els.lobbyError.hidden = true;
    els.lobbyInfo.hidden = true;
  }

  function showToast(message) {
    els.toast.textContent = message;
    els.toast.classList.add("is-visible");
    clearTimeout(state.toastTimer);
    state.toastTimer = setTimeout(() => els.toast.classList.remove("is-visible"), 2800);
  }

  function displayError(error, fallback) {
    const message = error?.message || fallback;
    showToast(message);
    return message;
  }

  function setConnection(text, status) {
    els.connection.textContent = text;
    els.connection.classList.toggle("is-connected", status === "connected");
    els.connection.classList.toggle("is-error", status === "error");
  }

  function setConnected(connected) {
    state.connected = connected;
    els.input.disabled = !connected;
    els.send.disabled = !connected;
    if (connected) setConnection("Connected", "connected");
    else setConnection("Reconnecting", "pending");
  }

  async function roomError(error) {
    if (state.roomId && state.token) {
      try {
        await api(`/api/rooms/${encodeURIComponent(state.roomId)}/leave`, { method: "POST" });
      } catch {
        // The reservation will expire automatically if the leave request is unavailable.
      }
    }
    if (error.status === 404) sessionStorage.removeItem("room20-room-id");
    state.token = null;
    state.userId = null;
    state.roomId = null;
    state.historyLoaded = false;
    disposePusher();
    els.chat.hidden = true;
    els.lobby.hidden = false;
    showNotice(els.lobbyError, error.message || "Could not join this group.");
  }

  async function enterRoom(roomId) {
    clearLobbyNotices();
    const validRoom = /^room\d{5}$/.test(roomId);
    if (!validRoom) {
      showNotice(els.lobbyError, "Enter a valid group ID, such as room12345.");
      return;
    }
    els.create.disabled = true;
    els.joinForm.querySelector("button").disabled = true;
    try {
      const checked = await api(`/api/rooms/${encodeURIComponent(roomId)}/validate`);
      if (checked.online_count >= checked.max_users) {
        throw new Error(`Room is full (${checked.max_users}/${checked.max_users} members).`);
      }
      const joined = await api(`/api/rooms/${encodeURIComponent(roomId)}/join`, {
        method: "POST",
        body: JSON.stringify({ color_key: state.colorKey }),
      });
      state.roomId = joined.room_id;
      state.userId = joined.user_id;
      state.token = joined.membership_token;
      state.color = joined.color;
      state.seenMessages.clear();
      state.typingUsers.clear();
      state.offlineMembers = [];
      state.historyLoaded = false;
      sessionStorage.setItem("room20-room-id", state.roomId);
      els.roomLabel.textContent = state.roomId;
      els.userLabel.textContent = state.userId;
      els.messages.replaceChildren();
      els.messages.append(makeConversationStart());
      els.lobby.hidden = true;
      els.chat.hidden = false;
      renderRoster([]);
      await connectPusher();
    } catch (error) {
      const message = error.status === 403
        ? `Room is full (${20}/${20} members).`
        : error.status === 404
          ? "Group not found. Check the Room ID."
          : error.message || "Could not join this group.";
      if (state.roomId && state.token) {
        try {
          await api(`/api/rooms/${encodeURIComponent(state.roomId)}/leave`, { method: "POST" });
        } catch {
          // A failed join reservation expires on the server after ten seconds.
        }
      }
      disposePusher();
      els.chat.hidden = true;
      els.lobby.hidden = false;
      showNotice(els.lobbyError, message);
      state.token = null;
      state.userId = null;
      state.roomId = null;
      if (error.status === 404) sessionStorage.removeItem("room20-room-id");
    } finally {
      els.create.disabled = false;
      els.joinForm.querySelector("button").disabled = false;
    }
  }

  function makeConversationStart() {
    const start = document.createElement("div");
    start.className = "conversation-start";
    const star = document.createElement("span");
    star.className = "start-star";
    star.setAttribute("aria-hidden", "true");
    star.textContent = "✳";
    const title = document.createElement("strong");
    title.textContent = "A fresh conversation";
    const subtitle = document.createElement("span");
    subtitle.textContent = "Say hello when you’re ready.";
    start.append(star, title, subtitle);
    return start;
  }

  async function connectPusher() {
    const config = await api("/api/config");
    if (!config.pusher_configured || !window.Pusher) {
      throw new Error(config.pusher_configured
        ? "Pusher client could not load. Check your internet connection and retry."
        : "Pusher is not configured on the server yet. Add its credentials to the local .env file.");
    }

    setConnection("Connecting", "pending");
    state.pusher = new window.Pusher(config.pusher_key, {
      cluster: config.pusher_cluster,
      channelAuthorization: {
        endpoint: "/api/pusher/auth",
        transport: "ajax",
        params: {
          room_id: state.roomId,
          user_id: state.userId,
          membership_token: state.token,
        },
      },
    });
    state.pusher.connection.bind("state_change", (change) => {
      if (change.current === "connected") {
        setConnected(true);
      } else {
        setConnected(false);
        if (change.current === "failed" || change.current === "unavailable") {
          setConnection("Connection issue", "error");
        }
      }
    });
    state.pusher.connection.bind("error", () => {
      setConnection("Connection issue", "error");
    });

    state.channel = state.pusher.subscribe(`presence-${state.roomId}`);
    state.channel.bind("pusher:subscription_succeeded", (members) => {
      setConnected(true);
      updateOnlineFromPresence(members);
      fetchHistory();
    });
    state.channel.bind("pusher:subscription_error", (error) => {
      const message = error?.data?.message || error?.message || "Could not join the live chat.";
      void roomError(new Error(message));
    });
    state.channel.bind("pusher:member_added", (member) => {
      const name = member.id || "Someone";
      addSystemPill(`${name} joined`);
      renderOnlineFromChannel();
    });
    state.channel.bind("pusher:member_removed", (member) => {
      addSystemPill(`${member.id || "Someone"} went offline`);
      renderOnlineFromChannel();
    });
    state.channel.bind("message", (payload) => {
      const message = payload?.data || payload;
      if (message?.id) renderMessage(message);
    });
    state.channel.bind("typing", (payload) => {
      if (payload?.user_id && payload.user_id !== state.userId) {
        setTyping(payload.user_id, Boolean(payload.is_typing));
      }
    });
    state.channel.bind("roster", (payload) => {
      if (Array.isArray(payload?.offline)) {
        state.offlineMembers = payload.offline;
        renderRoster(getCurrentOnline());
      }
    });
  }

  async function fetchHistory() {
    if (state.historyLoaded || !state.roomId || !state.token) return;
    try {
      const snapshot = await api(`/api/rooms/${encodeURIComponent(state.roomId)}/history`);
      (snapshot.history || []).forEach(renderMessage);
      state.offlineMembers = snapshot.offline || [];
      state.historyLoaded = true;
      renderRoster(getCurrentOnline());
      scrollToBottom();
    } catch (error) {
      displayError(error, "Could not load recent messages.");
    }
  }

  function updateOnlineFromPresence(members) {
    const online = [];
    if (members?.each) {
      members.each((member) => online.push({ user_id: member.id, color: member.info?.color }));
    }
    renderRoster(online);
  }

  function getCurrentOnline() {
    const members = state.channel?.members;
    const online = [];
    if (members?.each) {
      members.each((member) => online.push({ user_id: member.id, color: member.info?.color }));
    }
    return online;
  }

  function renderOnlineFromChannel() {
    renderRoster(getCurrentOnline());
  }

  function renderRoster(onlineMembers) {
    const uniqueOnline = new Map();
    onlineMembers.forEach((member) => {
      if (member?.user_id) uniqueOnline.set(member.user_id, member);
    });
    const online = [...uniqueOnline.values()];
    els.onlineCount.textContent = `${online.length} / 20`;
    els.onlineListCount.textContent = String(online.length);
    els.offlineListCount.textContent = String(state.offlineMembers.length);
    els.onlineList.replaceChildren();
    els.offlineList.replaceChildren();

    online.forEach((member) => {
      const item = document.createElement("li");
      const dot = document.createElement("span");
      dot.className = "online-dot";
      const name = document.createElement("span");
      name.className = "member-name";
      name.textContent = member.user_id;
      if (member.color) dot.style.backgroundColor = member.color;
      item.append(dot, name);
      if (member.user_id === state.userId) {
        const you = document.createElement("span");
        you.className = "you-tag";
        you.textContent = "(You)";
        item.append(you);
      }
      els.onlineList.append(item);
    });

    state.offlineMembers.forEach((member) => {
      const item = document.createElement("li");
      const dot = document.createElement("span");
      dot.className = "member-status";
      const name = document.createElement("span");
      name.className = "member-name";
      name.textContent = typeof member === "string" ? member : member.user_id;
      item.append(dot, name);
      els.offlineList.append(item);
    });
  }

  function nearBottom() {
    return els.messages.scrollHeight - els.messages.scrollTop - els.messages.clientHeight < 90;
  }

  function scrollToBottom() {
    els.messages.scrollTop = els.messages.scrollHeight;
    els.newMessages.hidden = true;
  }

  function renderMessage(message) {
    if (!message?.id || state.seenMessages.has(message.id)) return;
    const shouldScroll = nearBottom();
    state.seenMessages.add(message.id);
    els.messages.querySelector(".conversation-start")?.remove();

    const row = document.createElement("div");
    row.className = `message-row${message.user_id === state.userId ? " own" : ""}`;
    const bubble = document.createElement("article");
    bubble.className = "bubble";
    const sender = document.createElement("div");
    sender.className = "sender-line";
    sender.textContent = message.user_id || "Unknown";
    if (message.color && message.user_id !== state.userId) sender.style.color = message.color;
    const text = document.createElement("div");
    text.className = "message-text";
    text.textContent = message.text || "";
    const timeLabel = document.createElement("div");
    timeLabel.className = "message-time";
    const date = new Date(message.timestamp);
    timeLabel.textContent = Number.isNaN(date.getTime())
      ? ""
      : new Intl.DateTimeFormat(undefined, { hour: "numeric", minute: "2-digit" }).format(date);
    bubble.append(sender, text, timeLabel);
    row.append(bubble);
    els.messages.append(row);

    if (shouldScroll) scrollToBottom();
    else els.newMessages.hidden = false;
    triggerRipple();
  }

  function addSystemPill(text) {
    const shouldScroll = nearBottom();
    const pill = document.createElement("div");
    pill.className = "system-pill";
    pill.textContent = text;
    els.messages.append(pill);
    if (shouldScroll) scrollToBottom();
    else els.newMessages.hidden = false;
  }

  function setTyping(userId, isTyping) {
    clearTimeout(state.typingUsers.get(userId));
    if (isTyping) {
      state.typingUsers.set(userId, setTimeout(() => {
        state.typingUsers.delete(userId);
        renderTyping();
      }, 2500));
    } else {
      state.typingUsers.delete(userId);
    }
    renderTyping();
  }

  function renderTyping() {
    const users = [...state.typingUsers.keys()];
    if (!users.length) {
      els.typing.hidden = true;
      els.typing.replaceChildren();
      return;
    }
    const label = users.length === 1 ? `${users[0]} is typing` : `${users.length} people are typing`;
    const text = document.createElement("span");
    text.textContent = label;
    const dots = document.createElement("span");
    dots.className = "typing-dots";
    for (let index = 0; index < 3; index += 1) {
      dots.append(document.createElement("i"));
    }
    els.typing.replaceChildren(text, dots);
    els.typing.hidden = false;
  }

  async function sendTyping(isTyping) {
    if (!state.token || !state.roomId) return;
    try {
      await api(`/api/rooms/${encodeURIComponent(state.roomId)}/typing`, {
        method: "POST",
        body: JSON.stringify({ is_typing: isTyping }),
      });
    } catch {
      // Typing presence is best-effort; it should not interrupt composing.
    }
  }

  function onInput() {
    els.input.style.height = "auto";
    els.input.style.height = `${Math.min(els.input.scrollHeight, 140)}px`;
    const now = Date.now();
    if (now - state.lastTypingAt >= 1500) {
      state.lastTypingAt = now;
      sendTyping(true);
    }
    clearTimeout(state.typingFalseTimer);
    state.typingFalseTimer = setTimeout(() => sendTyping(false), 2500);
  }

  async function submitMessage(event) {
    event.preventDefault();
    const text = els.input.value.trim();
    if (!text || !state.connected || !state.token) return;
    if (!state.pendingMessageKey) state.pendingMessageKey = crypto.randomUUID();
    els.send.disabled = true;
    try {
      const response = await api(`/api/rooms/${encodeURIComponent(state.roomId)}/messages`, {
        method: "POST",
        headers: { "X-Idempotency-Key": state.pendingMessageKey },
        body: JSON.stringify({ text }),
      });
      renderMessage(response.data);
      els.input.value = "";
      els.input.style.height = "auto";
      state.pendingMessageKey = null;
      setTyping(state.userId, false);
      clearTimeout(state.typingFalseTimer);
      sendTyping(false);
    } catch (error) {
      displayError(error, "Message was not sent. Retry when you’re ready.");
    } finally {
      els.send.disabled = !state.connected;
      if (state.connected) els.input.focus();
    }
  }

  async function leaveRoom() {
    const roomId = state.roomId;
    const token = state.token;
    try {
      if (roomId && token) {
        await api(`/api/rooms/${encodeURIComponent(roomId)}/leave`, { method: "POST" });
      }
    } catch (error) {
      displayError(error, "Could not update room presence; disconnecting anyway.");
    }
    if (roomId) sessionStorage.removeItem("room20-room-id");
    disposePusher();
    state.roomId = null;
    state.userId = null;
    state.token = null;
    state.color = null;
    state.historyLoaded = false;
    state.seenMessages.clear();
    state.typingUsers.clear();
    els.chat.hidden = true;
    els.lobby.hidden = false;
    clearLobbyNotices();
    showNotice(els.lobbyInfo, "You left the group.");
  }

  function disposePusher() {
    if (state.pusher) {
      if (state.roomId) state.pusher.unsubscribe(`presence-${state.roomId}`);
      state.pusher.disconnect();
    }
    state.pusher = null;
    state.channel = null;
    setConnected(false);
  }

  async function copyRoomId() {
    if (!state.roomId) return;
    try {
      await navigator.clipboard.writeText(state.roomId);
      els.copyRoom.textContent = "✓";
      els.copyRoom.setAttribute("aria-label", "Copied group ID");
      showToast("Group ID copied");
      setTimeout(() => {
        els.copyRoom.textContent = "▢";
        els.copyRoom.setAttribute("aria-label", "Copy group ID");
      }, 2000);
    } catch {
      showToast(`Copy this group ID: ${state.roomId}`);
    }
  }

  async function copyUserId() {
    if (!state.userId) return;
    try {
      await navigator.clipboard.writeText(state.userId);
      showToast("Your user ID copied");
    } catch {
      showToast(`Your user ID: ${state.userId}`);
    }
  }

  function setupCanvas() {
    const canvas = $("#wallpaper-canvas");
    const context = canvas.getContext("2d");
    if (!context) return;
    const reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    let width = 0;
    let height = 0;
    let frame = 0;
    const particles = [];
    const ripples = [];

    function resize() {
      const ratio = Math.min(window.devicePixelRatio || 1, 2);
      width = window.innerWidth;
      height = window.innerHeight;
      canvas.width = width * ratio;
      canvas.height = height * ratio;
      context.setTransform(ratio, 0, 0, ratio, 0, 0);
      particles.length = 0;
      const amount = Math.min(42, Math.floor((width * height) / 26000));
      for (let i = 0; i < amount; i += 1) {
        particles.push({
          x: Math.random() * width,
          y: Math.random() * height,
          vx: (Math.random() - 0.5) * 0.16,
          vy: (Math.random() - 0.5) * 0.16,
          radius: 0.7 + Math.random() * 1.1,
        });
      }
    }

    function draw() {
      context.clearRect(0, 0, width, height);
      particles.forEach((particle) => {
        particle.x += particle.vx;
        particle.y += particle.vy;
        if (particle.x < 0 || particle.x > width) particle.vx *= -1;
        if (particle.y < 0 || particle.y > height) particle.vy *= -1;
        context.beginPath();
        context.arc(particle.x, particle.y, particle.radius, 0, Math.PI * 2);
        context.fillStyle = "rgba(95, 133, 112, 0.17)";
        context.fill();
      });
      for (let i = ripples.length - 1; i >= 0; i -= 1) {
        const ripple = ripples[i];
        ripple.radius += 1.4;
        ripple.alpha -= 0.006;
        context.beginPath();
        context.arc(ripple.x, ripple.y, ripple.radius, 0, Math.PI * 2);
        context.strokeStyle = `rgba(95, 133, 112, ${Math.max(0, ripple.alpha)})`;
        context.lineWidth = 1;
        context.stroke();
        if (ripple.alpha <= 0) ripples.splice(i, 1);
      }
      if (!reducedMotion) frame = requestAnimationFrame(draw);
    }

    window.addEventListener("resize", resize);
    resize();
    draw();
    window.triggerChatRipple = () => {
      if (!reducedMotion) ripples.push({ x: width / 2, y: height / 2, radius: 4, alpha: 0.2 });
    };
    window.cancelAnimationFrame(frame);
  }

  function triggerRipple() {
    window.triggerChatRipple?.();
  }

  function bindEvents() {
    els.create.addEventListener("click", async () => {
      clearLobbyNotices();
      els.create.disabled = true;
      try {
        const created = await api("/api/rooms/create", { method: "POST" });
        await enterRoom(created.room_id);
      } catch (error) {
        showNotice(els.lobbyError, error.message || "Could not create a group.");
      } finally {
        els.create.disabled = false;
      }
    });

    els.joinForm.addEventListener("submit", (event) => {
      event.preventDefault();
      enterRoom(els.roomCode.value.trim());
    });
    els.copyRoom.addEventListener("click", copyRoomId);
    els.copyUser.addEventListener("click", copyUserId);
    els.leave.addEventListener("click", leaveRoom);
    els.membersToggle.addEventListener("click", () => {
      const isExpanded = els.membersToggle.getAttribute("aria-expanded") === "true";
      els.membersToggle.setAttribute("aria-expanded", String(!isExpanded));
      els.membersPanel.hidden = isExpanded;
    });
    els.newMessages.addEventListener("click", scrollToBottom);
    els.messages.addEventListener("scroll", () => {
      if (nearBottom()) els.newMessages.hidden = true;
    });
    els.composer.addEventListener("submit", submitMessage);
    els.input.addEventListener("input", onInput);
    els.input.addEventListener("keydown", (event) => {
      if (event.key === "Enter" && !event.shiftKey) {
        event.preventDefault();
        els.composer.requestSubmit();
      }
    });
  }

  async function initialize() {
    setupCanvas();
    bindEvents();
    let showWake = false;
    const wakeTimer = setTimeout(() => {
      showWake = true;
      els.wake.classList.remove("is-hidden");
    }, 800);
    try {
      await api("/health");
    } catch {
      clearTimeout(wakeTimer);
      els.wake.hidden = true;
      showNotice(els.lobbyError, "Chat server is unavailable. Try again in a moment.");
      return;
    }
    clearTimeout(wakeTimer);
    if (showWake) {
      els.wake.classList.add("is-hidden");
      setTimeout(() => { els.wake.hidden = true; }, 280);
    } else {
      els.wake.hidden = true;
    }

    const rememberedRoom = sessionStorage.getItem("room20-room-id");
    if (rememberedRoom && /^room\d{5}$/.test(rememberedRoom)) enterRoom(rememberedRoom);
  }

  initialize();
})();
