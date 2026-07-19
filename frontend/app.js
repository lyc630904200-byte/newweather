/* Local read-only dashboard. City management only edits local config.yaml. */
const emptyState = {
  mode: "offline", city: "", timezone: "—", date: "—", localNow: "—", eventId: "—", title: "等待活动事件",
  source: "等待市场规则", sourceUrl: "", ruleHash: "—", cutoff: "—", current: "—", weather: "等待实时气象快照",
  high: "—", weatherEvidence: "—", weatherEvidenceLabel: "等待官方日摘要", weatherIcon: "○", lockedBucket: "—", station: "等待结算来源", published: "—", fetched: "—", unitPrecision: "—", meter: "—", meterFill: 0, meterMarker: 0, meterMin: "—", meterMax: "等待规则区间",
  metrics: { markets: "—", signals: "—", exposure: "—", profit: { value: "—", roi: "等待" }, freshness: "—", frame: "等待帧" },
  trend: [], markets: [], timeline: [], ledger: []
};

let activeCity = "Shanghai";
let currentFilter = "all";
let isPaused = false;
let cities = [];
let state = { ...emptyState };
let stream = null;
let marketSocket = null;
let marketSocketCity = "";
let marketSocketPing = null;
let marketSocketRetry = null;
let directRenderScheduled = false;
const liveQuotes = new Map();
const liveBooks = new Map();

// CLOB prices are 0–1 probabilities. Display cents so 0.905 reads as 90.5¢.
function formatCents(value) {
  if (value === null || value === undefined || value === "—") return "—";
  const price = Number(value);
  if (!Number.isFinite(price) || price < 0 || price > 1) return "—";
  return `${(price * 100).toFixed(3).replace(/\.?0+$/, "")}¢`;
}
const $ = (id) => document.getElementById(id);
const show = (id, value) => { const element = $(id); if (element) element.textContent = value ?? "—"; };
const escapeHtml = (value) => String(value ?? "").replace(/[&<>"]/g, (character) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[character]);

function cityIcon(city) { return city.name.trim().charAt(0).toUpperCase() || "·"; }

function localClock(timezone) {
  try {
    return new Intl.DateTimeFormat("zh-CN", {
      timeZone: timezone, year: "numeric", month: "2-digit", day: "2-digit",
      hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false,
    }).format(new Date());
  } catch (_) { return "—"; }
}

function updateCityClocks() {
  document.querySelectorAll("[data-city-timezone]").forEach((element) => {
    element.textContent = localClock(element.dataset.cityTimezone);
  });
}

function renderCities() {
  const list = $("cityList");
  if (!list || !cities.length) return;
  if (!cities.some((city) => city.name === activeCity)) activeCity = cities[0].name;
  list.innerHTML = cities.map((city, index) => {
    const active = city.name === activeCity;
    return `<div class="city-entry"><button class="city-item ${active ? "is-active" : ""}" data-city="${escapeHtml(city.name)}" aria-pressed="${active}"><span class="city-icon ${index % 3 === 1 ? "city-icon-blue" : index % 3 === 2 ? "city-icon-violet" : ""}">${escapeHtml(cityIcon(city))}</span><span class="city-copy"><strong>${escapeHtml(city.name)}</strong><small>${escapeHtml(city.timezone)} · <span data-city-timezone="${escapeHtml(city.timezone)}">${escapeHtml(localClock(city.timezone))}</span></small></span><span class="city-pulse is-live" aria-label="已配置"></span></button><button class="city-delete" data-delete-city="${escapeHtml(city.name)}" title="删除 ${escapeHtml(city.name)}" ${cities.length === 1 ? "disabled" : ""}>×</button></div>`;
  }).join("");
}

function renderChart(values) {
  const svg = $("trendChart");
  if (!svg) return;
  if (!values || values.length < 2) {
    svg.innerHTML = `<g stroke="#27313d" stroke-width="1"><path d="M0 35H600"/><path d="M0 75H600"/><path d="M0 115H600"/></g><text x="300" y="78" fill="#617082" text-anchor="middle" font-size="11" font-family="DM Mono, monospace">等待盘口帧</text>`;
    return;
  }
  const width = 600, height = 150, pad = 8;
  const min = Math.min(...values) - 0.045, max = Math.max(...values) + 0.03;
  const points = values.map((value, index) => [pad + (index / (values.length - 1)) * (width - pad * 2), height - pad - ((value - min) / (max - min)) * (height - pad * 2)]);
  const line = points.map(([x, y]) => `${x.toFixed(1)},${y.toFixed(1)}`).join(" ");
  const area = `${pad},${height} ${line} ${width - pad},${height}`;
  const last = points.at(-1);
  svg.innerHTML = `<defs><linearGradient id="chartFill" x1="0" x2="0" y1="0" y2="1"><stop offset="0" stop-color="#ff9b63" stop-opacity=".28"/><stop offset="1" stop-color="#ff9b63" stop-opacity="0"/></linearGradient></defs><g stroke="#27313d" stroke-width="1"><path d="M0 35H600"/><path d="M0 75H600"/><path d="M0 115H600"/></g><polygon points="${area}" fill="url(#chartFill)"/><polyline points="${line}" fill="none" stroke="#ff9b63" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"/><circle cx="${last[0]}" cy="${last[1]}" r="4.5" fill="#151b24" stroke="#ff9b63" stroke-width="2"/>`;
}

function renderMarkets() {
  const rows = state.markets.filter((market) => currentFilter === "all" || (currentFilter === "near" && market.cls === "near") || (currentFilter === "filled" && market.cls === "filled"));
  $("marketList").innerHTML = rows.length ? rows.map((market) => {
    const depth = Number(market.depth) || 0;
    const width = depth ? Math.min(100, Math.max(5, depth)) : 0;
    return `<div class="market-row ${market.cls || ""}"><span class="bucket-name"><i class="bucket-bullet"></i><strong>${escapeHtml(market.bucket)}</strong></span><span class="price-cell">${escapeHtml(formatCents(market.price))}<em>${escapeHtml(market.change || "")}</em></span><span class="hwm">${escapeHtml(formatCents(market.hwm))}</span><span class="depth"><i class="depth-bar"><i style="width:${width}%"></i></i><small>${depth ? depth.toFixed(2) : "—"}</small></span><span class="row-status ${market.cls === "near" ? "is-near" : market.cls === "filled" ? "is-filled" : ""}">${escapeHtml(market.status || "—")}</span></div>`;
  }).join("") : `<div class="empty-state">暂无实时市场数据。</div>`;
}

function finiteQuote(value) {
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed > 0 && parsed <= 1 ? parsed : null;
}

function localBook(token) {
  if (!liveBooks.has(token)) liveBooks.set(token, { asks: new Map(), bids: new Map() });
  return liveBooks.get(token);
}

function bestAsk(book) {
  const prices = [...book.asks.keys()].filter((price) => book.asks.get(price) > 0);
  return prices.length ? Math.min(...prices) : null;
}

function bestAskDepth(book, ask) {
  return ask !== null && Math.abs(bestAsk(book) - ask) < 1e-9 ? Number(book.asks.get(bestAsk(book)) || 0) : 0;
}

function queueDirectRender() {
  if (directRenderScheduled) return;
  directRenderScheduled = true;
  requestAnimationFrame(() => {
    directRenderScheduled = false;
    renderMarkets();
    show("metricFreshness", "0.0");
    show("metricFrame", "官方 WSS");
    show("footerUpdated", `最后更新 ${new Date().toLocaleTimeString("zh-CN", { hour12: false })}`);
  });
}

function applyDirectQuote(token, quote, depth) {
  const market = state.markets.find((item) => item.tokenId === token);
  if (!market) return;
  if (quote === null) {
    liveQuotes.delete(token);
    market.price = "—";
    market.depth = 0;
  } else {
    const value = { price: quote, depth: Number(depth) || 0, capturedAt: Date.now() };
    liveQuotes.set(token, value);
    market.price = quote;
    market.depth = value.depth;
  }
  queueDirectRender();
}

function applyLiveQuotes(incoming) {
  if (!Array.isArray(incoming.markets)) return incoming;
  const cutoff = Date.now() - 15000;
  return {
    ...incoming,
    markets: incoming.markets.map((market) => {
      const quote = liveQuotes.get(market.tokenId);
      return quote && quote.capturedAt >= cutoff
        ? { ...market, price: quote.price, depth: quote.depth }
        : market;
    }),
  };
}

function applyMarketFrame(frame) {
  const event = frame?.event_type;
  if (event === "book") {
    const token = String(frame.asset_id || "");
    if (!token) return;
    const book = localBook(token);
    book.asks.clear(); book.bids.clear();
    for (const level of Array.isArray(frame.asks) ? frame.asks : []) {
      const price = finiteQuote(level?.price); const size = Number(level?.size);
      if (price !== null && Number.isFinite(size) && size > 0) book.asks.set(price, size);
    }
    for (const level of Array.isArray(frame.bids) ? frame.bids : []) {
      const price = finiteQuote(level?.price); const size = Number(level?.size);
      if (price !== null && Number.isFinite(size) && size > 0) book.bids.set(price, size);
    }
    const ask = bestAsk(book);
    applyDirectQuote(token, ask, bestAskDepth(book, ask));
    return;
  }
  if (event === "price_change") {
    for (const change of Array.isArray(frame.price_changes) ? frame.price_changes : []) {
      const token = String(change?.asset_id || "");
      if (!token) continue;
      const book = localBook(token);
      const price = finiteQuote(change.price); const size = Number(change.size);
      const target = String(change.side || "").toUpperCase() === "SELL" ? book.asks : book.bids;
      if (price !== null && Number.isFinite(size)) {
        if (size <= 0) target.delete(price); else target.set(price, size);
      }
      const hasQuote = Object.prototype.hasOwnProperty.call(change, "best_ask");
      const quote = hasQuote ? finiteQuote(change.best_ask) : bestAsk(book);
      applyDirectQuote(token, quote, bestAskDepth(book, quote));
    }
    return;
  }
  if (event === "best_bid_ask") {
    const token = String(frame.asset_id || "");
    if (token) applyDirectQuote(token, finiteQuote(frame.best_ask), 0);
  }
}

function closeMarketSocket({ clear = false } = {}) {
  clearTimeout(marketSocketRetry); marketSocketRetry = null;
  clearInterval(marketSocketPing); marketSocketPing = null;
  if (marketSocket) { marketSocket.onclose = null; marketSocket.close(); }
  marketSocket = null; marketSocketCity = "";
  if (clear) { liveQuotes.clear(); liveBooks.clear(); }
}

function connectMarketSocket() {
  if (isPaused || !activeCity || !window.WebSocket) return;
  const tokens = [...new Set(state.markets.map((market) => market.tokenId).filter(Boolean))];
  if (!tokens.length) return;
  if (marketSocket && marketSocket.readyState === WebSocket.OPEN && marketSocketCity === activeCity) return;
  closeMarketSocket({ clear: marketSocketCity !== activeCity });
  marketSocketCity = activeCity;
  const socket = new WebSocket("wss://ws-subscriptions-clob.polymarket.com/ws/market");
  marketSocket = socket;
  socket.onopen = () => {
    socket.send(JSON.stringify({ assets_ids: tokens, type: "market", custom_feature_enabled: true }));
    show("connectionText", "官方盘口直连");
    marketSocketPing = setInterval(() => {
      if (socket.readyState === WebSocket.OPEN) socket.send("PING");
    }, 10000);
  };
  socket.onmessage = (event) => {
    if (event.data === "PONG") return;
    try {
      const payload = JSON.parse(event.data);
      (Array.isArray(payload) ? payload : [payload]).forEach(applyMarketFrame);
    } catch (_) { /* The backend SSE remains the safe fallback. */ }
  };
  socket.onclose = () => {
    if (marketSocket !== socket) return;
    clearInterval(marketSocketPing); marketSocketPing = null; marketSocket = null;
    if (!isPaused) show("connectionText", "盘口重连中（SSE 回退）");
    if (!isPaused && marketSocketCity === activeCity) marketSocketRetry = setTimeout(connectMarketSocket, 1000);
  };
  socket.onerror = () => socket.close();
}

function renderTimeline() { $("timeline").innerHTML = state.timeline.length ? state.timeline.map((item) => `<div class="timeline-item is-${escapeHtml(item.tone || "gray")}"><strong>${escapeHtml(item.title)}</strong><p>${escapeHtml(item.desc || "")}</p><time>${escapeHtml(item.time || "—")}</time></div>`).join("") : `<div class="empty-state">等待实时审计事件。</div>`; }
function renderLedger() { $("ledgerList").innerHTML = state.ledger.length ? state.ledger.map((item) => `<div class="ledger-row"><span>${escapeHtml(item.time || "—")}</span><span class="ledger-market">${escapeHtml(item.market || "—")}</span><span>${escapeHtml(item.shares || "—")}</span><span class="ledger-price">${escapeHtml(item.avg || "—")}</span><span class="ledger-fee">${item.fee ? `$${escapeHtml(item.fee)}` : "—"}</span><span class="ledger-status ${escapeHtml(item.cls || "")}">${escapeHtml(item.status || "—")}</span></div>`).join("") : `<div class="empty-state">暂无实时成交记录。</div>`; }

function render() {
  const d = state;
  show("sessionDate", d.date); show("sessionTz", d.timezone); show("marketLocalTime", d.localNow); show("eventTitle", d.title); show("eventId", d.eventId === "—" ? "尚未发现" : `Event ${d.eventId}`);
  show("currentTemp", d.current); show("weatherLabel", d.weather); show("weatherGlyph", d.weatherIcon); show("weatherIcon", d.weatherIcon); show("sourceName", d.source); show("ruleHash", d.ruleHash); show("cutoffText", d.cutoff); show("weatherHigh", d.weatherEvidence === "—" ? "—" : `${d.weatherEvidence}°C`); show("weatherEvidenceLabel", d.weatherEvidenceLabel); show("evidenceTemperature", d.weatherEvidence === "—" ? "—" : `${d.weatherEvidence}°C`); show("evidenceKind", d.weatherEvidenceLabel); show("evidenceStationDate", `${d.station || "—"} · ${d.date || "—"}`); show("lockedBucket", d.lockedBucket || "—"); show("meterValue", d.meter); show("meterMin", d.meterMin); show("meterMax", d.meterMax); show("weatherStation", d.station); show("weatherTimezone", d.timezone || "—"); show("publishedAt", d.published); show("fetchedAt", d.fetched); show("unitPrecision", d.unitPrecision);
  const weatherReady = d.weatherEvidence && d.weatherEvidence !== "—";
  $("weatherStatus").className = `status-text ${weatherReady ? "is-live" : "is-offline"}`;
  $("weatherStatus").innerHTML = `<i></i>${weatherReady ? "官方快照已核验" : "等待官方核验"}`;
  show("metricMarkets", d.metrics.markets); show("metricSignals", d.metrics.signals); show("metricExposure", d.metrics.exposure); show("metricFreshness", d.metrics.freshness); show("metricFrame", d.metrics.frame); show("bucketCount", `${d.markets.length} 个活动子市场`);
  const profit = d.metrics.profit || { value: "—", roi: "等待" }; const hasProfit = d.mode === "live" && profit.value !== "—"; const profitText = hasProfit ? String(profit.value).replace(/^[+−-]/, "") : "";
  show("metricProfit", profitText); show("metricProfitRoi", hasProfit ? (profit.roi ?? "—") : "等待"); $("metricProfit").closest(".metric-card")?.classList.toggle("is-loss", hasProfit && String(profit.value).startsWith("-")); $("metricProfit").previousElementSibling.textContent = hasProfit ? (String(profit.value).startsWith("-") ? "−" : "+") : "—";
  $("meterFill").style.width = `${d.meterFill || 0}%`; $("meterMarker").style.left = `${d.meterMarker || 0}%`; $("modeBadge").innerHTML = `<span class="mode-dot"></span>${d.mode === "live" ? "实时 API" : "未连接"}`; $("modeBadge").classList.toggle("is-live", d.mode === "live"); $("modeBadge").classList.toggle("is-offline", d.mode !== "live"); $("sourceBtn").disabled = !d.sourceUrl;
  show("remainingBudget", d.mode === "live" && d.metrics.exposure !== "—" ? `$${(500 - Number(d.metrics.exposure || 0)).toFixed(2)}` : "—"); show("footerUpdated", `最后更新 ${new Date().toLocaleTimeString("zh-CN", { hour12: false })}`); renderChart(d.trend); renderMarkets(); renderTimeline(); renderLedger();
}

async function api(path, options = {}) {
  const response = await fetch(path, { headers: { Accept: "application/json", ...(options.body ? { "Content-Type": "application/json" } : {}) }, ...options });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.error || "请求失败");
  return body;
}

async function loadCities() {
  try { const body = await api("/api/cities"); cities = body.cities || []; renderCities(); } catch (_) { /* The static shell remains usable if API is unavailable. */ }
}

async function loadState(city) {
  try { const incoming = await api(`/api/state?city=${encodeURIComponent(city)}`); if (incoming && incoming.title && Array.isArray(incoming.markets)) return { ...emptyState, ...incoming, mode: "live" }; } catch (_) { /* Fail closed. */ }
  return { ...emptyState, city };
}

function toast(message) { const element = $("toast"); element.textContent = message; element.classList.add("is-visible"); clearTimeout(window.__toastTimer); window.__toastTimer = setTimeout(() => element.classList.remove("is-visible"), 2400); }
function setModal(open) { $("cityModal").toggleAttribute("hidden", !open); if (open) $("cityName").focus(); }
async function refreshState({ notify = false } = {}) { state = applyLiveQuotes(await loadState(activeCity)); render(); connectMarketSocket(); if (notify) toast(state.mode === "live" ? "已从只读 API 刷新" : "目前没有实时数据"); }
function connectStream() {
  if (!window.EventSource || isPaused || !activeCity) return;
  stream?.close();
  stream = new EventSource(`/api/stream?city=${encodeURIComponent(activeCity)}`);
  stream.onmessage = (event) => {
    try {
      const incoming = JSON.parse(event.data);
      if (incoming && Array.isArray(incoming.markets)) { state = { ...emptyState, ...applyLiveQuotes(incoming), mode: "live" }; render(); connectMarketSocket(); }
    } catch (_) { /* Wait for the next server event. */ }
  };
}

function bind() {
  $("cityList").addEventListener("click", async (event) => {
    const remove = event.target.closest("[data-delete-city]");
    if (remove) {
      const city = remove.dataset.deleteCity;
      if (!window.confirm(`从本地配置删除 ${city}？监控进程需重启后才会停止该城市。`)) return;
      try { const body = await api(`/api/cities/${encodeURIComponent(city)}`, { method: "DELETE" }); cities = body.cities || []; if (activeCity === city) activeCity = cities[0]?.name || ""; closeMarketSocket({ clear: true }); renderCities(); await refreshState(); connectStream(); toast("城市已删除；请重启监控服务应用变更"); } catch (error) { toast(error.message); }
      return;
    }
    const cityButton = event.target.closest("[data-city]");
    if (!cityButton) return;
    activeCity = cityButton.dataset.city; closeMarketSocket({ clear: true }); renderCities(); await refreshState(); connectStream(); toast(`已切换到 ${state.city} · ${state.date}`);
  });
  document.querySelectorAll(".filter-tab").forEach((tab) => tab.addEventListener("click", () => { currentFilter = tab.dataset.filter; document.querySelectorAll(".filter-tab").forEach((item) => item.classList.toggle("is-active", item === tab)); renderMarkets(); }));
  $("addCityBtn").addEventListener("click", () => setModal(true)); $("addCityButton").addEventListener("click", () => setModal(true)); $("closeCityModal").addEventListener("click", () => setModal(false)); $("cancelCityModal").addEventListener("click", () => setModal(false));
  $("cityModal").addEventListener("click", (event) => { if (event.target === $("cityModal")) setModal(false); });
  $("cityName").addEventListener("input", () => { if (!$("cityQuery").value) $("cityQuery").value = $("cityName").value; });
  $("cityForm").addEventListener("submit", async (event) => { event.preventDefault(); const form = new FormData(event.currentTarget); const payload = Object.fromEntries(form.entries()); try { const body = await api("/api/cities", { method: "POST", body: JSON.stringify(payload) }); cities = body.cities || []; activeCity = payload.name; renderCities(); state = { ...emptyState, city: activeCity }; render(); connectStream(); event.currentTarget.reset(); $("cityTimezone").value = "Asia/Shanghai"; setModal(false); toast("城市已保存；请重启监控服务应用变更"); } catch (error) { toast(error.message); } });
  $("evidenceBtn").addEventListener("click", () => { const drawer = $("evidenceDrawer"); const hidden = drawer.hasAttribute("hidden"); drawer.toggleAttribute("hidden", !hidden); $("evidenceBtn").innerHTML = hidden ? "收起证据 <span>↗</span>" : "查看证据 <span>↗</span>"; });
  $("pauseBtn").addEventListener("click", () => { isPaused = !isPaused; $("pauseBtn").classList.toggle("is-paused", isPaused); show("pauseText", isPaused ? "继续刷新" : "暂停刷新"); show("connectionText", isPaused ? "刷新暂停" : "已连接"); if (isPaused) { stream?.close(); closeMarketSocket(); } else { connectStream(); connectMarketSocket(); } toast(isPaused ? "页面自动刷新已暂停" : "页面自动刷新已恢复"); });
  $("refreshBtn").addEventListener("click", async () => { $("refreshBtn").classList.add("is-spinning"); await refreshState({ notify: true }); setTimeout(() => $("refreshBtn").classList.remove("is-spinning"), 500); });
  $("menuBtn").addEventListener("click", () => $("sidebar").classList.toggle("is-open")); $("sourceBtn").addEventListener("click", () => { if (state.sourceUrl) window.open(state.sourceUrl, "_blank", "noopener"); }); $("allActivityBtn").addEventListener("click", () => toast("等待实时审计事件")); $("ledgerMore").addEventListener("click", () => toast("暂无实时成交记录"));
}

function tick() { show("topTime", new Date().toLocaleTimeString("zh-CN", { hour12: false })); updateCityClocks(); }
bind(); render(); void loadCities().then(async () => { await refreshState(); connectStream(); }); tick(); setInterval(tick, 1000); setInterval(() => { if (!isPaused && !window.EventSource) void refreshState(); }, 1000);
