/* global mqtt, Chart */
const $ = (id) => document.getElementById(id);

// ================= MQTT CONFIG =================
const MQTT_URL = "wss://broker.emqx.io:8084/mqtt";
const TOPIC_MODE = "bridge/cmd/mode";
const TOPIC_TRIGGER = "bridge/cmd/trigger";

let mqttClient = null;
let refreshTimer = null;
let statusTimer = null;

let timeChart = null;
let freqChart = null;

let currentMode = "auto";
let currentFftDocId = null;
let isFetching = false;

const DEFAULT_PARAMS = {
  fs: 200,
  lowcut: 0.5,
  highcut: 80,
  order: 4,
  xlim: 50,
  peak_ratio: 0.1,
};

// ================= UTILS =================
function debounce(fn, wait = 250) {
  let t;
  return (...args) => {
    clearTimeout(t);
    t = setTimeout(() => fn(...args), wait);
  };
}

function clamp(v, lo, hi) {
  return Math.max(lo, Math.min(hi, v));
}

function safeNum(x, fallback = 0) {
  const n = Number(x);
  return Number.isFinite(n) ? n : fallback;
}

// ================= CLOCK VN =================
function startVNClock() {
  const fmt = new Intl.DateTimeFormat("vi-VN", {
    timeZone: "Asia/Ho_Chi_Minh",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    day: "2-digit",
    month: "2-digit",
    year: "numeric",
  });

  const tick = () => {
    const el = $("vnClock");
    if (el) el.textContent = fmt.format(new Date());
  };
  tick();
  setInterval(tick, 1000);
}

function formatVN(isoString) {
  if (!isoString) return "--";
  const d = new Date(isoString);
  return new Intl.DateTimeFormat("vi-VN", {
    timeZone: "Asia/Ho_Chi_Minh",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  }).format(d);
}

// ================= SIDEBAR =================
function openSidebar() {
  $("sidebar")?.classList.add("open");
  $("overlay")?.classList.add("show");
}
function closeSidebar() {
  $("sidebar")?.classList.remove("open");
  $("overlay")?.classList.remove("show");
}

function stopStatusLoop() {
  if (statusTimer) {
    clearInterval(statusTimer);
    statusTimer = null;
  }
}

function switchView(view) {
  document.querySelectorAll(".view").forEach((v) => v.classList.remove("active"));
  $("view-" + view)?.classList.add("active");

  if (view !== "status") stopStatusLoop();
  if (view === "history") loadHistory();
  if (view === "status") loadStatus(true);
}

function bindSidebar() {
  const btnMenu = $("btnMenu");
  const btnClose = $("btnCloseSidebar");
  const overlay = $("overlay");

  if (btnMenu) btnMenu.onclick = openSidebar;
  if (btnClose) btnClose.onclick = closeSidebar;
  if (overlay) overlay.onclick = closeSidebar;

  document.querySelectorAll(".nav-item").forEach((btn) => {
    btn.onclick = () => {
      const view = btn.dataset.view;
      switchView(view);

      document.querySelectorAll(".nav-item").forEach((x) => x.classList.remove("active"));
      btn.classList.add("active");
      closeSidebar();
    };
  });
}

// ================= MQTT =================
function setDot(ok) {
  const dot = $("mqttDot");
  if (!dot) return;
  dot.classList.remove("ok", "bad");
  dot.classList.add(ok ? "ok" : "bad");
}

function setStatus(ok, text) {
  const s = $("mqttStatus");
  if (s) s.textContent = text;
  setDot(ok);
}

function setModeUI(mode) {
  currentMode = mode;

  $("btnAuto")?.classList.toggle("active", mode === "auto");
  $("btnManual")?.classList.toggle("active", mode === "manual");
  if ($("btnTrigger")) $("btnTrigger").disabled = mode !== "manual";

  $("btnAuto")?.setAttribute("aria-selected", mode === "auto" ? "true" : "false");
  $("btnManual")?.setAttribute("aria-selected", mode === "manual" ? "true" : "false");
}

function mqttConnect() {
  mqttClient = mqtt.connect(MQTT_URL, {
    clientId: "web-" + Math.random().toString(16).slice(2),
    clean: true,
    reconnectPeriod: 2000,
    connectTimeout: 8000,
  });

  mqttClient.on("connect", () => setStatus(true, "MQTT: CONNECTED"));
  mqttClient.on("reconnect", () => setStatus(false, "MQTT: RECONNECTING..."));
  mqttClient.on("close", () => setStatus(false, "MQTT: DISCONNECTED"));
  mqttClient.on("error", () => setStatus(false, "MQTT: ERROR"));
}

function publishPlain(topic, payload) {
  if (!mqttClient || !mqttClient.connected) return;
  mqttClient.publish(topic, payload, { qos: 0, retain: false });
}

// ================= CHARTS =================
function initCharts() {
  const tEl = $("timeChart");
  const fEl = $("freqChart");
  if (!tEl || !fEl) return;

  timeChart = new Chart(tEl, {
    type: "line",
    data: {
      labels: [],
      datasets: [
        { label: "raw", data: [], pointRadius: 0, borderWidth: 1 },
        { label: "filtered", data: [], pointRadius: 0, borderWidth: 1 },
      ],
    },
    options: {
      responsive: true,
      animation: false,
      plugins: { legend: { labels: { color: "#eaf0ff" } } },
      scales: {
        x: { ticks: { color: "#93a5d6" }, title: { display: true, text: "t (s)", color: "#93a5d6" } },
        y: { ticks: { color: "#93a5d6" }, title: { display: true, text: "m/s²", color: "#93a5d6" } },
      },
    },
  });

  freqChart = new Chart(fEl, {
    type: "line",
    data: {
      labels: [],
      datasets: [{ label: "FFT amp", data: [], pointRadius: 0, borderWidth: 1 }],
    },
    options: {
      responsive: true,
      animation: false,
      plugins: { legend: { labels: { color: "#eaf0ff" } } },
      scales: {
        x: { ticks: { color: "#93a5d6" }, title: { display: true, text: "f (Hz)", color: "#93a5d6" } },
        y: { ticks: { color: "#93a5d6" }, title: { display: true, text: "amp", color: "#93a5d6" } },
      },
    },
  });
}

// ================= HELPERS =================
function buildUrl(route) {
  const axis = $("axis")?.value || "z";
  const p = new URLSearchParams();
  p.set("axis", axis);

  if (route === "fft") {
    Object.entries(DEFAULT_PARAMS).forEach(([k, v]) => p.set(k, String(v)));
  }

  if (currentFftDocId) {
    p.set("id", currentFftDocId);
    return `/${route}/by_id?${p.toString()}`;
  }
  return `/${route}/latest?${p.toString()}`;
}

function computeRMS(arr) {
  if (!arr || arr.length === 0) return null;
  let sum = 0;
  for (let i = 0; i < arr.length; i++) {
    const v = safeNum(arr[i], 0);
    sum += v * v;
  }
  return Math.sqrt(sum / arr.length);
}

// ================= PEAKS =================
function setPeaks(peaks) {
  const wrap = $("peaksWrap");
  if (!wrap) return;

  if (!peaks || peaks.length === 0) {
    wrap.innerHTML = `<div class="badge">No peak detected</div>`;
    if ($("kpiDomFreq")) $("kpiDomFreq").textContent = "--";
    return;
  }

  const sorted = [...peaks].sort((a, b) => safeNum(b.amp_ms2) - safeNum(a.amp_ms2));
  if ($("kpiDomFreq")) $("kpiDomFreq").textContent = safeNum(sorted[0].freq_hz, 0).toFixed(2);

  wrap.innerHTML = sorted
    .slice(0, 5)
    .map((p) => {
      const f = safeNum(p.freq_hz, 0);
      const a = safeNum(p.amp_ms2, 0);
      return `<div class="badge"><b>${f.toFixed(2)} Hz</b> • ${a.toExponential(2)}</div>`;
    })
    .join("");
}

// ================= AI BAR =================
function updateAIBar(di, thr) {
  const fill = $("aiBarFill");
  const mark = $("aiBarMark");
  const txt = $("aiBarText");
  const hint = $("aiHint");
  if (!fill || !mark || !txt || !hint) return;

  if (di === null || thr === null || !Number.isFinite(di) || !Number.isFinite(thr)) {
    fill.style.width = "0%";
    mark.style.left = "50%";
    txt.textContent = "--";
    hint.textContent = "--";
    return;
  }

  const maxShow = thr * 2;
  const pct = clamp((di / maxShow) * 100, 0, 100);
  fill.style.width = pct.toFixed(1) + "%";

  const thrPct = clamp((thr / maxShow) * 100, 0, 100);
  mark.style.left = thrPct.toFixed(1) + "%";

  txt.textContent = `DI=${di.toFixed(4)}`;
  hint.textContent = `Thr=${thr.toFixed(4)}`;
}

function setAIState(state) {
  const pill = $("aiPill");
  const pillText = $("aiPillText");
  const msg = $("aiMessage");
  const fill = $("aiBarFill");
  if (!pill || !pillText || !msg || !fill) return;

  pill.classList.remove("ok", "warn", "bad");

  if (state === "NORMAL") {
    pill.classList.add("ok");
    pillText.textContent = "NORMAL";
    msg.innerHTML = "<b>System Stable.</b> Structural condition is normal.";
    fill.style.background = "linear-gradient(90deg, rgba(46,229,157,0.55), rgba(76,125,255,0.55))";
  } else if (state === "WARNING") {
    pill.classList.add("warn");
    pillText.textContent = "WARNING";
    msg.innerHTML = "<b>Attention.</b> Minor anomaly detected. Damage Index exceeds warning threshold.";
    fill.style.background = "rgba(255,199,0,0.55)";
  } else if (state === "DAMAGED") {
    pill.classList.add("bad");
    pillText.textContent = "DAMAGED";
    msg.innerHTML = "<b>Critical.</b> Severe anomaly detected. Immediate inspection is recommended.";
    fill.style.background = "rgba(255,76,106,0.55)";
  } else {
    pill.classList.add("bad");
    pillText.textContent = "AI ERROR";
    msg.innerHTML = "<b>AI Error.</b> Unable to evaluate structural condition.";
    fill.style.background = "rgba(255,76,106,0.55)";
  }
}

// ================= AI FETCH (✅ bỏ Confidence) =================
async function fetchAndShowAI() {
  const url = buildUrl("predict");

  try {
    const r = await fetch(url, { cache: "no-store" });
    const j = await r.json();
    if (!r.ok) throw new Error(j.error || r.statusText);

    const pred = j.prediction || {};
    const di = Number.isFinite(pred.DI) ? pred.DI : null;
    const thr = Number.isFinite(pred.threshold) ? pred.threshold : null;

    if ($("aiDI")) $("aiDI").textContent = di !== null ? di.toFixed(4) : "--";
    if ($("aiThr")) $("aiThr").textContent = thr !== null ? thr.toFixed(4) : "--";

    updateAIBar(di, thr);

    if (di === null || thr === null) {
      setAIState("ERROR");
      return;
    }

    if (di <= thr) setAIState("NORMAL");
    else if (di <= thr * 1.3) setAIState("WARNING");
    else setAIState("DAMAGED");

  } catch {
    updateAIBar(null, null);
    if ($("aiDI")) $("aiDI").textContent = "--";
    if ($("aiThr")) $("aiThr").textContent = "--";
    setAIState("ERROR");
  }
}

// ================= FETCH + PLOT =================
async function fetchAndPlot() {
  if (isFetching) return;
  isFetching = true;

  const url = buildUrl("fft");
  try {
    const r = await fetch(url, { cache: "no-store" });
    const j = await r.json();
    if (!r.ok) throw new Error(j.error || r.statusText);

    const timeStr = j.meta?.closed_at || j.meta?.created_at || null;
    if ($("batchTime")) $("batchTime").textContent = timeStr ? `Batch: ${formatVN(timeStr)}` : "Batch: --";

    const t = Array.isArray(j.time?.t) ? j.time.t : [];
    const filt = Array.isArray(j.time?.filtered_ms2) ? j.time.filtered_ms2 : [];
    const labels = t.length ? t : filt.map((_, i) => i);

    if (timeChart) {
      timeChart.data.labels = labels.map((v) => safeNum(v, 0).toFixed(2));
      //timeChart.data.datasets[0].data = filt;
      timeChart.data.datasets[1].data = filt;
      timeChart.update("none");
    }

    const f = Array.isArray(j.fft?.freq_hz) ? j.fft.freq_hz : [];
    const amp = Array.isArray(j.fft?.amp_ms2) ? j.fft.amp_ms2 : [];

    if (freqChart) {
      freqChart.data.labels = f.map((v) => safeNum(v, 0).toFixed(2));
      freqChart.data.datasets[0].data = amp;
      freqChart.update("none");
    }

    const rms = computeRMS(filt);
    if ($("kpiRMS")) $("kpiRMS").textContent = rms !== null ? rms.toFixed(3) : "--";

    setPeaks(j.fft?.peaks ?? []);
    await fetchAndShowAI();

  } catch (e) {
    if ($("batchTime")) $("batchTime").textContent = "Batch: --";
    if ($("kpiRMS")) $("kpiRMS").textContent = "--";
    if ($("kpiDomFreq")) $("kpiDomFreq").textContent = "--";
    if ($("peaksWrap")) $("peaksWrap").innerHTML = `<div class="badge">FFT error: ${e.message}</div>`;
    setAIState("ERROR");
  } finally {
    isFetching = false;
  }
}

// ================= AUTO REFRESH =================
function startAuto() {
  stopAuto();
  const chk = $("autoRefresh");
  if (!chk || !chk.checked) return;

  const sec = Math.max(1, parseInt($("refreshSec")?.value || "3", 10));
  refreshTimer = setInterval(fetchAndPlot, sec * 1000);
}
function stopAuto() {
  if (refreshTimer) {
    clearInterval(refreshTimer);
    refreshTimer = null;
  }
}

// ================= HISTORY VIEW =================
async function loadHistory() {
  const body = $("historyBody");
  if (!body) return;

  body.innerHTML = `<tr><td colspan="5" class="muted">Loading...</td></tr>`;

  try {
    const r = await fetch("/fft/history?limit=50", { cache: "no-store" });
    const j = await r.json();
    if (!r.ok) throw new Error(j.error || r.statusText);

    if (!Array.isArray(j) || j.length === 0) {
      body.innerHTML = `<tr><td colspan="5" class="muted">No FFT history available</td></tr>`;
      return;
    }

    body.innerHTML = j
      .map(
        (row) => `
      <tr data-id="${row.id}">
        <td>${formatVN(row.closed_at)}</td>
        <td class="mono">${row.node_id || "--"}</td>
        <td class="mono">${row.sample_count ?? "--"}</td>
        <td>${row.closed_reason || "--"}</td>
        <td class="mono">${row.id || "--"}</td>
      </tr>
    `
      )
      .join("");

    body.querySelectorAll("tr").forEach((tr) => {
      tr.onclick = () => {
        currentFftDocId = tr.dataset.id || null;
        switchView("home");
        fetchAndPlot();

        document.querySelectorAll(".nav-item").forEach((x) => x.classList.remove("active"));
        document.querySelector(`.nav-item[data-view="home"]`)?.classList.add("active");
      };
    });

  } catch (e) {
    body.innerHTML = `<tr><td colspan="5" class="muted">Error load history: ${e.message}</td></tr>`;
  }
}

// ================= STATUS VIEW =================
async function loadStatus(startLoop) {
  let stats = {};
  let mongo = {};

  try {
    const r1 = await fetch("/stats", { cache: "no-store" });
    stats = await r1.json();
    if ($("ramStatus")) $("ramStatus").textContent = JSON.stringify(stats, null, 2);
  } catch (e) {
    if ($("ramStatus")) $("ramStatus").textContent = "Error: " + e.message;
  }

  try {
    const r2 = await fetch("/mongo/status", { cache: "no-store" });
    mongo = await r2.json();
    if ($("mongoStatus")) $("mongoStatus").textContent = JSON.stringify(mongo, null, 2);
  } catch (e) {
    if ($("mongoStatus")) $("mongoStatus").textContent = "Error: " + e.message;
  }

  if ($("kpiTotalBatches")) $("kpiTotalBatches").textContent = mongo?.total_batches ?? "--";

  const full = safeNum(mongo?.by_reason?.full ?? 0, 0);
  const timeout = safeNum(mongo?.by_reason?.timeout ?? 0, 0);

  if ($("kpiFull")) $("kpiFull").textContent = String(full);
  if ($("kpiTimeout")) $("kpiTimeout").textContent = String(timeout);

  const denom = full + timeout;
  const ratio = denom > 0 ? timeout / denom : 0;

  if ($("kpiRatio")) $("kpiRatio").textContent = `Timeout ratio: ${(ratio * 100).toFixed(1)}%`;
  if ($("kpiTimeoutBar")) $("kpiTimeoutBar").style.width = `${(ratio * 100).toFixed(1)}%`;

  const last = mongo?.last_batch || {};
  if ($("kpiLastNode")) $("kpiLastNode").textContent = last.node_id || "--";
  if ($("kpiLastTime")) $("kpiLastTime").textContent = formatVN(last.closed_at);
  if ($("kpiLastReason")) $("kpiLastReason").textContent = last.closed_reason || "--";
  if ($("kpiLastCount")) $("kpiLastCount").textContent = last.sample_count ? `${last.sample_count} samples` : "--";

  if (startLoop) {
    stopStatusLoop();
    statusTimer = setInterval(() => loadStatus(false), 5000);
  }
}

// ================= UI EVENTS (✅ an toàn null) =================
function bindUI() {
  const btnAuto = $("btnAuto");
  const btnManual = $("btnManual");
  const btnTrigger = $("btnTrigger");
  const axis = $("axis");
  const autoRefresh = $("autoRefresh");
  const refreshSec = $("refreshSec");
  const btnReloadHistory = $("btnReloadHistory");
  const btnReloadStatus = $("btnReloadStatus");

  if (btnAuto) btnAuto.onclick = () => { setModeUI("auto"); publishPlain(TOPIC_MODE, "auto"); };
  if (btnManual) btnManual.onclick = () => { setModeUI("manual"); publishPlain(TOPIC_MODE, "manual"); };
  if (btnTrigger) btnTrigger.onclick = () => publishPlain(TOPIC_TRIGGER, "1");

  if (axis) axis.onchange = fetchAndPlot;
  if (autoRefresh) autoRefresh.onchange = startAuto;
  if (refreshSec) refreshSec.oninput = debounce(startAuto, 250);

  if (btnReloadHistory) btnReloadHistory.onclick = loadHistory;
  if (btnReloadStatus) btnReloadStatus.onclick = () => loadStatus(true);
}

// ================= BOOT =================
function boot() {
  startVNClock();
  mqttConnect();

  initCharts();
  bindUI();
  bindSidebar();

  setModeUI("auto");
  currentFftDocId = null;

  fetchAndPlot();
  startAuto();
}

window.onload = boot;
