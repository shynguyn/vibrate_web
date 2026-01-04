/* global mqtt, Chart */
function $(id){ return document.getElementById(id); }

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

// null => latest, otherwise load by Mongo _id
let currentFftDocId = null;

const DEFAULT_PARAMS = {
  fs: 200,
  lowcut: 0.5,
  highcut: 80,
  order: 4,
  xlim: 50,
  peak_ratio: 0.1,
};

// ================= CLOCK VN =================
function startVNClock(){
  const fmt = new Intl.DateTimeFormat("vi-VN", {
    timeZone: "Asia/Ho_Chi_Minh",
    hour: "2-digit", minute:"2-digit", second:"2-digit",
    day:"2-digit", month:"2-digit", year:"numeric"
  });

  const tick = () => $("vnClock").textContent = fmt.format(new Date());
  tick();
  setInterval(tick, 1000);
}

function formatVN(isoString){
  if (!isoString) return "--";
  const d = new Date(isoString);
  return new Intl.DateTimeFormat("vi-VN", {
    timeZone: "Asia/Ho_Chi_Minh",
    year:"numeric", month:"2-digit", day:"2-digit",
    hour:"2-digit", minute:"2-digit", second:"2-digit"
  }).format(d);
}

// ================= SIDEBAR =================
function openSidebar(){
  $("sidebar")?.classList.add("open");
  $("overlay")?.classList.add("show");
}
function closeSidebar(){
  $("sidebar")?.classList.remove("open");
  $("overlay")?.classList.remove("show");
}
function bindSidebar(){
  $("btnMenu").onclick = openSidebar;
  $("btnCloseSidebar").onclick = closeSidebar;
  $("overlay").onclick = closeSidebar;

  document.querySelectorAll(".nav-item").forEach(btn => {
    btn.onclick = () => {
      const view = btn.dataset.view;
      switchView(view);

      document.querySelectorAll(".nav-item").forEach(x => x.classList.remove("active"));
      btn.classList.add("active");

      closeSidebar();
    };
  });
}

function switchView(view){
  document.querySelectorAll(".view").forEach(v => v.classList.remove("active"));
  $("view-" + view)?.classList.add("active");

  if (view === "history") loadHistory();
  if (view === "status") loadStatus(true);
}

// ================= MQTT =================
function setDot(ok){
  const dot = $("mqttDot");
  dot.classList.remove("ok","bad");
  dot.classList.add(ok ? "ok" : "bad");
}

function setStatus(ok, text){
  $("mqttStatus").textContent = text;
  setDot(ok);
}

function setModeUI(mode){
  currentMode = mode;
  $("btnAuto").classList.toggle("active", mode === "auto");
  $("btnManual").classList.toggle("active", mode === "manual");
  $("btnTrigger").disabled = mode !== "manual";
}

function mqttConnect(){
  mqttClient = mqtt.connect(MQTT_URL, {
    clientId: "web-" + Math.random().toString(16).slice(2),
    clean: true,
    reconnectPeriod: 2000,
    connectTimeout: 8000,
  });

  mqttClient.on("connect", () => setStatus(true, "MQTT: CONNECTED"));
  mqttClient.on("close", () => setStatus(false, "MQTT: DISCONNECTED"));
  mqttClient.on("error", () => setStatus(false, "MQTT: ERROR"));
}

function publishPlain(topic, payload){
  if (!mqttClient || !mqttClient.connected) return;
  mqttClient.publish(topic, payload, { qos:0, retain:false });
}

// ================= CHARTS =================
function initCharts(){
  timeChart = new Chart($("timeChart"), {
    type: "line",
    data: {
      labels: [],
      datasets: [
        { label: "raw", data: [], pointRadius:0, borderWidth:1 },
        { label: "filtered", data: [], pointRadius:0, borderWidth:1 }
      ]
    },
    options: {
      responsive: true,
      animation: false,
      plugins:{ legend:{ labels:{ color:"#eaf0ff" } } },
      scales: {
        x: { ticks:{ color:"#93a5d6" }, title:{ display:true, text:"t (s)", color:"#93a5d6" } },
        y: { ticks:{ color:"#93a5d6" }, title:{ display:true, text:"m/s²", color:"#93a5d6" } }
      }
    }
  });

  freqChart = new Chart($("freqChart"), {
    type: "line",
    data: {
      labels: [],
      datasets: [
        { label: "FFT amp", data: [], pointRadius:0, borderWidth:1 }
      ]
    },
    options: {
      responsive: true,
      animation: false,
      plugins:{ legend:{ labels:{ color:"#eaf0ff" } } },
      scales: {
        x: { ticks:{ color:"#93a5d6" }, title:{ display:true, text:"f (Hz)", color:"#93a5d6" } },
        y: { ticks:{ color:"#93a5d6" }, title:{ display:true, text:"amp", color:"#93a5d6" } }
      }
    }
  });
}

function buildUrl(){
  const axis = $("axis").value;
  const p = new URLSearchParams();
  p.set("axis", axis);
  p.set("fs", DEFAULT_PARAMS.fs);
  p.set("lowcut", DEFAULT_PARAMS.lowcut);
  p.set("highcut", DEFAULT_PARAMS.highcut);
  p.set("order", DEFAULT_PARAMS.order);
  p.set("xlim", DEFAULT_PARAMS.xlim);
  p.set("peak_ratio", DEFAULT_PARAMS.peak_ratio);

  if (currentFftDocId){
    p.set("id", currentFftDocId);
    return `/fft/by_id?${p.toString()}`;
  }
  return `/fft/latest?${p.toString()}`;
}

// ================= META DISPLAY =================
function setMeta(meta, fft){
  $("metaSamples").textContent = meta?.sample_count ?? "--";
  $("metaStatus").textContent = meta?.closed_reason ?? "--";
  $("metaRes").textContent =
    fft?.freq_resolution_hz ? fft.freq_resolution_hz.toFixed(4) + " Hz" : "--";
}

function setPeaks(peaks){
  const wrap = $("peaksWrap");
  wrap.innerHTML = "";

  if (!peaks || peaks.length === 0){
    wrap.innerHTML = `<div class="badge">No peak detected</div>`;
    $("metaPeak").textContent = "--";
    return;
  }

  const sorted = [...peaks].sort((a,b) => b.amp_ms2 - a.amp_ms2);
  $("metaPeak").textContent = sorted[0].freq_hz.toFixed(2) + " Hz";

  sorted.slice(0,5).forEach(p => {
    const el = document.createElement("div");
    el.className = "badge";
    el.innerHTML = `<b>${p.freq_hz.toFixed(2)} Hz</b> • ${p.amp_ms2.toExponential(2)}`;
    wrap.appendChild(el);
  });
}

async function fetchAndPlot(){
  const url = buildUrl();
  try{
    const r = await fetch(url, { cache:"no-store" });
    const j = await r.json();
    if (!r.ok) throw new Error(j.error || r.statusText);

    const t = j.time?.t ?? [];
    const raw = j.time?.raw_ms2 ?? [];
    const filt = j.time?.filtered_ms2 ?? [];

    const f = j.fft?.freq_hz ?? [];
    const amp = j.fft?.amp_ms2 ?? [];

    timeChart.data.labels = t.map(v => (+v).toFixed(2));
    timeChart.data.datasets[0].data = raw;
    timeChart.data.datasets[1].data = filt;
    timeChart.update();

    freqChart.data.labels = f.map(v => (+v).toFixed(2));
    freqChart.data.datasets[0].data = amp;
    freqChart.update();

    setMeta(j.meta, j.fft);
    setPeaks(j.fft?.peaks ?? []);
  } catch(e){
    $("metaSamples").textContent = "--";
    $("metaStatus").textContent = "ERROR";
    $("metaRes").textContent = "--";
    $("metaPeak").textContent = "--";
    $("peaksWrap").innerHTML = `<div class="badge">FFT error: ${e.message}</div>`;
  }
}

// ================= AUTO REFRESH =================
function startAuto(){
  stopAuto();
  if (!$("autoRefresh").checked) return;

  const sec = Math.max(1, parseInt($("refreshSec").value || "3", 10));
  refreshTimer = setInterval(fetchAndPlot, sec * 1000);
}
function stopAuto(){
  if (refreshTimer) clearInterval(refreshTimer);
  refreshTimer = null;
}

// ================= HISTORY VIEW =================
async function loadHistory(){
  const body = $("historyBody");
  body.innerHTML = `<tr><td colspan="5" class="muted">Đang tải...</td></tr>`;

  try{
    const r = await fetch("/fft/history?limit=50", { cache:"no-store" });
    const j = await r.json();
    if (!r.ok) throw new Error(j.error || r.statusText);

    if (!Array.isArray(j) || j.length === 0){
      body.innerHTML = `<tr><td colspan="5" class="muted">Chưa có lịch sử FFT</td></tr>`;
      return;
    }

    body.innerHTML = "";
    j.forEach(row => {
      const tr = document.createElement("tr");
      tr.innerHTML = `
        <td>${formatVN(row.closed_at)}</td>
        <td class="mono">${row.node_id || "--"}</td>
        <td class="mono">${row.sample_count ?? "--"}</td>
        <td>${row.closed_reason || "--"}</td>
        <td class="mono">${row.id || "--"}</td>
      `;

      tr.onclick = () => {
        currentFftDocId = row.id;
        switchView("home");
        fetchAndPlot();

        document.querySelectorAll(".nav-item").forEach(x => x.classList.remove("active"));
        document.querySelector(`.nav-item[data-view="home"]`)?.classList.add("active");
      };

      body.appendChild(tr);
    });
  } catch(e){
    body.innerHTML = `<tr><td colspan="5" class="muted">Lỗi load history: ${e.message}</td></tr>`;
  }
}

// ================= STATUS VIEW =================
function nodeClassFromIdle(idle){
  if (idle <= 5) return "ok";
  if (idle <= 30) return "warn";
  return "bad";
}
function nodeLabelFromIdle(idle){
  if (idle <= 5) return "ONLINE";
  if (idle <= 30) return "WARNING";
  return "OFFLINE";
}

function setHealthChipByRatio(timeoutRatio){
  const chip = $("kpiHealthChip");
  if (!chip) return;
  chip.classList.remove("chip-ok","chip-warn","chip-bad");
  if (timeoutRatio < 20){
    chip.textContent = "Healthy";
    chip.classList.add("chip-ok");
  } else if (timeoutRatio < 40){
    chip.textContent = "Warning";
    chip.classList.add("chip-warn");
  } else {
    chip.textContent = "Bad";
    chip.classList.add("chip-bad");
  }
}

function setLastReasonChip(reason){
  const rc = $("kpiLastReasonChip");
  if (!rc) return;
  rc.classList.remove("chip-ok","chip-warn","chip-bad","chip-ghost");
  if (reason === "full"){
    rc.textContent = "FULL";
    rc.classList.add("chip-ok");
  } else if (reason === "timeout"){
    rc.textContent = "TIMEOUT";
    rc.classList.add("chip-warn");
  } else {
    rc.textContent = "--";
    rc.classList.add("chip-ghost");
  }
}

async function loadStatus(startLoop){
  let stats = {};
  let mongo = {};

  // /stats
  try{
    const r1 = await fetch("/stats", { cache:"no-store" });
    stats = await r1.json();
    $("ramStatus").textContent = JSON.stringify(stats, null, 2);
  } catch(e){
    $("ramStatus").textContent = "Error: " + e.message;
    stats = {};
  }

  // /mongo/status
  try{
    const r2 = await fetch("/mongo/status", { cache:"no-store" });
    mongo = await r2.json();
    $("mongoStatus").textContent = JSON.stringify(mongo, null, 2);
  } catch(e){
    $("mongoStatus").textContent = "Error: " + e.message;
    mongo = {};
  }

  // ===== KPI render =====
  $("kpiTotalBatches").textContent = mongo?.total_batches ?? "--";

  const full = Number(mongo?.by_reason?.full ?? 0);
  const timeout = Number(mongo?.by_reason?.timeout ?? 0);

  $("kpiFull").textContent = full;
  $("kpiTimeout").textContent = timeout;

  const denom = full + timeout;
  const ratio = denom ? (timeout * 100 / denom) : 0;

  if (denom){
    $("kpiRatio").textContent = `Timeout ratio: ${ratio.toFixed(1)}%`;
    $("kpiTimeoutBar").style.width = `${Math.min(100, ratio).toFixed(1)}%`;
    setHealthChipByRatio(ratio);
  } else {
    $("kpiRatio").textContent = "--";
    $("kpiTimeoutBar").style.width = "0%";
  }

  const last = mongo?.last_batch || {};
  $("kpiLastNode").textContent = last.node_id || "--";
  $("kpiLastTime").textContent = formatVN(last.closed_at);
  $("kpiLastReason").textContent = last.closed_reason || "--";
  $("kpiLastCount").textContent = last.sample_count ? `${last.sample_count} samples` : "--";
  setLastReasonChip(last.closed_reason || "");

  // ===== Node table render =====
  const body = $("nodeStatusBody");
  const entries = stats ? Object.entries(stats) : [];
  if (!entries.length){
    body.innerHTML = `<tr><td colspan="5" class="muted">Không có node trong RAM state</td></tr>`;
  } else {
    body.innerHTML = "";

    entries.forEach(([nodeId, st]) => {
      const buffered = Number(st.buffered_samples || 0);
      const idle = Number(st.idle_seconds || 0);

      const pct = Math.max(0, Math.min(100, buffered * 100 / 2000)); // TARGET_SAMPLES=2000
      const cls = nodeClassFromIdle(idle);
      const label = nodeLabelFromIdle(idle);

      const lastFlushText = st.last_flush_at
        ? `${formatVN(st.last_flush_at)} • ${st.last_flush_reason || "--"} • ${st.last_flush_count || 0}`
        : "--";

      const tr = document.createElement("tr");
      tr.innerHTML = `
        <td class="mono">${nodeId}</td>
        <td>
          <span class="node-pill ${cls}">
            <span class="node-dot"></span>${label}
          </span>
        </td>
        <td>
          <div class="progress" title="${buffered}/2000">
            <div style="width:${pct.toFixed(1)}%"></div>
          </div>
          <div class="muted mono" style="margin-top:6px">${buffered}/2000</div>
        </td>
        <td class="mono">${idle}s</td>
        <td class="muted">${lastFlushText}</td>
      `;
      body.appendChild(tr);
    });
  }

  if (startLoop){
    if (statusTimer) clearInterval(statusTimer);
    statusTimer = setInterval(() => loadStatus(false), 5000);
  }
}

// ================= UI EVENTS =================
function bindUI(){
  $("btnAuto").onclick = () => {
    setModeUI("auto");
    publishPlain(TOPIC_MODE, "auto");
  };

  $("btnManual").onclick = () => {
    setModeUI("manual");
    publishPlain(TOPIC_MODE, "manual");
  };

  $("btnTrigger").onclick = () => publishPlain(TOPIC_TRIGGER, "1");

  $("axis").onchange = fetchAndPlot;
  $("autoRefresh").onchange = startAuto;
  $("refreshSec").onchange = startAuto;

  $("btnReloadHistory").onclick = loadHistory;
  $("btnReloadStatus").onclick = () => loadStatus(true);
}

// ================= BOOT =================
function boot(){
  startVNClock();

  setStatus(false, "MQTT: CONNECTING...");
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
