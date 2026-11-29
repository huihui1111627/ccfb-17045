// Live-migration dashboard front-end. Pure vanilla JS, no build step.
const $ = (id) => document.getElementById(id);
const fmtBytes = (n) => {
  if (n == null) return "-";
  const u = ["B", "KiB", "MiB", "GiB"];
  let i = 0;
  while (n >= 1024 && i < u.length - 1) { n /= 1024; i++; }
  return n.toFixed(n < 10 && i > 0 ? 1 : 0) + " " + u[i];
};
const ms = (d) => (d == null ? "-" : (d / 1e6).toFixed(1)); // Go duration is ns
const pct = (a, b) => (b > 0 ? Math.round((a / b) * 100) : 0);

let lastSnap = null;
let currentDetail = null;
let replayTimer = null;

async function getJSON(url) {
  const r = await fetch(url);
  if (!r.ok) throw new Error(url + " -> " + r.status);
  return r.json();
}

function toast(msg) {
  const t = $("toast");
  t.textContent = msg;
  t.classList.add("show");
  setTimeout(() => t.classList.remove("show"), 3500);
}

function statusBadge(s) {
  const cls = ["running", "paused", "dormant", "stopped", "released",
    "succeeded", "failed", "aborted"].includes(s) ? "b-" + s : "";
  return `<span class="badge ${cls}">${s}</span>`;
}

async function refresh() {
  try {
    const snap = await getJSON("/api/snapshot");
    lastSnap = snap;
    renderNodes(snap);
    renderVMs(snap);
    renderSelectors(snap);
    renderQueue(snap);
    await refreshHistory();
  } catch (e) {
    $("eventFeed").textContent = "加载失败: " + e.message;
  }
}

function renderNodes(snap) {
  const el = $("nodes");
  el.innerHTML = Object.values(snap.nodes).map((n) => {
    const ratio = pct(n.extraMemory, n.extraMemoryLimit);
    const barCls = ratio >= 100 ? "over" : ratio >= 70 ? "warn" : "";
    return `<div style="margin-bottom:14px">
      <div style="display:flex;justify-content:space-between">
        <strong>${n.name}</strong>
        <span class="small muted">VM ${n.vmCount} · 驻留 ${fmtBytes(n.residentBytes)}</span>
      </div>
      <div class="small muted" style="margin:4px 0">
        迁移额外内存 ${fmtBytes(n.extraMemory)} / 上限 ${fmtBytes(n.extraMemoryLimit)}
        （峰值 ${fmtBytes(n.extraMemoryHighWater)}）
      </div>
      <div class="bar ${barCls}"><i style="width:${Math.min(ratio, 100)}%"></i></div>
    </div>`;
  }).join("");
}

function renderVMs(snap) {
  const tb = $("vms").querySelector("tbody");
  tb.innerHTML = snap.vms.map((v) => {
    const prog = Math.round((v.step / v.totalSteps) * 100);
    return `<tr>
      <td>${v.name}<div class="small muted">#${v.id}</div></td>
      <td>${v.node}</td>
      <td>${statusBadge(v.status)}</td>
      <td><div class="bar" style="width:90px"><i style="width:${prog}%"></i></div>
        <span class="small muted">${prog}%</span></td>
      <td>${fmtBytes(v.residentBytes)}<div class="small muted">${v.residentPages} 页 / 虚拟 ${fmtBytes(v.virtualBytes)}</div></td>
      <td>${fmtBytes(v.fileBytes)}</td>
    </tr>`;
  }).join("");
}

function renderSelectors(snap) {
  const vmSel = $("migVM");
  if (vmSel.options.length !== snap.vms.length) {
    vmSel.innerHTML = snap.vms.map((v) =>
      `<option value="${v.id}">${v.name} (${v.node})</option>`).join("");
  }
  const tSel = $("migTarget");
  const cur = vmSel.value;
  const vm = snap.vms.find((x) => String(x.id) === String(cur));
  const here = vm ? vm.node : "";
  const nodeNames = Object.keys(snap.nodes);
  tSel.innerHTML = nodeNames.filter((n) => n !== here)
    .map((n) => `<option value="${n}">${n}</option>`).join("");
}

async function renderQueue() {
  const q = await getJSON("/api/queue");
  const el = $("queue");
  if (!q.length) { el.innerHTML = `<span class="muted small">队列为空</span>`; return; }
  el.innerHTML = `<strong class="small">等待队列（按预估停机排序）：</strong>` +
    q.map((it, i) => `<span class="pill">#${i + 1} ${it.vmName} → ${it.targetNode}
      · 预估停机 ${ms(it.prediction.estimatedDowntime)} ms</span>`).join("");
}

async function refreshHistory() {
  const hist = await getJSON("/api/history");
  const tb = $("history").querySelector("tbody");
  tb.innerHTML = hist.map((r, i) => `<tr class="clickable" onclick="openDetail('${r.migrationId}')">
    <td>${i + 1}</td><td>${r.vmName}</td>
    <td>${r.sourceNode} → ${r.targetNode}</td>
    <td>${statusBadge(r.status)}</td>
    <td>${r.attempts}</td>
    <td>${r.rounds.length}</td>
    <td class="${r.downtime <= r.coldCopyDowntime ? "ok" : "warn"}">${ms(r.downtime)}</td>
    <td class="muted">${ms(r.coldCopyDowntime)}</td>
    <td>${fmtBytes(r.totalBytesSent)}</td>
    <td>${r.sourceReleaseDuration ? (r.sourceReleaseDuration / 1e3).toFixed(0) : "-"}</td>
  </tr>`).join("");
}

$("enqueueBtn").onclick = async () => {
  const vmId = parseInt($("migVM").value, 10);
  const target = $("migTarget").value;
  const crash = $("migCrash").value;
  let crashSource = "", crashTarget = "";
  if (crash !== "none") {
    const [side, phase] = crash.split(":");
    if (side === "source") crashSource = phase;
    else crashTarget = phase;
  }
  const r = await fetch("/api/enqueue", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ vmId, target, crashSource, crashTarget }),
  });
  const data = await r.json();
  if (!r.ok) { toast("失败: " + data.error); return; }
  toast("已入队: " + data.migrationId);
  setTimeout(refresh, 300);
};

// ---------- Detail + replay ----------
async function openDetail(id) {
  const r = await getJSON("/api/migration?id=" + encodeURIComponent(id));
  currentDetail = r;
  $("detail").style.display = "block";
  $("dTitle").textContent = r.vmName + " · " + r.sourceNode + " → " + r.targetNode;
  renderSummary(r);
  renderRounds(r);
  setupReplay(r);
  $("detail").scrollIntoView({ behavior: "smooth" });
}
function closeDetail() {
  $("detail").style.display = "none";
  stopReplay();
  currentDetail = null;
}

function kv(k, v, cls) {
  return `<div class="k">${k}</div><div class="v ${cls || ""}">${v}</div>`;
}

function renderSummary(r) {
  const savedDown = r.coldCopyDowntime > 0
    ? Math.round((1 - r.downtime / r.coldCopyDowntime) * 100) : 0;
  const predMatch = Math.abs(r.prediction.estimatedDowntime - r.downtime) /
    Math.max(r.downtime, 1);
  $("dSummary").innerHTML = `
    <div class="panel" style="background:var(--panel2)">
      <h2>停机时间（需求核心）</h2>
      <div class="kv">
        ${kv("实际停机", ms(r.downtime) + " ms", "ok")}
        ${kv("冷拷贝整体停机", ms(r.coldCopyDowntime) + " ms")}
        ${kv("停机缩短", savedDown + "%", savedDown >= 0 ? "ok" : "warn")}
        ${kv("预估停机", ms(r.prediction.estimatedDowntime) + " ms")}
        ${kv("预估偏差", (predMatch * 100).toFixed(0) + "%")}
      </div>
    </div>
    <div class="panel" style="background:var(--panel2)">
      <h2>数据传输</h2>
      <div class="kv">
        ${kv("实际总传输", fmtBytes(r.totalBytesSent))}
        ${kv("预估传输", fmtBytes(r.prediction.totalBytes))}
        ${kv("冷拷贝传输", fmtBytes(r.coldCopyBytes))}
        ${kv("停机阶段页", r.stopAndCopyPages + " 页")}
        ${kv("文件尾部", fmtBytes(r.fileStat.bytesSent) + " / " + r.fileStat.opsReplayed + " 操作")}
      </div>
    </div>
    <div class="panel" style="background:var(--panel2)">
      <h2>正确性与资源</h2>
      <div class="kv">
        ${kv("状态哈希一致", r.hashesEqual ? "✓ 是" : "✗ 否", r.hashesEqual ? "ok" : "bad")}
        ${kv("源内存释放", r.sourceResidentAfter === 0 ? "✓ 全部释放" : "✗ 残留", r.sourceResidentAfter === 0 ? "ok" : "bad")}
        ${kv("释放耗时", (r.sourceReleaseDuration / 1e3).toFixed(0) + " µs")}
        ${kv("额外内存峰值", fmtBytes(r.sourceExtraHighWater) + " / " + fmtBytes(r.sourceExtraLimit))}
        ${kv("网络缓冲/送达", r.messagesBuffered + " / " + r.messagesFlushed)}
        ${kv("尝试次数", r.attempts)}
      </div>
    </div>`;
}

function renderRounds(r) {
  const el = $("dRounds");
  if (!r.rounds.length) { el.innerHTML = `<span class="muted">无预拷贝轮次</span>`; return; }
  const maxSent = Math.max(...r.rounds.map((x) => x.pagesSent));
  el.innerHTML = r.rounds.map((rd) => {
    const w = Math.round((rd.pagesSent / maxSent) * 100);
    return `<div class="round-card">
      <div class="head"><span>第 ${rd.index} 轮</span>
        <span class="small muted">${ms(rd.duration)} ms</span></div>
      <div class="bar"><i style="width:${w}%"></i></div>
      <div class="small" style="margin-top:6px">
        传了 <strong>${rd.pagesSent}</strong> 页（${fmtBytes(rd.bytesSent)}）；
        这期间又被改脏 <strong class="${rd.pagesDirty > 0 ? "warn" : "ok"}">${rd.pagesDirty}</strong> 页
      </div>
      <div class="small muted">样例页号: ${rd.samplePageIds.map((p) => `<span class="pill">p${p}</span>`).join("")}</div>
    </div>`;
  }).join("") + `<div class="round-card" style="border-color:var(--purple)">
    <div class="head"><span>停机切换 stop-and-copy</span></div>
    <div class="small">最后剩余 <strong>${r.stopAndCopyPages}</strong> 页
    （${fmtBytes(r.stopAndCopyBytes)}）在 vCPU 暂停后传输</div></div>`;
}

// ---------- Replay timeline ----------
function setupReplay(r) {
  stopReplay();
  const n = r.events.length;
  const slider = $("rpSlider");
  slider.max = Math.max(0, n - 1);
  slider.value = n - 1;
  renderEvents(r, n - 1);
  slider.oninput = () => renderEvents(r, parseInt(slider.value, 10));
  $("rpStep").onclick = () => {
    let v = Math.min(n - 1, parseInt(slider.value, 10) + 1);
    slider.value = v;
    renderEvents(r, v);
  };
  $("rpPlay").onclick = () => {
    if (replayTimer) { stopReplay(); return; }
    $("rpPlay").textContent = "⏸ 暂停";
    let v = parseInt(slider.value, 10);
    if (v >= n - 1) { v = 0; slider.value = 0; renderEvents(r, 0); }
    replayTimer = setInterval(() => {
      v++;
      if (v >= n) { stopReplay(); return; }
      slider.value = v;
      renderEvents(r, v);
    }, 700);
  };
}
function stopReplay() {
  if (replayTimer) { clearInterval(replayTimer); replayTimer = null; }
  const b = $("rpPlay");
  if (b) b.textContent = "▶ 播放";
}

function renderEvents(r, upto) {
  const evs = r.events.slice(0, upto + 1);
  const t0 = r.events.length ? new Date(r.events[0].time).getTime() : 0;
  $("dEvents").innerHTML = evs.map((e) => {
    const rel = new Date(e.time).getTime() - t0;
    const fields = e.fields ? `<div class="fld">${JSON.stringify(e.fields)}</div>` : "";
    return `<div class="ev ${e.level}">
      <span class="t">+${(rel / 1000).toFixed(2)}s</span>
      <span class="ph">[${e.phase}]</span>${e.msg}${fields}
    </div>`;
  }).join("");
  $("rpPos").textContent = `${upto + 1}/${r.events.length}`;
}

// ---------- Event feed + polling ----------
async function pollEvents() {
  try {
    const r = await fetch("/api/events?timeout=8");
    const d = await r.json();
    if (d.event) { $("eventFeed").textContent = "● " + d.event; }
  } catch (_) {}
  pollEvents();
}

refresh();
setInterval(refresh, 1500);
pollEvents();
