/* QPACK 阻塞模拟台前端逻辑（原生 JS，无依赖）。 */

const $ = (id) => document.getElementById(id);
let state = null;
// 表项来源面板的自有状态：打开后独立于模拟推进，结果按所选拍取数
let prov = null; // {streamId}

async function call(url, body) {
  const opts = body === undefined
    ? { method: "GET" }
    : { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) };
  const resp = await fetch(url, opts);
  const data = await resp.json();
  if (!resp.ok) throw new Error(data.error || `HTTP ${resp.status}`);
  return data;
}

function refresh(s) {
  state = s;
  renderStreams();
  renderPending();
  renderHistory();
  renderEvents();
  renderEncoderStatus();
  syncProvPanel();
}

function renderEncoderStatus() {
  const el = $("encoder-status");
  if (!state) {
    el.textContent = "编码器流：未初始化";
    el.className = "status-pill";
    return;
  }
  if (state.encoder_paused) {
    el.textContent = "编码器流：已暂停（指令排队中，不发送）";
    el.className = "status-pill paused";
  } else {
    el.textContent = "编码器流：运行中";
    el.className = "status-pill running";
  }
  $("budget-adjust").placeholder = state.budget;
}

function badge(st) {
  const map = {
    queued: ["queued", "排队中"],
    waiting: ["waiting", "等待表项"],
    delivered: ["delivered", "已交付"],
    error: ["error", "解码错误"],
  };
  const [cls, text] = map[st] || ["queued", st];
  return `<span class="badge ${cls}">${text}</span>`;
}

function renderStreams() {
  const tb = $("streams-table").querySelector("tbody");
  if (!state || !state.streams.length) {
    tb.innerHTML = `<tr><td colspan="9" style="color:var(--muted)">尚无请求流</td></tr>`;
    return;
  }
  tb.innerHTML = state.streams.map((s) => `
    <tr>
      <td class="mono">${s.stream_id}</td>
      <td class="mono">${escapeHtml(s.path)}</td>
      <td>${badge(s.state)}</td>
      <td>${s.created_tick}</td>
      <td>${s.delivered_tick ?? "—"}</td>
      <td class="mono">${s.header_block_len}B
        ${s.header_complete_tick !== null
          ? `<div class="small">收齐拍 ${s.header_complete_tick} · 动态引用 ${s.dynamic_refs} 条<br>
             <button class="link" data-prov="${s.stream_id}">表项来源 ▸</button></div>`
          : `<div class="small">已收 ${s.recv_header_len}/${s.header_block_len}B</div>`}
        <div class="hex small">${s.header_block_hex}</div></td>
      <td class="mono">${s.encoder_bytes_hex ? s.encoder_bytes_hex.length / 2 + "B" : "无"}
        ${s.encoder_bytes_hex ? `<div class="hex small">${s.encoder_bytes_hex}</div>` : ""}</td>
      <td class="mono">${s.bytes_sent}/${s.header_block_len}B</td>
      <td class="small mono">${s.decoded_headers
        ? s.decoded_headers.map(([n, v]) => `${escapeHtml(n)}:${escapeHtml(v)}`).join("<br>")
        : "—"}</td>
    </tr>`).join("");
}

function renderPending() {
  const box = $("pending-view");
  if (!state) { box.innerHTML = ""; return; }
  const entries = Object.entries(state.pending);
  if (!entries.length) {
    box.innerHTML = `<span style="color:var(--muted)">所有队列已清空</span>`;
    return;
  }
  box.innerHTML = entries.map(([sid, chunks]) => {
    const pausedTag = labelOf(sid) === "encoder" && state.encoder_paused
      ? ` <span class="badge waiting">已暂停</span>` : "";
    return `<div class="stream-box">
      <h3>流 ${escapeHtml(labelOf(sid))} (id=${sid})${pausedTag}</h3>
      ${chunks.map((c) => `<span class="chip"><span class="kind">${escapeHtml(c.kind)}</span>
        ${c.len}B · ${escapeHtml(c.label)}${c.ref_stream !== null ? ` · ref流${c.ref_stream}` : ""}
        <span class="hex">${c.hex_preview}…</span></span>`).join("")}
    </div>`;
  }).join("");
}

function labelOf(sid) {
  sid = Number(sid);
  if (sid === 6) return "encoder";
  if (sid === 10) return "decoder";
  return `request/${sid}`;
}

function renderHistory() {
  const tb = $("history-table").querySelector("tbody");
  tb.innerHTML = state.history.map((h) => {
    const per = Object.entries(h.per_stream)
      .map(([k, v]) => `${k}:${v}B`).join("，") || "—";
    return `<tr>
      <td>${h.tick}</td>
      <td>${h.budget}B</td>
      <td class="mono"><strong>${h.bytes_sent}</strong>B</td>
      <td class="mono small">${per}</td>
      <td class="mono">${h.delivered.length ? h.delivered.join(", ") : "—"}</td>
      <td class="mono">${h.blocked_now.length ? h.blocked_now.join(", ") : "—"}</td>
      <td>${h.encoder_paused ? '<span class="badge waiting">暂停</span>' : '<span class="badge delivered">运行</span>'}</td>
    </tr>`;
  }).join("") || `<tr><td colspan="7" style="color:var(--muted)">尚未推进任何拍</td></tr>`;
}

function renderEvents() {
  const ol = $("event-log");
  ol.innerHTML = state.event_log.slice().reverse().map((e) =>
    `<li><span class="kind-${e.kind}">[${e.kind}]</span> 拍${e.tick} — ${escapeHtml(e.message)}</li>`
  ).join("");
}

function escapeHtml(t) {
  return String(t).replace(/[&<>"']/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

// ---- 4b. 头块表项来源查询 ----

function streamOf(sid) {
  return state && state.streams.find((x) => x.stream_id === sid);
}

function syncProvPanel() {
  // 面板开着时：模拟推进只更新可选拍范围与提示，不改动已展示的查询结果
  if (!prov || !state) return;
  const s = streamOf(prov.streamId);
  if (!s) { closeProvPanel(); return; }
  const sel = $("prov-tick");
  const keep = sel.value;
  const min = s.header_complete_tick;
  const max = state.tick - 1;
  sel.innerHTML = "";
  for (let t = min; t <= max; t++) {
    const o = document.createElement("option");
    o.value = t;
    o.textContent = `拍 ${t}`;
    sel.appendChild(o);
  }
  if (keep !== "" && Number(keep) >= min && Number(keep) <= max) sel.value = keep;
  else sel.value = max;
  $("prov-note").textContent =
    `当前模拟已推进到拍 ${state.tick}（最新已结束拍 ${max}）；上方结果仍按所选拍取数`;
}

function openProvenance(streamId) {
  prov = { streamId };
  $("provenance-card").hidden = false;
  syncProvPanel();
  queryProvenance();
  $("provenance-card").scrollIntoView({ behavior: "smooth", block: "nearest" });
}

function closeProvPanel() {
  prov = null;
  $("provenance-card").hidden = true;
}

async function queryProvenance() {
  if (!prov) return;
  try {
    const tick = Number($("prov-tick").value);
    const view = await call(`/api/header_block/${prov.streamId}/entries?tick=${tick}`);
    renderProvenance(view);
  } catch (e) {
    $("prov-result").innerHTML = `<p class="badge error">${escapeHtml(e.message)}</p>`;
  }
}

function instrStatusBadge(ins) {
  return ins.complete
    ? `<span class="badge delivered">已入表 · 拍${ins.complete_tick}收齐</span>`
    : `<span class="badge waiting">未入表</span>`;
}

function evictedText(ins) {
  if (!ins.complete || ins.evicted === null || ins.evicted === undefined) return "—";
  return ins.evicted
    ? `<span class="badge error">已淘汰</span>`
    : `<span class="badge delivered">在表</span>`;
}

function renderProvenance(v) {
  const orDash = (x) => (x === null || x === undefined ? "—" : x);
  $("prov-summary").innerHTML =
    `流 <strong>${v.stream_id}</strong>（${escapeHtml(v.path)}，${badge(v.stream_state)}）· ` +
    `头块收齐拍 <strong>${v.header_complete_tick}</strong> · ` +
    `收齐时解码器已完成插入 <strong>${orDash(v.decoder_inserts_at_complete)}</strong> 条 · ` +
    `头块 RIC=<strong>${orDash(v.required_insert_count)}</strong> Base=<strong>${orDash(v.base)}</strong><br>` +
    `观察拍 <strong>${v.selected_tick}</strong> 末：编码器流累计已收 ` +
    `<strong>${v.encoder_recv_by_tick}</strong>/${v.encoder_stream_total}B，解码器已完成插入 ` +
    `<strong>${v.inserts_done_by_tick}</strong> 条` +
    (v.static_refs || v.literal_fields
      ? ` · 另有静态表引用 ${v.static_refs} 条、字面量字段 ${v.literal_fields} 条（不依赖编码器指令）`
      : "");

  if (v.refs_error) {
    $("prov-result").innerHTML = `<p class="badge error">引用还原失败：${escapeHtml(v.refs_error)}</p>`;
    return;
  }
  if (!v.refs.length) {
    $("prov-result").innerHTML =
      `<p style="color:var(--muted)">该头块不引用动态表（自包含），无需等待编码器指令。</p>`;
    return;
  }

  const shown = new Set(); // 同一指令的字节只展示一次（多头块/多字段共用一份）
  const rows = v.refs.map((r) => {
    const ins = v.instructions[String(r.instr_id)];
    if (!ins) return `<tr><td colspan="8">指令记录缺失（abs ${r.abs_index}）</td></tr>`;
    const first = !shown.has(r.instr_id);
    shown.add(r.instr_id);
    const entryText = ins.entry_name !== null && ins.entry_name !== undefined
      ? `<div class="small">${escapeHtml(ins.entry_name)}: ${escapeHtml(ins.entry_value ?? "")}</div>`
      : "";
    return `<tr>
      <td class="mono small">@${r.offset} ${escapeHtml(r.field)}</td>
      <td class="mono">${r.post_base ? "Post-Base " : "相对 "}${r.rel_index}</td>
      <td class="mono"><strong>${r.abs_index}</strong></td>
      <td class="mono small">#${ins.instr_id} ${escapeHtml(ins.name)}
        <div class="hex small">[${ins.byte_range[0]}, ${ins.byte_range[1]})</div>${entryText}</td>
      <td class="mono">${ins.received_by_tick}/${ins.length}B</td>
      <td>${instrStatusBadge(ins)}</td>
      <td>${evictedText(ins)}</td>
      <td class="hex small">${first ? ins.hex : `同上 #${ins.instr_id}（字节共用一份）`}</td>
    </tr>`;
  }).join("");

  $("prov-result").innerHTML = `
    <table class="prov-table">
      <thead><tr>
        <th>字段（头块内偏移）</th><th>索引</th><th>绝对索引</th>
        <th>创建表项的指令（编码器流字节范围）</th><th>拍末已收</th>
        <th>状态</th><th>淘汰</th><th>指令字节</th>
      </tr></thead>
      <tbody>${rows}</tbody>
    </table>`;
}

// ---- 事件绑定 ----
$("streams-table").querySelector("tbody").addEventListener("click", (e) => {
  const btn = e.target.closest("[data-prov]");
  if (btn) openProvenance(Number(btn.dataset.prov));
});

$("prov-query").onclick = () => queryProvenance();

$("btn-init").onclick = async () => {
  try {
    closeProvPanel();
    refresh(await call("/api/session", {
      max_blocked: Number($("max-blocked").value),
      budget: Number($("budget").value),
    }));
  } catch (e) { alert(e.message); }
};

$("btn-sample").onclick = async () => {
  try {
    closeProvPanel();
    refresh(await call("/api/sample/blocking", {
      max_blocked: Number($("max-blocked").value),
      budget: Number($("budget").value),
    }));
  } catch (e) { alert(e.message); }
};

$("btn-tick").onclick = async () => {
  try {
    const r = await call("/api/tick");
    refresh(r.state);
  } catch (e) { alert(e.message); }
};

$("btn-pause").onclick = async () => {
  try { refresh(await call("/api/encoder/pause")); } catch (e) { alert(e.message); }
};
$("btn-resume").onclick = async () => {
  try { refresh(await call("/api/encoder/resume")); } catch (e) { alert(e.message); }
};

$("btn-budget").onclick = async () => {
  try {
    refresh(await call("/api/budget", { budget: Number($("budget-adjust").value) }));
  } catch (e) { alert(e.message); }
};

$("btn-add-request").onclick = async () => {
  try {
    const r = await call("/api/request", {
      path: $("req-path").value,
      method: $("req-method").value,
      headers: $("req-headers").value,
    });
    refresh(r.state);
  } catch (e) { alert(e.message); }
};

$("btn-decode").onclick = async () => {
  try {
    const url = `/api/decode?kind=${$("decode-kind").value}&hex=${encodeURIComponent($("decode-hex").value)}`;
    const r = await call(url);
    $("decode-out").textContent = JSON.stringify(r, null, 2);
  } catch (e) {
    $("decode-out").textContent = e.message;
  }
};
