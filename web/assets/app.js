import { DAGView } from './dag.js';

const TEMPLATES = {
  order: {
    type: 'order.pipeline',
    version: 1,
    priority: 100,
    max_concurrency: 2,
    timeout_ms: 90000,
    result_task_key: 'dispatch',
    input: {
      type_url: 'type.googleapis.com/order.v1.OrderRequest',
      text: 'CghvcmQtMTAwMRIGdXNyLTQyGAE=', // OrderRequest{order_id:"ord-1001", user_id:"usr-42", vip:true}
      encoding: 'base64',
    },
    fallback: {
      type_url: 'type.googleapis.com/order.v1.OrderFallback',
      text: 'CghkZWdyYWRlZBIQd29ya2Zsb3cgdGltZW91dA==', // OrderFallback{status:"degraded", reason:"workflow timeout"}
      encoding: 'base64',
    },
    tasks: [
      { key: 'validate', type: 'order.validate', version: 1, depends_on: [], join_policy: 'ALL_SUCCEEDED', priority: 0, max_attempts: 2 },
      { key: 'inventory', type: 'order.inventory', version: 1, depends_on: ['validate'], join_policy: 'ALL_SUCCEEDED', priority: 20, max_attempts: 3 },
      { key: 'pricing', type: 'order.pricing', version: 2, depends_on: ['validate'], join_policy: 'ALL_SUCCEEDED', priority: 10, max_attempts: 3 },
      { key: 'coupon', type: 'order.coupon', version: 1, depends_on: ['validate'], join_policy: 'ALL_SUCCEEDED', priority: 0, max_attempts: 1 },
      { key: 'aggregate', type: 'order.aggregate', version: 1, depends_on: ['inventory', 'pricing', 'coupon'], join_policy: 'ALL_SETTLED', priority: 0, max_attempts: 2 },
      { key: 'dispatch', type: 'order.dispatch', version: 1, depends_on: ['aggregate'], join_policy: 'ALL_SUCCEEDED', priority: 0, max_attempts: 3 },
    ],
  },
  simple: {
    type: 'demo.simple',
    version: 1,
    priority: 0,
    max_concurrency: 2,
    timeout_ms: 60000,
    result_task_key: 'step_b',
    input: { type_url: 'application/json', text: '{"hello":"workflow"}', encoding: 'utf8' },
    fallback: { type_url: '', text: '', encoding: 'utf8' },
    tasks: [
      { key: 'step_a', type: 'demo.a', version: 1, depends_on: [], join_policy: 'ALL_SUCCEEDED', priority: 0, max_attempts: 2 },
      { key: 'step_b', type: 'demo.b', version: 1, depends_on: ['step_a'], join_policy: 'ALL_SUCCEEDED', priority: 0, max_attempts: 2 },
    ],
  },
  blank: {
    type: 'custom.workflow',
    version: 1,
    priority: 0,
    max_concurrency: 1,
    timeout_ms: 60000,
    result_task_key: '',
    input: { type_url: '', text: '', encoding: 'utf8' },
    fallback: { type_url: '', text: '', encoding: 'utf8' },
    tasks: [
      { key: 'step1', type: 'custom.step', version: 1, depends_on: [], join_policy: 'ALL_SUCCEEDED', priority: 0, max_attempts: 3 },
    ],
  },
};

const state = {
  workflows: [],
  nextCursor: '',
  filterStatus: '',
  filterType: '',
  selectedWorkflowId: '',
  detail: null,
  summary: null,
  selectedStepName: '',
  inspectorTab: 'step',
  autoPoll: true,
  pollTimer: null,
  createMode: 'form',
  jsonDirty: false,
  showRawBase64: false,
};

const $ = (id) => document.getElementById(id);

function escapeHTML(str) {
  return String(str ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;');
}

function toast(msg, kind = 'ok') {
  const el = document.createElement('div');
  el.className = `toast ${kind}`;
  el.textContent = msg;
  $('toast-container').appendChild(el);
  setTimeout(() => el.remove(), 3200);
}

function formatTime(iso) {
  if (!iso) return '-';
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
}

function encodeUTF8ToBase64(text) {
  const bytes = new TextEncoder().encode(text);
  let bin = '';
  for (const b of bytes) bin += String.fromCharCode(b);
  return btoa(bin);
}

function decodeBase64Payload(b64) {
  if (!b64) return { kind: 'empty', text: '<empty>' };
  let bytes;
  try {
    const bin = atob(b64);
    bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  } catch {
    return { kind: 'raw', text: b64 };
  }
  try {
    const decoded = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
    let printable = true;
    for (let i = 0; i < decoded.length; i++) {
      const code = decoded.charCodeAt(i);
      if ((code < 0x20 && code !== 9 && code !== 10 && code !== 13) || code === 0x7f) {
        printable = false;
        break;
      }
    }
    if (printable) {
      try {
        return { kind: 'json', text: JSON.stringify(JSON.parse(decoded), null, 2), bytes: bytes.length };
      } catch {
        return { kind: 'utf8', text: decoded, bytes: bytes.length };
      }
    }
  } catch {
    // Non-UTF-8 binary payload (e.g. Protobuf): fall through to hex preview.
  }
  const hex = [...bytes.slice(0, 64)].map((b) => b.toString(16).padStart(2, '0')).join(' ');
  return { kind: 'binary', text: `<${bytes.length} bytes>\nhex: ${hex}${bytes.length > 64 ? ' …' : ''}`, bytes: bytes.length };
}

async function apiFetch(path, options = {}) {
  const resp = await fetch(path, options);
  if (!resp.ok) {
    const text = (await resp.text()).trim();
    throw new Error(text || `HTTP ${resp.status}`);
  }
  return resp.json();
}

const dagView = new DAGView($('dag-stage'), {
  onSelectStep: (name) => {
    state.selectedStepName = name;
    state.inspectorTab = 'step';
    renderTabs();
    renderDAG();
    renderInspector();
  },
  onRetryStep: (name) => triggerRetry(name, 0),
});

async function loadWorkflows(append = false) {
  const params = new URLSearchParams();
  params.set('limit', '20');
  if (state.filterStatus) params.set('status', state.filterStatus);
  if (state.filterType) params.set('type', state.filterType);
  if (append && state.nextCursor) params.set('cursor', state.nextCursor);

  try {
    const data = await apiFetch(`/v1/workflows?${params.toString()}`);
    const list = data.workflows || [];
    state.workflows = append ? [...state.workflows, ...list] : list;
    state.nextCursor = data.next_cursor || '';
    renderWorkflowList();
    if (!state.selectedWorkflowId && state.workflows.length > 0) {
      selectWorkflow(state.workflows[0].workflow_id);
    }
  } catch (err) {
    $('workflow-list').innerHTML = `<div class="empty-state">加载失败: ${escapeHTML(err.message)}</div>`;
  }
}

async function selectWorkflow(id) {
  if (!id) return;
  state.selectedWorkflowId = id;
  state.selectedStepName = '';
  window.location.hash = `workflow=${encodeURIComponent(id)}`;
  renderWorkflowList();
  await refreshSelectedWorkflow();
}

async function refreshSelectedWorkflow() {
  const id = state.selectedWorkflowId;
  if (!id) return;
  try {
    const detail = await apiFetch(`/v1/workflows/${encodeURIComponent(id)}/detail`);
    if (state.selectedWorkflowId !== id) return;
    let summary = null;
    if (detail.status !== 'RUNNING') {
      summary = await apiFetch(`/v1/workflows/${encodeURIComponent(id)}`);
      if (state.selectedWorkflowId !== id) return;
    }
    state.detail = detail;
    state.summary = summary;
    if (state.selectedStepName && !detail.steps.some((s) => s.name === state.selectedStepName)) {
      state.selectedStepName = '';
    }
    renderTopWorkflowBar();
    renderDAG();
    renderInspector();
    syncWorkflowListItem(detail);
    schedulePoll();
  } catch (err) {
    if (state.selectedWorkflowId !== id) return;
    toast(`查询工作流失败: ${err.message}`, 'err');
    stopPoll();
  }
}

function syncWorkflowListItem(detail) {
  const idx = state.workflows.findIndex((w) => w.workflow_id === detail.workflow_id);
  if (idx >= 0 && state.workflows[idx].status !== detail.status) {
    state.workflows[idx] = { ...state.workflows[idx], status: detail.status, error_message: detail.error_message || '' };
    renderWorkflowList();
  }
}

function stopPoll() {
  if (state.pollTimer) {
    clearTimeout(state.pollTimer);
    state.pollTimer = null;
  }
}

function schedulePoll() {
  stopPoll();
  if (!state.autoPoll || !state.detail || state.detail.status !== 'RUNNING') return;
  state.pollTimer = setTimeout(() => refreshSelectedWorkflow(), 1000);
}

function renderWorkflowList() {
  const container = $('workflow-list');
  if (!state.workflows.length) {
    container.innerHTML = '<div class="empty-state">暂无匹配的工作流</div>';
  } else {
    container.innerHTML = state.workflows.map((wf) => `
      <div class="wf-card${wf.workflow_id === state.selectedWorkflowId ? ' active' : ''}" data-id="${escapeHTML(wf.workflow_id)}">
        <div class="wf-card-top">
          <span class="wf-card-type" title="${escapeHTML(wf.type)}">${escapeHTML(wf.type || '(unnamed)')} v${wf.version}</span>
          <span class="badge st-${escapeHTML(wf.status)}">${escapeHTML(wf.status)}</span>
        </div>
        <div class="wf-card-meta">
          <span>${escapeHTML(wf.workflow_id.slice(0, 12))}…</span>
          <span>${escapeHTML(formatTime(wf.created_at))}</span>
        </div>
      </div>
    `).join('');
    container.querySelectorAll('.wf-card').forEach((card) => {
      card.addEventListener('click', () => selectWorkflow(card.dataset.id));
    });
  }
  $('btn-load-more').hidden = !state.nextCursor;
}

function renderTopWorkflowBar() {
  const bar = $('active-workflow-bar');
  const cancelBtn = $('btn-cancel-wf');
  if (!state.detail) {
    bar.innerHTML = '<span class="muted">从左侧选择一个工作流，或新建工作流</span>';
    cancelBtn.hidden = true;
    return;
  }
  const d = state.detail;
  bar.innerHTML = `
    <span class="wf-id-chip" id="copy-wf-id" title="点击复制完整 Workflow ID">${escapeHTML(d.workflow_id)}</span>
    <strong>${escapeHTML(d.type || '(unnamed)')} v${d.version}</strong>
    <span class="badge st-${escapeHTML(d.status)}">${escapeHTML(d.status)}</span>
    <span class="muted">截止: ${escapeHTML(formatTime(d.deadline_at))}</span>
  `;
  $('copy-wf-id').addEventListener('click', async () => {
    try {
      await navigator.clipboard.writeText(d.workflow_id);
      toast('已复制 Workflow ID');
    } catch {
      toast(d.workflow_id);
    }
  });
  cancelBtn.hidden = d.status !== 'RUNNING';
}

function renderDAG() {
  dagView.render(state.detail, state.selectedStepName);
}

function renderTabs() {
  document.querySelectorAll('.inspector-tabs .tab').forEach((tab) => {
    tab.classList.toggle('active', tab.dataset.tab === state.inspectorTab);
  });
}

function renderPayloadCard(title, env) {
  if (!env || (!env.type_url && !env.payload)) return '';
  const decoded = decodeBase64Payload(env.payload);
  const body = state.showRawBase64 ? (env.payload || '<empty>') : decoded.text;
  return `
    <div class="section-card">
      <div class="section-title">
        <span>${escapeHTML(title)}</span>
        <button class="btn btn-secondary btn-sm" id="btn-toggle-b64" type="button">${state.showRawBase64 ? '解码视图' : '原始 Base64'}</button>
      </div>
      <div class="kv-row"><span class="kv-key">type_url</span><span class="kv-val">${escapeHTML(env.type_url || '-')}</span></div>
      <pre class="code-block">${escapeHTML(body)}</pre>
    </div>
  `;
}

function renderInspector() {
  const body = $('inspector-body');
  if (!state.detail) {
    body.innerHTML = '<div class="empty-state">点击 DAG 中的任意节点查看状态、输出与重试操作</div>';
    return;
  }
  if (state.inspectorTab === 'workflow' || !state.selectedStepName) {
    const d = state.detail;
    const s = state.summary || {};
    body.innerHTML = `
      <div class="kv-list">
        <div class="kv-row"><span class="kv-key">Workflow ID</span><span class="kv-val">${escapeHTML(d.workflow_id)}</span></div>
        <div class="kv-row"><span class="kv-key">Type / Version</span><span class="kv-val">${escapeHTML(d.type)} v${d.version}</span></div>
        <div class="kv-row"><span class="kv-key">Status</span><span class="kv-val"><span class="badge st-${escapeHTML(d.status)}">${escapeHTML(d.status)}</span></span></div>
        <div class="kv-row"><span class="kv-key">Deadline</span><span class="kv-val">${escapeHTML(formatTime(d.deadline_at))}</span></div>
        <div class="kv-row"><span class="kv-key">Steps</span><span class="kv-val">${d.steps.length}</span></div>
      </div>
      ${d.error_message ? `<div class="alert-error">${escapeHTML(d.error_message)}</div>` : ''}
      ${renderPayloadCard('Workflow 终态结果 / Fallback', s.result)}
    `;
    bindPayloadToggle();
    return;
  }

  const step = state.detail.steps.find((st) => st.name === state.selectedStepName);
  if (!step) {
    body.innerHTML = '<div class="empty-state">未找到该步骤</div>';
    return;
  }
  const canRetry = state.detail.status === 'FAILED' && step.status === 'FAILED';
  const depsHtml = step.depends_on && step.depends_on.length
    ? step.depends_on.map((dep) => `<button class="dep-chip" data-dep="${escapeHTML(dep)}" type="button">${escapeHTML(dep)}</button>`).join('')
    : '<span class="muted">无前置依赖（根节点）</span>';

  body.innerHTML = `
    <div class="kv-list">
      <div class="kv-row"><span class="kv-key">步骤名</span><span class="kv-val">${escapeHTML(step.name)}</span></div>
      <div class="kv-row"><span class="kv-key">Task Type</span><span class="kv-val">${escapeHTML(step.type || '-')}</span></div>
      <div class="kv-row"><span class="kv-key">Task Version</span><span class="kv-val">${step.version || '-'}</span></div>
      <div class="kv-row"><span class="kv-key">状态</span><span class="kv-val"><span class="badge st-${escapeHTML(step.status)}">${escapeHTML(step.status)}</span></span></div>
      <div class="kv-row"><span class="kv-key">尝试次数</span><span class="kv-val">${step.attempt} / ${step.max_attempts || '-'}</span></div>
      <div class="kv-row"><span class="kv-key">汇聚策略</span><span class="kv-val">${escapeHTML(step.join_policy)}</span></div>
      <div class="kv-row"><span class="kv-key">状态变更时间</span><span class="kv-val">${escapeHTML(step.state_changed_at || '-')}</span></div>
    </div>
    <div class="section-card">
      <div class="section-title">前置依赖 (depends_on)</div>
      <div class="dep-chips">${depsHtml}</div>
    </div>
    ${step.message ? `<div class="alert-error">${escapeHTML(step.message)}</div>` : ''}
    ${canRetry ? `
      <div class="section-card retry-card">
        <div class="section-title">失败节点原地重试</div>
        <p class="muted hint">将重置此节点为 READY（增加 1 次尝试机会）并恢复被级联取消的下游，已成功节点不重跑。</p>
        <label style="display:flex;flex-direction:column;gap:4px;font-size:11px;color:var(--muted);">
          <span>可选：重置截止时长 timeout_ms（留空则自动沿用或顺延）</span>
          <input type="number" id="retry-timeout-ms" min="0" placeholder="例如 90000" />
        </label>
        <button class="btn btn-danger btn-full" id="btn-retry-step" type="button">重试节点 ${escapeHTML(step.name)}</button>
      </div>
    ` : ''}
    ${renderPayloadCard('步骤输出 (result)', step.result)}
  `;

  body.querySelectorAll('.dep-chip').forEach((chip) => {
    chip.addEventListener('click', () => {
      state.selectedStepName = chip.dataset.dep;
      renderDAG();
      renderInspector();
    });
  });
  const retryBtn = $('btn-retry-step');
  if (retryBtn) {
    retryBtn.addEventListener('click', () => {
      const raw = $('retry-timeout-ms').value.trim();
      const timeoutMS = raw ? Number(raw) : 0;
      if (raw && (!Number.isInteger(timeoutMS) || timeoutMS < 0)) {
        toast('timeout_ms 必须为非负整数', 'err');
        return;
      }
      triggerRetry(step.name, timeoutMS);
    });
  }
  bindPayloadToggle();
}

function bindPayloadToggle() {
  const toggle = $('btn-toggle-b64');
  if (toggle) {
    toggle.addEventListener('click', () => {
      state.showRawBase64 = !state.showRawBase64;
      renderInspector();
    });
  }
}

async function triggerCancel() {
  const id = state.selectedWorkflowId;
  if (!id || !window.confirm(`确认取消工作流 ${id} 及其所有未完成步骤？`)) return;
  try {
    const res = await apiFetch(`/v1/workflows/${encodeURIComponent(id)}/cancel`, { method: 'POST' });
    toast(res.cancelled ? '工作流已取消' : '工作流已处于终态');
    await refreshSelectedWorkflow();
    await loadWorkflows(false);
  } catch (err) {
    toast(`取消失败: ${err.message}`, 'err');
  }
}

async function triggerRetry(stepKey, timeoutMS = 0) {
  const id = state.selectedWorkflowId;
  if (!id) return;
  try {
    const init = { method: 'POST' };
    if (timeoutMS > 0) {
      init.headers = { 'Content-Type': 'application/json' };
      init.body = JSON.stringify({ timeout_ms: timeoutMS });
    }
    await apiFetch(`/v1/workflows/${encodeURIComponent(id)}/steps/${encodeURIComponent(stepKey)}/retry`, init);
    toast(`已触发节点 ${stepKey} 重试，工作流恢复运行`);
    await refreshSelectedWorkflow();
    await loadWorkflows(false);
  } catch (err) {
    toast(`重试失败: ${err.message}`, 'err');
  }
}

// ---------- Create Workflow Modal ----------

function applyTemplate(name) {
  const tpl = TEMPLATES[name] || TEMPLATES.blank;
  $('wf-type').value = tpl.type;
  $('wf-version').value = tpl.version;
  $('wf-priority').value = tpl.priority;
  $('wf-max-concurrency').value = tpl.max_concurrency;
  $('wf-timeout-ms').value = tpl.timeout_ms;
  $('wf-result-task-key').value = tpl.result_task_key;
  $('wf-input-type-url').value = tpl.input.type_url;
  $('wf-input-payload').value = tpl.input.text;
  $('wf-input-encoding').value = tpl.input.encoding;
  $('wf-fallback-type-url').value = tpl.fallback.type_url;
  $('wf-fallback-payload').value = tpl.fallback.text;
  $('wf-fallback-encoding').value = tpl.fallback.encoding;

  const tbody = $('tasks-tbody');
  tbody.innerHTML = '';
  tpl.tasks.forEach((t) => appendTaskRow(t));
  if (state.createMode === 'json') {
    $('create-json-editor').value = JSON.stringify(buildPayloadFromForm(), null, 2);
  }
  state.jsonDirty = false;
  hideCreateError();
}

function appendTaskRow(t = {}) {
  const tr = document.createElement('tr');
  tr.innerHTML = `
    <td><input type="text" class="t-key" value="${escapeHTML(t.key || '')}" placeholder="step_key" /></td>
    <td><input type="text" class="t-type" value="${escapeHTML(t.type || '')}" placeholder="task.type" /></td>
    <td><input type="number" class="t-ver" min="1" value="${t.version || 1}" style="width:64px" /></td>
    <td><input type="text" class="t-deps" value="${escapeHTML((t.depends_on || []).join(', '))}" placeholder="a, b" /></td>
    <td>
      <select class="t-policy">
        <option value="ALL_SUCCEEDED"${t.join_policy !== 'ALL_SETTLED' ? ' selected' : ''}>ALL_SUCCEEDED</option>
        <option value="ALL_SETTLED"${t.join_policy === 'ALL_SETTLED' ? ' selected' : ''}>ALL_SETTLED</option>
      </select>
    </td>
    <td><input type="number" class="t-prio" value="${t.priority || 0}" style="width:68px" /></td>
    <td><input type="number" class="t-attempts" min="1" value="${t.max_attempts || 3}" style="width:68px" /></td>
    <td><button class="btn-icon t-del" type="button" title="删除">✕</button></td>
  `;
  tr.querySelector('.t-del').addEventListener('click', () => tr.remove());
  $('tasks-tbody').appendChild(tr);
}

function buildEnvelope(typeURL, rawPayload, encoding) {
  const tu = typeURL.trim();
  if (!tu && !rawPayload) return undefined;
  const payload = encoding === 'base64' ? rawPayload.trim() : encodeUTF8ToBase64(rawPayload);
  return { type_url: tu, payload };
}

function buildPayloadFromForm() {
  const tasks = [...$('tasks-tbody').querySelectorAll('tr')].map((tr) => {
    const deps = tr.querySelector('.t-deps').value.split(',').map((s) => s.trim()).filter(Boolean);
    const task = {
      key: tr.querySelector('.t-key').value.trim(),
      type: tr.querySelector('.t-type').value.trim(),
      version: Number(tr.querySelector('.t-ver').value) || 1,
      join_policy: tr.querySelector('.t-policy').value,
      priority: Number(tr.querySelector('.t-prio').value) || 0,
      max_attempts: Number(tr.querySelector('.t-attempts').value) || 3,
    };
    if (deps.length) task.depends_on = deps;
    return task;
  });

  const payload = {
    type: $('wf-type').value.trim(),
    version: Number($('wf-version').value) || 0,
    priority: Number($('wf-priority').value) || 0,
    max_concurrency: Number($('wf-max-concurrency').value) || 0,
    timeout_ms: Number($('wf-timeout-ms').value) || 0,
    tasks,
  };
  const resultKey = $('wf-result-task-key').value.trim();
  if (resultKey) payload.result_task_key = resultKey;
  const input = buildEnvelope($('wf-input-type-url').value, $('wf-input-payload').value, $('wf-input-encoding').value);
  if (input) payload.input = input;
  const fallback = buildEnvelope($('wf-fallback-type-url').value, $('wf-fallback-payload').value, $('wf-fallback-encoding').value);
  if (fallback) payload.fallback = fallback;
  return payload;
}

function showCreateError(msg) {
  const el = $('create-error');
  el.textContent = msg;
  el.hidden = false;
}

function hideCreateError() {
  $('create-error').hidden = true;
}

function switchCreateMode(mode) {
  if (mode === state.createMode) return;
  if (mode === 'form' && state.createMode === 'json' && state.jsonDirty) {
    if (!window.confirm('切回表单模式将不会保留手动修改的 JSON，确定切换吗？')) return;
  }
  hideCreateError();
  if (mode === 'json' && state.createMode === 'form') {
    $('create-json-editor').value = JSON.stringify(buildPayloadFromForm(), null, 2);
    state.jsonDirty = false;
  }
  state.createMode = mode;
  $('create-form-panel').hidden = mode !== 'form';
  $('create-json-panel').hidden = mode !== 'json';
  $('btn-mode-form').classList.toggle('active', mode === 'form');
  $('btn-mode-json').classList.toggle('active', mode === 'json');
}

async function submitCreate() {
  hideCreateError();
  let payload;
  if (state.createMode === 'json') {
    try {
      payload = JSON.parse($('create-json-editor').value);
    } catch (err) {
      showCreateError(`JSON 解析失败: ${err.message}`);
      return;
    }
  } else {
    payload = buildPayloadFromForm();
  }
  try {
    const res = await apiFetch('/v1/workflows', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    $('create-modal').hidden = true;
    toast(`已创建工作流 ${res.workflow_id}`);
    await loadWorkflows(false);
    await selectWorkflow(res.workflow_id);
  } catch (err) {
    showCreateError(`提交失败: ${err.message}`);
  }
}

// ---------- Wire Events & Bootstrap ----------

function init() {
  $('btn-refresh').addEventListener('click', () => {
    loadWorkflows(false);
    refreshSelectedWorkflow();
  });
  $('btn-cancel-wf').addEventListener('click', triggerCancel);
  $('auto-poll-checkbox').addEventListener('change', (e) => {
    state.autoPoll = e.target.checked;
    if (state.autoPoll) schedulePoll();
    else stopPoll();
  });

  $('jump-form').addEventListener('submit', (e) => {
    e.preventDefault();
    const id = $('jump-id-input').value.trim();
    if (id) selectWorkflow(id);
  });

  let typeTimer = null;
  $('filter-type-input').addEventListener('input', (e) => {
    clearTimeout(typeTimer);
    typeTimer = setTimeout(() => {
      state.filterType = e.target.value.trim();
      loadWorkflows(false);
    }, 300);
  });

  $('status-filters').querySelectorAll('.chip').forEach((chip) => {
    chip.addEventListener('click', () => {
      $('status-filters').querySelectorAll('.chip').forEach((c) => c.classList.remove('active'));
      chip.classList.add('active');
      state.filterStatus = chip.dataset.status;
      loadWorkflows(false);
    });
  });

  $('btn-load-more').addEventListener('click', () => loadWorkflows(true));
  $('btn-zoom-in').addEventListener('click', () => dagView.zoomBy(1.2));
  $('btn-zoom-out').addEventListener('click', () => dagView.zoomBy(0.8));
  $('btn-zoom-fit').addEventListener('click', () => dagView.fitToView());

  document.querySelectorAll('.inspector-tabs .tab').forEach((tab) => {
    tab.addEventListener('click', () => {
      state.inspectorTab = tab.dataset.tab;
      renderTabs();
      renderInspector();
    });
  });

  $('btn-open-create').addEventListener('click', () => {
    state.jsonDirty = false;
    switchCreateMode('form');
    applyTemplate($('template-select').value);
    $('create-modal').hidden = false;
  });
  $('create-json-editor').addEventListener('input', () => { state.jsonDirty = true; });
  $('btn-close-create').addEventListener('click', () => { $('create-modal').hidden = true; });
  $('btn-cancel-create').addEventListener('click', () => { $('create-modal').hidden = true; });
  $('template-select').addEventListener('change', (e) => applyTemplate(e.target.value));
  $('btn-mode-form').addEventListener('click', () => switchCreateMode('form'));
  $('btn-mode-json').addEventListener('click', () => switchCreateMode('json'));
  $('btn-add-task').addEventListener('click', () => appendTaskRow({ version: 1, max_attempts: 3 }));
  $('btn-submit-create').addEventListener('click', submitCreate);

  const hashMatch = window.location.hash.match(/workflow=([^&]+)/);
  if (hashMatch) {
    try {
      state.selectedWorkflowId = decodeURIComponent(hashMatch[1]);
    } catch {
      state.selectedWorkflowId = '';
    }
  }
  loadWorkflows(false);
  if (state.selectedWorkflowId) {
    refreshSelectedWorkflow();
  }
}

init();
