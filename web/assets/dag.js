const STATUS_COLORS = {
  BLOCKED: '#64748b',
  READY: '#06b6d4',
  WAITING: '#f59e0b',
  RUNNING: '#3b82f6',
  SUCCEEDED: '#10b981',
  FAILED: '#ef4444',
  CANCELLED: '#6b7280',
};

const NODE_W = 216;
const NODE_H = 88;
const COL_GAP = 84;
const ROW_GAP = 32;
const PAD = 48;
const SVG_NS = 'http://www.w3.org/2000/svg';

function el(tag, attrs = {}, text = null) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    node.setAttribute(k, String(v));
  }
  if (text !== null) node.textContent = text;
  return node;
}

function truncate(str, maxLen) {
  if (!str) return '';
  return str.length > maxLen ? str.slice(0, maxLen - 1) + '…' : str;
}

// Compute left-to-right layered positions using longest-path layering and barycenter ordering.
function layoutDAG(steps) {
  const byName = new Map(steps.map((s) => [s.name, s]));
  const inDegree = new Map();
  const children = new Map();
  for (const s of steps) {
    inDegree.set(s.name, 0);
    children.set(s.name, []);
  }
  for (const s of steps) {
    for (const dep of s.depends_on || []) {
      if (!byName.has(dep)) continue;
      inDegree.set(s.name, inDegree.get(s.name) + 1);
      children.get(dep).push(s.name);
    }
  }

  const layer = new Map();
  const queue = [];
  for (const s of steps) {
    if (inDegree.get(s.name) === 0) {
      layer.set(s.name, 0);
      queue.push(s.name);
    }
  }
  for (let i = 0; i < queue.length; i++) {
    const u = queue[i];
    const uLayer = layer.get(u);
    for (const v of children.get(u)) {
      layer.set(v, Math.max(layer.get(v) || 0, uLayer + 1));
      const rem = inDegree.get(v) - 1;
      inDegree.set(v, rem);
      if (rem === 0) queue.push(v);
    }
  }
  for (const s of steps) {
    if (!layer.has(s.name)) layer.set(s.name, 0);
  }

  const columns = new Map();
  for (const s of steps) {
    const col = layer.get(s.name);
    if (!columns.has(col)) columns.set(col, []);
    columns.get(col).push(s);
  }

  const sortedCols = [...columns.keys()].sort((a, b) => a - b);
  const pos = new Map();
  const rowIndex = new Map();

  for (const col of sortedCols) {
    const list = columns.get(col);
    if (col > 0) {
      list.sort((a, b) => {
        const avg = (step) => {
          const deps = (step.depends_on || []).filter((d) => rowIndex.has(d));
          if (!deps.length) return 0;
          return deps.reduce((acc, d) => acc + rowIndex.get(d), 0) / deps.length;
        };
        const diff = avg(a) - avg(b);
        return diff !== 0 ? diff : a.name.localeCompare(b.name);
      });
    }
    list.forEach((s, idx) => rowIndex.set(s.name, idx));
  }

  let maxRows = 1;
  for (const col of sortedCols) {
    maxRows = Math.max(maxRows, columns.get(col).length);
  }
  const totalH = maxRows * NODE_H + (maxRows - 1) * ROW_GAP;

  for (const col of sortedCols) {
    const list = columns.get(col);
    const colH = list.length * NODE_H + (list.length - 1) * ROW_GAP;
    const offsetY = (totalH - colH) / 2;
    list.forEach((s, idx) => {
      pos.set(s.name, {
        x: PAD + col * (NODE_W + COL_GAP),
        y: PAD + offsetY + idx * (NODE_H + ROW_GAP),
      });
    });
  }

  const width = PAD * 2 + sortedCols.length * NODE_W + Math.max(0, sortedCols.length - 1) * COL_GAP;
  const height = PAD * 2 + totalH;
  return { pos, width, height };
}

export class DAGView {
  constructor(stageEl, { onSelectStep, onRetryStep }) {
    this.stageEl = stageEl;
    this.onSelectStep = onSelectStep;
    this.onRetryStep = onRetryStep;
    this.scale = 1;
    this.tx = 0;
    this.ty = 0;
    this.bounds = { width: 800, height: 400 };
    this.viewport = null;
    this.svg = null;
    this.lastWorkflowId = null;
    this._bindPanZoom();
  }

  _bindPanZoom() {
    let dragging = false;
    let startX = 0;
    let startY = 0;
    let baseTx = 0;
    let baseTy = 0;

    this.stageEl.addEventListener('pointerdown', (e) => {
      if (e.target.closest('.dag-node')) return;
      dragging = true;
      startX = e.clientX;
      startY = e.clientY;
      baseTx = this.tx;
      baseTy = this.ty;
      this.stageEl.classList.add('dragging');
      this.stageEl.setPointerCapture(e.pointerId);
    });
    this.stageEl.addEventListener('pointermove', (e) => {
      if (!dragging) return;
      this.tx = baseTx + (e.clientX - startX);
      this.ty = baseTy + (e.clientY - startY);
      this._applyTransform();
    });
    const endDrag = () => {
      dragging = false;
      this.stageEl.classList.remove('dragging');
    };
    this.stageEl.addEventListener('pointerup', endDrag);
    this.stageEl.addEventListener('pointercancel', endDrag);

    this.stageEl.addEventListener('wheel', (e) => {
      if (!this.viewport) return;
      e.preventDefault();
      const factor = e.deltaY < 0 ? 1.1 : 0.9;
      const rect = this.stageEl.getBoundingClientRect();
      const mx = e.clientX - rect.left;
      const my = e.clientY - rect.top;
      this.zoomAt(factor, mx, my);
    }, { passive: false });
  }

  zoomAt(factor, cx, cy) {
    const next = Math.min(2.2, Math.max(0.35, this.scale * factor));
    const ratio = next / this.scale;
    this.tx = cx - (cx - this.tx) * ratio;
    this.ty = cy - (cy - this.ty) * ratio;
    this.scale = next;
    this._applyTransform();
  }

  zoomBy(factor) {
    const rect = this.stageEl.getBoundingClientRect();
    this.zoomAt(factor, rect.width / 2, rect.height / 2);
  }

  fitToView() {
    if (!this.viewport) return;
    const rect = this.stageEl.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    const sx = (rect.width - 32) / this.bounds.width;
    const sy = (rect.height - 32) / this.bounds.height;
    this.scale = Math.min(1.15, Math.max(0.4, Math.min(sx, sy)));
    this.tx = (rect.width - this.bounds.width * this.scale) / 2;
    this.ty = (rect.height - this.bounds.height * this.scale) / 2;
    this._applyTransform();
  }

  _applyTransform() {
    if (this.viewport) {
      this.viewport.setAttribute('transform', `translate(${this.tx}, ${this.ty}) scale(${this.scale})`);
    }
  }

  render(detail, selectedStepName) {
    if (!detail || !detail.steps || !detail.steps.length) {
      this.stageEl.innerHTML = '<div class="empty-state">该工作流暂无步骤</div>';
      this.viewport = null;
      this.svg = null;
      return;
    }

    const { pos, width, height } = layoutDAG(detail.steps);
    this.bounds = { width, height };
    const isNewWorkflow = this.lastWorkflowId !== detail.workflow_id;
    this.lastWorkflowId = detail.workflow_id;

    const svg = el('svg');
    const defs = el('defs');
    for (const [status, color] of Object.entries(STATUS_COLORS)) {
      const marker = el('marker', {
        id: `arrow-${status}`,
        viewBox: '0 0 10 10',
        refX: 8,
        refY: 5,
        markerWidth: 6,
        markerHeight: 6,
        orient: 'auto',
      });
      marker.appendChild(el('path', { d: 'M 0 1 L 10 5 L 0 9 z', fill: color }));
      defs.appendChild(marker);
    }
    svg.appendChild(defs);

    const vp = el('g');
    const edgesGroup = el('g');
    const nodesGroup = el('g');
    const byName = new Map(detail.steps.map((s) => [s.name, s]));

    for (const step of detail.steps) {
      const dst = pos.get(step.name);
      for (const depName of step.depends_on || []) {
        const src = pos.get(depName);
        const up = byName.get(depName);
        if (!src || !up) continue;
        const x1 = src.x + NODE_W;
        const y1 = src.y + NODE_H / 2;
        const x2 = dst.x;
        const y2 = dst.y + NODE_H / 2;
        const dx = Math.max(36, (x2 - x1) * 0.48);
        const color = STATUS_COLORS[up.status] || '#475569';
        const d = `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2 - 2} ${y2}`;
        edgesGroup.appendChild(el('path', {
          d,
          fill: 'none',
          stroke: color,
          'stroke-width': up.status === 'SUCCEEDED' || up.status === 'FAILED' ? 2.2 : 1.6,
          'stroke-opacity': up.status === 'BLOCKED' || up.status === 'CANCELLED' ? 0.5 : 0.85,
          'marker-end': `url(#arrow-${up.status in STATUS_COLORS ? up.status : 'BLOCKED'})`,
        }));
      }
    }

    const workflowFailed = detail.status === 'FAILED';
    for (const step of detail.steps) {
      const p = pos.get(step.name);
      const color = STATUS_COLORS[step.status] || '#64748b';
      const g = el('g', {
        class: `dag-node st-${step.status}${selectedStepName === step.name ? ' selected' : ''}`,
        transform: `translate(${p.x}, ${p.y})`,
      });

      g.appendChild(el('rect', { class: 'node-bg', width: NODE_W, height: NODE_H, stroke: color }));
      g.appendChild(el('rect', { x: 0, y: 0, width: 6, height: NODE_H, rx: 3, fill: color }));
      g.appendChild(el('text', { x: 16, y: 24, fill: '#f8fafc', 'font-size': 13, 'font-weight': 700 }, truncate(step.name, 19)));

      const typeLabel = step.type ? `${step.type}@v${step.version || 1}` : '';
      g.appendChild(el('text', { x: 16, y: 43, fill: '#94a3b8', 'font-size': 11, 'font-family': 'ui-monospace, monospace' }, truncate(typeLabel, 25)));

      const attemptsText = step.max_attempts ? `attempt ${step.attempt}/${step.max_attempts}` : '';
      g.appendChild(el('text', { x: 16, y: 63, fill: color, 'font-size': 11, 'font-weight': 700 }, step.status));
      if (attemptsText) {
        g.appendChild(el('text', { x: 16, y: 79, fill: '#94a3b8', 'font-size': 10, 'font-family': 'ui-monospace, monospace' }, attemptsText));
      }

      if (step.join_policy === 'ALL_SETTLED') {
        g.appendChild(el('rect', { x: NODE_W - 88, y: 8, width: 78, height: 18, rx: 9, fill: 'rgba(245,158,11,0.18)', stroke: '#f59e0b', 'stroke-width': 1 }));
        g.appendChild(el('text', { x: NODE_W - 49, y: 20, fill: '#fcd34d', 'font-size': 9.5, 'font-weight': 700, 'text-anchor': 'middle' }, 'ALL_SETTLED'));
      }

      if (workflowFailed && step.status === 'FAILED') {
        const btn = el('g', { class: 'dag-retry-btn', transform: `translate(${NODE_W - 64}, ${NODE_H - 30})` });
        btn.appendChild(el('rect', { width: 54, height: 22, rx: 6, fill: '#ef4444' }));
        btn.appendChild(el('text', { x: 27, y: 15, fill: '#ffffff', 'font-size': 11, 'font-weight': 700, 'text-anchor': 'middle' }, '重试'));
        btn.addEventListener('click', (e) => {
          e.stopPropagation();
          this.onRetryStep(step.name);
        });
        g.appendChild(btn);
      }

      g.addEventListener('click', () => this.onSelectStep(step.name));
      nodesGroup.appendChild(g);
    }

    vp.appendChild(edgesGroup);
    vp.appendChild(nodesGroup);
    svg.appendChild(vp);

    this.stageEl.innerHTML = '';
    this.stageEl.appendChild(svg);
    this.svg = svg;
    this.viewport = vp;

    if (isNewWorkflow) {
      this.fitToView();
    } else {
      this._applyTransform();
    }
  }
}
