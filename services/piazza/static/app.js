const SERVICE_ROLES = {
  dogana: 'API Gateway & Auth Facade',
  doge: 'DAG Pipeline & Task Orchestration Engine',
  vaporetto: 'Multi-Cloud Provider Driver & Infrastructure Cache',
  archivio: 'Persistent Application & Pipeline Metadata Store',
  campanile: 'Event Bus, Cron Scheduler & Notification Router',
  arsenale: 'CI Masters (Jenkins/GitHub) & Artifact Poller',
  murano: 'Immutable Image & Helm/Kustomize Manifest Bakery',
  consiglio: 'Role-Based Access Control (RBAC) Authorization',
  vedetta: 'Automated Canary Analysis (Mann-Whitney Judge)',
  ancora: 'Managed Delivery Declarative GitOps Reconciler'
};

let currentApp = '';
let currentView = 'pipelines';
let cachedApps = [];
let cachedPipes = [];
let cachedExecs = [];
let cachedSGs = [];
let cachedAccounts = [];
let selectedSGKey = '';
let selectedStageKey = ''; // execId:stageId
let stageLogsCache = {}; // execId:stageId -> StageLog[]
let stageLogLevelFilter = 'ALL';
let stageLogAutoScroll = true;
let historyRevisions = [];
let historyTargetPipe = null;
let historyDiffMode = 'unified';

function escapeHtml(s) {
  return String(s == null ? '' : s)
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}

/* Theme Switcher (Light <-> Dark Slate) */
function applyTheme(theme) {
  document.documentElement.setAttribute('data-theme', theme);
  localStorage.setItem('gondolier-theme', theme);
  const isDark = theme === 'dark';
  document.getElementById('themeIcon').textContent = isDark ? '☀' : '🌙';
  document.getElementById('themeLabel').textContent = isDark ? 'Light Theme' : 'Dark Theme';
}
function toggleTheme() {
  const cur = document.documentElement.getAttribute('data-theme') || 'light';
  applyTheme(cur === 'light' ? 'dark' : 'light');
}
applyTheme(localStorage.getItem('gondolier-theme') || 'light');

function toast(msg) {
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.style.display = 'block';
  setTimeout(() => el.style.display = 'none', 3200);
}

function getCookie(name) {
  const m = document.cookie.match(new RegExp('(?:^|; )' + name + '=([^;]*)'));
  return m ? decodeURIComponent(m[1]) : '';
}

async function api(path, opts = {}) {
  const method = (opts.method || 'GET').toUpperCase();
  const headers = { 'Content-Type': 'application/json', 'X-GONDOLIER-USER': 'admin', ...(opts.headers || {}) };
  if (['POST', 'PUT', 'PATCH', 'DELETE'].includes(method)) {
    const csrf = getCookie('gondolier_csrf');
    if (csrf) headers['X-CSRF-Token'] = csrf;
  }
  const res = await fetch('/api' + path, { ...opts, headers });
  if (res.status === 204) return null;
  const text = await res.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { data = text; }
  if (!res.ok) throw new Error((data && data.message) || text || res.statusText);
  return data;
}

function statusPill(st) {
  const s = (st || '').toUpperCase();
  if (['SUCCEEDED', 'UP', 'PASS', 'RESOURCEVALID'].includes(s)) return `<span class="status-label st-ok">${s}</span>`;
  if (['RUNNING', 'NOT_STARTED', 'RESOURCEACTUATIONLAUNCHED'].includes(s)) return `<span class="status-label st-run">${s}</span>`;
  if (['PAUSED', 'MARGINAL', 'SKIPPED', 'RESOURCEDELTADETECTED'].includes(s)) return `<span class="status-label st-warn">${s}</span>`;
  if (['TERMINAL', 'FAIL', 'DOWN', 'CANCELED', 'STOPPED'].includes(s)) return `<span class="status-label st-err">${s}</span>`;
  return `<span class="status-label st-dis">${s || 'UNKNOWN'}</span>`;
}

function accountTag(acc) {
  const cls = acc.includes('prod') ? 'prod' : (acc.includes('k8s') || acc.includes('stag') ? 'staging' : '');
  return `<span class="account-tag ${cls}">${acc}</span>`;
}

function switchView(view) {
  currentView = view;
  document.querySelectorAll('main > section').forEach(s => s.classList.add('hidden'));
  document.getElementById('view-' + view).classList.remove('hidden');
  document.querySelectorAll('.nav-item').forEach(b => b.classList.toggle('active', b.dataset.view === view));
  refreshAll();
  if (view === 'templates') refreshTemplatesAndRepos();
  if (view === 'config') {
    loadAuditLog();
    renderAccountsPanel();
  }
}

function onAppChange() {
  currentApp = document.getElementById('appSelector').value;
  selectedSGKey = '';
  refreshAll();
}

function togglePipelineEditor() {
  const p = document.getElementById('pipelineEditorPanel');
  p.classList.toggle('hidden');
  if (!p.classList.contains('hidden') && !document.getElementById('pipelineJson').value) {
    loadTemplate('cd');
  }
}

async function onGlobalSearch(q) {
  const box = document.getElementById('searchResults');
  if (!q.trim()) { box.classList.add('hidden'); return; }
  const res = await api('/search?q=' + encodeURIComponent(q));
  const hits = (res && res[0] && res[0].results) || [];
  if (!hits.length) {
    box.innerHTML = `<div class="search-item muted">No matches for "${escapeHtml(q)}"</div>`;
  } else {
    box.innerHTML = hits.map(h => `
      <div class="search-item" data-onclick="jumpToHit('${escapeHtml(h.application||'')}')">
        <strong>${escapeHtml(h.name)}</strong> <span class="muted">(${escapeHtml(h.type)} · ${escapeHtml(h.account)}/${escapeHtml(h.region)})</span>
      </div>
    `).join('');
  }
  box.classList.remove('hidden');
}
function jumpToHit(app) {
  document.getElementById('searchResults').classList.add('hidden');
  document.getElementById('globalSearchInput').value = '';
  if (app) currentApp = app;
  switchView('clusters');
}

async function refreshAll() {
  try {
    const [svcs, apps, execs, sgs, accounts, evs, notifs] = await Promise.all([
      api('/system/services'), api('/applications'), api('/pipelines'),
      api('/serverGroups'), api('/credentials'), api('/events'), api('/notifications')
    ]);
    cachedApps = apps || [];
    cachedExecs = execs || [];
    cachedSGs = sgs || [];
    cachedAccounts = accounts || [];
    renderAccountsPanel();

    if (!currentApp && cachedApps.length > 0) currentApp = cachedApps[0].name;

    // App selector & metadata
    const sel = document.getElementById('appSelector');
    sel.innerHTML = cachedApps.map(a => `<option value="${a.name}" ${a.name===currentApp?'selected':''}>${a.name}</option>`).join('') || '<option value="">(no apps)</option>';
    const activeAppObj = cachedApps.find(a => a.name === currentApp);
    document.getElementById('appMetaText').textContent = activeAppObj ? `${activeAppObj.email || ''} · ${activeAppObj.description || ''}` : '';

    // Counts & KPIs
    const upSvcs = (svcs || []).filter(s => s.status === 'UP').length;
    document.getElementById('meshSummary').textContent = `Control Plane: ${upSvcs}/${(svcs||[]).length} UP`;
    document.getElementById('cnt-apps').textContent = cachedApps.length;
    document.getElementById('cnt-svcs').textContent = `${upSvcs}/${(svcs||[]).length}`;
    document.getElementById('cnt-events').textContent = (evs || []).length;

    const appSGs = currentApp ? cachedSGs.filter(s => s.application === currentApp) : cachedSGs;
    document.getElementById('cnt-clusters').textContent = appSGs.length;

    document.getElementById('kpi-apps').textContent = cachedApps.length;
    document.getElementById('kpi-execs').textContent = cachedExecs.length;
    document.getElementById('kpi-sgs').textContent = cachedSGs.length;
    document.getElementById('kpi-svcs').textContent = `${upSvcs}/${(svcs||[]).length}`;

    // Services table
    document.getElementById('servicesTable').innerHTML = (svcs || []).map(s => `
      <tr>
        <td><strong>${s.service}</strong></td>
        <td><code>${s.url}</code></td>
        <td>${statusPill(s.status)}</td>
        <td class="muted">${SERVICE_ROLES[s.service] || ''}</td>
      </tr>
    `).join('');

    // Apps table
    document.getElementById('appsTable').innerHTML = cachedApps.map(a => `
      <tr style="cursor:pointer;" data-onclick="currentApp='${escapeHtml(a.name)}'; switchView('pipelines');">
        <td><strong style="color:var(--gdl-primary);">${escapeHtml(a.name)}</strong></td>
        <td>${escapeHtml(a.email || '-')}</td>
        <td>${escapeHtml(a.cloudProviders || '-')}</td>
        <td>${escapeHtml(a.description || '-')}</td>
        <td class="muted">${a.updateTs ? new Date(a.updateTs).toLocaleTimeString() : '-'}</td>
      </tr>
    `).join('') || '<tr><td colspan="5" class="muted">No applications configured.</td></tr>';

    // Pipelines view
    if (currentApp) {
      cachedPipes = await api('/applications/' + encodeURIComponent(currentApp) + '/pipelineConfigs') || [];
      document.getElementById('cnt-pipelines').textContent = cachedPipes.length;
      renderPipelinesView();

      const md = await api('/managed/application/' + encodeURIComponent(currentApp));
      renderDeliveryView(md);
    }

    // Clusters view
    document.getElementById('depAccount').innerHTML = cachedAccounts.map(a => `<option value="${a.name}">${a.name} (${a.cloudProvider})</option>`).join('');
    document.getElementById('accountFilterList').innerHTML = cachedAccounts.map(a => `<div style="margin-bottom:4px;">${accountTag(a.name)} <span class="muted">${a.cloudProvider}</span></div>`).join('');
    renderClustersView();

    // Events
    document.getElementById('eventsPre').textContent = JSON.stringify({
      recentEvents: (evs || []).slice(-10),
      dispatchedNotifications: (notifs || []).slice(-10)
    }, null, 2);

  } catch (e) {
    console.error(e);
  }
}

function renderPipelinesView() {
  const appExecs = cachedExecs.filter(e => e.application === currentApp);
  const html = cachedPipes.map(p => {
    const pExecs = appExecs.filter(e => e.pipelineConfigId === p.id || e.name === p.name).slice(0, 5);
    return `
      <div class="execution-group">
        <div class="execution-group-header">
          <div class="row">
            <strong style="font-size:14px;">${escapeHtml(p.name)}</strong>
            ${p.managedBy === 'git' ? `<span class="status-label st-run" title="Managed by Git (${escapeHtml(p.sourceCommit || '')})">Git Managed</span>` : ''}
            ${p.type === 'templatedPipeline' ? `<span class="status-label st-dis">Template: ${escapeHtml(p.template?.id || '')}@${escapeHtml(p.template?.version || '')}</span>` : ''}
            <span class="muted" style="margin-left:4px;">v${p.version || 1} · ${(p.stages||[]).length} stages</span>
          </div>
          <div class="row">
            <button class="btn btn-default btn-xs" data-onclick="openPipelineHistory('${escapeHtml(p.application)}','${escapeHtml(p.name)}')">📜 History</button>
            <button class="btn btn-default btn-xs" data-onclick="editExistingPipeline('${p.id}')">✎ Configure</button>
            <button class="btn btn-xs" data-onclick="triggerPipeline('${p.application}','${p.name}')">▶ Start Manual Execution</button>
          </div>
        </div>
        ${pExecs.length === 0 ? `<div class="execution-row muted">No executions yet. Click "Start Manual Execution" to run this pipeline.</div>` :
          pExecs.map(e => renderExecutionRow(e)).join('')}
      </div>
    `;
  }).join('');
  document.getElementById('pipelinesContainer').innerHTML = html || '<div class="muted">No pipelines defined for this application.</div>';
}

function stageStatusColor(st) {
  const s = (st.type === 'manualJudgment' && st.status === 'RUNNING') ? 'MANUAL' : (st.status || '').toUpperCase();
  if (s === 'SUCCEEDED') return 'var(--gdl-ok)';
  if (s === 'RUNNING') return 'var(--gdl-run)';
  if (s === 'MANUAL' || s === 'PAUSED' || s === 'SKIPPED') return 'var(--gdl-warn)';
  if (s === 'TERMINAL' || s === 'STOPPED' || s === 'CANCELED') return 'var(--gdl-err)';
  return 'var(--gdl-disabled)';
}

function renderExecutionDAG(e) {
  const stages = e.stages || [];
  if (!stages.length) return '';

  const byRef = {};
  const byId = {};
  stages.forEach(st => {
    byRef[st.refId] = st;
    byId[st.id] = st;
  });

  // Compute topological layer (column) for each stage (supporting parallel branches & synthetic stages).
  const layerMap = {};
  const visiting = {};
  function getLayer(st) {
    if (layerMap[st.refId] !== undefined) return layerMap[st.refId];
    if (visiting[st.refId]) return 0; // cycle guard
    visiting[st.refId] = true;
    let maxParent = -1;
    const reqs = st.requisiteStageRefIds || [];
    for (const r of reqs) {
      if (byRef[r]) maxParent = Math.max(maxParent, getLayer(byRef[r]));
    }
    const parentId = st.parentStageId || (st.context && st.context.parentStageId);
    if (parentId && byId[parentId] && byId[parentId].refId !== st.refId) {
      maxParent = Math.max(maxParent, getLayer(byId[parentId]));
    }
    visiting[st.refId] = false;
    layerMap[st.refId] = maxParent + 1;
    return layerMap[st.refId];
  }
  stages.forEach(st => getLayer(st));

  const cols = {};
  let maxCol = 0;
  stages.forEach(st => {
    const c = layerMap[st.refId] || 0;
    maxCol = Math.max(maxCol, c);
    (cols[c] = cols[c] || []).push(st);
  });

  const nodeW = 166, nodeH = 52, gapX = 48, gapY = 16, padX = 14, padY = 12;
  let maxRows = 1;
  Object.values(cols).forEach(arr => { maxRows = Math.max(maxRows, arr.length); });

  const pos = {};
  for (let c = 0; c <= maxCol; c++) {
    const arr = cols[c] || [];
    const totalH = arr.length * nodeH + Math.max(0, arr.length - 1) * gapY;
    const fullH = maxRows * nodeH + Math.max(0, maxRows - 1) * gapY;
    const offsetY = padY + Math.floor((fullH - totalH) / 2);
    arr.forEach((st, rowIdx) => {
      pos[st.refId] = {
        x: padX + c * (nodeW + gapX),
        y: offsetY + rowIdx * (nodeH + gapY)
      };
    });
  }

  const svgW = padX * 2 + (maxCol + 1) * nodeW + maxCol * gapX;
  const svgH = padY * 2 + maxRows * nodeH + Math.max(0, maxRows - 1) * gapY;
  const markerId = 'gdl-arrow-' + e.id.replace(/[^a-zA-Z0-9_-]/g, '');

  const edges = [];
  stages.forEach(st => {
    const to = pos[st.refId];
    if (!to) return;
    const parents = new Set(st.requisiteStageRefIds || []);
    const parentId = st.parentStageId || (st.context && st.context.parentStageId);
    if (parentId && byId[parentId]) parents.add(byId[parentId].refId);
    parents.forEach(ref => {
      const from = pos[ref];
      if (!from) return;
      const x1 = from.x + nodeW;
      const y1 = from.y + nodeH / 2;
      const x2 = to.x;
      const y2 = to.y + nodeH / 2;
      const mx = (x1 + x2) / 2;
      edges.push(`<path class="gdl-dag-edge" d="M ${x1} ${y1} C ${mx} ${y1}, ${mx} ${y2}, ${x2} ${y2}" marker-end="url(#${markerId})"/>`);
    });
  });

  const nodes = stages.map(st => {
    const p = pos[st.refId];
    const key = `${e.id}:${st.id}`;
    const isSel = selectedStageKey === key;
    const isSynthetic = !!(st.parentStageId || (st.context && (st.context.syntheticStageOwner || st.context.parentStageId)));
    const color = stageStatusColor(st);
    const title = (st.name || st.type || '').slice(0, 22);
    const sub = `${st.type}${isSynthetic ? ' · synthetic' : ''} · ${st.status}`.slice(0, 26);
    return `
      <g class="gdl-dag-node ${isSel ? 'selected' : ''} ${isSynthetic ? 'synthetic' : ''}"
         transform="translate(${p.x},${p.y})" data-onclick="selectStage('${e.id}','${st.id}')">
        <rect class="gdl-dag-box" width="${nodeW}" height="${nodeH}" rx="4" ry="4"/>
        <rect x="0" y="0" width="${nodeW}" height="5" rx="2" fill="${color}"/>
        <text class="gdl-dag-title" x="10" y="24">${escapeHtml(title)}</text>
        <text class="gdl-dag-sub" x="10" y="40">${escapeHtml(sub)}</text>
      </g>
    `;
  }).join('');

  return `
    <div class="gdl-dag-wrap" id="gdl-dag-${e.id}">
      <svg class="gdl-dag-svg" width="${svgW}" height="${svgH}" viewBox="0 0 ${svgW} ${svgH}">
        <defs>
          <marker id="${markerId}" markerWidth="8" markerHeight="6" refX="7" refY="3" orient="auto">
            <polygon points="0 0, 8 3, 0 6" fill="var(--gdl-border-strong)"/>
          </marker>
        </defs>
        ${edges.join('')}
        ${nodes}
      </svg>
    </div>
  `;
}

function renderExecutionRow(e) {
  const dur = e.startTime ? (((e.endTime || Date.now()) - e.startTime) / 1000).toFixed(1) + 's' : '-';
  let activeStage = null;
  (e.stages || []).forEach(st => {
    if (selectedStageKey === `${e.id}:${st.id}`) activeStage = st;
  });

  // Auto-open manual judgment stage if waiting for user input
  if (!activeStage) {
    const waiting = (e.stages || []).find(st => st.type === 'manualJudgment' && st.status === 'RUNNING');
    if (waiting) activeStage = waiting;
  }

  return `
    <div class="execution-row">
      <div class="row" style="justify-content:space-between;">
        <div class="row">
          ${statusPill(e.status)}
          ${e.rolledBack ? `<span class="status-label st-err gdl-rolled-back-badge" title="${escapeHtml(e.rollbackReason || 'Automatic rollback executed')}">↺ ROLLED BACK</span>` : ''}
          <strong>Execution #${e.id.slice(0, 8)}</strong>
          <span class="muted">Triggered by ${escapeHtml(e.trigger?.type || 'manual')} (${escapeHtml(e.trigger?.user || 'admin')}) · Duration: ${dur}</span>
          ${e.rolledBack && e.rollbackReason ? `<span class="muted" style="color:var(--gdl-err); font-size:11px;">(${escapeHtml(e.rollbackReason)})</span>` : ''}
          ${e.resolvedExpectedArtifacts && Object.keys(e.resolvedExpectedArtifacts).length ? `<span class="status-label st-dis">${Object.keys(e.resolvedExpectedArtifacts).length} artifact(s)</span>` : ''}
        </div>
        <div class="row">
          ${e.status === 'RUNNING' ? `
            <button class="btn btn-default btn-xs" data-onclick="pauseExec('${e.id}')">⏸ Pause</button>
            <button class="btn btn-err btn-xs" data-onclick="cancelExec('${e.id}')">✕ Cancel</button>
          ` : ''}
          ${e.status === 'PAUSED' ? `<button class="btn btn-ok btn-xs" data-onclick="resumeExec('${e.id}')">▶ Resume</button>` : ''}
        </div>
      </div>
      ${renderExecutionDAG(e)}
      ${activeStage ? renderStageDrawer(e, activeStage) : ''}
    </div>
  `;
}

function selectStage(execId, stageId) {
  const key = `${execId}:${stageId}`;
  selectedStageKey = (selectedStageKey === key) ? '' : key;
  renderPipelinesView();
  if (selectedStageKey) {
    loadStageLogs(execId, stageId);
  }
}

function renderStageDrawer(e, st) {
  const isJudgment = st.type === 'manualJudgment' && st.status === 'RUNNING';
  const isCutoverWait = (st.type === 'deploy' || st.type === 'createServerGroup') && st.status === 'RUNNING' && st.context && st.context.awaitingCutover;
  const key = `${e.id}:${st.id}`;
  const cached = stageLogsCache[key] || st.logs || [];
  return `
    <div class="stage-drawer" id="gdl-stage-drawer">
      <div class="row" style="justify-content:space-between; margin-bottom:8px;">
        <div><strong>Stage Details: ${escapeHtml(st.name)}</strong> <span class="muted">(${escapeHtml(st.type)} · ref=${escapeHtml(st.refId)}${st.syntheticStageOwner ? ' · synthetic' : ''})</span> ${statusPill(st.status)}</div>
        <div class="row">
          ${isJudgment ? `
            <button class="btn btn-ok btn-xs" data-onclick="judge('${e.id}','${st.id}','continue')">✓ Continue (Approve)</button>
            <button class="btn btn-err btn-xs" data-onclick="judge('${e.id}','${st.id}','stop')">✕ Stop Pipeline</button>
          ` : ''}
          ${isCutoverWait ? `
            <button class="btn btn-ok btn-xs" data-onclick="judge('${e.id}','${st.id}','continue')">✓ Approve Cutover</button>
            <button class="btn btn-err btn-xs" data-onclick="judge('${e.id}','${st.id}','stop')">✕ Reject Cutover</button>
          ` : ''}
          ${st.status === 'TERMINAL' ? `<button class="btn btn-default btn-xs" data-onclick="restartStage('${e.id}','${st.id}')">↻ Restart Stage</button>` : ''}
        </div>
      </div>
      ${st.error ? `<div style="color:var(--gdl-err); font-weight:600; margin-bottom:6px;">Error: ${escapeHtml(st.error)}</div>` : ''}
      ${st.context?.instructions ? `<div style="margin-bottom:6px;"><strong>Instructions:</strong> ${escapeHtml(st.context.instructions)}</div>` : ''}

      <div class="gdl-logs-panel" id="gdl-stage-logs-panel">
        <div class="gdl-logs-toolbar">
          <div class="row">
            <strong style="font-size:11px; text-transform:uppercase; color:var(--gdl-muted);">Stage Logs (Live SSE)</strong>
            <select id="gdlLogLevelFilter" style="width:auto; padding:2px 6px; font-size:11px;" data-onchange="stageLogLevelFilter=this.value; renderStageLogsDOM('${e.id}','${st.id}')">
              <option value="ALL" ${stageLogLevelFilter==='ALL'?'selected':''}>Level: ALL</option>
              <option value="INFO" ${stageLogLevelFilter==='INFO'?'selected':''}>INFO</option>
              <option value="WARN" ${stageLogLevelFilter==='WARN'?'selected':''}>WARN</option>
              <option value="ERROR" ${stageLogLevelFilter==='ERROR'?'selected':''}>ERROR</option>
              <option value="DEBUG" ${stageLogLevelFilter==='DEBUG'?'selected':''}>DEBUG</option>
            </select>
            <label style="display:inline-flex; align-items:center; gap:4px; font-size:11px; cursor:pointer;">
              <input type="checkbox" id="gdlLogAutoScroll" style="width:auto;" ${stageLogAutoScroll?'checked':''} data-onchange="stageLogAutoScroll=this.checked">
              <span>Auto-scroll</span>
            </label>
          </div>
          <button class="btn btn-default btn-xs" data-onclick="loadStageLogs('${e.id}','${st.id}')">↻ Reload Logs</button>
        </div>
        <div class="gdl-log-box" id="gdl-stage-logs">${formatStageLogLines(cached)}</div>
      </div>

      <div class="muted" style="font-size:11px; font-weight:700; margin-top:10px;">STAGE OUTPUTS &amp; CONTEXT</div>
      <pre>${escapeHtml(JSON.stringify({ context: st.context, outputs: st.outputs }, null, 2))}</pre>
    </div>
  `;
}

function formatStageLogLines(logs) {
  const filtered = (logs || []).filter(l => stageLogLevelFilter === 'ALL' || (l.level || 'INFO').toUpperCase() === stageLogLevelFilter);
  if (!filtered.length) return '<div class="muted">No stage log entries matching filter.</div>';
  return filtered.map(l => {
    const ts = l.timestamp ? new Date(l.timestamp).toISOString().slice(11, 23) : '--:--:--';
    const lvl = (l.level || 'INFO').toUpperCase();
    const tid = l.taskId ? `<span class="muted">[${escapeHtml(l.taskId)}]</span> ` : '';
    return `<div class="gdl-log-line"><span class="gdl-log-ts">${ts}</span><span class="gdl-log-lvl gdl-lvl-${lvl}">${lvl}</span><span>${tid}${escapeHtml(l.message)}</span></div>`;
  }).join('');
}

async function loadStageLogs(execId, stageId) {
  const key = `${execId}:${stageId}`;
  try {
    const res = await api(`/pipelines/${encodeURIComponent(execId)}/stages/${encodeURIComponent(stageId)}/logs`);
    if (res && Array.isArray(res.logs)) {
      stageLogsCache[key] = res.logs;
    }
  } catch {
    // Graceful fallback: use logs embedded on the execution stage object if endpoint is unavailable.
    const ex = cachedExecs.find(x => x.id === execId);
    const st = ex && (ex.stages || []).find(s => s.id === stageId);
    stageLogsCache[key] = (st && st.logs) || stageLogsCache[key] || [];
  }
  renderStageLogsDOM(execId, stageId);
}

function renderStageLogsDOM(execId, stageId) {
  const box = document.getElementById('gdl-stage-logs');
  if (!box || selectedStageKey !== `${execId}:${stageId}`) return;
  box.innerHTML = formatStageLogLines(stageLogsCache[`${execId}:${stageId}`] || []);
  if (stageLogAutoScroll) box.scrollTop = box.scrollHeight;
}

function onStageLogSSE(ev) {
  try {
    const d = JSON.parse(ev.data);
    if (!d || !d.executionId || !d.stageId) return;
    const key = `${d.executionId}:${d.stageId}`;
    stageLogsCache[key] = stageLogsCache[key] || [];
    stageLogsCache[key].push({
      timestamp: d.timestamp || Date.now(),
      level: d.level || 'INFO',
      message: d.message || '',
      taskId: d.taskId || ''
    });
    if (stageLogsCache[key].length > 500) {
      stageLogsCache[key] = stageLogsCache[key].slice(-500);
    }
    if (selectedStageKey === key) {
      renderStageLogsDOM(d.executionId, d.stageId);
    }
  } catch {}
}

function renderClustersView() {
  const q = (document.getElementById('clusterFilterText')?.value || '').toLowerCase();
  const list = cachedSGs.filter(sg =>
    (!currentApp || sg.application === currentApp) &&
    (!q || sg.name.toLowerCase().includes(q) || (sg.image || '').toLowerCase().includes(q))
  );

  // Group by Account + Cluster
  const groups = {};
  for (const sg of list) {
    const k = `${sg.account}::${sg.cluster}`;
    (groups[k] = groups[k] || []).push(sg);
  }

  const rollupEl = document.getElementById('clustersRollup');
  const keys = Object.keys(groups).sort();
  if (!keys.length) {
    rollupEl.innerHTML = `<div class="gdl-panel"><div class="gdl-panel-body muted">No Server Groups deployed for application "${escapeHtml(currentApp)}". Use the left rail to deploy one.</div></div>`;
  } else {
    rollupEl.innerHTML = keys.map(k => {
      const sgs = groups[k].sort((a, b) => b.sequence - a.sequence);
      const head = sgs[0];
      return `
        <div class="cluster-Pod">
          <div class="cluster-pod-header">
            <div class="row">${accountTag(escapeHtml(head.account))} <span>Cluster: ${escapeHtml(head.cluster)}</span></div>
            <button class="btn btn-default btn-xs" data-onclick="rollbackCluster('${escapeHtml(head.application)}','${escapeHtml(head.account)}','${escapeHtml(head.region)}','${escapeHtml(head.cluster)}')">↺ Rollback Cluster</button>
          </div>
          ${sgs.map(sg => {
            const sk = `${sg.account}/${sg.region}/${sg.name}`;
            if (!selectedSGKey) selectedSGKey = sk;
            const chiclets = (sg.instances || []).map(i =>
              `<span class="chiclet ${sg.disabled ? 'Disabled' : escapeHtml(i.healthState)}" title="${escapeHtml(i.id)} (${escapeHtml(i.privateIp)}) - ${escapeHtml(i.healthState)}"></span>`
            ).join('');
            return `
              <div class="sg-row ${selectedSGKey===sk?'active':''}" data-onclick="selectSG('${escapeHtml(sk)}')">
                <div>
                  <div><strong>${escapeHtml(sg.name)}</strong> <span class="muted">(${escapeHtml(sg.region)})</span> ${sg.disabled ? statusPill('DISABLED') : statusPill('UP')}</div>
                  <div class="muted" style="font-size:11.5px; margin-top:2px;">Image: <code>${escapeHtml(sg.image || '-')}</code></div>
                  <div class="chiclets">${chiclets || '<span class="muted" style="font-size:11px;">0 instances</span>'}</div>
                </div>
                <div style="text-align:right;">
                  <div style="font-weight:700;">${sg.instanceCounts?.up || 0} / ${sg.capacity?.desired || 0}</div>
                  <div class="muted" style="font-size:11px;">Healthy</div>
                </div>
              </div>
            `;
          }).join('')}
        </div>
      `;
    }).join('');
  }
  renderSGInspector();
}

function selectSG(sk) {
  selectedSGKey = sk;
  renderClustersView();
}

function renderSGInspector() {
  const pane = document.getElementById('sgInspector');
  const sg = cachedSGs.find(s => `${s.account}/${s.region}/${s.name}` === selectedSGKey);
  if (!sg) {
    pane.innerHTML = `<div class="muted" style="margin-top:30px; text-align:center;">Select a Server Group to view details and Server Group Actions.</div>`;
    return;
  }
  pane.innerHTML = `
    <div style="border-bottom:1px solid var(--gdl-border); padding-bottom:10px; margin-bottom:12px;">
      <div class="row" style="justify-content:space-between;">
        <strong style="font-size:14px;">${escapeHtml(sg.name)}</strong>
        ${sg.disabled ? statusPill('DISABLED') : statusPill('UP')}
      </div>
      <div class="muted" style="margin-top:4px;">${accountTag(escapeHtml(sg.account))} · ${escapeHtml(sg.region)} · ${escapeHtml(sg.cloudProvider)}</div>
    </div>

    <div style="font-weight:700; font-size:11px; color:var(--gdl-muted); margin-bottom:6px;">SERVER GROUP ACTIONS</div>
    <div class="row" style="margin-bottom:14px;">
      <button class="btn btn-default btn-xs" data-onclick="sgResize('${escapeHtml(sg.account)}','${escapeHtml(sg.region)}','${escapeHtml(sg.name)}',${(sg.capacity?.desired||1)+1})">Resize +1</button>
      ${(sg.capacity?.desired||0) > 0 ? `<button class="btn btn-default btn-xs" data-onclick="sgResize('${escapeHtml(sg.account)}','${escapeHtml(sg.region)}','${escapeHtml(sg.name)}',${sg.capacity.desired-1})">Resize -1</button>` : ''}
      <button class="btn btn-default btn-xs" data-onclick="sgOp('${sg.disabled?'enableServerGroup':'disableServerGroup'}','${escapeHtml(sg.account)}','${escapeHtml(sg.region)}','${escapeHtml(sg.name)}')">${sg.disabled?'Enable':'Disable'}</button>
      <button class="btn btn-err btn-xs" data-onclick="sgOp('destroyServerGroup','${escapeHtml(sg.account)}','${escapeHtml(sg.region)}','${escapeHtml(sg.name)}')">Destroy</button>
    </div>

    <div style="font-weight:700; font-size:11px; color:var(--gdl-muted); margin-bottom:6px;">CAPACITY &amp; ARTIFACT</div>
    <table style="margin-bottom:14px;">
      <tr><td class="muted">Image</td><td><code>${escapeHtml(sg.image || '-')}</code></td></tr>
      <tr><td class="muted">Desired / Min / Max</td><td><strong>${sg.capacity?.desired}</strong> / ${sg.capacity?.min} / ${sg.capacity?.max}</td></tr>
      <tr><td class="muted">Created</td><td>${new Date(sg.createdTime).toLocaleTimeString()}</td></tr>
    </table>

    <div style="font-weight:700; font-size:11px; color:var(--gdl-muted); margin-bottom:6px;">INSTANCES (${(sg.instances||[]).length})</div>
    <table>
      <thead><tr><th>Instance ID</th><th>Zone</th><th>IP</th><th>State</th></tr></thead>
      <tbody>
        ${(sg.instances || []).map(i => `
          <tr>
            <td><code>${i.id}</code></td>
            <td>${i.zone || '-'}</td>
            <td>${i.privateIp || '-'}</td>
            <td>${statusPill(sg.disabled ? 'DISABLED' : i.healthState)}</td>
          </tr>
        `).join('')}
      </tbody>
    </table>
  `;
}

function renderDeliveryView(md) {
  const el = document.getElementById('deliveryView');
  if (!md || !md.hasManagedConfig) {
    el.innerHTML = `<div class="muted">No Managed Delivery (Ancora) manifest registered for "${currentApp}".</div>`;
    return;
  }
  el.innerHTML = `
    <table>
      <thead><tr><th>Environment</th><th>Resource ID</th><th>Kind</th><th>Status</th><th>Latest Event</th></tr></thead>
      <tbody>
        ${(md.resources || []).map(r => {
          const last = (r.events && r.events.length) ? r.events[r.events.length - 1].message : '-';
          return `<tr>
            <td><strong>${r.environment}</strong></td>
            <td><code>${r.id}</code></td>
            <td>${r.kind}</td>
            <td>${statusPill(r.status)}</td>
            <td class="muted">${last}</td>
          </tr>`;
        }).join('')}
      </tbody>
    </table>
  `;
}

let editorMode = 'visual';
let draftPipe = { name: '', application: '', description: '', triggers: [], notifications: [], stages: [] };
let activeDraftStageIdx = 0;

const NOTIFICATION_EVENTS = [
  'pipeline.starting', 'pipeline.complete', 'pipeline.failed',
  'stage.starting', 'stage.complete', 'stage.failed', 'manualJudgment'
];

function openNewPipelineBuilder() {
  const p = document.getElementById('pipelineEditorPanel');
  p.classList.remove('hidden');
  loadTemplate('cd');
  setEditorMode('visual');
}

function editExistingPipeline(pipeId) {
  const found = cachedPipes.find(p => p.id === pipeId);
  if (!found) return;
  draftPipe = JSON.parse(JSON.stringify(found));
  draftPipe.triggers = draftPipe.triggers || [];
  draftPipe.notifications = draftPipe.notifications || [];
  draftPipe.stages = draftPipe.stages || [];
  activeDraftStageIdx = 0;
  document.getElementById('pipelineJson').value = JSON.stringify(draftPipe, null, 2);
  document.getElementById('pipelineEditorPanel').classList.remove('hidden');
  setEditorMode('visual');
}

function setEditorMode(mode) {
  if (mode === 'json' && editorMode !== 'json') {
    draftPipe.application = currentApp || draftPipe.application || 'gondolier-demo';
    document.getElementById('pipelineJson').value = JSON.stringify(draftPipe, null, 2);
  } else if (mode !== 'json' && editorMode === 'json') {
    try {
      draftPipe = JSON.parse(document.getElementById('pipelineJson').value);
      draftPipe.triggers = draftPipe.triggers || [];
      draftPipe.notifications = draftPipe.notifications || [];
      draftPipe.stages = draftPipe.stages || [];
      activeDraftStageIdx = 0;
    } catch (e) {
      toast('Invalid JSON: ' + e.message);
      return;
    }
  }
  editorMode = mode;
  document.getElementById('visualStageEditor').classList.toggle('hidden', mode !== 'visual');
  document.getElementById('notificationsStageEditor').classList.toggle('hidden', mode !== 'notifications');
  document.getElementById('jsonStageEditor').classList.toggle('hidden', mode !== 'json');
  document.getElementById('tabBtnVisual').className = mode === 'visual' ? 'btn btn-xs' : 'btn btn-default btn-xs';
  document.getElementById('tabBtnNotifications').className = mode === 'notifications' ? 'btn btn-xs' : 'btn btn-default btn-xs';
  document.getElementById('tabBtnJson').className = mode === 'json' ? 'btn btn-xs' : 'btn btn-default btn-xs';
  if (mode === 'visual') renderVisualBuilder();
  if (mode === 'notifications') renderNotificationsEditor();
}

function addPipelineNotification() {
  const t = document.getElementById('gdlNewNotifType').value;
  draftPipe.notifications = draftPipe.notifications || [];
  draftPipe.notifications.push({
    type: t,
    level: 'pipeline',
    address: t === 'email' ? 'ops@example.com' : (t === 'slack' ? '#deployments' : ''),
    chatId: t === 'telegram' ? '' : undefined,
    webhookUrl: (t === 'teams' || t === 'webhook') ? '' : undefined,
    webhookUrlRef: '',
    when: ['pipeline.complete', 'pipeline.failed'],
    message: {}
  });
  renderNotificationsEditor();
}

function removePipelineNotification(idx) {
  draftPipe.notifications.splice(idx, 1);
  renderNotificationsEditor();
}

function toggleNotifWhen(idx, evKey, checked) {
  const n = draftPipe.notifications[idx];
  const cur = new Set(n.when || []);
  if (checked) cur.add(evKey); else cur.delete(evKey);
  n.when = Array.from(cur);
}

function setNotifCustomMsg(idx, evKey, text) {
  const n = draftPipe.notifications[idx];
  n.message = n.message || {};
  if (text.trim()) {
    n.message[evKey] = { text };
  } else {
    delete n.message[evKey];
  }
}

function getNotifCustomMsg(n, evKey) {
  if (!n.message || !n.message[evKey]) return '';
  return typeof n.message[evKey] === 'string' ? n.message[evKey] : (n.message[evKey].text || '');
}

function renderNotificationsEditor() {
  const list = draftPipe.notifications || [];
  const el = document.getElementById('gdlNotificationsList');
  if (!list.length) {
    el.innerHTML = '<div class="muted">No notifications configured for this pipeline. Select a channel above and click "+ Add Notification".</div>';
    return;
  }
  el.innerHTML = list.map((n, i) => {
    const firstEv = (n.when && n.when[0]) || 'pipeline.complete';
    const customText = getNotifCustomMsg(n, firstEv);
    let targetFields = '';
    if (n.type === 'email') {
      targetFields = `<div style="flex:2;"><label class="muted">Recipients (comma-separated)</label><input value="${escapeHtml(n.address||'')}" placeholder="alice@example.com, bob@example.com" data-oninput="draftPipe.notifications[${i}].address=this.value"></div>`;
    } else if (n.type === 'telegram') {
      targetFields = `<div style="flex:2;"><label class="muted">Telegram Chat ID(s)</label><input value="${escapeHtml(n.chatId||n.address||'')}" placeholder="-1001234567890" data-oninput="draftPipe.notifications[${i}].chatId=this.value"></div>`;
    } else {
      targetFields = `
        <div style="flex:2;"><label class="muted">Webhook URL (or Slack #channel)</label><input value="${escapeHtml(n.webhookUrl||n.address||'')}" placeholder="https://hooks.example.com/..." data-oninput="draftPipe.notifications[${i}].webhookUrl=this.value; draftPipe.notifications[${i}].address=this.value"></div>
        <div style="flex:1;"><label class="muted">Secret Ref (optional)</label><input value="${escapeHtml(n.webhookUrlRef||'')}" placeholder="e.g. TEAMS_PROD_HOOK" data-oninput="draftPipe.notifications[${i}].webhookUrlRef=this.value"></div>`;
    }
    const whenChecks = NOTIFICATION_EVENTS.map(evKey => {
      const chk = (n.when || []).includes(evKey) ? 'checked' : '';
      return `<label><input type="checkbox" ${chk} data-onchange="toggleNotifWhen(${i},'${evKey}',this.checked)"><span>${evKey}</span></label>`;
    }).join('');

    return `
      <div class="gdl-notif-card">
        <div class="row" style="justify-content:space-between; margin-bottom:8px;">
          <div class="row">
            <select style="width:auto;" data-onchange="draftPipe.notifications[${i}].type=this.value; renderNotificationsEditor();">
              ${['email','telegram','teams','slack','webhook'].map(ch => `<option value="${ch}" ${n.type===ch?'selected':''}>${ch.toUpperCase()}</option>`).join('')}
            </select>
            <span class="muted" style="font-size:11px;">Notification #${i+1}</span>
          </div>
          <div class="row">
            <button class="btn btn-default btn-xs" data-onclick="sendTestNotification(${i})">✉ Send Test</button>
            <button class="btn btn-err btn-xs" data-onclick="removePipelineNotification(${i})">✕</button>
          </div>
        </div>
        <div class="row" style="margin-bottom:8px;">${targetFields}</div>
        <div class="muted" style="font-size:11px; font-weight:700;">NOTIFY WHEN:</div>
        <div class="gdl-when-grid">${whenChecks}</div>
        <div style="margin-top:8px;">
          <label class="muted" style="font-size:11px;">Custom Message Template for <code>${escapeHtml(firstEv)}</code> (optional, supports <code>{{.App}}</code>, <code>{{.Pipeline}}</code>, <code>{{.Status}}</code>, <code>{{.URL}}</code>, <code>{{.ApproveURL}}</code>)</label>
          <input value="${escapeHtml(customText)}" placeholder="Leave blank for default template" data-oninput="setNotifCustomMsg(${i},'${firstEv}',this.value)">
        </div>
      </div>
    `;
  }).join('');
}

async function sendTestNotification(idx) {
  const n = (draftPipe.notifications || [])[idx];
  if (!n) return;
  try {
    const payload = {
      type: n.type,
      address: n.address || '',
      chatId: n.chatId || '',
      webhookUrl: n.webhookUrl || '',
      webhookUrlRef: n.webhookUrlRef || '',
      application: currentApp || draftPipe.application || 'gondolier-demo',
      pipeline: draftPipe.name || 'test-pipeline',
      event: (n.when && n.when[0]) || 'pipeline.complete'
    };
    const res = await api('/notifications/test', { method: 'POST', body: JSON.stringify(payload) });
    toast(`Test notification (${n.type}): ${res.status || 'SENT'}`);
  } catch (e) {
    toast('Test notification unavailable or failed: ' + e.message);
  }
}

/* Pipeline Revision History & Myers/LCS Line Diff */
async function openPipelineHistory(app, name) {
  historyTargetPipe = { app, name };
  const panel = document.getElementById('gdlHistoryPanel');
  panel.classList.remove('hidden');
  document.getElementById('gdlHistoryTitle').textContent = `Revision History — ${app} / ${name}`;
  document.getElementById('gdlHistoryDiffContainer').innerHTML = '<div style="padding:12px;" class="muted">Loading revisions...</div>';

  try {
    const revs = await api(`/pipelines/${encodeURIComponent(app)}/${encodeURIComponent(name)}/history?limit=30`);
    historyRevisions = Array.isArray(revs) ? revs : [];
  } catch (e) {
    historyRevisions = [];
    document.getElementById('gdlHistoryDiffContainer').innerHTML = `<div style="padding:12px;" class="muted">Revision history endpoint unavailable (${escapeHtml(e.message)}).</div>`;
    return;
  }
  if (!historyRevisions.length) {
    document.getElementById('gdlHistoryDiffContainer').innerHTML = '<div style="padding:12px;" class="muted">No saved revisions found yet. Save the pipeline to record revision history.</div>';
    return;
  }

  const opts = historyRevisions.map((r, idx) => {
    const ts = r.updateTs ? new Date(r.updateTs).toLocaleString() : 'unknown';
    const who = r.lastModifiedBy || 'admin';
    return `<option value="${idx}">v${r.version || (historyRevisions.length - idx)} · ${ts} (${who})</option>`;
  }).join('');
  const selA = document.getElementById('gdlHistRevA');
  const selB = document.getElementById('gdlHistRevB');
  selA.innerHTML = opts;
  selB.innerHTML = opts;
  selA.value = String(Math.min(1, historyRevisions.length - 1));
  selB.value = '0';
  setDiffMode(historyDiffMode);
}

function closePipelineHistory() {
  document.getElementById('gdlHistoryPanel').classList.add('hidden');
}

function setDiffMode(mode) {
  historyDiffMode = mode;
  document.getElementById('gdlDiffUnifiedBtn').className = mode === 'unified' ? 'btn btn-xs' : 'btn btn-default btn-xs';
  document.getElementById('gdlDiffSbsBtn').className = mode === 'sbs' ? 'btn btn-xs' : 'btn btn-default btn-xs';
  renderHistoryDiff();
}

function computeLineDiff(aLines, bLines) {
  const n = aLines.length, m = bLines.length;
  const dp = Array.from({ length: n + 1 }, () => new Uint32Array(m + 1));
  for (let i = n - 1; i >= 0; i--) {
    for (let j = m - 1; j >= 0; j--) {
      dp[i][j] = (aLines[i] === bLines[j]) ? dp[i + 1][j + 1] + 1 : Math.max(dp[i + 1][j], dp[i][j + 1]);
    }
  }
  const ops = [];
  let i = 0, j = 0;
  while (i < n && j < m) {
    if (aLines[i] === bLines[j]) {
      ops.push({ type: 'ctx', lineA: i + 1, lineB: j + 1, text: aLines[i] });
      i++; j++;
    } else if (dp[i + 1][j] >= dp[i][j + 1]) {
      ops.push({ type: 'del', lineA: i + 1, lineB: '', text: aLines[i] });
      i++;
    } else {
      ops.push({ type: 'add', lineA: '', lineB: j + 1, text: bLines[j] });
      j++;
    }
  }
  while (i < n) { ops.push({ type: 'del', lineA: i + 1, lineB: '', text: aLines[i] }); i++; }
  while (j < m) { ops.push({ type: 'add', lineA: '', lineB: j + 1, text: bLines[j] }); j++; }
  return ops;
}

function renderHistoryDiff() {
  const box = document.getElementById('gdlHistoryDiffContainer');
  if (!historyRevisions.length) return;
  const idxA = parseInt(document.getElementById('gdlHistRevA').value, 10) || 0;
  const idxB = parseInt(document.getElementById('gdlHistRevB').value, 10) || 0;
  const revA = historyRevisions[idxA];
  const revB = historyRevisions[idxB];
  const linesA = JSON.stringify(revA, null, 2).split('\n');
  const linesB = JSON.stringify(revB, null, 2).split('\n');
  const ops = computeLineDiff(linesA, linesB);

  if (historyDiffMode === 'sbs') {
    const left = ops.filter(o => o.type !== 'add').map(o =>
      `<div class="gdl-diff-line ${o.type==='del'?'gdl-diff-del':''}"><span class="gdl-diff-num">${o.lineA}</span><span class="gdl-diff-sign">${o.type==='del'?'-':' '}</span><span>${escapeHtml(o.text)}</span></div>`
    ).join('');
    const right = ops.filter(o => o.type !== 'del').map(o =>
      `<div class="gdl-diff-line ${o.type==='add'?'gdl-diff-add':''}"><span class="gdl-diff-num">${o.lineB}</span><span class="gdl-diff-sign">${o.type==='add'?'+':' '}</span><span>${escapeHtml(o.text)}</span></div>`
    ).join('');
    box.innerHTML = `<div class="gdl-diff-sbs"><div>${left}</div><div>${right}</div></div>`;
  } else {
    box.innerHTML = ops.map(o => {
      const cls = o.type === 'add' ? 'gdl-diff-add' : (o.type === 'del' ? 'gdl-diff-del' : '');
      const sign = o.type === 'add' ? '+' : (o.type === 'del' ? '-' : ' ');
      return `<div class="gdl-diff-line ${cls}"><span class="gdl-diff-num">${o.lineA}</span><span class="gdl-diff-num">${o.lineB}</span><span class="gdl-diff-sign">${sign}</span><span>${escapeHtml(o.text)}</span></div>`;
    }).join('');
  }
}

async function restoreSelectedRevision() {
  const idxA = parseInt(document.getElementById('gdlHistRevA').value, 10) || 0;
  const rev = historyRevisions[idxA];
  if (!rev) return;
  try {
    const clone = JSON.parse(JSON.stringify(rev));
    await api('/pipelines', { method: 'POST', body: JSON.stringify(clone) });
    toast(`Restored ${clone.name} from v${rev.version || '?'}`);
    closePipelineHistory();
    refreshAll();
  } catch (e) {
    toast('Restore failed: ' + e.message);
  }
}

function addVisualTrigger() {
  const t = document.getElementById('newTrigType').value;
  const defaults = {
    git: { type: 'git', enabled: true, source: 'github', project: 'acme', slug: (currentApp || 'app'), branch: 'main', events: ['push'], secretRef: '' },
    docker: { type: 'docker', enabled: true, repository: (currentApp || 'app'), tag: 'v[0-9]+\\.[0-9]+\\.[0-9]+' },
    webhook: { type: 'webhook', enabled: true, source: 'ci', payloadConstraints: { branch: 'main' } },
    jenkins: { type: 'jenkins', enabled: true, master: 'gondolier-ci', job: (currentApp || 'app') + '-build' },
    cron: { type: 'cron', enabled: true, cronExpression: '0 */6 * * *' }
  };
  draftPipe.triggers = draftPipe.triggers || [];
  draftPipe.triggers.push(defaults[t]);
  renderVisualBuilder();
}

function addExpectedArtifact() {
  draftPipe.expectedArtifacts = draftPipe.expectedArtifacts || [];
  const idx = draftPipe.expectedArtifacts.length + 1;
  draftPipe.expectedArtifacts.push({
    id: 'artifact-' + idx,
    displayName: 'docker-image-' + idx,
    matchArtifact: { type: 'docker/image', name: (currentApp || 'app'), reference: '' },
    usePriorArtifact: true,
    useDefaultArtifact: false,
    defaultArtifact: { type: 'docker/image', name: (currentApp || 'app'), reference: '' },
    required: true
  });
  renderVisualBuilder();
}

function removeExpectedArtifact(i) {
  draftPipe.expectedArtifacts.splice(i, 1);
  renderVisualBuilder();
}

function removeVisualTrigger(i) {
  draftPipe.triggers.splice(i, 1);
  renderVisualBuilder();
}

function addVisualStage() {
  const type = document.getElementById('newStageType').value;
  draftPipe.stages = draftPipe.stages || [];
  const nextRef = String(draftPipe.stages.length + 1);
  const prevRef = draftPipe.stages.length > 0 ? [draftPipe.stages[draftPipe.stages.length - 1].refId] : [];
  const app = currentApp || 'gondolier-demo';
  const defaultConfigs = {
    bake: { name: 'Bake Image', config: { package: app, baseOs: 'ubuntu-24.04', cloudProviderType: 'docker', region: 'us-east-1' } },
    deploy: { name: 'Deploy Server Group', config: { account: 'local-dev', stack: 'staging', region: 'us-east-1', strategy: 'redblack', desired: 2, image: app + ':latest' } },
    bakeManifest: { name: 'Bake K8s Manifest', config: { templateRenderer: 'HELM3', outputName: app, namespace: 'staging', overrides: { replicas: 2, image: 'gondolier:1.0.0', port: 7107 } } },
    deployManifest: { name: 'Deploy K8s Manifest', config: { account: 'k8s-local', namespace: 'staging', name: app, replicas: 2, image: 'gondolier:1.0.0' } },
    scaleManifest: { name: 'Scale K8s Manifest', config: { account: 'k8s-local', namespace: 'staging', manifestName: 'deployment ' + app, replicas: 4 } },
    trafficSplit: { name: 'Gateway API Traffic Split', config: { account: 'k8s-local', namespace: 'default', routeName: app + '-route', port: 80, backends: [{ serviceName: app + '-stable', weight: 90 }, { serviceName: app + '-canary', weight: 10 }] } },
    undoRolloutManifest: { name: 'Undo Rollout Manifest', config: { account: 'k8s-local', namespace: 'staging', manifestName: 'deployment ' + app } },
    rollbackCluster: { name: 'Rollback Cluster', config: { account: 'local-dev', region: 'us-east-1', cluster: app + '-staging' } },
    manualJudgment: { name: 'Manual Approval', config: { instructions: 'Approve rollout to next environment?', rollbackOnStop: false } },
    vedettaCanary: { name: 'Canary Analysis', config: { passThreshold: 75, marginalThreshold: 50 } },
    checkPreconditions: { name: 'Check Preconditions', config: { preconditions: [{ type: 'expression', context: { expression: "${ trigger.type != '' }" } }] } },
    webhook: { name: 'Webhook Call', config: { method: 'POST', url: 'http://example.local/hook' } },
    wait: { name: 'Wait Timer', config: { waitTime: 5 } }
  };
  const d = defaultConfigs[type] || { name: type, config: {} };
  draftPipe.stages.push({
    refId: nextRef,
    requisiteStageRefIds: prevRef,
    type,
    name: d.name,
    config: d.config
  });
  activeDraftStageIdx = draftPipe.stages.length - 1;
  renderVisualBuilder();
}

function removeVisualStage(idx) {
  const removedRef = draftPipe.stages[idx].refId;
  draftPipe.stages.splice(idx, 1);
  draftPipe.stages.forEach(s => {
    s.requisiteStageRefIds = (s.requisiteStageRefIds || []).filter(r => r !== removedRef);
  });
  activeDraftStageIdx = Math.max(0, Math.min(activeDraftStageIdx, draftPipe.stages.length - 1));
  renderVisualBuilder();
}

function toggleStageDep(stageIdx, depRef, checked) {
  const st = draftPipe.stages[stageIdx];
  const cur = new Set(st.requisiteStageRefIds || []);
  if (checked) cur.add(depRef); else cur.delete(depRef);
  st.requisiteStageRefIds = Array.from(cur);
  renderVisualBuilder();
}

function renderVisualBuilder() {
  document.getElementById('pbName').value = draftPipe.name || '';
  document.getElementById('pbDesc').value = draftPipe.description || '';
  const rbAllEl = document.getElementById('pbRollbackOnFailure');
  if (rbAllEl) rbAllEl.checked = !!draftPipe.rollbackOnFailure;

  // Render triggers
  const trigs = draftPipe.triggers || [];
  document.getElementById('pbTriggersList').innerHTML = trigs.length === 0
    ? '<div class="muted" style="font-size:12px;">No automated triggers configured (manual execution always available).</div>'
    : trigs.map((tr, i) => `
      <div class="row" style="margin-bottom:6px; background:var(--gdl-surface); padding:6px 8px; border:1px solid var(--gdl-border); border-radius:3px;">
        <span class="status-label st-run">${escapeHtml(tr.type)}</span>
        ${tr.type === 'git' ? `
          <select style="width:auto;" data-onchange="draftPipe.triggers[${i}].source=this.value">
            <option value="github" ${tr.source==='github'?'selected':''}>GitHub</option>
            <option value="gitlab" ${tr.source==='gitlab'?'selected':''}>GitLab</option>
            <option value="bitbucket" ${tr.source==='bitbucket'?'selected':''}>Bitbucket</option>
          </select>
          <input value="${escapeHtml(tr.project||'')}" placeholder="Org / Project" style="max-width:120px;" data-oninput="draftPipe.triggers[${i}].project=this.value">
          <input value="${escapeHtml(tr.slug||'')}" placeholder="Repo Slug" style="max-width:130px;" data-oninput="draftPipe.triggers[${i}].slug=this.value">
          <input value="${escapeHtml(tr.branch||'')}" placeholder="Branch regex" style="max-width:120px;" data-oninput="draftPipe.triggers[${i}].branch=this.value">
          <input value="${escapeHtml((tr.events||['push']).join(','))}" placeholder="push,tag,pr" style="max-width:110px;" data-oninput="draftPipe.triggers[${i}].events=this.value.split(',').map(s=>s.trim()).filter(Boolean)">
          <input value="${escapeHtml(tr.secretRef||'')}" placeholder="secretRef env" style="max-width:120px;" data-oninput="draftPipe.triggers[${i}].secretRef=this.value">
        ` : tr.type === 'docker' ? `
          <input value="${escapeHtml(tr.repository||'')}" placeholder="Repository" style="max-width:170px;" data-oninput="draftPipe.triggers[${i}].repository=this.value">
          <input value="${escapeHtml(tr.tag||'')}" placeholder="Tag or Regex" style="max-width:170px;" data-oninput="draftPipe.triggers[${i}].tag=this.value">
        ` : tr.type === 'webhook' ? `
          <input value="${escapeHtml(tr.source||'')}" placeholder="Source (e.g. ci)" style="max-width:150px;" data-oninput="draftPipe.triggers[${i}].source=this.value">
          <input value="${escapeHtml(tr.payloadConstraints?.branch||'')}" placeholder="Branch filter" style="max-width:150px;" data-oninput="draftPipe.triggers[${i}].payloadConstraints={branch:this.value}">
        ` : tr.type === 'cron' ? `
          <input value="${escapeHtml(tr.cronExpression||'')}" placeholder="Cron (e.g. 0 */6 * * *)" style="max-width:200px;" data-oninput="draftPipe.triggers[${i}].cronExpression=this.value">
        ` : `
          <input value="${escapeHtml(tr.master||'')}" placeholder="CI Master" style="max-width:150px;" data-oninput="draftPipe.triggers[${i}].master=this.value">
          <input value="${escapeHtml(tr.job||'')}" placeholder="Job Name" style="max-width:180px;" data-oninput="draftPipe.triggers[${i}].job=this.value">
        `}
        <button class="btn btn-err btn-xs" data-onclick="removeVisualTrigger(${i})">✕</button>
      </div>
    `).join('');

  // Render expected artifacts
  const eas = draftPipe.expectedArtifacts || [];
  const eaEl = document.getElementById('pbExpectedArtifactsList');
  if (eaEl) {
    eaEl.innerHTML = eas.length === 0
      ? '<div class="muted" style="font-size:12px;">No expected artifacts declared.</div>'
      : eas.map((ea, i) => {
          ea.matchArtifact = ea.matchArtifact || {};
          ea.defaultArtifact = ea.defaultArtifact || {};
          return `
            <div class="row" style="margin-bottom:6px; background:var(--gdl-surface); padding:6px 8px; border:1px solid var(--gdl-border); border-radius:3px;">
              <input value="${escapeHtml(ea.id||'')}" placeholder="ID" style="max-width:110px;" data-oninput="draftPipe.expectedArtifacts[${i}].id=this.value">
              <select style="width:auto;" data-onchange="draftPipe.expectedArtifacts[${i}].matchArtifact.type=this.value">
                <option value="docker/image" ${ea.matchArtifact.type==='docker/image'?'selected':''}>docker/image</option>
                <option value="git/repo" ${ea.matchArtifact.type==='git/repo'?'selected':''}>git/repo</option>
                <option value="helm/chart" ${ea.matchArtifact.type==='helm/chart'?'selected':''}>helm/chart</option>
              </select>
              <input value="${escapeHtml(ea.matchArtifact.name||'')}" placeholder="Match name regex" style="max-width:160px;" data-oninput="draftPipe.expectedArtifacts[${i}].matchArtifact.name=this.value">
              <input value="${escapeHtml(ea.defaultArtifact.reference||'')}" placeholder="Default ref (optional)" style="max-width:160px;" data-oninput="draftPipe.expectedArtifacts[${i}].defaultArtifact.reference=this.value; draftPipe.expectedArtifacts[${i}].useDefaultArtifact=!!this.value;">
              <label style="display:inline-flex; align-items:center; gap:4px; font-size:11px;"><input type="checkbox" style="width:auto;" ${ea.required?'checked':''} data-onchange="draftPipe.expectedArtifacts[${i}].required=this.checked">Req</label>
              <label style="display:inline-flex; align-items:center; gap:4px; font-size:11px;"><input type="checkbox" style="width:auto;" ${ea.usePriorArtifact?'checked':''} data-onchange="draftPipe.expectedArtifacts[${i}].usePriorArtifact=this.checked">Prior</label>
              <button class="btn btn-err btn-xs" data-onclick="removeExpectedArtifact(${i})">✕</button>
            </div>`;
        }).join('');
  }

  // Render visual DAG stage cards
  const stages = draftPipe.stages || [];
  document.getElementById('pbStagesFlow').innerHTML = stages.length === 0
    ? '<div class="muted">No stages yet. Click "+ Add Stage" to build your pipeline.</div>'
    : stages.map((st, idx) => `
      <div data-onclick="activeDraftStageIdx=${idx}; renderVisualBuilder();" style="cursor:pointer; padding:8px 12px; border-radius:3px; border:2px solid ${idx===activeDraftStageIdx?'var(--gdl-accent)':'var(--gdl-border)'}; background:var(--gdl-surface);">
        <div style="font-weight:700; font-size:12px;">[${st.refId}] ${st.name || st.type}</div>
        <div class="muted" style="font-size:11px;">${st.type}${st.requisiteStageRefIds?.length ? ' · after: ' + st.requisiteStageRefIds.join(',') : ' · root'}</div>
      </div>
    `).join('<span class="muted" style="font-weight:700;">→</span>');

  // Render selected stage form
  const formEl = document.getElementById('pbStageForm');
  if (!stages.length || !stages[activeDraftStageIdx]) {
    formEl.innerHTML = '<div class="muted">Add or select a stage above to edit its parameters.</div>';
    return;
  }
  const st = stages[activeDraftStageIdx];
  st.config = st.config || {};
  const c = st.config;

  const otherStages = stages.filter((_, i) => i !== activeDraftStageIdx);
  const depsHtml = otherStages.length === 0
    ? '<span class="muted">None (runs first)</span>'
    : otherStages.map(o => {
        const chk = (st.requisiteStageRefIds || []).includes(o.refId) ? 'checked' : '';
        return `<label style="display:inline-flex; align-items:center; gap:4px; margin-right:10px; cursor:pointer;">
          <input type="checkbox" style="width:auto;" ${chk} data-onchange="toggleStageDep(${activeDraftStageIdx}, '${o.refId}', this.checked)">
          <span>[${o.refId}] ${o.name}</span>
        </label>`;
      }).join('');

  let typeFields = '';
  if (st.type === 'bake') {
    typeFields = `
      <div class="row">
        <div style="flex:1;"><label class="muted">Package</label><input value="${c.package||''}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.package=this.value"></div>
        <div style="flex:1;"><label class="muted">Base OS</label><input value="${c.baseOs||'ubuntu-24.04'}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.baseOs=this.value"></div>
        <div style="flex:1;"><label class="muted">Region</label><input value="${c.region||'us-east-1'}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.region=this.value"></div>
      </div>`;
  } else if (st.type === 'deploy') {
    const accOpts = cachedAccounts.map(a => `<option value="${a.name}" ${c.account===a.name?'selected':''}>${a.name}</option>`).join('');
    c.rollback = c.rollback || {};
    const strat = c.strategy || 'redblack';
    const stratOpts = strat === 'bluegreen' ? `
      <div class="row" style="margin-top:8px;">
        <div style="width:150px;"><label class="muted">Cutover Delay (s)</label><input type="number" value="${c.delayBeforeCutoverSec||0}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.delayBeforeCutoverSec=parseInt(this.value,10)||0"></div>
        <div style="width:150px;"><label class="muted">Cleanup Delay (s)</label><input type="number" value="${c.delayBeforeCleanupSec||0}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.delayBeforeCleanupSec=parseInt(this.value,10)||0"></div>
        <label style="display:inline-flex; align-items:center; gap:6px; font-size:12px; margin-top:16px;"><input type="checkbox" style="width:auto;" ${c.manualCutover?'checked':''} data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.manualCutover=this.checked">Manual Cutover Gate</label>
      </div>` : strat === 'rollingredblack' ? `
      <div class="row" style="margin-top:8px;">
        <div style="flex:1;"><label class="muted">Target Percentages (CSV)</label><input value="${(c.targetPercentages||[25,50,100]).join(',')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.targetPercentages=this.value.split(',').map(n=>parseInt(n.trim(),10)).filter(n=>n>0)"></div>
        <div style="width:140px;"><label class="muted">Max Remaining</label><input type="number" value="${c.maxRemainingAsgs||2}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.maxRemainingAsgs=parseInt(this.value,10)||2"></div>
        <label style="display:inline-flex; align-items:center; gap:6px; font-size:12px; margin-top:16px;"><input type="checkbox" style="width:auto;" ${c.scaleDown?'checked':''} data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.scaleDown=this.checked">Scale Down Old</label>
      </div>` : strat === 'redblack' ? `
      <div class="row" style="margin-top:8px;">
        <div style="width:140px;"><label class="muted">Max Remaining</label><input type="number" value="${c.maxRemainingAsgs||2}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.maxRemainingAsgs=parseInt(this.value,10)||2"></div>
        <div style="width:160px;"><label class="muted">Disable Delay (s)</label><input type="number" value="${c.delayBeforeDisableSec||0}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.delayBeforeDisableSec=parseInt(this.value,10)||0"></div>
        <label style="display:inline-flex; align-items:center; gap:6px; font-size:12px; margin-top:16px;"><input type="checkbox" style="width:auto;" ${c.scaleDown?'checked':''} data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.scaleDown=this.checked">Scale Down Old</label>
      </div>` : '';
    typeFields = `
      <div class="row">
        <div style="flex:1;"><label class="muted">Account</label><select data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.account=this.value">${accOpts}</select></div>
        <div style="flex:1;"><label class="muted">Stack</label><input value="${escapeHtml(c.stack||'staging')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.stack=this.value"></div>
        <div style="flex:1;"><label class="muted">Strategy</label>
          <select id="gdlDeployStrategySelect" data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.strategy=this.value; renderVisualBuilder();">
            <option value="redblack" ${strat==='redblack'?'selected':''}>Red/Black</option>
            <option value="bluegreen" ${strat==='bluegreen'?'selected':''}>Blue/Green</option>
            <option value="highlander" ${strat==='highlander'?'selected':''}>Highlander</option>
            <option value="rollingredblack" ${strat==='rollingredblack'?'selected':''}>Rolling Red/Black</option>
            <option value="none" ${strat==='none'?'selected':''}>None</option>
          </select>
        </div>
        <div style="width:90px;"><label class="muted">Desired</label><input type="number" value="${c.desired||2}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.desired=parseInt(this.value,10)||1"></div>
      </div>
      ${stratOpts}
      <div class="row" style="margin-top:8px;">
        <label style="display:inline-flex; align-items:center; gap:6px; font-size:12px;"><input type="checkbox" style="width:auto;" ${c.rollback.onFailure?'checked':''} data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.rollback.onFailure=this.checked">Auto-Rollback on Failure</label>
        <label style="display:inline-flex; align-items:center; gap:6px; font-size:12px;"><input type="checkbox" style="width:auto;" ${c.rollback.onCanaryFailure?'checked':''} data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.rollback.onCanaryFailure=this.checked">Auto-Rollback on Canary Failure</label>
      </div>
      <div style="margin-top:8px;">
        <div class="row" style="justify-content:space-between;">
          <label class="muted">Image / Artifact (supports pipeline expressions)</label>
          <div class="row">
            <button class="btn btn-default btn-xs" data-onclick="draftPipe.stages[${activeDraftStageIdx}].config.image=&quot;\${ #stage('Bake Image')['outputs']['imageName'] }&quot;; renderVisualBuilder();">Use Baked Image</button>
            <button class="btn btn-default btn-xs" data-onclick="draftPipe.stages[${activeDraftStageIdx}].config.image=&quot;\${ trigger.reference }&quot;; renderVisualBuilder();">Use Docker Trigger</button>
          </div>
        </div>
        <input value="${(c.image||'').replace(/"/g,'&quot;')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.image=this.value">
      </div>`;
  } else if (st.type === 'bakeManifest') {
    c.overrides = c.overrides || {};
    typeFields = `
      <div class="row">
        <div style="flex:1;"><label class="muted">Renderer</label>
          <select data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.templateRenderer=this.value">
            <option value="HELM3" ${c.templateRenderer==='HELM3'?'selected':''}>HELM3</option>
            <option value="KUSTOMIZE" ${c.templateRenderer==='KUSTOMIZE'?'selected':''}>KUSTOMIZE</option>
          </select>
        </div>
        <div style="flex:1;"><label class="muted">Output Name</label><input value="${escapeHtml(c.outputName||'app')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.outputName=this.value"></div>
        <div style="flex:1;"><label class="muted">Namespace</label><input value="${escapeHtml(c.namespace||'staging')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.namespace=this.value"></div>
        <div style="width:90px;"><label class="muted">Replicas</label><input type="number" value="${c.overrides.replicas||2}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.overrides.replicas=parseInt(this.value,10)||1"></div>
        <div style="flex:1;"><label class="muted">Expected Artifact ID</label><input value="${escapeHtml(c.expectedArtifactId||'')}" placeholder="optional" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.expectedArtifactId=this.value"></div>
      </div>`;
  } else if (st.type === 'deployManifest') {
    c.trafficManagement = c.trafficManagement || {};
    c.rollback = c.rollback || {};
    const tm = c.trafficManagement;
    typeFields = `
      <div class="row">
        <div style="flex:1;"><label class="muted">K8s Account</label><input value="${escapeHtml(c.account||'k8s-local')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.account=this.value"></div>
        <div style="flex:1;"><label class="muted">Namespace</label><input value="${escapeHtml(c.namespace||'staging')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.namespace=this.value"></div>
        <div style="flex:1;"><label class="muted">Expected Artifact ID</label><input value="${escapeHtml(c.expectedArtifactId||'')}" placeholder="optional" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.expectedArtifactId=this.value"></div>
      </div>
      <div style="margin-top:8px;">
        <div class="row" style="justify-content:space-between;">
          <label class="muted">Manifest Artifact expression (or leave empty for direct image)</label>
          <button class="btn btn-default btn-xs" data-onclick="draftPipe.stages[${activeDraftStageIdx}].config.manifestArtifact=&quot;\${ #stage('Bake Helm Manifest')['outputs']['artifact'] }&quot;; renderVisualBuilder();">Bind Bake Stage</button>
        </div>
        <input value="${(c.manifestArtifact||'').replace(/"/g,'&quot;')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.manifestArtifact=this.value">
      </div>
      <div style="margin-top:8px; padding:8px; border:1px solid var(--gdl-border); border-radius:3px;">
        <div class="row" style="justify-content:space-between;">
          <label style="display:inline-flex; align-items:center; gap:6px; font-size:12px; font-weight:600;"><input type="checkbox" id="gdlTrafficMgmtToggle" style="width:auto;" ${tm.enabled?'checked':''} data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.trafficManagement.enabled=this.checked; renderVisualBuilder();">Kubernetes Traffic Management (Service Selector Cutover)</label>
        </div>
        ${tm.enabled ? `
          <div class="row" style="margin-top:6px;">
            <div style="flex:2;"><label class="muted">Services (CSV)</label><input value="${escapeHtml((tm.services||[]).join(','))}" placeholder="service app-svc" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.trafficManagement.services=this.value.split(',').map(s=>s.trim()).filter(Boolean)"></div>
            <div style="flex:1;"><label class="muted">Strategy</label>
              <select data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.trafficManagement.strategy=this.value">
                <option value="redblack" ${tm.strategy==='redblack'?'selected':''}>Red/Black</option>
                <option value="bluegreen" ${tm.strategy==='bluegreen'?'selected':''}>Blue/Green</option>
                <option value="highlander" ${tm.strategy==='highlander'?'selected':''}>Highlander</option>
                <option value="none" ${tm.strategy==='none'?'selected':''}>None</option>
              </select>
            </div>
            <label style="display:inline-flex; align-items:center; gap:6px; font-size:12px; margin-top:16px;"><input type="checkbox" style="width:auto;" ${tm.scaleDown?'checked':''} data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.trafficManagement.scaleDown=this.checked">Scale Down Old</label>
          </div>` : ''}
      </div>
      <div class="row" style="margin-top:8px;">
        <label style="display:inline-flex; align-items:center; gap:6px; font-size:12px;"><input type="checkbox" style="width:auto;" ${c.rollback.onFailure?'checked':''} data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.rollback.onFailure=this.checked">Auto-Rollback on Failure</label>
        <label style="display:inline-flex; align-items:center; gap:6px; font-size:12px;"><input type="checkbox" style="width:auto;" ${c.rollback.onCanaryFailure?'checked':''} data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.rollback.onCanaryFailure=this.checked">Auto-Rollback on Canary Failure</label>
      </div>`;
  } else if (st.type === 'undoRolloutManifest') {
    typeFields = `
      <div class="row">
        <div style="flex:1;"><label class="muted">K8s Account</label><input value="${escapeHtml(c.account||'k8s-local')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.account=this.value"></div>
        <div style="flex:1;"><label class="muted">Namespace</label><input value="${escapeHtml(c.namespace||'staging')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.namespace=this.value"></div>
        <div style="flex:1;"><label class="muted">Manifest Name</label><input value="${escapeHtml(c.manifestName||'')}" placeholder="deployment app" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.manifestName=this.value"></div>
      </div>`;
  } else if (st.type === 'rollbackCluster') {
    typeFields = `
      <div class="row">
        <div style="flex:1;"><label class="muted">Account</label><input value="${escapeHtml(c.account||'local-dev')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.account=this.value"></div>
        <div style="flex:1;"><label class="muted">Region</label><input value="${escapeHtml(c.region||'us-east-1')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.region=this.value"></div>
        <div style="flex:1;"><label class="muted">Cluster</label><input value="${escapeHtml(c.cluster||'')}" placeholder="app-staging" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.cluster=this.value"></div>
      </div>`;
  } else if (st.type === 'scaleManifest') {
    typeFields = `
      <div class="row">
        <div style="flex:1;"><label class="muted">K8s Account</label><input value="${escapeHtml(c.account||'k8s-local')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.account=this.value"></div>
        <div style="flex:1;"><label class="muted">Namespace</label><input value="${escapeHtml(c.namespace||'staging')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.namespace=this.value"></div>
        <div style="flex:1;"><label class="muted">Manifest Name</label><input value="${escapeHtml(c.manifestName||'deployment app')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.manifestName=this.value"></div>
        <div style="width:90px;"><label class="muted">Replicas</label><input type="number" value="${c.replicas||3}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.replicas=parseInt(this.value,10)||1"></div>
      </div>`;
  } else if (st.type === 'manualJudgment') {
    typeFields = `
      <div><label class="muted">Approval Instructions</label><input value="${(c.instructions||'').replace(/"/g,'&quot;')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.instructions=this.value"></div>
      <div style="margin-top:6px;"><label style="display:inline-flex; align-items:center; gap:6px; font-size:12px;"><input type="checkbox" style="width:auto;" ${c.rollbackOnStop?'checked':''} data-onchange="draftPipe.stages[${activeDraftStageIdx}].config.rollbackOnStop=this.checked">Trigger Automatic Rollback if Stopped</label></div>`;
  } else if (st.type === 'vedettaCanary') {
    typeFields = `
      <div class="row">
        <div style="flex:1;"><label class="muted">Canary Config ID (optional)</label><input value="${c.canaryConfigId||''}" placeholder="Leave blank for default ACA" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.canaryConfigId=this.value"></div>
        <div style="width:120px;"><label class="muted">Pass Score</label><input type="number" value="${c.passThreshold||75}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.passThreshold=parseFloat(this.value)||75"></div>
        <div style="width:120px;"><label class="muted">Marginal Score</label><input type="number" value="${c.marginalThreshold||50}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.marginalThreshold=parseFloat(this.value)||50"></div>
      </div>`;
  } else if (st.type === 'webhook') {
    typeFields = `
      <div class="row">
        <div style="width:110px;"><label class="muted">Method</label><input value="${c.method||'POST'}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.method=this.value"></div>
        <div style="flex:1;"><label class="muted">Target URL</label><input value="${c.url||''}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.url=this.value"></div>
      </div>`;
  } else if (st.type === 'wait') {
    typeFields = `<div style="max-width:160px;"><label class="muted">Wait Seconds</label><input type="number" value="${c.waitTime||5}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].config.waitTime=parseFloat(this.value)||1"></div>`;
  } else {
    typeFields = `<div class="muted">Switch to "Edit as JSON" for advanced stage fields.</div>`;
  }

  formEl.innerHTML = `
    <div class="row" style="justify-content:space-between; margin-bottom:10px;">
      <strong>Stage [${st.refId}] Configuration (${st.type})</strong>
      <button class="btn btn-err btn-xs" data-onclick="removeVisualStage(${activeDraftStageIdx})">🗑 Delete Stage</button>
    </div>
    <div class="row" style="margin-bottom:10px;">
      <div style="flex:2;"><label class="muted">Stage Name</label><input value="${(st.name||'').replace(/"/g,'&quot;')}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].name=this.value; renderVisualBuilder();"></div>
      <div style="width:100px;"><label class="muted">Ref ID</label><input value="${st.refId}" data-oninput="draftPipe.stages[${activeDraftStageIdx}].refId=this.value; renderVisualBuilder();"></div>
      <div style="flex:2;"><label class="muted">Conditional pipeline expressions (optional)</label><input value="${(st.stageEnabled?.expression||'').replace(/"/g,'&quot;')}" placeholder="e.g. \${ parameters.env == 'prod' }" data-oninput="draftPipe.stages[${activeDraftStageIdx}].stageEnabled = this.value ? {type:'expression',expression:this.value} : undefined"></div>
    </div>
    <div style="margin-bottom:10px;">
      <div class="muted" style="margin-bottom:4px;">Depends On Stages (requisiteStageRefIds):</div>
      <div>${depsHtml}</div>
    </div>
    ${typeFields}
  `;
}

function loadTemplate(kind) {
  const app = currentApp || 'gondolier-demo';
  const templates = {
    cd: {
      name: 'Bake, Deploy & Canary',
      application: app,
      description: 'Bake immutable image, deploy Red/Black to staging, and run Vedetta canary analysis.',
      triggers: [],
      stages: [
        { refId: '1', requisiteStageRefIds: [], type: 'bake', name: 'Bake Image', config: { package: app, baseOs: 'ubuntu-24.04', region: 'us-east-1' } },
        { refId: '2', requisiteStageRefIds: ['1'], type: 'deploy', name: 'Deploy Staging (Red/Black)', config: { stack: 'staging', account: 'local-dev', region: 'us-east-1', strategy: 'redblack', desired: 2, image: "${ #stage('Bake Image')['outputs']['imageName'] }" } },
        { refId: '3', requisiteStageRefIds: ['2'], type: 'vedettaCanary', name: 'Canary Analysis', config: { passThreshold: 75, marginalThreshold: 50 } }
      ]
    },
    approval: {
      name: 'Promote to Production',
      application: app,
      description: 'Wait for manual approval before rolling out to production.',
      triggers: [],
      stages: [
        { refId: '1', requisiteStageRefIds: [], type: 'manualJudgment', name: 'Approve Prod Release', config: { instructions: 'Verify staging metrics before continuing to production.' } },
        { refId: '2', requisiteStageRefIds: ['1'], type: 'deploy', name: 'Deploy Prod', config: { stack: 'prod', account: 'local-dev', region: 'us-east-1', strategy: 'redblack', desired: 3, image: 'gondolier/' + app + ':v2.0.0' } }
      ]
    },
    k8s: {
      name: 'Bake & Deploy K8s Manifest',
      application: app,
      description: 'Render Helm v3 manifest in Murano and apply directly to Kubernetes.',
      triggers: [],
      stages: [
        { refId: '1', requisiteStageRefIds: [], type: 'bakeManifest', name: 'Bake Helm Manifest', config: { templateRenderer: 'HELM3', outputName: app, namespace: 'staging', overrides: { replicas: 2, image: 'gondolier:1.0.0', port: 7107 } } },
        { refId: '2', requisiteStageRefIds: ['1'], type: 'deployManifest', name: 'Deploy to K8s', config: { account: 'k8s-local', namespace: 'staging', manifestArtifact: "${ #stage('Bake Helm Manifest')['outputs']['artifact'] }" } }
      ]
    }
  };
  draftPipe = JSON.parse(JSON.stringify(templates[kind]));
  activeDraftStageIdx = 0;
  document.getElementById('pipelineJson').value = JSON.stringify(draftPipe, null, 2);
  if (editorMode === 'visual') renderVisualBuilder();
}

async function savePipeline() {
  try {
    let obj;
    if (editorMode !== 'json') {
      draftPipe.application = currentApp || draftPipe.application || 'gondolier-demo';
      obj = draftPipe;
    } else {
      obj = JSON.parse(document.getElementById('pipelineJson').value);
    }
    if (!obj.name || !obj.name.trim()) return toast('Pipeline name is required');
    await api('/pipelines', { method: 'POST', body: JSON.stringify(obj) });
    toast('Pipeline saved: ' + obj.name);
    document.getElementById('pipelineEditorPanel').classList.add('hidden');
    refreshAll();
  } catch (e) { toast('Error: ' + e.message); }
}

async function triggerPipeline(app, name) {
  await api(`/pipelines/${encodeURIComponent(app)}/${encodeURIComponent(name)}`, {
    method: 'POST', body: JSON.stringify({ type: 'manual' })
  });
  toast('Pipeline triggered: ' + name);
  setTimeout(refreshAll, 350);
}

async function judge(execId, stageId, decision) {
  await api(`/pipelines/${execId}/stages/${stageId}`, {
    method: 'PATCH', body: JSON.stringify({ judgmentStatus: decision })
  });
  toast('Manual Judgment: ' + decision);
  setTimeout(refreshAll, 350);
}

async function cancelExec(id) { await api(`/pipelines/${id}/cancel`, { method: 'PUT' }); refreshAll(); }

async function refreshTemplatesAndRepos() {
  try {
    const [tpls, repos] = await Promise.all([
      api('/pipelineTemplates').catch(() => []),
      api('/pipelineRepos').catch(() => [])
    ]);
    document.getElementById('cnt-templates').textContent = (tpls || []).length;
    document.getElementById('gdlTemplatesTable').innerHTML = (tpls || []).map(t => `
      <tr>
        <td><strong>${escapeHtml(t.id)}</strong></td>
        <td><code>${escapeHtml(t.version || 'v1')}</code></td>
        <td class="muted">${(t.variables || []).map(v => escapeHtml(v.name)).join(', ') || '-'}</td>
        <td>${(t.stages || []).length}</td>
      </tr>
    `).join('') || '<tr><td colspan="4" class="muted">No pipeline templates saved yet.</td></tr>';

    document.getElementById('gdlReposTable').innerHTML = (repos || []).map(r => `
      <tr>
        <td>${escapeHtml(r.application)}</td>
        <td><span class="status-label st-run">${escapeHtml(r.provider)}</span></td>
        <td><code>${escapeHtml(r.slug)}</code></td>
        <td class="muted">${escapeHtml(r.branch || 'main')} · ${escapeHtml(r.path || '.gondolier/pipelines/')}</td>
        <td class="muted">${escapeHtml((r.lastCommit || '-').slice(0, 10))}</td>
        <td class="row">
          <button class="btn btn-default btn-xs" data-onclick="syncPipelineRepo('${escapeHtml(r.id)}')">↻ Sync Now</button>
          <button class="btn btn-err btn-xs" data-onclick="deletePipelineRepo('${escapeHtml(r.id)}')">✕</button>
        </td>
      </tr>
    `).join('') || '<tr><td colspan="6" class="muted">No GitOps pipeline repositories registered.</td></tr>';
  } catch (e) { console.error(e); }
}

async function savePipelineTemplate() {
  try {
    const payload = JSON.parse(document.getElementById('gdlTemplateJson').value);
    await api('/pipelineTemplates', { method: 'POST', body: JSON.stringify(payload) });
    toast('Pipeline template saved');
    refreshTemplatesAndRepos();
  } catch (e) { toast('Template error: ' + e.message); }
}

async function planPipelineTemplate() {
  try {
    const payload = JSON.parse(document.getElementById('gdlTemplateJson').value);
    const res = await api('/pipelineTemplates/plan', { method: 'POST', body: JSON.stringify(payload) });
    const out = document.getElementById('gdlTemplatePlanOut');
    out.textContent = JSON.stringify(res, null, 2);
    out.classList.remove('hidden');
  } catch (e) { toast('Plan error: ' + e.message); }
}

async function savePipelineRepo() {
  try {
    const body = {
      application: currentApp || 'gondolier-demo',
      provider: document.getElementById('gdlRepoProvider').value,
      slug: document.getElementById('gdlRepoSlug').value.trim(),
      branch: document.getElementById('gdlRepoBranch').value.trim() || 'main',
      path: document.getElementById('gdlRepoPath').value.trim() || '.gondolier/pipelines/',
      tokenRef: document.getElementById('gdlRepoTokenRef').value.trim()
    };
    if (!body.slug) return toast('Repo slug is required (e.g. org/repo)');
    await api('/pipelineRepos', { method: 'POST', body: JSON.stringify(body) });
    toast('Pipeline repository registered');
    refreshTemplatesAndRepos();
  } catch (e) { toast('Repo error: ' + e.message); }
}

async function syncPipelineRepo(id) {
  try {
    await api('/pipelineRepos/' + encodeURIComponent(id) + '/sync', { method: 'POST' });
    toast('Repository synced');
    refreshTemplatesAndRepos();
    refreshAll();
  } catch (e) { toast('Sync error: ' + e.message); }
}

async function deletePipelineRepo(id) {
  try {
    await api('/pipelineRepos/' + encodeURIComponent(id), { method: 'DELETE' });
    toast('Repository removed');
    refreshTemplatesAndRepos();
  } catch (e) { toast('Delete error: ' + e.message); }
}

async function loadAuditLog() {
  const tbody = document.getElementById('gdlAuditTable');
  if (!tbody) return;
  try {
    const app = document.getElementById('gdlAuditAppFilter').value.trim();
    const user = document.getElementById('gdlAuditUserFilter').value.trim();
    const qs = new URLSearchParams();
    if (app) qs.set('app', app);
    if (user) qs.set('user', user);
    const rows = await api('/audit' + (qs.toString() ? '?' + qs.toString() : ''));
    tbody.innerHTML = (rows || []).slice(0, 50).map(a => `
      <tr>
        <td class="muted">${a.timestamp ? new Date(a.timestamp).toLocaleTimeString() : '-'}</td>
        <td><strong>${escapeHtml(a.user || 'anonymous')}</strong></td>
        <td><code>${escapeHtml(a.method || '')}</code></td>
        <td><code>${escapeHtml(a.route || a.path || '')}</code> ${a.resource ? `<span class="muted">(${escapeHtml(a.resource)})</span>` : ''}</td>
        <td>${a.status || '-'}</td>
        <td>${statusPill(['allow', 'login', 'logout', 'ALLOWED'].includes(a.result) ? 'SUCCEEDED' : 'TERMINAL')}</td>
      </tr>
    `).join('') || '<tr><td colspan="6" class="muted">No audit records found.</td></tr>';
  } catch (e) {
    tbody.innerHTML = `<tr><td colspan="6" class="muted">Audit log unavailable (${escapeHtml(e.message)}).</td></tr>`;
  }
}

async function verifyAuditChain() {
  const badge = document.getElementById('gdlAuditVerifyBadge');
  if (!badge) return;
  badge.textContent = 'Verifying...';
  badge.style.color = '';
  try {
    const res = await api('/audit/verify');
    if (res && res.valid) {
      const h = (res.lastHash || '').slice(0, 10);
      badge.textContent = `✓ Chain Valid · ${res.total || 0} records · seq #${res.lastSeq || 0}${h ? ' · ' + h : ''}`;
      badge.style.color = '#1f883d';
    } else {
      badge.textContent = `✗ Chain Broken at seq ${res?.brokenAtSeq || '?'}: ${res?.error || 'mismatch'}`;
      badge.style.color = '#cf222e';
    }
  } catch (e) {
    badge.textContent = `Verify unavailable: ${e.message}`;
    badge.style.color = '#bf8700';
  }
}

function renderAccountsPanel() {
  const tbody = document.getElementById('gdlAccountsTable');
  if (tbody) {
    tbody.innerHTML = (cachedAccounts || []).map(a => {
      const nsList = (a.allowedNamespaces && a.allowedNamespaces.length)
        ? a.allowedNamespaces.join(', ')
        : ((a.namespaces && a.namespaces.length) ? a.namespaces.join(', ') : '*');
      const mode = a.liveKubernetes ? 'Live K8s API' : (a.cloudProvider === 'kubernetes' ? 'Simulated' : (a.cloudProvider || a.type || 'local'));
      const canDel = !['local-dev', 'k8s-local', 'aws-prod'].includes(a.name);
      return `
        <tr>
          <td>${accountTag(escapeHtml(a.name))}</td>
          <td><code>${escapeHtml(a.cloudProvider || a.type || '')}</code></td>
          <td>${escapeHtml(a.environment || '-')}</td>
          <td><code>${escapeHtml(nsList)}</code></td>
          <td>${escapeHtml(mode)}</td>
          <td>${canDel ? `<button class="btn btn-default btn-xs" data-onclick="deleteClusterAccount('${escapeHtml(a.name)}')">Delete</button>` : '<span class="muted">default</span>'}</td>
        </tr>
      `;
    }).join('') || '<tr><td colspan="6" class="muted">No cloud accounts registered.</td></tr>';
  }
  const gwSel = document.getElementById('gdlGwAccount');
  if (gwSel) {
    const prev = gwSel.value;
    const k8sAccs = (cachedAccounts || []).filter(a => (a.cloudProvider || a.type) === 'kubernetes');
    const list = k8sAccs.length ? k8sAccs : (cachedAccounts || []);
    gwSel.innerHTML = list.map(a => `<option value="${escapeHtml(a.name)}">${escapeHtml(a.name)}</option>`).join('');
    if (prev && list.some(a => a.name === prev)) gwSel.value = prev;
  }
}

async function saveClusterAccount() {
  const name = (document.getElementById('gdlAccName')?.value || '').trim();
  if (!name) return toast('Account name is required');
  const env = (document.getElementById('gdlAccEnv')?.value || 'prod').trim();
  const allowedRaw = (document.getElementById('gdlAccAllowedNS')?.value || '').trim();
  const allowedNamespaces = allowedRaw ? allowedRaw.split(',').map(s => s.trim()).filter(Boolean) : [];
  const context = (document.getElementById('gdlAccContext')?.value || '').trim();
  const apiServerUrl = (document.getElementById('gdlAccServer')?.value || '').trim();
  const kubeconfig = (document.getElementById('gdlAccKubeconfig')?.value || '').trim();
  const liveKubernetes = !!document.getElementById('gdlAccLiveK8s')?.checked;
  const payload = {
    name,
    type: 'kubernetes',
    cloudProvider: 'kubernetes',
    environment: env,
    accountType: env,
    providerVersion: 'v2',
    liveKubernetes,
    namespaces: allowedNamespaces.length ? allowedNamespaces : ['default'],
    allowedNamespaces,
    context,
    apiServerUrl,
    kubeconfig
  };
  try {
    await api('/credentials', { method: 'POST', body: JSON.stringify(payload) });
    toast('Saved Kubernetes account: ' + name);
    document.getElementById('gdlAccKubeconfig').value = '';
    await refreshAll();
    renderAccountsPanel();
  } catch (e) {
    toast('Account save failed: ' + e.message);
  }
}

async function deleteClusterAccount(name) {
  if (!name) return;
  try {
    await api('/credentials/' + encodeURIComponent(name), { method: 'DELETE' });
    toast('Deleted account: ' + name);
    await refreshAll();
    renderAccountsPanel();
  } catch (e) {
    toast('Delete failed: ' + e.message);
  }
}

async function syncKubernetesAccounts() {
  try {
    const res = await api('/kubernetes/sync', { method: 'POST', body: '{}' });
    toast(`Synced ${res?.syncedAccounts ?? 0} Kubernetes account(s)`);
    await refreshAll();
    renderAccountsPanel();
  } catch (e) {
    toast('K8s sync failed: ' + e.message);
  }
}

function onTrafficSplitSlider(canaryVal) {
  const c = Math.max(0, Math.min(100, parseInt(canaryVal, 10) || 0));
  const s = 100 - c;
  const elS = document.getElementById('gdlGwStablePct');
  const elC = document.getElementById('gdlGwCanaryPct');
  const barS = document.getElementById('gdlTrafficBarStable');
  const barC = document.getElementById('gdlTrafficBarCanary');
  if (elS) elS.textContent = s + '%';
  if (elC) elC.textContent = c + '%';
  if (barS) barS.style.width = s + '%';
  if (barC) barC.style.width = c + '%';
}

function setTrafficSplitPreset(canaryPct) {
  const slider = document.getElementById('gdlGwSlider');
  if (slider) slider.value = String(canaryPct);
  onTrafficSplitSlider(canaryPct);
}

async function applyTrafficSplit() {
  const account = (document.getElementById('gdlGwAccount')?.value || '').trim();
  const namespace = (document.getElementById('gdlGwNamespace')?.value || 'default').trim();
  const routeName = (document.getElementById('gdlGwRoute')?.value || '').trim();
  const stableSvc = (document.getElementById('gdlGwStableSvc')?.value || '').trim();
  const canarySvc = (document.getElementById('gdlGwCanarySvc')?.value || '').trim();
  const port = parseInt(document.getElementById('gdlGwPort')?.value || '80', 10) || 80;
  const canaryWeight = Math.max(0, Math.min(100, parseInt(document.getElementById('gdlGwSlider')?.value || '0', 10) || 0));
  const stableWeight = 100 - canaryWeight;
  if (!account || !routeName || !stableSvc || !canarySvc) {
    return toast('Account, HTTPRoute name, Stable Service, and Canary Service are required');
  }
  const outEl = document.getElementById('gdlGwOutput');
  try {
    const res = await api('/kubernetes/ops', {
      method: 'POST',
      body: JSON.stringify([{
        trafficSplit: {
          account,
          namespace,
          routeName,
          port,
          backends: [
            { serviceName: stableSvc, weight: stableWeight },
            { serviceName: canarySvc, weight: canaryWeight }
          ]
        }
      }])
    });
    toast(`Shifted ${routeName}: ${stableWeight}% / ${canaryWeight}%`);
    if (outEl) {
      outEl.classList.remove('hidden');
      outEl.textContent = JSON.stringify(res, null, 2);
    }
  } catch (e) {
    toast('Traffic split failed: ' + e.message);
    if (outEl) {
      outEl.classList.remove('hidden');
      outEl.textContent = 'Error: ' + e.message;
    }
  }
}
async function pauseExec(id) { await api(`/pipelines/${id}/pause`, { method: 'PUT' }); refreshAll(); }
async function resumeExec(id) { await api(`/pipelines/${id}/resume`, { method: 'PUT' }); refreshAll(); }
async function restartStage(id, sid) { await api(`/pipelines/${id}/stages/${sid}/restart`, { method: 'PUT' }); setTimeout(refreshAll, 350); }

async function createApp() {
  const name = document.getElementById('newAppName').value.trim();
  if (!name) return toast('Application name is required');
  await api('/applications', {
    method: 'POST',
    body: JSON.stringify({
      name,
      email: document.getElementById('newAppEmail').value.trim() || 'team@gondolier.local',
      description: document.getElementById('newAppDesc').value.trim()
    })
  });
  currentApp = name.toLowerCase();
  toast('Application created: ' + currentApp);
  switchView('pipelines');
}

async function quickDeploy() {
  const account = document.getElementById('depAccount').value;
  const accObj = cachedAccounts.find(a => a.name === account);
  const stack = document.getElementById('depStack').value || 'default';
  const image = document.getElementById('depImage').value;
  const desired = parseInt(document.getElementById('depDesired').value, 10) || 2;

  if (accObj && accObj.cloudProvider === 'kubernetes') {
    await api('/ops', {
      method: 'POST',
      body: JSON.stringify([{ deployManifest: {
        application: currentApp || 'gondolier-demo',
        account,
        namespace: stack,
        name: (currentApp || 'gondolier-demo') + '-' + stack,
        image,
        replicas: desired
      }}])
    });
  } else {
    await api('/ops', {
      method: 'POST',
      body: JSON.stringify([{ createServerGroup: {
        application: currentApp || 'gondolier-demo',
        stack,
        account,
        image,
        desired,
        strategy: document.getElementById('depStrategy').value
      }}])
    });
  }
  toast('Deployed new server group');
  refreshAll();
}

async function sgOp(opName, account, region, name) {
  const sg = cachedSGs.find(s => s.account === account && s.region === region && s.name === name);
  if (sg && sg.cloudProvider === 'kubernetes' && opName === 'destroyServerGroup') {
    await api('/ops', { method: 'POST', body: JSON.stringify([{ deleteManifest: { account, namespace: region, manifestName: name } }]) });
    selectedSGKey = '';
    toast(`Deleted Kubernetes manifest ${name}`);
    refreshAll();
    return;
  }
  await api('/ops', { method: 'POST', body: JSON.stringify([{ [opName]: { account, region, serverGroupName: name } }]) });
  if (opName === 'destroyServerGroup') selectedSGKey = '';
  toast(`${opName} executed on ${name}`);
  refreshAll();
}

async function sgResize(account, region, name, desired) {
  const sg = cachedSGs.find(s => s.account === account && s.region === region && s.name === name);
  if (sg && sg.cloudProvider === 'kubernetes') {
    await api('/ops', { method: 'POST', body: JSON.stringify([{ scaleManifest: { account, namespace: region, manifestName: name, replicas: desired } }]) });
    toast(`Scaled Kubernetes deployment ${name} -> ${desired} replicas`);
    refreshAll();
    return;
  }
  await api('/ops', { method: 'POST', body: JSON.stringify([{ resizeServerGroup: { account, region, serverGroupName: name, desired } }]) });
  toast(`Resized ${name} -> ${desired} instances`);
  refreshAll();
}

async function rollbackCluster(application, account, region, cluster) {
  try {
    await api('/ops', { method: 'POST', body: JSON.stringify([{ rollbackCluster: { application, account, region, cluster } }]) });
    toast(`Rolled back cluster ${cluster}`);
    refreshAll();
  } catch (e) { toast('Rollback error: ' + e.message); }
}

async function runCanary(mode) {
  let payload;
  if (mode === 'prometheus') {
    payload = {
      application: currentApp || 'gondolier-demo',
      metricsAccountName: 'prometheus-local',
      thresholds: { pass: 75, marginal: 50 },
      canaryConfig: {
        name: 'live-prometheus-canary',
        metrics: [
          {
            name: 'service_up_availability',
            groups: ['availability'],
            query: { type: 'prometheus', metricName: 'gondolier_service_up', scopeLabel: 'gondolier_service' },
            analysisConfigurations: { canary: { direction: 'decrease', critical: true } }
          },
          {
            name: 'goroutines_saturation',
            groups: ['saturation'],
            query: { type: 'prometheus', metricName: 'go_goroutines', scopeLabel: 'gondolier_service' },
            analysisConfigurations: { canary: { direction: 'increase', effectSize: 5.0 } }
          }
        ],
        classifier: { groupWeights: { availability: 60, saturation: 40 } }
      },
      scopes: {
        default: {
          controlScope: { scope: 'archivio', step: 3 },
          experimentScope: { scope: 'doge', step: 3 }
        }
      }
    };
  } else {
    const baseErr = [0.1,0.12,0.09,0.11,0.1,0.13,0.08,0.11,0.1,0.12];
    const baseLat = [42,44,41,45,43,42,46,44,43,41];
    const inlineMetrics = mode === 'healthy'
      ? { http_5xx_rate: { control: baseErr, experiment: [0.1,0.11,0.1,0.12,0.09,0.11,0.1,0.12,0.11,0.1] }, http_latency_p99_ms: { control: baseLat, experiment: [43,45,42,44,43,45,44,42,43,44] } }
      : mode === 'marginal'
      ? { http_5xx_rate: { control: baseErr, experiment: [0.1,0.11,0.1,0.12,0.09,0.11,0.1,0.12,0.11,0.1] }, http_latency_p99_ms: { control: baseLat, experiment: [160,175,168,182,170,165,179,172,169,174] } }
      : { http_5xx_rate: { control: baseErr, experiment: [4.2,5.1,4.8,6.0,5.5,4.9,5.3,6.1,5.7,5.2] }, http_latency_p99_ms: { control: baseLat, experiment: [180,195,210,185,205,190,220,200,195,215] } };
    payload = { application: currentApp || 'gondolier-demo', thresholds: { pass: 75, marginal: 50 }, inlineMetrics };
  }

  const res = await api('/v2/canaries/canary', { method: 'POST', body: JSON.stringify(payload) });
  const r = res.execution.result;
  document.getElementById('canaryResult').innerHTML = `
    <div class="row" style="margin-bottom:12px;">
      <strong style="font-size:18px;">Canary Score: ${r.judgeResult.score.score} / 100</strong>
      ${statusPill(r.classification)}
      <span class="muted">${r.classificationReason}</span>
    </div>
    <table>
      <thead><tr><th>Metric</th><th>Source</th><th>Baseline Mean</th><th>Canary Mean</th><th>Effect Ratio</th><th>Mann-Whitney p-value</th><th>Classification</th></tr></thead>
      <tbody>
        ${r.judgeResult.results.map(m => `
          <tr>
            <td><strong>${m.name}</strong> ${m.critical ? '<span class="status-label st-err">CRITICAL</span>' : ''}</td>
            <td><code>${m.dataSource || '-'}</code></td>
            <td>${m.controlMean}</td>
            <td>${m.experimentMean}</td>
            <td>${m.ratio}x</td>
            <td>${m.pValue}</td>
            <td>${statusPill(m.classification)}</td>
          </tr>
        `).join('')}
      </tbody>
    </table>
  `;
}

async function forceReconcile() {
  const res = await api('/managed/reconcile', { method: 'POST' });
  toast(`Ancora reconciled (${(res.actions || []).length} actuation(s))`);
  refreshAll();
}

async function triggerBuild() {
  const b = await api(`/masters/${encodeURIComponent(document.getElementById('ciMaster').value)}/jobs/${encodeURIComponent(document.getElementById('ciJob').value)}`, { method: 'POST', body: '{}' });
  toast(`Arsenale Build #${b.number} finished: ${b.result}`);
  setTimeout(refreshAll, 350);
}

async function fireWebhook() {
  const res = await api(`/webhooks/webhook/${encodeURIComponent(document.getElementById('whSource').value)}`, {
    method: 'POST', body: JSON.stringify({ branch: document.getElementById('whRef').value })
  });
  toast(`Campanile Webhook processed (${(res.triggered || []).length} pipeline(s) triggered)`);
  setTimeout(refreshAll, 350);
}

/* Live OIDC User & Real-Time SSE EventSource */
async function initAuthAndSSE() {
  try {
    const [oidcCfg, userInfo] = await Promise.all([api('/auth/oidc/config'), api('/auth/user')]);
    if (userInfo && userInfo.username) {
      document.getElementById('authUsername').textContent = userInfo.username;
    }
    if (oidcCfg && oidcCfg.enabled) {
      document.getElementById('authBadge').textContent = 'OIDC';
      if (!userInfo || userInfo.username === 'anonymous') {
        document.getElementById('oidcLoginBtn').classList.remove('hidden');
      } else {
        document.getElementById('oidcLogoutBtn').classList.remove('hidden');
      }
    }
  } catch {}

  let sseDebounce = null;
  const triggerFastRefresh = () => {
    clearTimeout(sseDebounce);
    sseDebounce = setTimeout(refreshAll, 80);
  };

  const connectSSE = () => {
    const badge = document.getElementById('sseStatusBadge');
    const es = new EventSource('/api/stream');
    es.addEventListener('connected', () => {
      badge.className = 'status-label st-ok';
      badge.textContent = '● LIVE SSE';
    });
    es.addEventListener('execution.updated', triggerFastRefresh);
    es.addEventListener('pipeline.saved', triggerFastRefresh);
    es.addEventListener('resource.updated', triggerFastRefresh);
    es.addEventListener('stage.log', onStageLogSSE);
    es.onerror = () => {
      badge.className = 'status-label st-warn';
      badge.textContent = 'SSE: RECONNECTING';
      es.close();
      setTimeout(connectSSE, 3000);
    };
  };
  connectSSE();
}

async function oidcLogout() {
  await api('/auth/logout', { method: 'POST' });
  window.location.reload();
}

/* Support deep links from notifications: #applications/{app}/executions/{execId}/stages/{stageId} */
function applyDeepLinkHash() {
  const m = window.location.hash.match(/^#applications\/([^/]+)\/executions\/([^/]+)(?:\/stages\/([^/]+))?/);
  if (!m) return;
  currentApp = decodeURIComponent(m[1]);
  if (m[2] && m[3]) {
    selectedStageKey = `${decodeURIComponent(m[2])}:${decodeURIComponent(m[3])}`;
  }
}
applyDeepLinkHash();
refreshAll().then(() => {
  if (selectedStageKey) {
    const [eid, sid] = selectedStageKey.split(':');
    if (eid && sid) loadStageLogs(eid, sid);
  }
});
initAuthAndSSE();
setInterval(refreshAll, 15000);

// --- Strict CSP Event Delegation (zero eval / zero unsafe-inline) ---
function oidcLogin() { window.location.href = '/api/auth/oidc/login'; }

const GDL_UI_ACTIONS = {
  addExpectedArtifact, addPipelineNotification, addVisualStage, addVisualTrigger,
  applyTrafficSplit, cancelExec, closePipelineHistory, createApp,
  deleteClusterAccount, deletePipelineRepo,
  editExistingPipeline, fireWebhook, forceReconcile, judge, jumpToHit,
  loadAuditLog, loadStageLogs, loadTemplate, oidcLogin, oidcLogout, onAppChange,
  onGlobalSearch, onTrafficSplitSlider, openNewPipelineBuilder, openPipelineHistory,
  pauseExec, planPipelineTemplate, quickDeploy, refreshAll, refreshTemplatesAndRepos,
  removeExpectedArtifact, removePipelineNotification, removeVisualStage,
  removeVisualTrigger, renderAccountsPanel, renderClustersView, renderHistoryDiff,
  renderNotificationsEditor, renderStageLogsDOM, renderVisualBuilder,
  restartStage, restoreSelectedRevision, resumeExec, rollbackCluster,
  runCanary, saveClusterAccount, savePipeline, savePipelineRepo, savePipelineTemplate,
  selectSG, selectStage, sendTestNotification, setDiffMode, setEditorMode,
  setNotifCustomMsg, setTrafficSplitPreset, sgOp, sgResize, switchView,
  syncKubernetesAccounts, syncPipelineRepo,
  toggleNotifWhen, togglePipelineEditor, toggleStageDep, toggleTheme,
  triggerBuild, triggerPipeline, verifyAuditChain
};

function gdlSplitOutsideQuotes(str, delim) {
  const out = [];
  let cur = '';
  let quote = '';
  let depth = 0;
  for (let i = 0; i < str.length; i++) {
    const ch = str[i];
    if (quote) {
      cur += ch;
      if (ch === '\\' && i + 1 < str.length) { cur += str[++i]; continue; }
      if (ch === quote) quote = '';
      continue;
    }
    if (ch === "'" || ch === '"') { quote = ch; cur += ch; continue; }
    if (ch === '(' || ch === '[' || ch === '{') { depth++; cur += ch; continue; }
    if (ch === ')' || ch === ']' || ch === '}') { depth--; cur += ch; continue; }
    if (ch === delim && depth === 0) { out.push(cur); cur = ''; continue; }
    cur += ch;
  }
  if (cur.trim()) out.push(cur);
  return out;
}

function gdlEvalValue(raw, el) {
  const s = raw.trim();
  if (s === 'this.value') return el.value;
  if (s === 'this.checked') return !!el.checked;
  if (s === '!!this.value') return !!el.value;
  if (s === 'true') return true;
  if (s === 'false') return false;
  if (s === 'undefined') return undefined;
  if (s === 'null') return null;
  if ((s.startsWith("'") && s.endsWith("'")) || (s.startsWith('"') && s.endsWith('"'))) {
    return s.slice(1, -1).replace(/\\'/g, "'").replace(/\\"/g, '"');
  }
  if (/^-?\d+(\.\d+)?$/.test(s)) return Number(s);
  let m = s.match(/^parseInt\(this\.value,\s*10\)\s*\|\|\s*(-?\d+)$/);
  if (m) return parseInt(el.value, 10) || parseInt(m[1], 10);
  m = s.match(/^parseFloat\(this\.value\)\s*\|\|\s*(-?\d+(?:\.\d+)?)$/);
  if (m) return parseFloat(el.value) || parseFloat(m[1]);
  if (s.startsWith("this.value.split(',')")) {
    const parts = String(el.value || '').split(',').map(x => x.trim()).filter(Boolean);
    if (s.includes('parseInt')) return parts.map(n => parseInt(n, 10)).filter(n => n > 0);
    return parts;
  }
  if (s === '{branch:this.value}') return { branch: el.value };
  if (s.includes("{type:'expression',expression:this.value}")) {
    return el.value ? { type: 'expression', expression: el.value } : undefined;
  }
  return s;
}

function gdlAssignPath(lhs, val) {
  const target = lhs.trim();
  if (target === 'activeDraftStageIdx') { activeDraftStageIdx = Number(val); return; }
  if (target === 'currentApp') { currentApp = String(val); return; }
  if (target === 'stageLogLevelFilter') { stageLogLevelFilter = String(val); return; }
  if (target === 'stageLogAutoScroll') { stageLogAutoScroll = !!val; return; }
  if (!target.startsWith('draftPipe.')) return;
  const tokens = [];
  const rest = target.slice('draftPipe.'.length);
  const re = /([A-Za-z0-9_]+)|\[(\d+)\]/g;
  let m;
  while ((m = re.exec(rest)) !== null) {
    tokens.push(m[1] !== undefined ? m[1] : Number(m[2]));
  }
  let obj = draftPipe;
  for (let i = 0; i < tokens.length - 1; i++) {
    const k = tokens[i];
    if (obj[k] == null) obj[k] = typeof tokens[i + 1] === 'number' ? [] : {};
    obj = obj[k];
  }
  if (tokens.length > 0) obj[tokens[tokens.length - 1]] = val;
}

function gdlRunHandler(expr, el) {
  for (const stmt of gdlSplitOutsideQuotes(expr, ';')) {
    const s = stmt.trim();
    if (!s) continue;
    const callMatch = s.match(/^([A-Za-z_][A-Za-z0-9_]*)\(([\s\S]*)\)$/);
    if (callMatch && Object.prototype.hasOwnProperty.call(GDL_UI_ACTIONS, callMatch[1])) {
      const fn = GDL_UI_ACTIONS[callMatch[1]];
      const rawArgs = callMatch[2].trim() ? gdlSplitOutsideQuotes(callMatch[2], ',') : [];
      const args = rawArgs.map(a => gdlEvalValue(a, el));
      fn.apply(null, args);
      continue;
    }
    const eqIdx = s.indexOf('=');
    if (eqIdx > 0 && s[eqIdx - 1] !== '!' && s[eqIdx + 1] !== '=') {
      gdlAssignPath(s.slice(0, eqIdx), gdlEvalValue(s.slice(eqIdx + 1), el));
    }
  }
}

for (const evName of ['click', 'change', 'input']) {
  document.addEventListener(evName, (ev) => {
    const attr = 'data-on' + evName;
    const el = ev.target && ev.target.closest ? ev.target.closest('[' + attr + ']') : null;
    if (!el) return;
    gdlRunHandler(el.getAttribute(attr), el);
  });
}
