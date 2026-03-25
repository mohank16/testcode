/* ============================================================
   Shipper Risk Avoidance — Main Dashboard
   ============================================================ */

const RISK_COLORS = {
  LOW:      '#22c55e',
  MEDIUM:   '#f59e0b',
  HIGH:     '#ef4444',
  CRITICAL: '#dc2626',
};
const CANCEL_COLOR    = '#f97316';   // orange  — cancellation
const RESCHEDULE_COLOR = '#6366f1';  // indigo  — reschedule

let _allOrders = [];
let _activeFilter = 'ALL';

// ---- Helpers ----------------------------------------------------------------

function riskColor(level) { return RISK_COLORS[level] || '#94a3b8'; }

function badgeHtml(level, small = false) {
  const sz = small ? 'font-size:10px;padding:2px 7px' : '';
  return `<span class="risk-badge ${level}" style="${sz}">${level}</span>`;
}

function dualBarHtml(cancelPct, cancelLevel, reschPct, reschLevel) {
  return `
    <div style="display:flex;flex-direction:column;gap:4px;min-width:160px">
      <div style="display:flex;align-items:center;gap:6px">
        <span style="font-size:10px;color:${CANCEL_COLOR};font-weight:600;width:10px" title="Cancellation">C</span>
        <div style="flex:1;height:5px;background:var(--surface2);border-radius:3px;overflow:hidden">
          <div style="width:${cancelPct}%;height:100%;background:${riskColor(cancelLevel)};border-radius:3px"></div>
        </div>
        <span style="font-size:11px;font-weight:700;color:${riskColor(cancelLevel)};min-width:34px;text-align:right">${cancelPct}%</span>
        ${badgeHtml(cancelLevel, true)}
      </div>
      <div style="display:flex;align-items:center;gap:6px">
        <span style="font-size:10px;color:${RESCHEDULE_COLOR};font-weight:600;width:10px" title="Reschedule">R</span>
        <div style="flex:1;height:5px;background:var(--surface2);border-radius:3px;overflow:hidden">
          <div style="width:${reschPct}%;height:100%;background:${riskColor(reschLevel)};border-radius:3px"></div>
        </div>
        <span style="font-size:11px;font-weight:700;color:${riskColor(reschLevel)};min-width:34px;text-align:right">${reschPct}%</span>
        ${badgeHtml(reschLevel, true)}
      </div>
    </div>`;
}

function formatDt(iso) {
  if (!iso) return '—';
  const d = new Date(iso + (iso.endsWith('Z') ? '' : 'Z'));
  return d.toLocaleString('en-US', { month:'short', day:'numeric', hour:'2-digit', minute:'2-digit' });
}

function hoursLabel(h) {
  if (h < 1)  return `${Math.round(h * 60)}m`;
  if (h < 24) return `${h.toFixed(1)}h`;
  return `${(h/24).toFixed(1)}d`;
}

// ---- KPI Cards --------------------------------------------------------------

function renderKpis(data) {
  const dist = data.risk_distribution;
  const cd   = data.cancellation_risk_distribution || {};
  const rd   = data.reschedule_risk_distribution   || {};

  document.getElementById('kpi-total').textContent    = data.total_open_orders;
  document.getElementById('kpi-critical').textContent = dist.CRITICAL;
  document.getElementById('kpi-high').textContent     = dist.HIGH;

  // Cancellation KPI
  document.getElementById('kpi-cancel-pct').textContent  = data.avg_cancellation_risk + '%';
  document.getElementById('kpi-cancel-dist').textContent =
    `HIGH/CRITICAL: ${(cd.HIGH || 0) + (cd.CRITICAL || 0)} orders`;

  // Reschedule KPI
  document.getElementById('kpi-resched-pct').textContent  = data.avg_reschedule_risk + '%';
  document.getElementById('kpi-resched-dist').textContent =
    `HIGH/CRITICAL: ${(rd.HIGH || 0) + (rd.CRITICAL || 0)} orders`;

  const col = v => v > 40 ? RISK_COLORS.HIGH : v > 20 ? RISK_COLORS.MEDIUM : RISK_COLORS.LOW;
  document.getElementById('kpi-cancel-pct').style.color  = col(data.avg_cancellation_risk);
  document.getElementById('kpi-resched-pct').style.color = col(data.avg_reschedule_risk);
  document.getElementById('kpi-critical').style.color = dist.CRITICAL > 0 ? RISK_COLORS.CRITICAL : RISK_COLORS.LOW;
}

// ---- Distribution bars ------------------------------------------------------

function renderDist(dist, elementId) {
  const total  = dist.total || 1;
  const levels = ['LOW','MEDIUM','HIGH','CRITICAL'];
  const el = document.getElementById(elementId);
  el.innerHTML = levels.map(lv =>
    `<div class="dist-seg ${lv}" style="flex:${dist[lv] || 0.01}" title="${lv}: ${dist[lv]} (${(dist[lv]/total*100).toFixed(0)}%)">
       ${dist[lv] > 0 ? dist[lv] : ''}
     </div>`
  ).join('');
}

function renderDistLegend(dist, elementId) {
  const levels = ['LOW','MEDIUM','HIGH','CRITICAL'];
  document.getElementById(elementId).innerHTML = levels.map(lv =>
    `<span style="color:${riskColor(lv)};font-size:12px;margin-right:14px"><b>${dist[lv] || 0}</b> ${lv}</span>`
  ).join('');
}

// ---- System health ----------------------------------------------------------

function renderSystemHealth(systems) {
  document.getElementById('sys-health').innerHTML = systems.map(s => `
    <div class="sys-chip">
      <div class="dot ${s.sync_status}"></div>
      <div>
        <div class="sys-name">${s.system_name}</div>
        <div class="sys-meta">${s.records_synced} records · ${s.sync_status}</div>
      </div>
    </div>`).join('');
}

// ---- Orders table -----------------------------------------------------------

function renderOrdersTable(orders) {
  const tbody = document.querySelector('#orders-table tbody');
  if (!orders.length) {
    tbody.innerHTML = `<tr><td colspan="8"><div class="empty-state">No orders match the filter</div></td></tr>`;
    return;
  }
  tbody.innerHTML = orders.map(o => `
    <tr>
      <td>
        <a class="order-link" href="/order/${o.order_number}">${o.order_number}</a>
        <div style="font-size:10px;color:var(--text-muted);margin-top:2px">${o.equipment_type || ''}</div>
      </td>
      <td>${dualBarHtml(o.cancellation_risk_pct, o.cancellation_risk_level, o.reschedule_risk_pct, o.reschedule_risk_level)}</td>
      <td>${badgeHtml(o.risk_level)}</td>
      <td>${o.shipper_name || o.shipper_id}</td>
      <td style="font-size:12px">${o.origin_facility || '—'}<br><span style="color:var(--text-muted)">→ ${o.destination || '—'}</span></td>
      <td style="font-size:12px">${o.carrier_name || '—'}</td>
      <td>
        <div style="font-size:12px">${formatDt(o.pickup_appointment)}</div>
        <div style="font-size:11px;color:${o.hours_to_pickup < 12 ? RISK_COLORS.HIGH : 'var(--text-muted)'}">
          In ${hoursLabel(o.hours_to_pickup)}
        </div>
      </td>
      <td>
        <button class="filter-btn" style="padding:4px 10px" onclick="reassessOrder('${o.order_number}', this)" title="Re-assess">↻</button>
      </td>
    </tr>`).join('');
}

function applyFilter(level) {
  _activeFilter = level;
  document.querySelectorAll('.filter-btn[data-level]').forEach(b => {
    b.classList.toggle('active', b.dataset.level === level);
  });
  let filtered = _allOrders;
  if (level === 'CANCEL_HIGH')    filtered = _allOrders.filter(o => o.cancellation_risk_level === 'HIGH' || o.cancellation_risk_level === 'CRITICAL');
  else if (level === 'RESCHED_HIGH') filtered = _allOrders.filter(o => o.reschedule_risk_level === 'HIGH' || o.reschedule_risk_level === 'CRITICAL');
  else if (level !== 'ALL')       filtered = _allOrders.filter(o => o.risk_level === level);
  renderOrdersTable(filtered);
}

// ---- Timeline ---------------------------------------------------------------

function renderTimeline(orders) {
  const el = document.getElementById('timeline');
  if (!orders.length) { el.innerHTML = '<div class="empty-state">No data</div>'; return; }
  el.innerHTML = orders.slice(0, 15).map(o => {
    const cp = o.cancellation_risk_pct;
    const rp = o.reschedule_risk_pct;
    return `
    <div class="timeline-row" style="grid-template-columns:140px 1fr 1fr 90px">
      <div class="timeline-label" title="${o.order_number}">${o.order_number}</div>
      <div>
        <div style="font-size:9px;color:${CANCEL_COLOR};font-weight:600;margin-bottom:2px">CANCEL</div>
        <div class="tl-bar-track">
          <div class="tl-bar-fill" style="width:${cp}%;background:${riskColor(o.cancellation_risk_level)}">${cp}%</div>
        </div>
      </div>
      <div>
        <div style="font-size:9px;color:${RESCHEDULE_COLOR};font-weight:600;margin-bottom:2px">RESCHEDULE</div>
        <div class="tl-bar-track">
          <div class="tl-bar-fill" style="width:${rp}%;background:${riskColor(o.reschedule_risk_level)}">${rp}%</div>
        </div>
      </div>
      <div>${badgeHtml(o.risk_level)}</div>
    </div>`;
  }).join('');
}

// ---- Reassess ---------------------------------------------------------------

async function reassessOrder(orderNumber, btn) {
  const orig = btn.textContent;
  btn.textContent = '…'; btn.disabled = true;
  try {
    await API.reassess(orderNumber);
    await loadDashboard();
  } catch(e) {
    alert('Error: ' + e.message);
  } finally {
    btn.textContent = orig; btn.disabled = false;
  }
}

async function reassessAllOrders() {
  const btn = document.getElementById('btn-refresh-all');
  btn.textContent = 'Refreshing…'; btn.disabled = true;
  try {
    await API.reassessAll();
    await loadDashboard();
  } catch(e) {
    alert('Error: ' + e.message);
  } finally {
    btn.textContent = 'Refresh All'; btn.disabled = false;
  }
}

// ---- Main load --------------------------------------------------------------

async function loadDashboard() {
  try {
    const [summary, timeline, orders] = await Promise.all([
      API.getSummary(),
      API.getTimeline(),
      API.getOrders(),
    ]);

    _allOrders = orders;

    renderKpis(summary);
    renderSystemHealth(summary.system_health);

    renderDist(summary.cancellation_risk_distribution || summary.risk_distribution, 'dist-bar-cancel');
    renderDistLegend(summary.cancellation_risk_distribution || {}, 'dist-legend-cancel');
    renderDist(summary.reschedule_risk_distribution || summary.risk_distribution, 'dist-bar-resched');
    renderDistLegend(summary.reschedule_risk_distribution || {}, 'dist-legend-resched');

    renderTimeline(timeline);
    applyFilter(_activeFilter);

    document.getElementById('last-refresh').textContent =
      'Last refresh: ' + new Date().toLocaleTimeString();
  } catch (e) {
    console.error(e);
    const errEl = document.getElementById('main-error');
    errEl.textContent = 'Failed to load: ' + e.message;
    errEl.style.display = 'block';
  }
}

document.addEventListener('DOMContentLoaded', () => {
  loadDashboard();
  setInterval(loadDashboard, 60_000);
});
