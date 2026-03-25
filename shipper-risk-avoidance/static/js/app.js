/* ============================================================
   Shipper Risk Avoidance — Main Dashboard
   ============================================================ */

const RISK_COLORS = {
  LOW:      '#22c55e',
  MEDIUM:   '#f59e0b',
  HIGH:     '#ef4444',
  CRITICAL: '#dc2626',
};

let _allOrders = [];
let _activeFilter = 'ALL';

// ---- Helpers ----------------------------------------------------------------

function riskColor(level) { return RISK_COLORS[level] || '#94a3b8'; }

function riskBarHtml(score, level) {
  const pct = Math.round(score * 100);
  return `
    <div class="risk-bar-wrap">
      <div class="risk-bar">
        <div class="risk-bar-fill" style="width:${pct}%;background:${riskColor(level)}"></div>
      </div>
      <span class="risk-bar-pct" style="color:${riskColor(level)}">${pct}%</span>
    </div>`;
}

function badgeHtml(level) {
  return `<span class="risk-badge ${level}">${level}</span>`;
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
  document.getElementById('kpi-total').textContent   = data.total_open_orders;
  document.getElementById('kpi-critical').textContent = dist.CRITICAL;
  document.getElementById('kpi-high').textContent    = dist.HIGH;
  document.getElementById('kpi-cancel').textContent  = data.avg_cancellation_risk + '%';
  document.getElementById('kpi-resched').textContent = data.avg_reschedule_risk + '%';

  const kpiCancel = document.getElementById('kpi-cancel');
  const kpiResched = document.getElementById('kpi-resched');
  kpiCancel.style.color = data.avg_cancellation_risk > 40 ? RISK_COLORS.HIGH : data.avg_cancellation_risk > 20 ? RISK_COLORS.MEDIUM : RISK_COLORS.LOW;
  kpiResched.style.color = data.avg_reschedule_risk  > 40 ? RISK_COLORS.HIGH : data.avg_reschedule_risk  > 20 ? RISK_COLORS.MEDIUM : RISK_COLORS.LOW;
  document.getElementById('kpi-critical').style.color = dist.CRITICAL > 0 ? RISK_COLORS.CRITICAL : RISK_COLORS.LOW;
}

// ---- Distribution bar -------------------------------------------------------

function renderDist(dist) {
  const total = dist.total || 1;
  const levels = ['LOW','MEDIUM','HIGH','CRITICAL'];
  const el = document.getElementById('dist-bar');
  el.innerHTML = levels.map(lv => {
    const pct = (dist[lv] / total * 100).toFixed(1);
    return `<div class="dist-seg ${lv}" style="flex:${dist[lv] || 0.01}" title="${lv}: ${dist[lv]} (${pct}%)">
              ${dist[lv] > 0 ? dist[lv] : ''}
            </div>`;
  }).join('');
  // Legend
  document.getElementById('dist-legend').innerHTML = levels.map(lv =>
    `<span style="color:${riskColor(lv)};font-size:12px;margin-right:14px">
       <b>${dist[lv]}</b> ${lv}
     </span>`
  ).join('');
}

// ---- System health ----------------------------------------------------------

function renderSystemHealth(systems) {
  const el = document.getElementById('sys-health');
  el.innerHTML = systems.map(s => `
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
    tbody.innerHTML = `<tr><td colspan="9"><div class="empty-state">No orders found</div></td></tr>`;
    return;
  }
  tbody.innerHTML = orders.map(o => `
    <tr>
      <td><a class="order-link" href="/order/${o.order_number}">${o.order_number}</a></td>
      <td>${badgeHtml(o.risk_level)}</td>
      <td>${riskBarHtml(o.overall_risk_score, o.risk_level)}</td>
      <td>
        <div style="font-size:11px;color:var(--text-muted)">Cancel</div>
        ${riskBarHtml(o.cancellation_risk_score, o.risk_level)}
        <div style="font-size:11px;color:var(--text-muted);margin-top:4px">Reschedule</div>
        ${riskBarHtml(o.reschedule_risk_score, o.risk_level)}
      </td>
      <td>${o.shipper_name || o.shipper_id}</td>
      <td>${o.origin_facility || '—'} → ${o.destination || '—'}</td>
      <td>${o.carrier_name || '—'}</td>
      <td>
        <div>${formatDt(o.pickup_appointment)}</div>
        <div style="font-size:11px;color:${o.hours_to_pickup < 12 ? RISK_COLORS.HIGH : 'var(--text-muted)'}">
          In ${hoursLabel(o.hours_to_pickup)}
        </div>
      </td>
      <td>
        <button class="filter-btn" onclick="reassessOrder('${o.order_number}', this)">↻</button>
      </td>
    </tr>`).join('');
}

function applyFilter(level) {
  _activeFilter = level;
  document.querySelectorAll('.filter-btn[data-level]').forEach(b => {
    b.classList.toggle('active', b.dataset.level === level);
  });
  const filtered = level === 'ALL' ? _allOrders : _allOrders.filter(o => o.risk_level === level);
  renderOrdersTable(filtered);
}

// ---- Timeline ---------------------------------------------------------------

function renderTimeline(orders) {
  const el = document.getElementById('timeline');
  if (!orders.length) { el.innerHTML = '<div class="empty-state">No data</div>'; return; }
  el.innerHTML = orders.slice(0, 15).map(o => {
    const pct = Math.round(o.overall_risk_score * 100);
    const color = riskColor(o.risk_level);
    return `
    <div class="timeline-row">
      <div class="timeline-label" title="${o.order_number}">${o.order_number}</div>
      <div class="tl-bar-track">
        <div class="tl-bar-fill" style="width:${pct}%;background:${color}">${pct}%</div>
      </div>
      <div style="font-size:11px;color:var(--text-muted)">${o.origin_facility?.split(',')[0] || '?'} → ${o.destination?.split(',')[0] || '?'}</div>
      <div>${badgeHtml(o.risk_level)}</div>
    </div>`;
  }).join('');
}

// ---- Reassess ---------------------------------------------------------------

async function reassessOrder(orderNumber, btn) {
  const orig = btn.textContent;
  btn.textContent = '…';
  btn.disabled = true;
  try {
    await API.reassess(orderNumber);
    await loadDashboard();
  } catch(e) {
    alert('Error: ' + e.message);
  } finally {
    btn.textContent = orig;
    btn.disabled = false;
  }
}

async function reassessAllOrders() {
  const btn = document.getElementById('btn-refresh-all');
  btn.textContent = 'Refreshing…';
  btn.disabled = true;
  try {
    await API.reassessAll();
    await loadDashboard();
  } catch(e) {
    alert('Error: ' + e.message);
  } finally {
    btn.textContent = 'Refresh All';
    btn.disabled = false;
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
    renderDist(summary.risk_distribution);
    renderSystemHealth(summary.system_health);
    renderTimeline(timeline);
    applyFilter(_activeFilter);

    document.getElementById('last-refresh').textContent =
      'Last refresh: ' + new Date().toLocaleTimeString();
  } catch (e) {
    console.error(e);
    document.getElementById('main-error').textContent = 'Failed to load data: ' + e.message;
    document.getElementById('main-error').style.display = 'block';
  }
}

document.addEventListener('DOMContentLoaded', () => {
  loadDashboard();
  // Auto-refresh every 60s
  setInterval(loadDashboard, 60_000);
});
