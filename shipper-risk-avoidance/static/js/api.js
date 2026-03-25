/* API client — thin wrapper around fetch */
const API_BASE = '/api';

async function apiFetch(path, opts = {}) {
  const res = await fetch(API_BASE + path, opts);
  if (!res.ok) {
    const err = await res.text();
    throw new Error(`API ${path}: ${res.status} ${err}`);
  }
  return res.json();
}

const API = {
  getSummary:       ()           => apiFetch('/dashboard/summary'),
  getTimeline:      ()           => apiFetch('/dashboard/risk-timeline'),
  getShipperBreak:  ()           => apiFetch('/dashboard/shipper-breakdown'),
  getOrders:        (qs = '')    => apiFetch('/orders/?' + qs),
  getOrder:         (num)        => apiFetch('/orders/' + num),
  reassess:         (num)        => apiFetch('/risk/assess/' + num, { method: 'POST' }),
  reassessAll:      ()           => apiFetch('/risk/assess-all', { method: 'POST' }),
  health:           ()           => apiFetch('/health'),
};
