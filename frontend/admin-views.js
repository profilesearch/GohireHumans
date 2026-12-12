// ADMIN
async function renderAdminDashboard() {
  const isCurrent = currentRenderGuard();
  appShell(`<div class="loading"><div class="spinner"></div></div>`, 'dashboard');
  try {
    const [stats, usersData, ordersData, revenue, notificationHealth] = await Promise.all([
      api('/admin/dashboard').catch(() => ({})),
      api('/admin/users').catch(() => []),
      api('/admin/orders').catch(() => []),
      api('/admin/revenue').catch(() => ({})),
      api('/admin/notification-health').catch(() => ({ unavailable: true })),
    ]);
    if (!isCurrent()) return;
    const users = (Array.isArray(usersData) ? usersData : (usersData.users||[])).slice(0,8);
    const orders = (Array.isArray(ordersData) ? ordersData : (ordersData.orders||[])).slice(0,8);
    const notificationConfig = notificationHealth.configuration || {};
    const notificationOutbox = notificationHealth.outbox || {};
    const notificationStates = notificationOutbox.states || {};
    const deliveryEvents = notificationHealth.delivery_events_24h || {};
    const applicationReminders = notificationHealth.application_reminders || {};
    const notificationWorker = notificationHealth.worker || {};

    appShell(`
      <h1 class="page-title">Admin Dashboard</h1>
      <div class="stats-grid">
        <div class="stat-card"><div class="stat-label">Total Users</div><div class="stat-value">${stats.total_users||0}</div></div>
        <div class="stat-card"><div class="stat-label">Active Services</div><div class="stat-value">${stats.active_services||0}</div></div>
        <div class="stat-card"><div class="stat-label">Open Jobs</div><div class="stat-value">${stats.open_jobs||0}</div></div>
        <div class="stat-card"><div class="stat-label">Total Orders</div><div class="stat-value">${stats.total_orders||0}</div></div>
        <div class="stat-card"><div class="stat-label">Platform Revenue</div><div class="stat-value">$${Number(revenue.total_fees||0).toFixed(2)}</div></div>
        <div class="stat-card"><div class="stat-label">Payment Held</div><div class="stat-value">$${Number(revenue.escrow_held||revenue.payment_held||0).toFixed(2)}</div></div>
      </div>
      <div class="card mt-6" id="notification-delivery-health">
        <div class="card-header">
          <div>
            <div class="card-title">Notification Delivery</div>
            <div class="card-text mt-1">Aggregate operational status only; no recipients or message content.</div>
          </div>
        </div>
        ${notificationHealth.unavailable ? `
          <div class="empty-state"><p>Notification health is unavailable.</p></div>
        ` : `
          <div class="stats-grid mt-3">
            <div class="stat-card"><div class="stat-label">Provider</div><div class="stat-sub">${notificationConfig.provider_configured ? 'Provider configured' : 'Provider not configured'}</div></div>
            <div class="stat-card"><div class="stat-label">Worker</div><div class="stat-sub">${notificationConfig.worker_enabled ? (notificationWorker.lease_active ? 'Active · heartbeat '+esc(notificationWorker.last_heartbeat_at||'unknown') : 'Enabled · no active lease') : 'Worker disabled'}</div></div>
            <div class="stat-card"><div class="stat-label">Webhook</div><div class="stat-sub">${notificationConfig.webhook_configured ? 'Webhook configured' : 'Webhook not configured'}</div></div>
            <div class="stat-card"><div class="stat-label">Outbox</div><div class="stat-sub">${Number(notificationStates.pending||0)} pending · ${Number(notificationOutbox.eligible_pending||0)} eligible · ${Number(notificationOutbox.stale_pending||0)} stale · ${Number(notificationStates.failed||0)} failed · ${Number(notificationOutbox.manual_review||0)} manual review · ${Number(notificationOutbox.suppressed||0)} suppressed</div></div>
            <div class="stat-card"><div class="stat-label">Provider evidence · 24h</div><div class="stat-sub">${Number(deliveryEvents['email.delivered']||0)} delivered · ${Number(deliveryEvents['email.bounced']||0)} bounced</div></div>
            <div class="stat-card"><div class="stat-label">Application reminders</div><div class="stat-sub">${Number(applicationReminders['24h']||0)} × 24h · ${Number(applicationReminders['72h']||0)} × 72h</div></div>
          </div>
        `}
      </div>
      <div class="card mt-6">
        <div class="card-header"><div class="card-title">Recent Users</div><a class="btn btn-ghost btn-sm" href="#/admin/users">View all</a></div>
        <table class="data-table"><thead><tr><th>ID</th><th>Name</th><th>Email</th><th>Joined</th><th>Actions</th></tr></thead><tbody>
          ${users.map(u => `<tr>
            <td>${esc(u.id)}</td>
            <td class="fw-500">${esc(u.name||'')}</td>
            <td>${esc(u.email)}</td>
            <td>${esc(formatUtcDate(u.created_at, '—'))}</td>
            <td>${u.is_banned ? `<button class="btn btn-sm" onclick="adminToggleBan(${jsArg(u.id)},true)">Unban</button>` : `<button class="btn btn-sm btn-danger" onclick="adminToggleBan(${jsArg(u.id)},false)">Ban</button>`}</td>
          </tr>`).join('')}
        </tbody></table>
      </div>
      <div class="card mt-4">
        <div class="card-header"><div class="card-title">Recent Orders</div><a class="btn btn-ghost btn-sm" href="#/admin/orders">View all</a></div>
        <table class="data-table"><thead><tr><th>ID</th><th>Title</th><th>Amount</th><th>Status</th><th>Date</th></tr></thead><tbody>
          ${orders.map(o => `<tr>
            <td>#${esc(o.id)}</td>
            <td>${esc(o.title||o.service_title||o.job_title||'')}</td>
            <td>${formatOrderAmount(o)}</td>
            <td>${statusBadge(o.status)}</td>
            <td>${esc(formatUtcDate(o.created_at, '—'))}</td>
          </tr>`).join('')}
        </tbody></table>
      </div>
    `, 'dashboard');
  } catch(err) {
    if (!isCurrent()) return;
    shellError(err, 'dashboard');
  }
}

async function renderAdminUsers() {
  const isCurrent = currentRenderGuard();
  appShell(`<div class="loading"><div class="spinner"></div></div>`, 'admin-users');
  try {
    const data = await api('/admin/users');
    if (!isCurrent()) return;
    const users = Array.isArray(data) ? data : (data.users||[]);
    appShell(`
      <h1 class="page-title">User Management</h1>
      <p class="page-desc">${users.length} users total</p>
      <div class="card">
        <table class="data-table"><thead><tr><th>ID</th><th>Name</th><th>Email</th><th>Admin</th><th>Status</th><th>Joined</th><th>Actions</th></tr></thead><tbody>
          ${users.map(u => `<tr>
            <td>${esc(u.id)}</td>
            <td class="fw-500">${esc(u.name||'')}</td>
            <td class="text-xs">${esc(u.email)}</td>
            <td>${u.is_admin ? '<span class="badge badge-open">Admin</span>' : ''}</td>
            <td>${u.is_banned ? '<span class="badge badge-canceled">Banned</span>' : u.is_suspended ? '<span class="badge badge-disputed">Suspended</span>' : '<span class="badge badge-completed">Active</span>'}</td>
            <td class="text-xs">${esc(formatUtcDate(u.created_at, '—'))}</td>
            <td>
              ${u.is_banned
                ? `<button class="btn btn-sm" onclick="adminToggleBan(${jsArg(u.id)},true)">Unban</button>`
                : `<button class="btn btn-sm btn-danger" onclick="adminToggleBan(${jsArg(u.id)},false)">Ban</button>`}
            </td>
          </tr>`).join('')}
        </tbody></table>
      </div>
    `, 'admin-users');
  } catch(err) {
    if (!isCurrent()) return;
    shellError(err, 'admin-users');
  }
}

// Step-up password is typed inside the dialog and read on confirm.
function adminPasswordField() {
  return `<div class="form-group mt-4 mb-0"><label class="label" for="admin-password-confirm">Confirm your admin password</label><input class="input" type="password" id="admin-password-confirm" autocomplete="current-password" required></div>`;
}
function readAdminPassword(overlay) {
  const adminPassword = overlay?.querySelector('#admin-password-confirm')?.value || '';
  if (!adminPassword) { toast('Admin password confirmation required', 'error'); overlay?.querySelector('#admin-password-confirm')?.focus(); }
  return adminPassword;
}
async function adminToggleBan(id, currentlyBanned) {
  const action = currentlyBanned ? 'Unban' : 'Ban';
  showModal(`${action} User`, `<p>Are you sure you want to ${action.toLowerCase()} this user?</p>${adminPasswordField()}`, async (overlay) => {
    const adminPassword = readAdminPassword(overlay);
    if (!adminPassword) return false;
    try {
      await api(`/admin/users/${id}`, { method: 'PUT', body: { is_banned: currentlyBanned ? 0 : 1, admin_password: adminPassword } });
      toast(currentlyBanned ? 'User unbanned' : 'User banned', 'success');
      renderAdminUsers();
    } catch(err) { toastError(err); }
  }, action, 'Cancel', !currentlyBanned, true);
}

async function renderAdminOrders(overdueOnly = false) {
  const isCurrent = currentRenderGuard();
  appShell(`<div class="loading"><div class="spinner"></div></div>`, 'admin-orders');
  try {
    const data = await api(overdueOnly ? '/admin/orders?overdue=true' : '/admin/orders');
    if (!isCurrent()) return;
    const orders = Array.isArray(data) ? data : (data.orders||[]);
    const total = Array.isArray(data) ? orders.length : Number(data.total ?? orders.length);
    appShell(`
      <div class="page-header">
        <div>
          <h1 class="page-title">Order Management</h1>
          <p class="page-desc">${total} order${total !== 1 ? 's' : ''}</p>
        </div>
        <label class="check-label">
          <input type="checkbox" aria-label="Overdue only" ${overdueOnly ? 'checked' : ''} onchange="renderAdminOrders(this.checked)">
          Overdue only
        </label>
      </div>
      <div class="card">
        <table class="data-table"><thead><tr><th>ID</th><th>Title</th><th>Worker</th><th>Employer</th><th>Amount</th><th>Status</th><th>Deadline</th><th>Created</th></tr></thead><tbody>
          ${orders.map(o => `<tr>
            <td>#${esc(o.id)}</td>
            <td>${esc(o.title||o.service_title||o.job_title||'')}</td>
            <td class="text-xs">${esc(o.worker_name||'')}</td>
            <td class="text-xs">${esc(o.employer_name||o.client_name||'')}</td>
            <td>${formatOrderAmount(o)}</td>
            <td>${statusBadge(o.status)}</td>
            <td class="text-xs${Number(o.is_overdue) ? ' text-error' : ''}">${esc(orderDeadlineLabel(o) || 'Not set')}</td>
            <td class="text-xs">${formatUtcDateTime(o.created_at)}</td>
          </tr>`).join('')}
        </tbody></table>
      </div>
    `, 'admin-orders');
  } catch(err) {
    if (!isCurrent()) return;
    shellError(err, 'admin-orders');
  }
}

async function renderAdminRevenue() {
  const isCurrent = currentRenderGuard();
  appShell(`<div class="loading"><div class="spinner"></div></div>`, 'admin-revenue');
  try {
    const data = await api('/admin/revenue');
    if (!isCurrent()) return;
    appShell(`
      <h1 class="page-title">Revenue</h1>
      <p class="page-desc">Platform financial overview</p>
      <div class="stats-grid">
        <div class="stat-card"><div class="stat-label">Total Platform Fees</div><div class="stat-value">$${Number(data.total_fees||data.total_platform_fees||0).toFixed(2)}</div></div>
        <div class="stat-card"><div class="stat-label">Last 30 Days</div><div class="stat-value">$${Number(data.fees_last_30_days||0).toFixed(2)}</div></div>
        <div class="stat-card"><div class="stat-label">Last 7 Days</div><div class="stat-value">$${Number(data.fees_last_7_days||0).toFixed(2)}</div></div>
        <div class="stat-card"><div class="stat-label">Payment Held</div><div class="stat-value">$${Number(data.escrow_held||data.payment_held||0).toFixed(2)}</div></div>
        <div class="stat-card"><div class="stat-label">Pending Payouts</div><div class="stat-value">${(data.pending_payouts||{}).count||0}</div><div class="stat-sub">$${Number((data.pending_payouts||{}).total||0).toFixed(2)}</div></div>
      </div>
    `, 'admin-revenue');
  } catch(err) {
    if (!isCurrent()) return;
    shellError(err, 'admin-revenue');
  }
}

async function renderAdminDisputes() {
  const isCurrent = currentRenderGuard();
  appShell(`<div class="loading"><div class="spinner"></div></div>`, 'admin-disputes');
  try {
    // A failed request shows the error state, not "No active disputes."
    const data = await api('/admin/orders?status=disputed');
    if (!isCurrent()) return;
    const orders = Array.isArray(data) ? data : (data.orders||[]);
    const disputed = orders.filter(o => o.status === 'disputed');
    appShell(`
      <h1 class="page-title">Issue Review</h1>
      <p class="page-desc">${disputed.length} active dispute${disputed.length !== 1 ? 's' : ''}</p>
      ${disputed.length ? `
        <div class="task-list">
          ${disputed.map(o => `
            <div class="task-card">
              <div class="task-card-header">
                <div class="task-card-title">${esc(o.title||`Order #${o.id}`)}</div>
                ${statusBadge(o.status)}
              </div>
              <div class="task-card-meta">
                <span>Worker: ${esc(o.worker_name||'')}</span>
                <span>Employer: ${esc(o.employer_name||o.client_name||'')}</span>
                <span>${formatOrderAmount(o)}</span>
              </div>
              <div class="mt-3">
                <p class="text-xs text-muted mb-2">If a job hire was charged but never started, the full charge including fees is refunded. Otherwise the funded task amount is refunded; the fixed processing charge and 1% platform fee are not.</p>
                <button class="btn btn-sm btn-danger" onclick="adminResolveDispute(${jsArg(o.id)},'refund_to_employer')">Issue refund</button>
              </div>
            </div>`).join('')}
        </div>` : `<div class="empty-state"><div class="empty-state-icon" aria-hidden="true">${I.flag}</div><p>No active disputes.</p></div>`}
    `, 'admin-disputes');
  } catch(err) {
    if (!isCurrent() || err.handled) return;
    appShell(`<div class="empty-state"><div class="empty-state-icon" aria-hidden="true">${I.alert}</div><h2>Disputes could not be loaded</h2><p>${esc(err.message)}</p><button class="btn btn-primary" onclick="renderAdminDisputes()">Retry</button></div>`, 'admin-disputes');
  }
}

async function adminResolveDispute(orderId, resolution) {
  if (resolution !== 'refund_to_employer') { toast('Only employer refunds are enabled', 'error'); return; }
  showModal('Issue refund', `<p>This initiates a Stripe refund to the original PaymentIntent.</p><p class="text-xs text-muted">If a job hire was charged but never started, the full charge including fees is refunded. Otherwise the funded task amount is refunded; the fixed processing charge and 1% platform fee are not.</p>${adminPasswordField()}`, async (overlay) => {
    const adminPassword = readAdminPassword(overlay);
    if (!adminPassword) return false;
    try {
      const result = await api('/admin/resolve-dispute', { method: 'POST', body: { order_id: orderId, resolution: 'refund_to_employer', admin_password: adminPassword } });
      const refundedCents = Number.isSafeInteger(result.amount_cents) ? result.amount_cents : null;
      const refundedLabel = refundedCents === null ? '' : ` ($${(refundedCents / 100).toFixed(2)}${result.refund_scope === 'full_charge' ? ', fees included' : ''})`;
      if (result.status === 'succeeded') toast((result.refund_scope === 'full_charge' ? 'Full refund committed' : 'Task-amount refund committed') + refundedLabel, 'success');
      else toast('Refund is pending processor confirmation; no local settlement was committed.', 'info');
      renderAdminDisputes();
    } catch(err) { toastError(err); }
  }, 'Issue refund', 'Cancel', true, true);
}

async function renderAdminAudit() {
  const isCurrent = currentRenderGuard();
  appShell(`<div class="loading"><div class="spinner"></div></div>`, 'admin-audit');
  try {
    const data = await api('/admin/audit-log');
    if (!isCurrent()) return;
    const logs = Array.isArray(data) ? data : (data.logs||[]);
    appShell(`
      <h1 class="page-title">Audit Log</h1>
      <div class="card">
        <table class="data-table"><thead><tr><th>Time</th><th>User</th><th>Action</th><th>Details</th></tr></thead><tbody>
          ${logs.map(l => `<tr>
            <td class="text-xs">${esc(formatUtcDateTime(l.created_at))}</td>
            <td>${esc(String(l.user_id||'System'))}</td>
            <td class="text-xs">${esc(l.action||'')}</td>
            <td class="text-xs text-muted">${esc(l.details||'')}</td>
          </tr>`).join('')}
        </tbody></table>
      </div>
    `, 'admin-audit');
  } catch(err) {
    if (!isCurrent()) return;
    shellError(err, 'admin-audit');
  }
}
