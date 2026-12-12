// Show payout-ready applicants first when hiring is live; /hire re-checks.
function jobAcceptsHires(job) {
  return ['open', 'reviewing'].includes(job.status) && job.hiring_enabled === true
    && !(job.budget_type === 'hourly' && !HOURLY_JOB_HIRING_ENABLED);
}

function applicantList(job, apps) {
  const accepting = ['open', 'reviewing'].includes(job.status);
  if (!apps.length && accepting) return `
    <div class="empty-state">
      <div class="empty-state-icon" aria-hidden="true">${I.inbox}</div>
      <h2>No applications yet</h2>
      <p>Wait for applications. You can review your post now. No card is needed to compare applicants.</p>
      <a class="btn btn-secondary" href="#/jobs/${esc(String(job.id))}">View Job Post</a>
    </div>`;
  const count = `${apps.length} applicant${apps.length !== 1 ? 's' : ''}`;
  const cards = list => list.map(a => applicantCard(job, a)).join('');
  if (!jobAcceptsHires(job)) {
    const next = accepting ? 'You can review applications, but hiring is unavailable.'
      : job.status === 'canceled' ? 'This job is closed.' : 'Hiring is closed. <a href="#/orders">Check orders for delivery updates</a>.';
    return `<p class="page-desc">${count}</p><p class="mb-4">${next}</p>${cards(apps)}`;
  }
  const open = a => ['pending', 'shortlisted'].includes(a.status);
  const ready = apps.filter(a => open(a) && a.worker_payout_ready === true);
  const waiting = apps.filter(a => open(a) && a.worker_payout_ready !== true);
  const rest = apps.filter(a => !open(a));
  // Display only server suggestions. Leave every other applicant in API order within their group.
  const rank = a => [1, 2, 3].includes(a.suggested_rank) ? a.suggested_rank : Infinity;
  ready.sort((a, b) => rank(a) - rank(b));
  const group = (title, list) => list.length ? `<h2 class="dash-section-title mt-6">${title} (${list.length})</h2>${cards(list)}` : '';
  const next = ready.length
    ? `<div class="callout"><strong>Compare applicants against your brief.</strong><p>Payout setup is not a skills check. Choose Hire to check your card and review the total before confirming. Eligibility is checked again at hire.</p></div>`
    : `<div class="app-notice app-notice--boxed">${I.alert}<span>${waiting.length
      ? 'No applicant can be hired yet. Wait for a worker to finish payout setup or for new applicants.'
      : 'No active applicants remain. Wait for new applications.'}</span></div>`;
  return `<p class="page-desc">${count} · ${ready.length} ready to hire</p>${next}
    ${group('Ready to hire', ready)}${group('Waiting on payout setup', waiting)}${group('Other applicants', rest)}`;
}
function applicantCard(job, a) {
  const suggested = jobAcceptsHires(job) && a.worker_payout_ready === true && ['pending', 'shortlisted'].includes(a.status)
    && [1, 2, 3].includes(a.suggested_rank);
  const reasons = Array.isArray(a.suggestion_reasons) ? a.suggestion_reasons.join(' · ') : '';
  return `
        <div class="card mb-4">
          <div class="applicant" data-application="${esc(String(a.id))}">
            <div class="avatar-md" aria-hidden="true">${esc((a.worker_name||'?').slice(0,2).toUpperCase())}</div>
            <div class="applicant-body">
              <div class="applicant-head">
                <strong class="applicant-name">${esc(a.worker_name||'Worker')}</strong>
                ${a.worker_rating ? `<span>${stars(a.worker_rating)}</span>` : ''}
                ${statusBadge(a.status||'pending')}
              </div>
              ${suggested ? `<p class="text-sm"><strong>Suggested #${a.suggested_rank}</strong> ${esc(reasons)}</p>` : ''}
              <p class="applicant-message">${esc(a.cover_message||'')}</p>
              ${safeExternalHref(a.portfolio_url) ? `<a class="text-sm" href="${esc(safeExternalHref(a.portfolio_url))}" target="_blank" rel="noopener">View Portfolio →</a>` : ''}
            </div>
            <div class="applicant-actions">
              ${applicantHireAction(job, a)}
            </div>
          </div>
        </div>`;
}

// Guidance only. The order view retains its existing role and state checks for all actions.
function buyerNext(order, detail = false) {
  if (!state.user?.id || String(order.employer_id) !== String(state.user.id) || order.hourly_contract
      || order.contract_type === 'hourly' || order.budget_type === 'hourly') return '';
  const missed = orderDeadlineLabel(order).startsWith('Overdue');
  const steps = {
    pending: ['Check order status', 'Check funding details before starting another order. Contact support if the status is unclear.'],
    in_progress: missed
      ? ['Check the missed deadline', 'If work is missing, use Dispute to explain the issue.']
      : ['Wait for delivery', 'Review the submission against your brief when it arrives.'],
    submitted: ['Review the delivery', 'Compare the submission with the agreed work before releasing payment. For changes, choose Request Revision. For an unresolved issue, choose Dispute.'],
    revision_requested: missed
      ? ['Check the missed deadline', 'Contact support if the revised work is overdue.']
      : ['Wait for revised work', 'Check the next submission against your revision request.'],
    disputed: ['Check dispute updates', 'Check your notifications and contact support with the order number if you need help.'],
  };
  const step = steps[order.status];
  if (!Array.isArray(step)) return '';
  return detail ? `<div class="buyer-next callout mb-4"><strong>${step[0]}</strong><p>${step[1]}</p></div>`
    : `<p class="buyer-next text-sm mt-2">${step[0]}</p>`;
}
