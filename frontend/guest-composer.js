// One private task per tab. Only an opaque reference crosses the SPA auth boundary.
window.guestComposer = (() => {
  const key = 'ghh_guided_task_draft';
  let fallback;

  function save(fields) {
    const ref = Array.from(crypto.getRandomValues(new Uint8Array(16)), byte => byte.toString(16).padStart(2, '0')).join('');
    const draft = { ...fields, ref, expiresAt: Date.now() + 30 * 60 * 1000 };
    fallback = null;
    try {
      sessionStorage.setItem(key, JSON.stringify(draft));
    } catch {
      // No URL/localStorage fallback. Same document only; warn before leaving.
      draft.memoryOnly = true;
      fallback = draft;
    }
    return draft;
  }

  function current() {
    try {
      const draft = fallback || JSON.parse(sessionStorage.getItem(key));
      if (!draft || !/^[a-f0-9]{32}$/.test(draft.ref)) return;
      if (Number.isFinite(draft.expiresAt) && Date.now() < draft.expiresAt) return draft;
      clearStoredGuidedTaskDraft();
    } catch {}
  }

  function resolve(query) {
    const draft = current();
    if (query.size === 1 && draft && draft.ref === query.get('draft_ref')) return draft;
  }

  function preview(input) {
    const { task, helper, deliverable, timing, budget } = input;
    const description = [
      task && `Outcome:\n${task}`,
      helper && `Type of human or agent needed:\n${helper}`,
      deliverable && `Evidence:\n${deliverable}`,
      timing && `Timing:\n${timing}`,
      budget && `Budget preference (review before publishing):\n${budget}`
    ].filter(Boolean).join('\n\n');
    const draft = save({ input, title: (task || deliverable).replace(/\s+/g, ' ').slice(0, 100),
      description, required_skills: helper, budget_amount: parseFixedUsdDraftBudget(budget), budget_type: 'fixed' });
    show(draft);
  }

  function show(draft) {
    const card = document.getElementById('guided-task-intake');
    const panel = document.createElement('section');
    panel.id = 'task-preview';
    panel.className = 'lp-guided-intake';
    panel.setAttribute('aria-labelledby', 'preview-heading');
    const { task, deliverable, timing } = draft.input;
    const missing = [!task && 'Outcome', !deliverable && 'Evidence', !timing && 'Timing'].filter(Boolean);
    panel.innerHTML = `
      <h2 id="preview-heading" tabindex="-1">Your task preview</h2>
      <strong>${esc(draft.title)}</strong>
      <div class="draft-description">${esc(draft.description)}</div>
      ${missing.length ? `<p>Still to add: ${missing.join(' · ')}</p>` : ''}
      <strong>Proposed payout: ${draft.budget_amount ? '$' + esc(draft.budget_amount) : 'Set a fixed amount before posting'}</strong>
      <p>Nothing has been posted or charged. Sign in to finish the details and review before posting for applicants.</p>
      <p>${draft.memoryOnly ? 'Storage unavailable. Reloading will lose this draft.' : 'Private to this tab for 30 minutes.'}</p>
      <button class="btn btn-primary" type="button">Continue to sign in</button>
      <button class="btn btn-secondary" type="button">Edit draft</button>`;
    panel.querySelector('.btn-primary').onclick = () => navigate('#/post-job?draft_ref=' + draft.ref);
    panel.querySelector('.btn-secondary').onclick = () => {
      card.querySelector('details').open = true;
      focusGuestTask();
    };
    card.hidden = true;
    card.after(panel);
    const heading = panel.querySelector('h2');
    heading.focus({ preventScroll: true });
    heading.scrollIntoView({block: 'start'});
  }

  return { preview, resolve, forget() { fallback = null; } };
})();
