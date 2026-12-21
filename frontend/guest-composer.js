function focusGuestTask() {
  toggleMobileMenu(false);
  document.getElementById('task-preview')?.remove();
  const field = document.getElementById('guided-task-need');
  field.closest('.lp-guided-intake').hidden = false;
  field.focus({preventScroll:true});
  field.labels[0].scrollIntoView({block:innerWidth < 960 ? 'start' : 'nearest'});
}

function parseFixedUsdDraftBudget(budget) {
  // Draft prefill only: never infer a fixed price from ranges, rates or prose.
  const match = budget.match(/^(?:\$\s*|USD\s*)?((?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d{1,2})?)(?:\s*USD)?$/i);
  return match ? match[1].replace(/,/g, '') : '';
}

// Job titles hold 100 characters: end a longer task on a whole word, never inside one.
function draftTitle(text) {
  text = text.trim().replace(/\s+/g, ' ');
  if (text.length <= 100) return text;
  const words = text.slice(0, 100).replace(/[\s,;:.-]*\s\S*$/, '');
  return words.slice(0, 99) + '…';
}

// One private task per tab. Only an opaque reference crosses the SPA auth boundary.
window.guestComposer = (() => {
  const key = 'ghh_guided_task_draft';
  let fallback, expiry;
  const card = () => document.getElementById('guided-task-intake');

  // window.open can clone sessionStorage. Never adopt a private draft from an opener.
  try {
    if (window.opener && performance.getEntriesByType('navigation')[0]?.type === 'navigate'
        && JSON.parse(sessionStorage.getItem(key))?.ref) sessionStorage.removeItem(key);
  } catch {}

  function forget() {
    clearTimeout(expiry);
    fallback = null;
  }

  function clear(expired = false) {
    forget();
    try { sessionStorage.removeItem(key); } catch {}
    const editor = card();
    if (editor) {
      document.getElementById('task-preview')?.remove();
      editor.querySelector('.draft-recovery')?.remove();
      if (!expired || editor.hidden) {
        fill({});
        editor.querySelector('details').open = false;
      }
      editor.hidden = false;
      if (!expired) focusGuestTask();
    }
    if (expired) {
      const subtitle = document.querySelector('.auth2-sub');
      if (subtitle && getQuery().get('redirect')?.startsWith('post-job?draft_ref=')) {
        document.querySelector('.auth2-title').textContent = 'Sign in to post a task';
        subtitle.textContent = 'Your draft expired. Start a new task on the homepage.';
      }
      toast('Your private draft expired.', 'info');
    }
  }

  function schedule(draft) {
    clearTimeout(expiry);
    expiry = setTimeout(() => current(), draft.expiresAt - Date.now());
  }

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
    schedule(draft);
    return draft;
  }

  function read() {
    try {
      const draft = fallback || JSON.parse(sessionStorage.getItem(key));
      if (draft && /^[a-f0-9]{32}$/.test(draft.ref)) return draft;
    } catch {}
  }

  function current() {
    const draft = read();
    if (!draft) return;
    if (Number.isFinite(draft.expiresAt) && Date.now() < draft.expiresAt) {
      schedule(draft);
      return draft;
    }
    clear(true);
  }

  function resolve(query) {
    const draft = current();
    if (Array.from(query.keys()).length === 1 && draft && draft.ref === query.get('draft_ref')) return draft;
  }

  function fill({task, helper, deliverable, timing, budget, category}) {
    for (const [id, value] of Object.entries({need:task, helper, deliverable, timing, budget})) {
      document.getElementById('guided-task-' + id).value = value || '';
    }
    card().dataset.category = category || '';
    card().dataset.suggested = task || deliverable ? 'yes' : '';
    setGuidedTaskIntakeError();
  }

  function example() {
    const sample = getTaskDraftTemplate('website_qa');
    fill({ task: sample.title, helper: sample.required_skills, category: sample.category,
      budget: sample.budget_amount, deliverable: 'Test the URL I provide from signup through email confirmation to the dashboard. Return notes for each step and screenshots of anything broken.' });
    card().dataset.suggested = '';
    card().querySelector('details').open = true;
    trackEvent('first_task_template_selected', { source: 'homepage_sample', template: 'website_qa' });
    focusGuestTask();
  }

  function preview(input) {
    input.category = card().dataset.category;
    if (!card().dataset.suggested) {
      input.deliverable ||= 'Return the result and a short note on how you checked it.';
      input.timing ||= 'Propose a delivery date in your application.';
    }
    fill(input);
    const { task, helper, deliverable, timing, budget } = input;
    const description = [
      task && `Outcome:\n${task}`,
      helper && `Type of human or agent needed:\n${helper}`,
      deliverable && `Evidence:\n${deliverable}`,
      timing && `Timing:\n${timing}`,
      budget && `Budget preference:\n${budget}`
    ].filter(Boolean).join('\n\n');
    const draft = save({ input, category: input.category, title: draftTitle(task || deliverable),
      description, required_skills: helper, budget_amount: parseFixedUsdDraftBudget(budget), budget_type: 'fixed' });
    mount();
    show(draft);
  }

  function mount() {
    const editor = card();
    editor.querySelector('.draft-recovery')?.remove();
    if (!current()?.input) return;
    const actions = document.createElement('div');
    actions.className = 'draft-recovery';
    actions.innerHTML = `<button class="btn btn-secondary">Recover draft</button><button class="btn btn-ghost">Clear draft</button>`;
    actions.firstElementChild.onclick = () => {
      const draft = current();
      if (!draft?.input) return;
      fill(draft.input);
      show(draft);
    };
    actions.lastElementChild.onclick = () => clear();
    editor.append(actions);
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
      <button class="btn btn-secondary" type="button">Edit draft</button>
      <button class="btn btn-ghost" type="button">Clear draft</button>`;
    panel.querySelector('.btn-ghost').onclick = () => clear();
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

  window.addEventListener('pageshow', current);
  function unrelated(query) {
    const draft = read();
    return draft && (Array.from(query.keys()).length !== 1 || draft.ref !== query.get('draft_ref'));
  }
  return { preview, resolve, forget, mount, example, unrelated, discardPrivate() { if (read()) clear(); } };
})();
