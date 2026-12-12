// Advisory only. No post interception; the seller chooses whether to switch forms.
(() => {
  const pitch = /^(?:hire me\b|(?:my )?(?:résumé|resume|cv)\s*[:–-]|(?:i(?: am|['’]m) )?(?:looking for (?:work|a job)|available for (?:work|hire)|seeking (?:work|employment))\b|i (?:offer|provide|specialize in|can help you|will (?:write|build|create|test|design|translate|edit|manage|develop))\b|i(?: am|['’]m) (?:an? )?(?:experienced|freelance|professional|skilled|certified)\b|i have \d+\+? years? (?:of )?experience\b)/i;
  const hiring = /\b(?:i|we) (?:need|want to hire|am hiring|are hiring)\b|\blooking for someone\b/i;

  function suggest() {
    const title = document.getElementById('job-title');
    const description = document.getElementById('job-description');
    if (!title || !description || title.form.querySelector('[data-role-check]')) return;
    const hint = document.createElement('div');
    hint.dataset.roleCheck = '';
    hint.className = 'callout mb-4';
    hint.innerHTML = `<p class="mb-3">Are you hiring or offering a service? A job asks for applicants. A service tells buyers what you can deliver.</p>
      <div class="cluster"><button type="button" class="btn btn-secondary">I need help</button>
      <button type="button" class="btn btn-primary">I offer help</button></div>
      <p class="form-help">Offering help? Review your text in a service listing. Remove private details. Buyers can order only after free payout setup.</p>`;
    const check = () => {
      const fields = [title.value.trim(), description.value.trim()];
      hint.hidden = !fields.some(text => pitch.test(text)) || fields.some(text => hiring.test(text));
    };
    const [buyer, seller] = hint.querySelectorAll('button');
    buyer.onclick = () => {
      title.form.removeEventListener('input', check);
      hint.hidden = true;
      description.focus();
    };
    seller.onclick = () => {
      title.form.dataset.offerHelp = 'yes';
      postServiceIntent('job_role_check');
    };
    check();
    description.closest('.form-group').after(hint);
    title.form.addEventListener('input', check);
  }

  // Capture only the outgoing, explicitly marked form. No URL or storage transfer.
  function handoff() {
    const form = document.querySelector('form[data-offer-help="yes"]');
    if (!form) return;
    const fields = form.elements;
    const values = {
      title: fields.title.value, description: fields.description.value,
      category: fields.category.value, tags: fields.required_skills.value
    };
    return () => {
      for (const [name, value] of Object.entries(values)) {
        document.getElementById('service-' + name).value = value;
      }
    };
  }
  window.jobRole = { suggest, handoff };
  suggest();
})();
