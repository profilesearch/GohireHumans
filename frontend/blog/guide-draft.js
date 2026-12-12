// The only draft inputs here are public template choices. Never read personal
// text, page parameters or a referrer into the link or the diagnostic event.
(() => {
  const link = document.querySelector('a[data-guide-draft]');
  if (!link) return;
  const base = link.getAttribute('href');
  const phone = base === '/#/post-job?template=local_verification';
  if (!phone && base !== '/#/post-job?template=ai_review') return;
  const entry = phone ? 'find_help' : 'write_brief';
  const template = phone ? 'local_verification' : 'ai_review';
  const scopes = phone
    ? ['Opening hours', 'Pickup availability']
    : ['Three claims', 'Five claims'];
  const editor = document.createElement('details');
  editor.className = 'disclosure';
  editor.innerHTML = `
    <summary>Customize this example</summary>
    <div>
      <label class="label" for="guide-scope">Scope</label>
      <select class="select mb-2" id="guide-scope">
        <option value="">Choose a scope</option>
        ${scopes.map(s => `<option>${s}</option>`).join('')}
      </select>
      <label class="label" for="guide-timing">Deliver after hiring</label>
      <select class="select mb-2" id="guide-timing">
        <option value="">Choose timing</option>
        <option>Within 48 hours</option>
        <option>Within 72 hours</option>
      </select>
    </div>
    <p><output for="guide-scope guide-timing"></output></p>`;
  link.parentElement.before(editor);
  const [scope, timing] = editor.querySelectorAll('select');
  const output = editor.querySelector('output');
  const track = name => window.gtag?.('event', name, { guide_entry: entry, template });
  link.addEventListener('click', () => track('post_task_cta_click'));

  // Count a rendered preview with scope, evidence and timing once per guide
  // view, not a template click, job publication or funded order.
  let counted = false;
  editor.addEventListener('change', () => {
    const subject = scopes[scope.selectedIndex - 1];
    const hours = [48, 72][timing.selectedIndex - 1];
    if (!subject || !hours) {
      link.setAttribute('href', base);
      output.textContent = 'Choose both options to customize the draft, or open the standard template.';
      return;
    }
    const description = phone
      ? `Call the public business number I provide to check Saturday ${subject.toLowerCase()}. Return a call log within ${hours} hours of hiring with the local time, answer and any uncertainty. Record no answer rather than guessing. Do not share private information.`
      : `Check ${subject.toLowerCase()} in one product description against the manufacturer’s public specifications. Return a table within ${hours} hours of hiring with each claim, a source link and passage, verdict and suggested correction. Flag unresolved claims rather than guessing.`;
    output.textContent = description;
    link.setAttribute('href', base + '&draft_description=' + encodeURIComponent(description));
    if (!counted) {
      counted = true;
      track('guide_draft_qualified');
    }
  });
})();
