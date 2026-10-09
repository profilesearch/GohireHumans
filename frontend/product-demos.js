/* Native, illustrative product walkthroughs. No account actions or dependencies.
 * Markup: <div class="ghh-demo" data-demo="hire"></div> (hire | earn).
 * render(t) is deterministic; only opacity, transform and typed text animate.
 */
(function () {
  'use strict';
  var TASK = 'Test my landing-page signup flow';
  var COVER = 'I can test it on iPhone and Android today and send a short issue list with screenshots.';
  var NOTES = 'Tested signup on iPhone and Android. 3 issues found, with steps to reproduce and screenshot links.';
  var DEMOS = {
    hire: {
      label: 'how hiring works',
      text: 'Animated walkthrough of hiring on GoHireHumans: describe a task, post it for free, review applicants and every fee before you confirm a hire, then approve the delivered work to release the payout. Illustrative example.',
      steps: ['Describe', 'Hire', 'Approve'],
      headings: ['Describe the task.', 'Hire who fits.', 'Approve the result.'],
      subs: ['Posting is free. Nothing is published until you post.', 'See every fee before you confirm the hire.', 'Payout is released after you approve the work.'],
      duration: 31,
      starts: [0, 11.5, 23],
      scenes: [0, 6, 11.5, 15.5, 23],
      states: ['describe', 'post', 'applicants', 'fees', 'approve'],
      still: 19.5,
      typing: [['need', 1.5, 16]],
      done: 26.7,
      clicks: [['build', 5.5], ['post', 9], ['hire', 15], ['fund', 20.5], ['approve', 26.5]]
    },
    earn: {
      label: 'how earning works',
      text: 'Animated walkthrough of earning on GoHireHumans: set up payouts through Stripe for free, apply to a paid job, deliver the work, and get the listed payout after the buyer approves it. Illustrative example.',
      steps: ['Set up', 'Apply', 'Deliver'],
      headings: ['Set up payouts.', 'Apply to paid jobs.', 'Deliver. Get paid.'],
      subs: ['Free through Stripe. Nothing is charged.', "Say how you'll deliver the result the buyer asked for.", 'After the buyer approves, you get the listed payout.'],
      duration: 35,
      starts: [0, 6, 19.5],
      scenes: [0, 6, 9.5, 19.5, 29.5],
      states: ['payouts', 'browse', 'apply', 'deliver', 'paid'],
      still: 32,
      typing: [['cover', 10.7, 18], ['notes', 20.5, 18]],
      clicks: [['connect', 3.5], ['apply', 9], ['application', 17], ['deliver', 27.25]]
    }
  };
  // Pacing: the step copy and the panel change together; every panel holds
  // >=2.5s before its click and every result >=1.5s before the next change.
  // Hire (31s): empty form 0-1.5, task typed 1.5-3.5 and held to 5.5;
  // draft 6-9, 'Job posted!' 9.2-11.2; applicants 11.5-15; fee rows one by
  // one 16.3-17.7, full table held to 20.5, 'funded' 20.7-23; submission
  // 23-26.5, approved + released 26.7-31 (the last hold doubles as the pause).
  // Earn (35s): payouts card 0-3.5, connected 3.7-5.7; job 6-9; cover typed
  // 10.7-15.5 and held to 17, submitted 17.2-19.2; notes typed 20.5-25.9 and
  // held to 27.25, submitted 27.45-29.2; payment-released notification 29.5-35.
  var FADE = 0.35;
  var live = [];
  var viewed = {};
  var observer = null;
  var motion = window.matchMedia ? window.matchMedia('(prefers-reduced-motion: reduce)') : null;
  // No observer: show a useful still rather than an inert Play button.
  function staticMode() { return !!(motion && motion.matches) || !('IntersectionObserver' in window); }

  // Exactly one diagnostic per allow-listed name for this page lifetime,
  // even after an SPA rebuild; only a real in-view animation frame calls this.
  function track(name) {
    if (viewed[name]) return;
    viewed[name] = true;
    try { if (typeof window.gtag === 'function') window.gtag('event', 'product_demo_view', { demo: name }); } catch (e) {}
  }
  function controllerFor(node) {
    for (var i = 0; i < live.length; i++) if (live[i].node === node) return live[i];
    return null;
  }
  function dispose(c) {
    c.stop();
    c.disposed = true;
    c.button.removeEventListener('click', c.onToggle);
    if (observer) observer.unobserve(c.node);
    var i = live.indexOf(c);
    if (i >= 0) live.splice(i, 1);
    if (!live.length && observer) { observer.disconnect(); observer = null; }
  }
  function sweep() {
    for (var i = live.length - 1; i >= 0; i--) if (!live[i].node.isConnected) dispose(live[i]);
  }
  function getObserver() {
    if (observer || !('IntersectionObserver' in window)) return observer;
    observer = new IntersectionObserver(function (entries) {
      entries.forEach(function (entry) {
        var c = controllerFor(entry.target);
        if (!c) return;
        if (!c.node.isConnected) { dispose(c); return; }
        c.visible = entry.isIntersecting && entry.intersectionRatio >= 0.4;
        c.reconcile();
      });
    }, { threshold: [0, 0.4] });
    return observer;
  }

  function button(text, key, secondary) {
    return '<span class="btn ' + (secondary ? 'btn-secondary' : 'btn-primary') + '"' + (key ? ' data-press="' + key + '"' : '') + '>' + text + '</span>';
  }
  function field(label, value, typed) {
    return '<div class="form-group"><div class="label">' + label + '</div><div class="' + (typed ? 'textarea' : 'input') + '"' + (typed ? ' data-type="' + typed + '"' : '') + '>' + value + '</div></div>';
  }
  function title(text) { return '<h4 class="page-title">' + text + '</h4>'; }
  function scene(body) { return '<div class="ghh-demo-scene"><div class="ghh-demo-card">' + body + '</div></div>'; }
  function toast(text, at) { return '<div class="toast toast-success" data-at="' + at + '">' + text + '</div>'; }
  function applicant(name, initials, message, key) {
    return '<div class="applicant-card"><div class="applicant"><div class="avatar-md">' + initials + '</div><div class="applicant-body"><div class="applicant-head"><strong>' + name + '</strong><span class="badge badge-reserved">pending</span></div><p class="applicant-message">' + message + '</p></div>' + button('Hire', key) + '</div></div>';
  }
  function hireScenes() {
    return scene(title('Build a task draft') + '<p>Describe it in one sentence. Posting is free and needs no card.</p>' + field('What do you need done?', '', 'need') + button('Build my draft', 'build')) +
      scene(title('Post a Job') + '<div class="safety-notice"><strong>No payment required to post</strong><p>Payment is only needed when you\'re ready to hire a worker. Review all applicants first.</p></div>' + field('Job Title *', TASK) + '<div class="form-row">' + field('Category *', 'Testing') + field('Budget ($) *', '60.00') + '</div>' + button('Post Job', 'post') + toast('Job posted!', 9.2)) +
      scene('<div class="ghh-demo-eyebrow">Testing · $60.00 fixed</div>' + title(TASK) + '<p>2 applicants · 2 ready to hire</p>' + applicant('Maya R.', 'MR', COVER, 'hire') + applicant('Daniel K.', 'DK', "I'll record each step on desktop and mobile and flag anything confusing.")) +
      scene('<div class="modal">' + title('Confirm Hire') + '<p>Hiring this worker will start the configured payment workflow for the first milestone.</p><div class="fee-breakdown fee-breakdown--boxed">' +
        '<div data-at="16.3"><span>Service amount</span><span>$60.00</span></div><div data-at="16.75"><span>GoHireHumans fee (1%)</span><span>$0.60</span></div><div data-at="17.2"><span>Processing fee (3%)</span><span>$1.80</span></div><div class="fee-breakdown-total" data-at="17.65"><span>Total charged</span><span>$62.40</span></div></div><div class="modal-actions">' + button('Cancel', '', true) + button('Confirm &amp; Fund Payment', 'fund') + '</div></div>' + toast('Worker hired! Payment funded.', 20.7)) +
      scene(title(TASK) + '<div class="detail-meta"><span class="badge badge-submitted" data-status>submitted</span><span>Order #128</span></div><div class="sub-card"><strong>Worker\'s Submission</strong><p>' + NOTES + '</p></div><div class="modal-actions">' + button('Approve Payment', 'approve') + button('Request Revision', '', true) + '</div>' + toast('Order approved! Payment released.', 26.7));
  }
  function earnScenes() {
    return scene(title('Receive Payments') + '<p>Connect your bank account to receive payouts for accepted work after the buyer reviews and releases payment. Finish payout setup before applying to jobs. Setup is free through Stripe; nothing is charged.</p><div class="ghh-demo-ready" data-at="3.7"><span class="badge badge-completed">Bank account connected</span></div>' + button('Connect Bank Account', 'connect')) +
      scene(title('Browse Jobs') + '<p>1 job accepting applications · newest first</p><div class="job-card"><div class="job-card-cat">Testing · New paid job</div><h4 class="job-card-title">' + TASK + '</h4><div class="job-card-meta">Remote · 2h ago</div><div class="task-card-skills"><span class="skill-tag">website testing</span><span class="skill-tag">mobile QA</span></div><div class="ghh-demo-job-bottom"><strong class="job-budget">$60.00 fixed</strong><span class="badge badge-open">open</span>' + button('Apply now', 'apply') + '</div></div>') +
      scene(title('Apply to This Job') + '<p>Apply in about 2 minutes. Strong applications are specific, short, and tied to the buyer\'s requested deliverable.</p>' + field('Cover Message *', '', 'cover') + '<div class="modal-actions">' + button('Cancel', '', true) + button('Submit Application', 'application') + '</div>' + toast('Application submitted!', 17.2)) +
      scene(title('Submit Deliverables') + field('Work description / delivery notes', '', 'notes') + '<div class="modal-actions">' + button('Cancel', '', true) + button('Submit for Review', 'deliver') + '</div><div class="ghh-demo-ready" data-at="27.45"><span class="badge badge-submitted">submitted</span></div>') +
      scene(title('Notifications') + '<div class="notif-item unread"><strong class="notif-item-title">Order completed — payment released!</strong><p class="notif-item-body">Order #128 is complete. $60.00 earned. Platform margin is paid by the employer.</p><div class="notif-item-time">Just now</div></div><div class="notif-item"><strong class="notif-item-title">You\'ve been hired!</strong><p class="notif-item-body">You\'ve been hired for: ' + TASK + '</p><div class="notif-item-time">Yesterday</div></div>');
  }

  function progress(t, start, length) { return Math.max(0, Math.min(1, (t - start) / length)); }
  function appear(node, t, start) {
    var p = progress(t, start, 0.2);
    node.style.opacity = String(p);
    node.style.transform = 'translateY(' + (4 * (1 - p)) + 'px)';
  }
  var TYPED = { need: TASK, cover: COVER, notes: NOTES };
  function typed(node, text, t, start, rate) {
    if (!node) return;
    var count = Math.max(0, Math.min(text.length, Math.floor((t - start) * rate)));
    var value = text.slice(0, count);
    if (node.textContent !== value) node.textContent = value;
    // A caret only while the text is being typed.
    if (t >= start && count < text.length) node.setAttribute('data-typing', '');
    else node.removeAttribute('data-typing');
  }
  function stylesheet() {
    if (document.querySelector('link[data-product-demos], link[href="/product-demos.css"]')) return;
    var link = document.createElement('link');
    link.rel = 'stylesheet';
    link.href = '/product-demos.css';
    link.setAttribute('data-product-demos', '');
    document.head.appendChild(link);
  }
  function setup(node) {
    var name = node.getAttribute('data-demo');
    var meta = Object.prototype.hasOwnProperty.call(DEMOS, name) ? DEMOS[name] : null;
    if (!meta || node.getAttribute('data-demo-ready')) return;
    stylesheet();
    node.setAttribute('data-demo-ready', '1');
    var copy = '';
    var steps = '';
    for (var i = 0; i < 3; i++) {
      copy += '<div class="ghh-demo-say"><p class="ghh-demo-label">Step ' + (i + 1) + ' · ' + meta.steps[i] + '</p><h3 class="ghh-demo-heading">' + meta.headings[i] + '</h3><p class="ghh-demo-sub">' + meta.subs[i] + '</p></div>';
      steps += '<div><span>' + meta.steps[i] + '</span><div class="ghh-demo-track"><i></i></div></div>';
    }
    node.innerHTML = '<div class="ghh-demo-copy"><div class="ghh-demo-words">' + copy + '</div><div class="ghh-demo-stepper" aria-hidden="true">' + steps + '</div></div><div class="ghh-demo-window"><div class="ghh-demo-panel" aria-hidden="true"><div class="ghh-demo-bar"><span>GoHireHumans<span class="ghh-demo-dot">.</span></span><span>' + (name === 'hire' ? 'For clients' : 'For workers') + '</span></div><div class="ghh-demo-stage">' + (name === 'hire' ? hireScenes() : earnScenes()) + '</div></div><div class="ghh-demo-caption"><span>Illustrative example.</span><button type="button" class="ghh-demo-toggle" aria-label="Play animation: ' + meta.label + '">Play</button></div></div><p class="ghh-demo-description">' + meta.text + '</p>';
    var says = node.querySelectorAll('.ghh-demo-say');
    var scenes = node.querySelectorAll('.ghh-demo-scene');
    var reveals = node.querySelectorAll('[data-at]');
    var presses = node.querySelectorAll('[data-press]');
    var bars = node.querySelectorAll('.ghh-demo-track i');
    var typing = [];
    for (var y = 0; y < meta.typing.length; y++) typing.push(node.querySelector('[data-type="' + meta.typing[y][0] + '"]'));
    var status = node.querySelector('[data-status]');
    var btn = node.querySelector('.ghh-demo-toggle');
    var DURATION = meta.duration;
    var c = { node: node, name: name, meta: meta, time: 0, step: 1, state: meta.states[0], running: false, visible: false, frames: 0, loops: 0, choice: null, raf: null, last: null };
    // Fade in at `start` and out just before `end`; the first item of a loop
    // is shown at once on first view and fades in on every later pass.
    function shown(t, start, end, first) {
      var fadeIn = first && !c.loops ? 1 : progress(t, start, FADE);
      return fadeIn * (1 - progress(t, end - FADE, FADE));
    }
    c.render = function (t) {
      var step = t >= meta.starts[2] ? 2 : (t >= meta.starts[1] ? 1 : 0);
      var active = 0;
      for (var j = 0; j < scenes.length; j++) {
        if (t >= meta.scenes[j]) active = j;
        var v = shown(t, meta.scenes[j], j === scenes.length - 1 ? DURATION : meta.scenes[j + 1], j === 0);
        scenes[j].style.opacity = String(v);
        scenes[j].style.transform = 'translateY(' + (4 * (1 - v)) + 'px)';
      }
      for (var k = 0; k < 3; k++) {
        var w = k === step ? shown(t, meta.starts[k], k === 2 ? DURATION : meta.starts[k + 1], k === 0) : 0;
        says[k].style.opacity = String(w);
        says[k].style.visibility = w > 0 ? 'visible' : 'hidden';
        bars[k].style.transform = 'scaleX(' + (k < step ? 1 : (k > step ? 0 : progress(t, meta.starts[k], (k === 2 ? DURATION : meta.starts[k + 1]) - meta.starts[k]))) + ')';
      }
      for (var r = 0; r < reveals.length; r++) appear(reveals[r], t, Number(reveals[r].getAttribute('data-at')));
      for (var b = 0; b < presses.length; b++) {
        var scale = 1;
        for (var a = 0; a < meta.clicks.length; a++) {
          if (meta.clicks[a][0] === presses[b].getAttribute('data-press')) {
            var dt = t - meta.clicks[a][1];
            if (dt >= 0 && dt < 0.2) scale = 1 - 0.035 * Math.sin(dt / 0.2 * Math.PI);
          }
        }
        presses[b].style.transform = 'scale(' + scale + ')';
      }
      for (var q = 0; q < typing.length; q++) typed(typing[q], TYPED[meta.typing[q][0]], t, meta.typing[q][1], meta.typing[q][2]);
      if (status) {
        var done = t >= meta.done;
        status.textContent = done ? 'completed' : 'submitted';
        status.className = 'badge ' + (done ? 'badge-completed' : 'badge-submitted');
      }
      c.step = step + 1;
      c.state = meta.states[active];
    };
    c.control = function () {
      btn.textContent = c.running ? 'Pause' : 'Play';
      btn.setAttribute('aria-label', (c.running ? 'Pause' : 'Play') + ' animation: ' + meta.label);
      btn.setAttribute('aria-pressed', c.running ? 'true' : 'false');
      node.setAttribute('data-demo-running', c.running ? 'true' : 'false');
    };
    c.stop = function () {
      if (c.raf !== null) window.cancelAnimationFrame(c.raf);
      c.raf = null;
      c.last = null;
      c.running = false;
      c.control();
    };
    c.tick = function (now) {
      c.raf = null;
      if (!c.running) return;
      if (!node.isConnected) { dispose(c); return; }
      if (c.last !== null) {
        c.time += (now - c.last) / 1000;
        if (c.time >= DURATION) { c.time %= DURATION; c.loops++; }
      }
      c.last = now;
      c.render(c.time);
      c.frames++;
      track(name);
      c.raf = window.requestAnimationFrame(c.tick);
    };
    c.reconcile = function () {
      if (c.disposed) return;
      // Explicit Pause survives scrolling and preference changes. Reduced
      // motion always stays static; restore the saved choice when it clears.
      btn.hidden = staticMode();
      if (staticMode()) { c.stop(); c.render(meta.still); return; }
      c.render(c.time);
      if (!c.visible || document.hidden || c.choice === 'pause') { c.stop(); return; }
      if (!c.running) {
        c.running = true;
        c.last = null;
        c.raf = window.requestAnimationFrame(c.tick);
        c.control();
      }
    };
    c.button = btn;
    c.onToggle = function () {
      c.choice = c.running ? 'pause' : 'play';
      c.reconcile();
    };
    btn.addEventListener('click', c.onToggle);
    c.render(staticMode() ? meta.still : 0);
    btn.hidden = staticMode();
    c.control();
    live.push(c);
    var io = getObserver();
    if (io) io.observe(node);
  }
  function init(root) {
    sweep();
    var nodes = (root || document).querySelectorAll('.ghh-demo[data-demo]');
    for (var i = 0; i < nodes.length; i++) setup(nodes[i]);
  }
  function reconcileAll() {
    sweep();
    live.forEach(function (c) { c.reconcile(); });
  }
  if (motion) {
    if (motion.addEventListener) motion.addEventListener('change', reconcileAll);
    else if (motion.addListener) motion.addListener(reconcileAll);
  }
  document.addEventListener('visibilitychange', reconcileAll);
  window.addEventListener('hashchange', function () { setTimeout(sweep, 0); setTimeout(sweep, 1500); });
  window.initProductDemos = init;
  // Read-only snapshots: never render, start, sweep or mutate a controller.
  window.productDemosState = function () {
    return live.map(function (c) { return { name: c.name, time: c.time, step: c.step, state: c.state, running: c.running, visible: c.visible, frames: c.frames }; });
  };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', function () { init(); });
  else init();
})();
