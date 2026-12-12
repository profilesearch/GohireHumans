(() => {
  const read = async path => {
    try {
      const res = await fetch(window.GOHIREHUMANS_API_URL + path, { credentials: 'omit' });
      if (res.ok) return await res.json();
    } catch (_) { /* Leave the unavailable message in place. */ }
  };
  read('/platform/stats').then(stats => {
    const count = stats?.accepting_jobs;
    if (Number.isSafeInteger(count) && count >= 0) {
      document.getElementById('accepting-jobs-count').textContent = count.toLocaleString('en-US');
    }
  });
  const list = document.getElementById('worker-countries');
  if (list) read('/payments/connect-countries').then(data => {
    const countries = data?.countries;
    if (Array.isArray(countries) && countries.length && countries.every(c =>
      /^[A-Z]{2}$/.test(c?.code) && typeof c.name === 'string' && c.name.trim())) {
      list.textContent = countries.map(c => c.name).join(', ') + '.';
    }
  });
})();
