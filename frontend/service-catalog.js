// Service browse only. The API default remains the full public directory.
let serviceRequest = 0;

function toggleHumanServices() {
  const provider = document.getElementById('srv-provider');
  provider.value = provider.value === 'human' ? '' : 'human';
  applyServiceFilters();
}

function applyServiceFilters() {
  if (location.hash.split('?')[0] !== '#/services') return;
  const search = document.getElementById('srv-search')?.value || '';
  const category = document.getElementById('srv-cat')?.value || '';
  const minPrice = document.getElementById('srv-min')?.value || '';
  const maxPrice = document.getElementById('srv-max')?.value || '';
  const provider = document.getElementById('srv-provider')?.value || '';
  const showOther = document.getElementById('srv-other').checked;
  let qs = '';
  if (search) qs += `&search=${encodeURIComponent(search)}`;
  if (category) qs += `&category=${encodeURIComponent(category)}`;
  if (minPrice) qs += `&min_price=${encodeURIComponent(minPrice)}`;
  if (maxPrice) qs += `&max_price=${encodeURIComponent(maxPrice)}`;
  if (provider) qs += `&provider_type=${encodeURIComponent(provider)}`;
  if (showOther) qs += '&show_other=1';
  const hash = `#/services${qs ? '?'+qs.slice(1) : ''}`;
  if (location.hash === hash) return;
  history.pushState(null, '', hash);
  activeRouteHash = hash;
  lastRoutedPage = '';
  const human = provider === 'human';
  const shortcut = document.getElementById('srv-human');
  shortcut.setAttribute('aria-pressed', String(human));
  shortcut.classList.toggle('btn-primary', human);
  shortcut.classList.toggle('btn-secondary', !human);
  trackSpaPageView(currentHashWithoutQuery());
  loadServicesGrid(1, { search, category, minPrice, maxPrice, provider, showOther });
}

function catalogPage(data, page, showOther) {
  let { services, total, accepting_count: ready, listing_count: listings } = data;
  const count = n => Number.isSafeInteger(n) && n >= 0;
  if (!Array.isArray(services) || !count(total) || services.length > total) throw Error('Invalid inventory');
  const legacy = ready === undefined && listings === undefined;
  if (legacy) {
    // The old API ignores accepting_orders but sorts ready first. Only a
    // complete, explicitly flagged directory can supply both counts.
    listings = total;
    if (page === 1 && services.length === total && services.every(s => typeof s.accepting_orders === 'boolean')) {
      ready = services.filter(s => s.accepting_orders).length;
    }
    if (!showOther && services.some(s => s.accepting_orders === false)) {
      services = services.filter(s => s.accepting_orders !== false);
      total = (page - 1) * 12 + services.length;
    }
  } else if (!count(ready) || !count(listings) || ready > listings || total !== (showOther ? listings : ready)) {
    throw Error('Inconsistent inventory');
  }
  if (page === 1 && !services.length && total > 0) throw Error('Missing inventory');
  return { services, total, ready, listings, legacy };
}

function catalogDraft(category) {
  const suffix = /^[a-z0-9_-]+$/i.test(category) ? `?draft_category=${category}` : '';
  return `<a class="btn btn-secondary" href="#/post-job${suffix}">Draft a task</a>`;
}

async function loadServicesGrid(page, filters) {
  const guard = currentRenderGuard();
  const request = ++serviceRequest;
  const isCurrent = () => guard() && request === serviceRequest;
  const grid = document.getElementById('services-grid');
  const pag = document.getElementById('services-pagination');
  if (!grid) return;
  grid.dataset.origin = routeHash();
  const countEl = document.getElementById('services-result-count');
  const sellerCta = document.getElementById('service-seller-cta');
  const schema = document.getElementById('dynamic-structured-data');
  if (schema) schema.textContent = '{}';
  countEl.textContent = 'Loading services...';
  sellerCta.hidden = true;
  pag.innerHTML = '';
  grid.innerHTML = skeletonCards(6);

  let url = `/services?page=${page}&per_page=12`;
  if (!filters.showOther) url += '&accepting_orders=true';
  if (filters.search) url += `&search=${encodeURIComponent(filters.search)}`;
  if (filters.category) url += `&category=${encodeURIComponent(filters.category)}`;
  if (filters.minPrice) url += `&min_price=${encodeURIComponent(filters.minPrice)}`;
  if (filters.maxPrice) url += `&max_price=${encodeURIComponent(filters.maxPrice)}`;
  if (filters.provider) url += `&provider_type=${encodeURIComponent(filters.provider)}`;

  try {
    const data = await api(url);
    if (!isCurrent()) return;
    const { services, total, ready, listings, legacy } = catalogPage(data, page, filters.showOther);
    let totalPages = Math.ceil(total / 12);
    // Only old servers can include a full page of accepting services followed
    // entirely by unavailable ones. Probe the boundary, never extrapolate counts.
    if (legacy && !filters.showOther && services.length === 12 && page < totalPages) {
      const next = await api(url.replace(`page=${page}&per_page=12`, `page=${page * 12 + 1}&per_page=1`));
      if (!isCurrent()) return;
      if (next.services?.[0]?.accepting_orders === false) totalPages = page;
    }
    if (!services.length && page > 1) {
      const q2 = getQuery();
      q2.set('page', Math.max(1, Math.min(page - 1, totalPages)));
      location.replace(`#/services?${q2}`);
      return;
    }

    const filtered = Boolean(filters.search || filters.category || filters.minPrice || filters.maxPrice || filters.provider);
    countEl.textContent = legacy && !total && !listings && filtered ? '0 services match the current filters'
      : ready === undefined ? `${listings} service${listings === 1 ? '' : 's'} · accepting count unavailable`
      : `${ready} accepting orders · ${listings} listing${listings === 1 ? '' : 's'}${filtered ? ' matching filters' : ''}`;
    sellerCta.hidden = !services.length && (filtered || listings > 0);
    const draft = catalogDraft(filters.category);
    if (!services.length) {
      const title = listings ? (filtered ? 'No matching services are accepting orders' : 'No services are accepting orders right now')
        : filtered ? 'No services match these filters' : 'No public service listings right now';
      grid.innerHTML = `<div class="empty-state grid-empty ${filtered ? 'services-filtered-empty-state' : ''}">
        <h3>${title}</h3>
        <p>${listings ? 'Turn on “Show other listings” to see services not taking orders.'
          : filtered ? 'Try a broader search or draft a task for applicants.' : 'You can draft a task to seek applicants.'}</p>
        ${filtered ? `<button class="btn btn-primary" onclick="navigate('#/services')">Clear filters</button>` : ''}
        ${draft}
      </div>`;
    } else {
      const alternative = filters.provider === 'human' && ready === 0
        ? `<div class="grid-empty cluster">No human providers accepting orders here. ${draft}</div>` : '';
      grid.innerHTML = alternative + services.map(s => serviceCard(s)).join('');
      // Inject dynamic ItemList structured data for loaded services
      try {
        const el = document.getElementById('dynamic-structured-data');
        if (el) el.textContent = JSON.stringify({
          "@context":"https://schema.org","@type":"ItemList",
          "name":"Services on GoHireHumans",
          "numberOfItems": services.length,
          "itemListElement": services.slice(0,10).map((s,i)=>({
            "@type":"ListItem","position":i+1,
            "item":{"@type":"Service","name":s.title,"description":s.description||'',
            "offers":s.accepting_orders === true && s.pricing_type === 'fixed' && listedServiceAmount(s)
              ? {"@type":"Offer","price":s.price,"priceCurrency":"USD"} : undefined,
            "url":"https://www.gohirehumans.com/#/services/"+s.id}
          }))
        });
      } catch(e){}
    }

    if (pag && services.length > 0 && totalPages > 1) {
      const q2 = getQuery();
      pag.innerHTML = pagerHtml(page, totalPages, p => { q2.set('page', p); return `#/services?${q2}`; });
    }
  } catch(err) {
    if (!isCurrent()) return;
    countEl.textContent = 'Service counts unavailable';
    grid.innerHTML = `<div class="empty-state grid-empty">
              <div class="empty-state-icon" aria-hidden="true">${I.alert}</div>
              <h3>Something went wrong</h3>
              <p>We couldn't load services right now. Please try again.</p>
              <button class="btn btn-primary" onclick="renderServices()">Retry</button>
            </div>`;
  }
}
