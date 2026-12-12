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

async function loadServicesGrid(page, filters) {
  const guard = currentRenderGuard();
  const request = ++serviceRequest;
  const isCurrent = () => guard() && request === serviceRequest;
  const grid = document.getElementById('services-grid');
  const pag = document.getElementById('services-pagination');
  if (!grid) return;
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
    const services = Array.isArray(data) ? data : (data.services || []);
    const total = data.total;
    const hasFilters = Boolean(filters.search || filters.category || filters.minPrice || filters.maxPrice || filters.provider);
    const countEl = document.getElementById('services-result-count');
    const { accepting_count: ready, listing_count: listings } = data;
    countEl.textContent = Number.isSafeInteger(ready) && Number.isSafeInteger(listings) && ready >= 0 && listings >= ready
      ? `${ready} accepting orders · ${listings} listing${listings === 1 ? '' : 's'}${hasFilters ? ' matching filters' : ''}`
      : `${total} service${total === 1 ? '' : 's'}${hasFilters ? ' match the current filters' : ''}`;
    const totalPages = Math.ceil(total / 12);
    const sellerCta = document.getElementById('service-seller-cta');
    if (sellerCta) sellerCta.hidden = services.length === 0 && hasFilters;
    if (pag) pag.innerHTML = '';

    if (services.length === 0 && page > 1) {
      const q2 = getQuery();
      q2.set('page', Math.max(1, Math.min(page - 1, totalPages || 1)));
      location.replace(`#/services?${q2}`);
      return;
    }

    if (services.length === 0 && hasFilters) {
      grid.innerHTML = `<div class="empty-state services-filtered-empty-state grid-empty">
              <div class="empty-state-icon" aria-hidden="true">${I.search}</div>
              <h3>No services match these filters</h3>
              <p>Try a broader search or clear the filters to see all available services.</p>
              <button class="btn btn-primary" onclick="navigate('#/services')">Clear filters</button>
            </div>`;
    } else if (services.length === 0 && total === 0) {
      grid.innerHTML = `<div class="empty-state grid-empty">
              <div class="empty-state-icon" aria-hidden="true">${I.services}</div>
              <h3>Be the first to list a service</h3>
              <p>GoHireHumans is a new marketplace — early sellers get maximum visibility and first-mover advantage.</p>
              <a class="btn btn-primary" href="${isSignedIn() ? '#/post-service' : '#/register'}">Post Your Service — It's Free</a>
            </div>`;
    } else if (services.length === 0) {
      grid.innerHTML = `<div class="empty-state grid-empty"><div class="empty-state-icon" aria-hidden="true">${I.alert}</div><h3>Services are temporarily unavailable</h3><p>Please retry to refresh the marketplace.</p><button class="btn btn-primary" onclick="renderServices()">Retry</button></div>`;
    } else {
      grid.innerHTML = services.map(s => serviceCard(s)).join('');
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
            "offers":{"@type":"Offer","price":s.price||'0',"priceCurrency":"USD"},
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
    grid.innerHTML = `<div class="empty-state grid-empty">
              <div class="empty-state-icon" aria-hidden="true">${I.alert}</div>
              <h3>Something went wrong</h3>
              <p>We couldn't load services right now. Please try again.</p>
              <button class="btn btn-primary" onclick="renderServices()">Retry</button>
            </div>`;
  }
}
