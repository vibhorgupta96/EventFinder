const form = document.querySelector('#filter-form');
const results = document.querySelector('#filter-results');
const container = results.querySelector('.cards');
const more = results.querySelector('button');
let generation = 0;

function escapeHtml(value) {
  return String(value ?? '').replace(/[&<>'"]/g, char => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', "'": '&#39;', '"': '&quot;' })[char]);
}
function eventCard(event) {
  const title = escapeHtml(event.title);
  const heading = event.official_url
    ? `<a href="${escapeHtml(event.official_url)}" target="_blank" rel="noopener noreferrer">${title}</a>`
    : title;
  const action = event.action_url
    ? `<a class="registration" href="${escapeHtml(event.action_url)}" target="_blank" rel="noopener noreferrer">${escapeHtml(event.action_label)} ↗</a>`
    : '';
  const date = event.starts_at_ist || 'Time not stated';
  const badges = [event.format.replace('_', ' '), event.price_status === 'not_stated' ? 'Price not stated' : event.price_text || 'Free', ...(event.approval_required ? ['Approval required'] : []), ...(event.topics || []).slice(0, 3)].map(value => `<span>${escapeHtml(value)}</span>`).join('');
  const sources = (event.source_urls || []).map((url, index) => `<a href="${escapeHtml(url)}" target="_blank" rel="noopener noreferrer">${index + 1}</a>`).join(', ');
  return `<article class="card"><div class="card-top"><p class="type">${escapeHtml(event.event_type)}</p><p class="state">${escapeHtml(event.registration_state)}</p></div><h3>${heading}</h3><p class="organizer">${escapeHtml(event.organizer || '')}</p><p class="when">${escapeHtml(date)}</p><p>${escapeHtml(event.format === 'online' ? 'Online' : event.venue || event.city || 'Venue not stated')}</p><p class="summary">${escapeHtml(event.summary || '')}</p><div class="badges">${badges}</div>${event.speakers?.length ? `<p class="small">Speakers: ${escapeHtml(event.speakers.join(', '))}</p>` : ''}${event.registration_deadline ? `<p class="small">Registration deadline: ${escapeHtml(event.registration_deadline_ist)}</p>` : ''}<p class="small">Why: ${escapeHtml(event.relevance_reason)}</p><p class="small">Sources: ${sources}</p>${action}</article>`;
}
function clearContinuation() {
  more.hidden = true;
  more.onclick = null;
}
async function load(params, append = false) {
  const request = ++generation;
  clearContinuation();
  if (!append) container.innerHTML = '';
  results.hidden = false;
  const status = results.querySelector('[role=status]');
  status.textContent = 'Loading events…';
  try {
    const response = await fetch(`/api/events?${params}`);
    if (!response.ok) throw new Error();
    const payload = await response.json();
    if (request !== generation) return;
    if (!append) container.innerHTML = '';
    container.insertAdjacentHTML('beforeend', payload.events.map(eventCard).join(''));
    if (!container.innerHTML) container.innerHTML = '<p class="empty">No matching events.</p>';
    status.textContent = `${payload.events.length} events loaded.`;
    if (payload.next_offset !== null) {
      more.hidden = false;
      more.onclick = () => {
        const next = new URLSearchParams(params);
        next.set('offset', payload.next_offset);
        load(next, true);
      };
    }
  } catch {
    if (request === generation) status.textContent = 'Could not load matching events. Check the filters and try again.';
  }
}
form.addEventListener('submit', event => {
  event.preventDefault();
  const params = new URLSearchParams(new FormData(form));
  [...params.keys()].forEach(key => { if (!params.get(key)) params.delete(key); });
  load(params);
});
form.addEventListener('reset', () => { generation++; clearContinuation(); results.hidden = true; container.innerHTML = ''; });

// Use the same presentation for initial and filtered results.
document.querySelectorAll('.event-section .cards[data-events]').forEach(cards => {
  cards.innerHTML = JSON.parse(cards.dataset.events).map(eventCard).join('');
});
document.querySelectorAll('.section-link').forEach(link => {
  link.addEventListener('click', event => {
    event.preventDefault();
    load(new URL(link.href).searchParams);
    results.scrollIntoView({ behavior: 'smooth', block: 'start' });
  });
});
