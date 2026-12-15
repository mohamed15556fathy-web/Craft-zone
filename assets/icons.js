const P = {
  calc: '<path d="M6 3.5h12a1.5 1.5 0 0 1 1.5 1.5v14a1.5 1.5 0 0 1-1.5 1.5H6A1.5 1.5 0 0 1 4.5 19V5A1.5 1.5 0 0 1 6 3.5Z"/><path d="M7.5 7h9v3h-9z"/><circle cx="8.5" cy="14" r="1"/><circle cx="12" cy="14" r="1"/><circle cx="15.5" cy="14" r="1"/><circle cx="8.5" cy="17.5" r="1"/><circle cx="12" cy="17.5" r="1"/><circle cx="15.5" cy="17.5" r="1"/>',
  cart: '<path d="M3 4h2.2l2.3 10.2a2 2 0 0 0 2 1.6h7.6a2 2 0 0 0 2-1.5L21 8H6"/><circle cx="10" cy="19.5" r="1.6"/><circle cx="17.5" cy="19.5" r="1.6"/>',
  truck: '<path d="M2.5 6.5h10v10h-10z"/><path d="M12.5 9.5h4l3 3v4h-7z"/><circle cx="6.5" cy="18" r="1.7"/><circle cx="16.5" cy="18" r="1.7"/>',
  menu: '<path d="M4 7h16M4 12h16M4 17h16"/>',
  back: '<path d="M14 6l-6 6 6 6"/>',
  chev: '<path d="M10 6l6 6-6 6"/>',
  left: '<path d="M14 6l-6 6 6 6"/>',
  wa: '<path d="M12 3.6a8.2 8.2 0 0 0-6.9 12.6L4 20.4l4.3-1.1A8.2 8.2 0 1 0 12 3.6Z"/><path d="M9 8.6c-.4 0-.8.2-1 .5-.3.4-.6 1-.6 1.7 0 .8.5 1.8 1.3 2.6.9.9 2 1.6 3 1.8.8.2 1.5.1 2-.2.4-.2.8-.7.9-1.1.1-.3 0-.6-.2-.7l-1.4-.7c-.2-.1-.4 0-.6.1l-.5.6c-.1.2-.3.2-.5.1-.6-.2-1.2-.6-1.7-1.1-.4-.5-.7-1-.8-1.4-.1-.2 0-.4.1-.5l.5-.5c.2-.2.2-.4.1-.6l-.6-1.3c-.1-.2-.2-.3-.4-.3Z"/>',
  shield: '<path d="M12 3l7 3v6c0 4-3 7.2-7 9-4-1.8-7-5-7-9V6l7-3Z"/><path d="M9 12l2.2 2.2L15.5 10"/>',
  ruler: '<path d="M3.5 9.5l6-6 11 11-6 6z"/><path d="M8 7l1.8 1.8M11 10l1.8 1.8M14 13l1.8 1.8"/>',
  printer: '<path d="M7 9V4h10v5"/><path d="M5 9h14a2 2 0 0 1 2 2v6h-4v3H7v-3H3v-6a2 2 0 0 1 2-2Z"/><path d="M7 14h10"/>',
  clock: '<circle cx="12" cy="12" r="8.5"/><path d="M12 7.5V12l3 1.8"/>',
  check: '<path d="M5 12.5l4.5 4.5L19 7"/>',
  search: '<circle cx="11" cy="11" r="6.5"/><path d="M16 16l4 4"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  minus: '<path d="M5 12h14"/>',
  upload: '<path d="M12 16V4"/><path d="M7.5 8.5L12 4l4.5 4.5"/><path d="M4 15v4h16v-4"/>',
  phone: '<path d="M6 3.5h3l1.5 4-2 1.5a11 11 0 0 0 5.5 5.5l1.5-2 4 1.5v3a2 2 0 0 1-2.2 2A16.5 16.5 0 0 1 4 5.7 2 2 0 0 1 6 3.5Z"/>',
  pin: '<path d="M12 21s6.5-6 6.5-10.5a6.5 6.5 0 1 0-13 0C5.5 15 12 21 12 21Z"/><circle cx="12" cy="10.5" r="2.3"/>',
  lock: '<rect x="5" y="10" width="14" height="10" rx="2.4"/><path d="M8.5 10V7.5a3.5 3.5 0 0 1 7 0V10"/>',
  card: '<rect x="3" y="5.5" width="18" height="13" rx="2.5"/><path d="M3 10h18"/>',
  cash: '<rect x="3" y="6.5" width="18" height="11" rx="2"/><circle cx="12" cy="12" r="2.6"/><path d="M6.5 10v4M17.5 10v4"/>',
  eye: '<path d="M2.5 12S6 6.5 12 6.5 21.5 12 21.5 12 18 17.5 12 17.5 2.5 12 2.5 12Z"/><circle cx="12" cy="12" r="2.6"/>',
  image: '<rect x="3.5" y="4.5" width="17" height="15" rx="2.5"/><circle cx="9" cy="10" r="1.8"/><path d="M4 17l5-4.5 4 3.5 3-2.5 4 3.5"/>',
  home: '<path d="M3.6 10.6 12 3.8l8.4 6.8"/><path d="M5.8 9.4V20h12.4V9.4"/><path d="M9.8 20v-5.6h4.4V20"/>',
  box: '<path d="M3.5 8L12 3.5 20.5 8v8L12 20.5 3.5 16Z"/><path d="M3.5 8l8.5 4.5L20.5 8M12 12.5v8"/>',
  gear: '<path d="M4 7.5h9M17.5 7.5H20M4 12h3.5M11.5 12H20M4 16.5h9.5M18 16.5h2"/><circle cx="15.2" cy="7.5" r="2.2"/><circle cx="9.2" cy="12" r="2.2"/><circle cx="15.7" cy="16.5" r="2.2"/>',
  users: '<circle cx="9" cy="8.5" r="3.2"/><path d="M3.5 19.5c0-3 2.5-5 5.5-5s5.5 2 5.5 5"/><path d="M16 5.5a3 3 0 0 1 0 6M17.5 14.8c1.9.6 3 2.3 3 4.7"/>',
  chart: '<path d="M4 20V9M10 20V4M16 20v-7M22 20H2"/>',
  alert: '<path d="M12 4l8.5 15H3.5Z"/><path d="M12 10v4M12 16.5v.5"/>',
  info: '<circle cx="12" cy="12" r="8.5"/><path d="M12 11v5M12 8v.5"/>',
  ext: '<path d="M14 4h6v6"/><path d="M20 4l-8 8"/><path d="M18 14v5a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V7a1 1 0 0 1 1-1h5"/>',
  filter: '<path d="M4 6h16M7 12h10M10 18h4"/>',
  dots: '<circle cx="6" cy="12" r="1.4"/><circle cx="12" cy="12" r="1.4"/><circle cx="18" cy="12" r="1.4"/>',
  star: '<path d="M12 4l2.4 5 5.6.8-4 3.9 1 5.5-5-2.7-5 2.7 1-5.5-4-3.9 5.6-.8Z"/>',
  scissors: '<circle cx="6.5" cy="6.5" r="2.5"/><circle cx="6.5" cy="17.5" r="2.5"/><path d="M8.6 8.4L20 19M20 5L8.6 15.6"/>',
  palette: '<path d="M12 3.5a8.5 8.5 0 1 0 0 17c1.4 0 2-.8 2-1.8s-.7-1.7-.7-2.6c0-1 .8-1.6 1.8-1.6h1.6a4 4 0 0 0 4-4c0-3.9-3.9-7-8.7-7Z"/><circle cx="8" cy="10" r="1"/><circle cx="12" cy="7.6" r="1"/><circle cx="15.8" cy="10" r="1"/>'
};
function icon(n, cls, style) {
  const d = P[n] || '';
  return `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"${cls ? ` class="${cls}"` : ''}${style ? ` style="${style}"` : ''}>${d}</svg>`;
}
function fill(els) {
  document.querySelectorAll('[data-i]').forEach(el => {
    const s = el.getAttribute('data-fill');
    el.innerHTML = icon(el.getAttribute('data-i')) + (el.innerHTML || '');
    if (s) el.firstChild.setAttribute('fill', s);
  });
}
document.addEventListener('DOMContentLoaded', fill);
