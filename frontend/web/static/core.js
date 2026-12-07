/* Roam web: shared helpers, API gateway client, header, login, cards, calendar. Pages live in views.js. */
"use strict";

// ------------------------------------------------------------------ DOM helpers
function h(tag, attrs, ...kids) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue;
    if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (k === "class") el.className = v;
    else if (k === "html") el.innerHTML = v;          // only ever used with the static icons below
    else if (k === "value") el.value = v;
    else el.setAttribute(k, v === true ? "" : v);
  }
  for (const kid of kids.flat(Infinity)) {
    if (kid == null || kid === false) continue;
    el.append(kid instanceof Node ? kid : document.createTextNode(String(kid)));
  }
  return el;
}
const $ = (sel, root = document) => root.querySelector(sel);
// replaceChildren() turns null into the text "null"; put() drops empty slots so optional sections can be written inline.
const put = (el, ...kids) => el.replaceChildren(...kids.flat(Infinity).filter((k) => k != null && k !== false));
const ICONS = {
  logo: '<svg viewBox="0 0 32 32"><path fill="currentColor" d="M16 3 3 14h4v14h7v-8h4v8h7V14h4z"/></svg>',
  search: '<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="3"><circle cx="11" cy="11" r="7"/><path d="m20 20-4-4"/></svg>',
  menu: '<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2.5"><path d="M3 6h18M3 12h18M3 18h18"/></svg>',
  heart: '<svg viewBox="0 0 32 32"><path d="M16 28c7-4.7 14-10 14-17a7 7 0 0 0-14-3 7 7 0 0 0-14 3c0 7 7 12.3 14 17z"/></svg>',
  left: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="3"><path d="m15 18-6-6 6-6"/></svg>',
  right: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="3"><path d="m9 18 6-6-6-6"/></svg>',
  star: '<svg viewBox="0 0 24 24" width="13" height="13"><path fill="currentColor" d="m12 2 3 7 7 .6-5.3 4.7L18.3 22 12 18l-6.3 4 1.6-7.7L2 9.6 9 9z"/></svg>',
  filter: '<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2"><path d="M4 6h16M7 12h10M10 18h4"/></svg>',
  apartment: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><rect x="5" y="3" width="14" height="18"/><path d="M9 7h2M13 7h2M9 11h2M13 11h2M9 15h2M13 15h2M11 21v-3h2v3"/></svg>',
  house: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M3 11 12 4l9 7M5 10v10h14V10M10 20v-6h4v6"/></svg>',
  condo: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M3 21V9l6-3v15M9 21V3l12 4v14M3 21h18M13 9h4M13 13h4M13 17h4"/></svg>',
  cabin: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M2 12 12 4l10 8M5 10v10h14V10M5 14h14M5 17h14M10 20v-5h4v5"/></svg>',
  room: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M3 18V8M3 14h18v4M21 14v-2a3 3 0 0 0-3-3h-7v5M7 11.5a1.5 1.5 0 1 0 0-.01"/></svg>',
  pool: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M2 18c2 1.3 4 1.3 6 0s4-1.3 6 0 4 1.3 6 0M8 15V5a2 2 0 0 1 4 0M16 15V5a2 2 0 0 0-4 0M8 9h8M8 12h8"/></svg>',
  top: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="m12 3 2.6 5.6 6 .6-4.5 4 1.3 6L12 16.3 6.6 19.2l1.3-6-4.5-4 6-.6z"/></svg>',
  deal: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M20.6 13.4 13.4 20.6a2 2 0 0 1-2.8 0L3 13V3h10l7.6 7.6a2 2 0 0 1 0 2.8zM7.5 7.5h.01"/></svg>',
  all: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/></svg>',
  wifi: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M2 9a15 15 0 0 1 20 0M5 12.5a10 10 0 0 1 14 0M8.5 16a5 5 0 0 1 7 0M12 19.5h.01"/></svg>',
  kitchen: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M7 3v8a2 2 0 0 0 2 2v8M7 3v5M11 3v8M17 21V3c-2 1-3 4-3 8h3"/></svg>',
  parking: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><rect x="3" y="3" width="18" height="18" rx="3"/><path d="M9 17V7h4a3 3 0 0 1 0 6H9"/></svg>',
  washer: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><rect x="4" y="2" width="16" height="20" rx="2"/><circle cx="12" cy="13" r="5"/><path d="M8 6h.01M11 6h.01"/></svg>',
  key: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><circle cx="8" cy="15" r="4"/><path d="m11 12 9-9M17 6l3 3M15 8l2 2"/></svg>',
  medal: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><circle cx="12" cy="15" r="6"/><path d="M8.5 10 6 2h4l2 5 2-5h4l-2.5 8"/></svg>',
  calendar: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><rect x="3" y="5" width="18" height="16" rx="2"/><path d="M3 10h18M8 3v4M16 3v4"/></svg>',
  compass: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="m15.5 8.5-2 5-5 2 2-5z"/></svg>',
  trips: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="7" width="18" height="13" rx="3"/><path d="M9 7V5a2 2 0 0 1 2-2h2a2 2 0 0 1 2 2v2M3 12h18"/></svg>',
  chat: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M21 12a8 8 0 0 1-11.6 7.1L4 20l1-4.6A8 8 0 1 1 21 12z"/></svg>',
  heartline: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round"><path d="M12 20s-7-4.4-7-10a4 4 0 0 1 7-2.6A4 4 0 0 1 19 10c0 5.6-7 10-7 10z"/></svg>',
  today: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M2 12h2M20 12h2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/></svg>',
  listings: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round"><path d="M3 11 12 4l9 7v9H3z"/><path d="M9 20v-6h6v6"/></svg>',
  chart: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><path d="M4 20V10M10 20V4M16 20v-7M22 20H2"/></svg>',
  user: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="8" r="4"/><path d="M4 21a8 8 0 0 1 16 0"/></svg>',
  spark: '<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2"><path d="M12 3v4M12 17v4M3 12h4M17 12h4M6 6l2.5 2.5M15.5 15.5 18 18M6 18l2.5-2.5M15.5 8.5 18 6"/></svg>',
};
const icon = (name, cls) => h("span", { class: cls || "", html: ICONS[name] || "", "aria-hidden": "true" });

// ------------------------------------------------------------------ formatting
const money = (n) => "$" + Number(n || 0).toLocaleString("en-US", { minimumFractionDigits: n % 1 ? 2 : 0, maximumFractionDigits: 2 });
const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const MONTHS_LONG = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
const parseDay = (s) => { const [y, m, d] = s.split("-").map(Number); return new Date(y, m - 1, d); };
const isoDay = (d) => `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
const addDays = (s, n) => { const d = parseDay(s); d.setDate(d.getDate() + n); return isoDay(d); };
const today = () => isoDay(new Date());
const nightsBetween = (a, b) => Math.round((parseDay(b) - parseDay(a)) / 86400000);
const fmtDay = (s) => { const d = parseDay(s); return `${MONTHS[d.getMonth()]} ${d.getDate()}`; };
const fmtRange = (a, b) => {
  const x = parseDay(a), y = parseDay(b);
  if (x.getFullYear() !== y.getFullYear()) return `${fmtDay(a)}, ${x.getFullYear()} – ${fmtDay(b)}, ${y.getFullYear()}`;
  return x.getMonth() === y.getMonth() ? `${MONTHS[x.getMonth()]} ${x.getDate()} – ${y.getDate()}, ${x.getFullYear()}` : `${fmtDay(a)} – ${fmtDay(b)}, ${y.getFullYear()}`;
};
const fmtTime = (iso) => { const d = new Date(iso); return d.toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" }); };
const titleCase = (s) => String(s || "").replace(/_/g, " ").replace(/\b\w/g, (c) => c.toUpperCase());
const plural = (n, word) => `${n} ${word}${n === 1 ? "" : "s"}`;
// Colourful avatar: the same person always gets the same gradient.
const AVATAR_GRADIENTS = [["#ffb199", "#ff6f91"], ["#a1c4fd", "#6f86d6"], ["#84e3b0", "#2fa57d"], ["#f7b2e6", "#a66cc9"], ["#ffd86f", "#f29a3f"],
  ["#8fd3f4", "#3f8fd2"], ["#c2e59c", "#4cae8f"], ["#f6a6c1", "#d65a8a"], ["#b8a9ff", "#6b57c9"], ["#ffc3a0", "#e2725b"]];
function avatar(name, size) {
  const [a, b] = AVATAR_GRADIENTS[seedOf(name || "?") % AVATAR_GRADIENTS.length];
  return h("span", { class: "avatar" + (size ? " " + size : ""), style: `background:linear-gradient(135deg, ${a}, ${b})` }, initials(name));
}
const initials = (name) => String(name || "?").split(/\s+/).map((w) => w[0]).join("").slice(0, 2).toUpperCase();
const STATUS_LABEL = { requested: "Request sent", pending_host: "Awaiting host", confirmed: "Confirmed", rejected: "Dates unavailable",
  declined: "Declined", cancelled: "Cancelled", completed: "Completed", draft: "Draft", active: "Listed", archived: "Archived", suspended: "Suspended" };
const statusBadge = (s) => h("span", { class: `status ${s}` }, STATUS_LABEL[s] || titleCase(s));
const uuid = () => {
  const b = crypto.getRandomValues(new Uint8Array(16)); b[6] = (b[6] & 15) | 64; b[8] = (b[8] & 63) | 128;
  const x = [...b].map((v) => v.toString(16).padStart(2, "0")).join("");
  return `${x.slice(0, 8)}-${x.slice(8, 12)}-${x.slice(12, 16)}-${x.slice(16, 20)}-${x.slice(20)}`;
};

// ------------------------------------------------------------------ state + API
const state = { me: null, mode: "guest", saved: new Set(), props: new Map(), people: new Map(), hosts: new Map(), unread: new Set(), openConv: null };
try { state.mode = localStorage.getItem("roam-mode") || "guest"; } catch (_) { /* storage blocked */ }
const isHostMode = () => state.mode === "host" && state.me && state.me.host_id;
function setMode(mode) {
  state.mode = mode;
  try { localStorage.setItem("roam-mode", mode); } catch (_) { /* ignore */ }
  connectLive();
  state.unread = new Set(); checkUnread();
}

// ---- unread messages: a dot on Inbox / Messages until the conversation is opened.
// "Seen" = the newest received message time per conversation, kept in this browser per account and mode.
// The first check in a browser counts everything already there as seen, so only new messages light the dot.
const seenMem = {};
const seenKey = () => (state.me ? `roam-seen:${state.me.account_id}:${state.mode}` : "");
function loadSeen() {
  const k = seenKey();
  if (seenMem[k]) return seenMem[k];
  try { const v = JSON.parse(localStorage.getItem(k) || "null"); if (v) seenMem[k] = v; return v; } catch (_) { return null; }
}
function saveSeen(seen) {
  const k = seenKey(); seenMem[k] = seen;
  try { localStorage.setItem(k, JSON.stringify(seen)); } catch (_) { /* in-memory only */ }
}
function markSeen(cid, ts) {
  if (!state.me) return;
  const seen = loadSeen() || {};
  if (ts && (seen[cid] || "") < ts) { seen[cid] = ts; saveSeen(seen); }
  if (state.unread.delete(cid)) renderHeader();
}
async function checkUnread() {
  const k = seenKey();
  if (!k) { state.unread = new Set(); return; }
  try {
    const r = await api("platform", "/messages/latestIncoming", { page_size: 50 });
    if (k !== seenKey()) return;   // logged out or switched mode meanwhile
    let seen = loadSeen();
    if (!seen) { seen = {}; r.items.forEach((i) => { seen[i.conversation_id] = i.created_datetime; }); saveSeen(seen); }
    r.items.forEach((i) => { if (i.conversation_id === state.openConv && (seen[i.conversation_id] || "") < i.created_datetime) { seen[i.conversation_id] = i.created_datetime; saveSeen(seen); } });
    const next = new Set(r.items.filter((i) => i.created_datetime > (seen[i.conversation_id] || "")).map((i) => i.conversation_id));
    const changed = [...next].sort().join() !== [...state.unread].sort().join();
    state.unread = next;
    if (changed) renderHeader();
  } catch (_) { /* the dot is optional */ }
}
setInterval(() => { if (!document.hidden) checkUnread(); }, 8000);

class ApiError extends Error {
  constructor(status, body) {
    const e = (body && body.error) || {};
    const first = Array.isArray(e.details) && e.details[0] && e.details[0].message;   // field-level reason, e.g. invalid email
    const fieldMsg = first ? `${titleCase(String(e.details[0].field || "").replace(/^body\./, ""))}: ${String(first).split(":").pop().trim()}` : "";
    super(e.code === "VALIDATION_ERROR" && fieldMsg ? fieldMsg : (e.message || `Request failed (${status})`));
    this.status = status; this.code = e.code || ""; this.details = e.details;
  }
}
async function fetchJson(url, opts = {}) {
  const res = await fetch(url, { credentials: "same-origin", ...opts });
  const text = await res.text();
  let body = null;
  try { body = text ? JSON.parse(text) : null; } catch (_) { body = null; }
  if (!res.ok) throw new ApiError(res.status, body);
  return body;
}
function api(service, path, body, opts = {}) {
  const method = opts.method || (body === undefined ? "GET" : "POST");
  const headers = { "x-roam-mode": opts.mode || state.mode };
  if (method === "POST") { headers["content-type"] = "application/json"; headers["idempotency-key"] = opts.key || uuid(); }
  return fetchJson(`/api/${service}${path}`, { method, headers, body: method === "POST" ? JSON.stringify(body || {}) : undefined });
}
const authPost = (path, body) => fetchJson(path, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body || {}) });

async function loadMe() {
  const r = await fetchJson("/auth/me");
  state.me = r.account;
  if (state.me && !state.me.guest_id && state.me.host_id) state.mode = "host";
  if (!state.me || !state.me.host_id) state.mode = "guest";
  state.saved = new Set();
  if (state.me && state.me.guest_id) {
    try { (await api("property", "/properties/saved", undefined, { mode: "guest" })).items.forEach((p) => { state.saved.add(p.property_id); state.props.set(p.property_id, p); }); } catch (_) { /* optional */ }
  }
  connectLive();
  refreshContext();
}
// Small bits of context for the header: the guest's next trip, and whether a host has requests waiting.
async function refreshContext() {
  state.nextTrip = null; state.hostWaiting = false; state.unread = new Set();
  if (!state.me) return;
  try {
    if (state.me.guest_id) {
      const r = await api("booking", "/bookings/byGuest", { status: ["confirmed", "pending_host", "requested"], page: 1, page_size: 50 }, { mode: "guest" });
      const next = r.items.filter((x) => x.check_in >= today()).sort((a, b) => a.check_in.localeCompare(b.check_in))[0];
      if (next) { state.nextTrip = next; await getProperty(next.property_id).catch(() => null); }
    }
    if (state.me.host_id) {
      const r = await api("booking", "/bookings/byHost", { status: ["pending_host"], page: 1, page_size: 1 }, { mode: "host" });
      state.hostWaiting = r.total > 0;
    }
  } catch (_) { /* context is optional */ }
  renderHeader();
  checkUnread();
}
async function getProperty(id) {
  if (state.props.has(id) && state.props.get(id).location) return state.props.get(id);
  const p = await api("property", "/properties/get", { property_id: id });
  state.props.set(id, p);
  return p;
}
async function getHost(id) {
  if (!state.hosts.has(id)) state.hosts.set(id, fetchJson(`/web/hosts/${encodeURIComponent(id)}`).catch(() => ({ host_id: id, name: "Your host" })));
  return state.hosts.get(id);
}
async function names(ids) {
  const want = [...new Set(ids.filter((i) => i && !state.people.has(i)))];
  if (want.length && state.me) {
    try { Object.entries(await fetchJson(`/web/people?ids=${want.map(encodeURIComponent).join(",")}`)).forEach(([k, v]) => state.people.set(k, v)); } catch (_) { /* ignore */ }
  }
  return (id) => state.people.get(id) || id;
}

// ------------------------------------------------------------------ photos (CC0 sets in /photos, chosen per listing)
const COVERS = { house: [1, 2, 4, 5, 7], cabin: [1, 2, 3, 5, 6, 7, 10] };
const PHOTO_SETS = { apartment: 10, house: 8, condo: 10, cabin: 10, room: 9, living: 12, bedroom: 12, kitchen: 12, bathroom: 8 };
function seedOf(id) { let x = 0; for (const c of String(id)) x = (x * 31 + c.charCodeAt(0)) >>> 0; return x; }
function photosFor(p) {
  const s = seedOf(p.property_id), type = PHOTO_SETS[p.property_type] ? p.property_type : "apartment";
  const pick = (set, k) => `/photos/${set}/${String(((s >>> k) + k * 7) % PHOTO_SETS[set] + 1).padStart(2, "0")}.jpg`;
  const covers = COVERS[type];   // full exterior shots only; close-ups stay in the gallery
  const exterior = covers ? `/photos/${type}/${String(covers[s % covers.length]).padStart(2, "0")}.jpg` : pick(type, 0);
  const interiorCover = type !== "room" && s % 3 === 0;   // like real listings, some lead with the living room
  const cover = interiorCover ? pick("living", 5) : exterior;
  const order = type === "room" ? ["bedroom", "bathroom", "living", "kitchen"] : [interiorCover ? type : "living", "bedroom", "kitchen", "bathroom"];
  const extra = pick(type, 17) === cover ? pick(type, 19) : pick(type, 17);
  const rest = order.map((set, i) => (set === type && interiorCover ? exterior : pick(set, i * 3 + 2)));
  return [cover, ...rest, extra, pick("bedroom", 11)];
}
const cityOf = (p) => (p.location && p.location.city) || (String(p.title || "").match(/(San Jose|San Francisco|Santa Cruz|Monterey)/) || [])[0] || "California";
const cardTitle = (p) => `${titleCase(p.property_type)} in ${cityOf(p)}`;
const ratingText = (p) => (p.review_count ? Number(p.rating).toFixed(2) : "New");

// ------------------------------------------------------------------ UI primitives
function toast(text, bad) {
  const t = h("div", { class: "toast" + (bad ? " bad" : "") }, text);
  document.body.append(t);
  setTimeout(() => t.remove(), 3800);
}
// Big, friendly greeting after logging in (slides down under the header, then tucks away).
function welcome(acct, isNew) {
  document.querySelectorAll(".welcome").forEach((x) => x.remove());
  const first = acct.display_name.split(" ")[0];
  const hour = new Date().getHours();
  const part = hour < 12 ? "Good morning" : hour < 18 ? "Good afternoon" : "Good evening";
  const sub = isNew ? "Your account is ready. Let's find your first stay 🏡"
    : acct.host_id && !acct.guest_id ? "Your guests are waiting. Here's what's new today." : "Ready for your next getaway?";
  const card = h("div", { class: "welcome", role: "status" }, avatar(acct.display_name, "lg"),
    h("div", {}, h("b", {}, isNew ? `Welcome to Roam, ${first}! 🎉` : `${part}, ${first} 👋`), h("span", {}, sub)),
    h("button", { class: "x", "aria-label": "Dismiss", onclick: () => card.remove() }, "✕"));
  document.body.append(card);
  setTimeout(() => { card.classList.add("out"); setTimeout(() => card.remove(), 400); }, 4500);
}
function modal(title, body, { wide } = {}) {
  const close = () => { ov.remove(); document.removeEventListener("keydown", esc); window.removeEventListener("hashchange", close); };
  const esc = (e) => { if (e.key === "Escape") close(); };
  const ov = h("div", { class: "overlay", onclick: (e) => { if (e.target === ov) close(); } },
    h("div", { class: "modal", style: wide ? "max-width:780px" : null, role: "dialog", "aria-label": title },
      h("div", { class: "modal-head" }, h("button", { class: "x", onclick: close, "aria-label": "Close" }, "✕"), h("h3", {}, title), h("span", { style: "width:32px" })),
      h("div", { class: "modal-body" }, body)));
  document.addEventListener("keydown", esc);
  window.addEventListener("hashchange", close);   // a popup never outlives the page it was opened on
  document.body.append(ov);
  return close;
}
function errorBox(err) { return h("div", { class: "notice bad" }, err.message || String(err)); }
const spinner = () => h("div", { class: "spinner" });
function busy(btn, on) { btn.disabled = on; btn.dataset.label = btn.dataset.label || btn.textContent; btn.textContent = on ? "Please wait…" : btn.dataset.label; }

// ------------------------------------------------------------------ login / signup
function requireLogin(then, why) {
  if (state.me) { then(); return; }
  openAuth("login", then, why);
}
function openAuth(tab, then, why) {
  let close;
  const body = h("div");
  const draw = (t) => {
    const msg = h("div");
    const f = {};
    const field = (k, label, type = "text", ac) => h("label", { class: "field" }, h("span", {}, label),
      f[k] = h("input", { class: "input", type, autocomplete: ac || "off", required: true }));
    const submit = h("button", { class: "btn primary block", type: "submit" }, t === "login" ? "Log in" : "Agree and continue");
    const form = h("form", { class: "stack", onsubmit: async (e) => {
      e.preventDefault(); put(msg); busy(submit, true);
      try {
        const r = t === "login"
          ? await authPost("/auth/login", { email: f.email.value, password: f.password.value })
          : await authPost("/auth/signup", { first_name: f.first.value, last_name: f.last.value, email: f.email.value, password: f.password.value });
        await loadMe();
        close(); welcome(r.account, t === "signup");
        renderHeader();
        if (then) then();
        else if (isHostMode()) location.hash = "#/hosting";   // hosts start on their dashboard
        else route();
      } catch (err) { msg.append(errorBox(err)); busy(submit, false); }
    } },
    why ? h("div", { class: "notice info" }, why) : null,
    h("h2", {}, t === "login" ? "Welcome back" : "Create your account"),
    t === "signup" ? h("div", { class: "grid2" }, field("first", "First name", "text", "given-name"), field("last", "Last name", "text", "family-name")) : null,
    field("email", "Email", "email", "email"),
    field("password", "Password", "password", t === "login" ? "current-password" : "new-password"),
    t === "signup" ? h("p", { class: "small muted" }, "Use at least 8 characters.") : null,
    msg, submit,
    h("p", { class: "center small" }, t === "login" ? "Don't have an account? " : "Already have an account? ",
      h("a", { href: "#", onclick: (e) => { e.preventDefault(); draw(t === "login" ? "signup" : "login"); } }, t === "login" ? "Sign up" : "Log in")),
    t === "login" ? h("p", { class: "center small muted" }, "Demo accounts: guest1@example.com or host1@example.com · Password123!") : null);
    put(body, form);
    setTimeout(() => (f.first || f.email).focus(), 30);
  };
  draw(tab);
  close = modal(tab === "login" ? "Log in or sign up" : "Sign up", body);
}
async function logout() {
  await authPost("/auth/logout");
  state.me = null; state.saved.clear(); setMode("guest");
  renderHeader(); location.hash = "#/"; toast("See you soon 👋");
}
async function becomeHost() {
  requireLogin(async () => {
    try {
      await authPost("/auth/become-host", {});
      await loadMe(); setMode("host"); renderHeader();
      location.hash = "#/hosting/listings/new";
      toast("You're a host now. Let's create your first listing.");
    } catch (err) { toast(err.message, true); }
  }, "Log in to start hosting.");
}

// ------------------------------------------------------------------ header
const HOST_NAV = [["#/hosting", "Dashboard", "today"], ["#/hosting/reservations", "Bookings", "trips"], ["#/hosting/listings", "Listings", "listings"],
  ["#/hosting/calendar", "Calendar", "calendar"], ["#/hosting/insights", "Analytics", "chart"], ["#/inbox", "Inbox", "chat"]];
function contextPill(me) {
  // Guests: countdown to the next trip. Everyone else: a simple way back to search.
  const t = me && me.guest_id && state.nextTrip;
  if (t) {
    const p = state.props.get(t.property_id);
    const days = nightsBetween(today(), t.check_in);
    const when = days === 0 ? "today" : days === 1 ? "tomorrow" : `in ${days} days`;
    const pending = t.status !== "confirmed";
    return h("a", { class: "ctx" + (pending ? " wait" : ""), href: `#/trips/${t.reservation_id}` },
      h("span", { class: "ctx-ic" }, pending ? "⏳" : "🧳"),
      h("span", { class: "ctx-txt" }, h("b", {}, `${p ? cityOf(p) : "Your trip"} ${when}`), h("span", {}, pending ? "Waiting for the host" : fmtRange(t.check_in, t.check_out))),
      h("span", { class: "ctx-go" }, icon("right")));
  }
  return h("a", { class: "ctx", href: "#/" }, h("span", { class: "ctx-ic" }, "🔎"), h("span", { class: "ctx-txt" }, h("b", {}, "Where to next?"), h("span", {}, "Search stays")),
    h("span", { class: "ctx-go" }, icon("right")));
}
function renderHeader() {
  const head = $("#header");
  const me = state.me, host = isHostMode();
  const onExplore = /^#\/(s\b|$)|^$|^#$/.test(location.hash) || location.hash === "#/";
  const hostHere = (href) => location.hash === href || (href !== "#/hosting" && location.hash.startsWith(href)) || (href === "#/hosting/reservations" && location.hash.startsWith("#/trips/"));
  const center = host
    ? h("nav", { class: "quick host-nav", "aria-label": "Hosting" }, HOST_NAV.map(([href, label, ic], i) =>
        h("a", { href, class: "qbtn" + (hostHere(href) ? " on" : "") + ((i === 1 && state.hostWaiting) || (href === "#/inbox" && state.unread.size) ? " dot" : ""), title: label },
          h("span", { class: "qic" }, icon(ic)), h("span", { class: "qlbl" }, label))))
    : (onExplore ? h("span") : contextPill(me));
  const menu = h("div", { class: "dropdown", hidden: true });
  const link = (href, label, strong) => h("a", { href, class: strong ? "strong" : "", onclick: () => { menu.hidden = true; } }, label);
  const btn = (label, fn, strong) => h("button", { class: strong ? "strong" : "", onclick: () => { menu.hidden = true; fn(); } }, label);
  if (!me) menu.append(btn("Sign up", () => openAuth("signup"), true), btn("Log in", () => openAuth("login")), h("div", { class: "sep" }), btn("Host your home", becomeHost));
  else if (host) menu.append(link("#/hosting", "Dashboard", true), link("#/hosting/reservations", "Bookings", true), link("#/hosting/listings", "Listings", true),
    link("#/inbox", "Inbox", true), h("div", { class: "sep" }), link("#/hosting/listings/new", "Create a new listing"), link("#/hosting/calendar", "Calendar"),
    link("#/hosting/insights", "Analytics"), link("#/account", "Account"), h("div", { class: "sep" }), btn("Log out", logout));
  else menu.append(link("#/trips", "Trips", true), link("#/wishlists", "Wishlist", true), link("#/inbox", "Messages", true), link("#/ai", "Plan a trip with AI", true),
    h("div", { class: "sep" }), link("#/account", "Account"), me.host_id ? btn("Switch to hosting", () => { setMode("host"); renderHeader(); location.hash = "#/hosting"; }) : btn("Host your home", becomeHost),
    h("div", { class: "sep" }), btn("Log out", logout));
  let switcher = null;
  if (me && me.host_id && me.guest_id) switcher = h("button", { class: "switch", onclick: () => {
    const next = host ? "guest" : "host"; setMode(next); renderHeader(); location.hash = next === "host" ? "#/hosting" : "#/";
  } }, host ? "Switch to traveling" : "Switch to hosting");
  else if (!me || !me.host_id) switcher = h("button", { class: "switch", onclick: becomeHost }, "Host your home");
  const menuBtn = h("button", { class: "menu-btn", "aria-label": "Account menu", onclick: (e) => { e.stopPropagation(); menu.hidden = !menu.hidden; } },
    icon("menu"), me ? avatar(me.display_name) : h("span", { class: "avatar", style: "background:#8a938e" }, "?"));
  put(head, h("div", { class: "wrap" },
    h("a", { class: "logo", href: host ? "#/hosting" : "#/", "aria-label": "Roam home" }, h("span", { class: "mark" }, icon("logo")),
      h("span", { class: "word" }, "roam", h("i", { class: "dot" }))), center,
    h("div", { class: "hdr-right" }, quickNav(me, host), switcher, menuBtn)), menu);
  renderTabbar(me, host);
}
document.addEventListener("click", () => { const m = $(".dropdown"); if (m) m.hidden = true; });

// ---- little celebrations (skipped when the system asks for reduced motion)
const calm = () => window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches;
function heartBurst(fromEl) {
  if (calm() || !fromEl) return;
  const r = fromEl.getBoundingClientRect();
  ["💚", "💖", "💜", "🧡", "💛"].forEach((e, i) => {
    const s = h("span", { class: "fx-heart", style: `left:${r.left + r.width / 2}px;top:${r.top + r.height / 2}px;--dx:${(i - 2) * 22}px;--d:${i * 40}ms` }, e);
    document.body.append(s); setTimeout(() => s.remove(), 1200);
  });
  const wish = document.querySelector(".qbtn.wish");
  if (wish) { wish.classList.remove("beat"); void wish.offsetWidth; wish.classList.add("beat"); }
}
function confetti(x, y) {
  if (calm()) return;
  x = x ?? window.innerWidth / 2; y = y ?? window.innerHeight / 3;
  const colors = ["#34b087", "#6b57c9", "#ff8a65", "#ffd86f", "#8fd3f4", "#f6a6c1"];
  for (let i = 0; i < 36; i++) {
    const a = (Math.PI * 2 * i) / 36 + Math.random() * .3, d = 90 + Math.random() * 140;
    const p = h("i", { class: "fx-conf", style: `left:${x}px;top:${y}px;background:${colors[i % colors.length]};--x:${Math.cos(a) * d}px;--y:${Math.sin(a) * d - 60}px;--r:${Math.random() * 720 - 360}deg;${i % 3 ? "" : "border-radius:50%;"}` });
    document.body.append(p); setTimeout(() => p.remove(), 1300);
  }
}

// Quick links for guests in the header (hosts already have their tab bar in the header centre).
const isHere = (href) => location.hash === href || location.hash.startsWith(href + "/") || location.hash.startsWith(href + "?");
function quickNav(me, host) {
  if (!me || host || !me.guest_id) return null;
  const items = [["#/trips", "Trips", "trips"], ["#/wishlists", "Wishlist", "heartline"], ["#/inbox", "Messages", "chat"], ["#/ai", "Plan with AI", "compass"]];
  return h("nav", { class: "quick", "aria-label": "Your travel" }, items.map(([href, label, ic]) =>
    h("a", { class: "qbtn" + (isHere(href) ? " on" : "") + (ic === "compass" ? " ai" : "") + (ic === "heartline" ? " wish" : "") + (href === "#/inbox" && state.unread.size ? " dot" : ""), href, title: label },
      h("span", { class: "qic" }, icon(ic)), h("span", { class: "qlbl" }, label))));
}
// Bottom tab bar on phones / narrow windows, for guests and hosts.
function renderTabbar(me, host) {
  let bar = document.getElementById("tabbar");
  if (!bar) { bar = h("nav", { id: "tabbar", class: "tabbar", "aria-label": "Main" }); document.body.append(bar); }
  const items = host
    ? [["#/hosting", "Dashboard", "today"], ["#/hosting/reservations", "Bookings", "trips"], ["#/hosting/listings", "Listings", "listings"], ["#/inbox", "Inbox", "chat"], ["#/hosting/insights", "Analytics", "chart"]]
    : me ? [["#/", "Explore", "search"], ["#/wishlists", "Wishlist", "heartline"], ["#/trips", "Trips", "trips"], ["#/inbox", "Messages", "chat"], ["#/account", "Profile", "user"]]
      : [["#/", "Explore", "search"], ["#/ai", "Plan with AI", "compass"]];
  put(bar, items.map(([href, label, ic]) => h("a", { href, class: (href === "#/" ? (/^#\/(s\b|$)/.test(location.hash) || location.hash === "" ) : isHere(href)) ? "on" : "" }, icon(ic, href === "#/inbox" && state.unread.size ? "tdot" : ""), h("span", {}, label))),
    me ? null : h("a", { href: "#", onclick: (e) => { e.preventDefault(); openAuth("login"); } }, icon("user"), h("span", {}, "Log in")));
}

// ------------------------------------------------------------------ listing card
function heartButton(p, cls) {
  const b = h("button", { class: (cls || "heart") + (state.saved.has(p.property_id) ? " on" : ""), "aria-label": "Save", html: ICONS.heart });
  b.addEventListener("click", (e) => {
    e.preventDefault(); e.stopPropagation();
    requireLogin(async () => {
      if (!state.me.guest_id) { toast("Host accounts can't save stays. Sign up as a guest to travel.", true); return; }
      const want = !state.saved.has(p.property_id);
      try {
        await api("property", "/properties/save", { property_id: p.property_id, saved: want }, { mode: "guest" });
        want ? state.saved.add(p.property_id) : state.saved.delete(p.property_id);
        document.querySelectorAll(`[data-heart="${p.property_id}"]`).forEach((x) => {
          x.classList.toggle("on", want);
          if (want) { x.classList.remove("pop"); void x.offsetWidth; x.classList.add("pop"); }   // replay the pop animation
        });
        if (!want && location.hash.startsWith("#/wishlists")) {      // the wishlist page drops the card right away
          const card = b.closest(".card");
          if (card) { card.classList.add("leaving"); setTimeout(() => { card.remove(); if (!document.querySelector(".cards .card")) route(); }, 260); }
        }
        toast(want ? "Saved to your wishlist 💚" : "Removed from your wishlist");
        renderHeader();
        if (want) heartBurst(b);
      } catch (err) { toast(err.message, true); }
    }, "Log in to save stays to your wishlist.");
  });
  b.dataset.heart = p.property_id;
  return b;
}
function listingCard(p, query) {
  const pics = photosFor(p).slice(0, 5);
  let i = 0;
  const img = h("img", { src: pics[0], alt: cardTitle(p), loading: "lazy" });
  const dots = h("div", { class: "dots" }, pics.map((_, k) => h("i", { class: k ? "" : "on" })));
  const go = (d) => (e) => { e.preventDefault(); e.stopPropagation(); i = (i + d + pics.length) % pics.length; img.src = pics[i]; [...dots.children].forEach((x, k) => x.classList.toggle("on", k === i)); };
  const qs = query ? "?" + query : "";
  const nights = (() => { const q = new URLSearchParams(query || ""); return q.get("check_in") && q.get("check_out") ? nightsBetween(q.get("check_in"), q.get("check_out")) : 0; })();
  return h("a", { class: "card", href: `#/rooms/${p.property_id}${qs}` },
    h("div", { class: "ph" }, img,
      p.rating >= 4.8 && p.review_count >= 5 ? h("span", { class: "badge-fav" }, "Guest favorite") : null,
      heartButton(p), h("button", { class: "nav l", onclick: go(-1), "aria-label": "Previous photo", html: ICONS.left }),
      h("button", { class: "nav r", onclick: go(1), "aria-label": "Next photo", html: ICONS.right }), dots),
    h("div", { class: "card-body" },
      h("div", { class: "t" }, cardTitle(p), h("span", {}, icon("star"), " ", ratingText(p), p.review_count ? ` (${p.review_count})` : "")),
      h("div", { class: "sub" }, `${plural(p.bedrooms, "bedroom")} · ${plural(p.capacity, "guest")}`),
      h("div", { class: "sub" }, (p.amenities || []).slice(0, 3).map(titleCase).join(" · ")),
      h("div", { class: "price" }, h("b", {}, money(p.nightly_price)), " night",
        nights ? h("span", { class: "muted" }, ` · ${money(p.nightly_price * nights + (p.cleaning_fee || 0))} total`) : null)));
}

// ------------------------------------------------------------------ two-month calendar
// opts: {taken:Set, blocked:Map(night->block), start, end, onPick(start,end), onBlockClick(block), mode:'stay'|'host'}
function calendar(opts) {
  let base = parseDay(opts.month || opts.start || today()); base.setDate(1);
  const root = h("div");
  const t0 = today();
  const free = (night) => !opts.taken.has(night);
  const rangeFree = (a, b) => { for (let d = a; d < b; d = addDays(d, 1)) if (!free(d)) return false; return true; };
  const click = (night) => {
    if (opts.mode === "host" && opts.blocked && opts.blocked.has(night)) { opts.onBlockClick(opts.blocked.get(night)); return; }
    if (!opts.start || opts.end || night <= opts.start) { opts.start = night; opts.end = null; }
    else if (rangeFree(opts.start, night)) opts.end = night;
    else { opts.start = night; opts.end = null; }
    opts.onPick(opts.start, opts.end); draw();
  };
  const month = (first) => {
    const y = first.getFullYear(), m = first.getMonth(), days = new Date(y, m + 1, 0).getDate(), lead = first.getDay();
    const cells = Array(lead).fill(null).concat([...Array(days)].map((_, k) => isoDay(new Date(y, m, k + 1))));
    const rows = [];
    for (let r = 0; r < cells.length; r += 7) rows.push(cells.slice(r, r + 7));
    return h("div", { class: "cal" }, h("h4", {}, `${MONTHS_LONG[m]} ${y}`),
      h("table", {}, h("tr", {}, ["Su", "Mo", "Tu", "We", "Th", "Fr", "Sa"].map((d) => h("th", {}, d))),
        rows.map((r) => h("tr", {}, r.map((night) => {
          if (!night) return h("td");
          const past = night < t0, taken = !free(night);
          const isBlock = opts.blocked && opts.blocked.has(night);
          const sel = night === opts.start || night === opts.end;
          const inRange = opts.start && opts.end && night > opts.start && night < opts.end;
          // a taken night can still be a check-out day (check-out is exclusive)
          const canCheckout = opts.mode !== "host" && opts.start && !opts.end && night > opts.start && rangeFree(opts.start, night);
          const disabled = past || (taken && !canCheckout && !(opts.mode === "host" && isBlock));
          const cls = [past ? "past" : "", sel ? "sel" : "", opts.mode === "host" && isBlock ? "blocked" : "", opts.mode === "host" && taken && !isBlock ? "booked" : ""].join(" ");
          return h("td", { class: inRange ? "inrange" : "" }, h("button", { class: cls, disabled, type: "button", title: isBlock ? `Blocked: ${opts.blocked.get(night).reason || ""}` : (taken ? "Booked" : ""),
            onclick: () => click(night) }, parseDay(night).getDate()));
        })))));
  };
  const draw = () => {
    const second = new Date(base.getFullYear(), base.getMonth() + 1, 1);
    const atStart = base <= parseDay(t0.slice(0, 8) + "01");
    put(root, 
      h("div", { class: "cal-nav" },
        h("button", { class: "back", type: "button", "aria-label": "Previous month", disabled: atStart, onclick: () => { base = new Date(base.getFullYear(), base.getMonth() - 1, 1); draw(); } }, icon("left")),
        opts.start ? h("button", { class: "btn ghost sm", onclick: () => { opts.start = opts.end = null; opts.onPick(null, null); draw(); } }, "Clear dates") : h("span"),
        h("button", { class: "back", type: "button", "aria-label": "Next month", onclick: () => { base = new Date(base.getFullYear(), base.getMonth() + 1, 1); draw(); } }, icon("right"))),
      h("div", { class: "cal-wrap" }, month(base), month(second)));
  };
  draw();
  root.redraw = draw;
  root.set = (s, e) => { opts.start = s; opts.end = e; draw(); };
  return root;
}

// ------------------------------------------------------------------ live booking updates (Booking WebSocket)
const live = { ws: null, key: "", listeners: new Set() };
async function connectLive() {
  const key = state.me ? `${state.me.account_id}:${state.mode}` : "";
  if (key === live.key) return;
  live.key = key;
  if (live.ws) { live.ws.onclose = null; live.ws.close(); live.ws = null; }
  if (!state.me) return;
  try {
    const t = await fetchJson(`/auth/ws-token?mode=${state.mode}`);
    const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.hostname}:${t.booking_ws_port}/bookings/stream?token=${encodeURIComponent(t.token)}`);
    live.ws = ws;
    ws.onmessage = (m) => {
      let ev; try { ev = JSON.parse(m.data); } catch (_) { return; }
      if (ev.event_type !== "booking.updated" || !ev.payload) return;
      live.listeners.forEach((fn) => fn(ev.payload));
      notifyBooking(ev.payload);
    };
    ws.onclose = () => { if (live.ws === ws) { live.key = ""; setTimeout(connectLive, 5000); } };
  } catch (_) { live.key = ""; }
}
function notifyBooking(p) {
  const meGuest = state.me && p.guest_id === state.me.guest_id && !isHostMode();
  const meHost = state.me && p.host_id === state.me.host_id && isHostMode();
  const where = `${fmtRange(p.check_in, p.check_out)}`;
  if (meGuest && p.to_status === "confirmed") toast(`You're going! ${where} is confirmed 🎉`);
  else if (meGuest && p.to_status === "declined") toast(`Your request for ${where} was declined`, true);
  else if (meGuest && p.to_status === "rejected") toast(`Those dates were just taken (${where})`, true);
  else if (meHost && p.to_status === "pending_host") toast(`New booking request for ${where} 🔔`);
  else if (meHost && p.to_status === "cancelled") toast(`A guest cancelled ${where}`, true);
}
function onBooking(fn) { live.listeners.add(fn); return () => live.listeners.delete(fn); }

// ------------------------------------------------------------------ custom dropdowns
// Every <select> on the site is enhanced automatically: the native element stays (hidden) as the source of truth,
// a styled button + list replace its look. Mouse, keyboard (arrows, Enter, Esc, type-to-jump) and screen readers work.
const dd = { open: null };
function closeDropdown() {
  if (!dd.open) return;
  dd.open.list.remove(); dd.open.btn.setAttribute("aria-expanded", "false"); dd.open.btn.classList.remove("open");
  dd.open = null;
}
function enhanceSelect(sel) {
  if (sel.dataset.dd) return;
  sel.dataset.dd = "1";
  const btn = h("button", { type: "button", class: "dd-btn " + (sel.className || "") + (sel.closest(".searchbar, .dates") ? " bare" : ""),
    "aria-haspopup": "listbox", "aria-expanded": "false" });
  const label = () => { const o = sel.options[sel.selectedIndex]; put(btn, h("span", { class: "dd-val" + (o && o.value === "" ? " dd-ph" : "") }, o ? o.textContent : ""), h("span", { class: "dd-chev", html: ICONS.chev })); };
  const choose = (i) => { if (i !== sel.selectedIndex) { sel.selectedIndex = i; sel.dispatchEvent(new Event("change", { bubbles: true })); } label(); closeDropdown(); btn.focus(); };
  const open = () => {
    closeDropdown();
    let active = Math.max(0, sel.selectedIndex);
    const items = [...sel.options].map((o, i) => h("li", { role: "option", class: "dd-opt" + (i === sel.selectedIndex ? " sel" : ""), "aria-selected": String(i === sel.selectedIndex),
      onmousedown: (e) => e.preventDefault(), onclick: () => choose(i), onmouseenter: () => setActive(i) }, h("span", {}, o.textContent), i === sel.selectedIndex ? h("span", { class: "dd-tick" }, "✓") : null));
    const list = h("ul", { class: "dd-list", role: "listbox", tabindex: "-1" }, items);
    const setActive = (i) => { active = i; items.forEach((x, k) => x.classList.toggle("act", k === i)); items[i] && items[i].scrollIntoView({ block: "nearest" }); };
    const r = btn.getBoundingClientRect();
    const below = window.innerHeight - r.bottom, height = Math.min(300, items.length * 44 + 12);
    list.style.left = `${r.left}px`; list.style.minWidth = `${Math.max(r.width, 180)}px`;
    if (below < height + 12 && r.top > below) list.style.bottom = `${window.innerHeight - r.top + 6}px`; else list.style.top = `${r.bottom + 6}px`;
    document.body.append(list); setActive(active);
    btn.setAttribute("aria-expanded", "true"); btn.classList.add("open");
    dd.open = { list, btn, key: (e) => {
      if (e.key === "ArrowDown") { e.preventDefault(); setActive(Math.min(items.length - 1, active + 1)); }
      else if (e.key === "ArrowUp") { e.preventDefault(); setActive(Math.max(0, active - 1)); }
      else if (e.key === "Enter" || e.key === " ") { e.preventDefault(); choose(active); }
      else if (e.key === "Escape" || e.key === "Tab") { e.preventDefault(); e.stopPropagation(); closeDropdown(); btn.focus(); }
      else if (e.key.length === 1) { const k = [...sel.options].findIndex((o) => o.textContent.trim().toLowerCase().startsWith(e.key.toLowerCase())); if (k >= 0) setActive(k); }
    } };
  };
  btn.addEventListener("click", (e) => { e.stopPropagation(); dd.open && dd.open.btn === btn ? closeDropdown() : open(); });
  btn.addEventListener("keydown", (e) => {
    if (dd.open && dd.open.btn === btn) dd.open.key(e);
    else if (["ArrowDown", "ArrowUp", "Enter", " "].includes(e.key)) { e.preventDefault(); open(); }
  });
  sel.addEventListener("change", label);
  sel.classList.add("dd-native"); sel.tabIndex = -1; sel.setAttribute("aria-hidden", "true");
  sel.after(btn); label();
  // Inside a <label>, a click anywhere on it would go to the hidden native select (macOS then shows its own popup).
  const lab = sel.closest("label");
  if (lab) lab.addEventListener("click", (e) => { if (!btn.contains(e.target)) { e.preventDefault(); btn.click(); } });
}
ICONS.chev = '<svg viewBox="0 0 24 24" width="12" height="12" fill="none" stroke="currentColor" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"><path d="m6 9 6 6 6-6"/></svg>';
document.addEventListener("mousedown", (e) => { if (dd.open && !dd.open.list.contains(e.target) && !dd.open.btn.contains(e.target)) closeDropdown(); });
window.addEventListener("resize", closeDropdown);
document.addEventListener("scroll", (e) => { if (dd.open && !dd.open.list.contains(e.target)) closeDropdown(); }, true);
window.addEventListener("hashchange", closeDropdown);
new MutationObserver((muts) => {
  for (const m of muts) for (const n of m.addedNodes) {
    if (n.nodeType !== 1) continue;
    if (n.tagName === "SELECT") enhanceSelect(n); else n.querySelectorAll && n.querySelectorAll("select").forEach(enhanceSelect);
  }
}).observe(document.documentElement, { childList: true, subtree: true });

window.addEventListener("scroll", () => { const hd = document.getElementById("header"); if (hd) hd.classList.toggle("scrolled", window.scrollY > 4); }, { passive: true });
