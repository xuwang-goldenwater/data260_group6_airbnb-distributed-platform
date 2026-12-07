/* Roam web: pages and router. Helpers come from core.js. */
"use strict";

const CITIES = ["San Jose", "San Francisco", "Santa Cruz", "Monterey"];
const CITY_GEO = { "San Jose": [37.3382, -121.8863, "95113"], "San Francisco": [37.7749, -122.4194, "94103"],
  "Santa Cruz": [36.9741, -122.0308, "95060"], "Monterey": [36.6002, -121.8947, "93940"] };
const TYPES = ["apartment", "house", "condo", "cabin", "room"];
const AMENITIES = ["wifi", "kitchen", "parking", "washer", "pool"];
const TAG_TEXT = { positive: ["Guests loved it", "good"], cleanliness: ["Cleanliness mentioned", "badtag"], noise: ["Noise mentioned", "badtag"],
  host_unresponsive: ["Slow host replies mentioned", "badtag"], missing_amenity: ["Missing amenity mentioned", "badtag"],
  price_mismatch: ["Price concerns mentioned", "badtag"], cancellation: ["Cancellations mentioned", "badtag"] };
const CATEGORIES = [["all", "All", "all", {}], ["apartment", "Apartments", "apartment", { type: "apartment" }], ["house", "Houses", "house", { type: "house" }],
  ["condo", "Condos", "condo", { type: "condo" }], ["cabin", "Cabins", "cabin", { type: "cabin" }], ["room", "Rooms", "room", { type: "room" }],
  ["pool", "Pools", "pool", { amen: "pool" }], ["top", "Top rated", "top", { rating: "4.5" }], ["deal", "Under $150", "deal", { max: "150" }]];

let navId = 0;
let cleanups = [];
const onLeave = (fn) => cleanups.push(fn);

function needLogin(why) {
  return h("div", { class: "narrow page center stack" }, h("h1", {}, "Log in to continue"), h("p", { class: "muted" }, why),
    h("div", {}, h("button", { class: "btn primary", onclick: () => openAuth("login", route, why) }, "Log in"), " ",
      h("button", { class: "btn", onclick: () => openAuth("signup", route) }, "Sign up")));
}
function needHost() {
  if (!state.me) return needLogin("Log in to manage your listings.");
  if (!state.me.host_id) return h("div", { class: "narrow page center stack" }, h("h1", {}, "Become a host"),
    h("p", { class: "muted" }, "Share your space, earn extra income and manage bookings in one place."),
    h("div", {}, h("button", { class: "btn primary", onclick: becomeHost }, "Get started")));
  if (state.mode !== "host") setMode("host");
  return null;
}
function needGuest(why) {
  if (!state.me) return needLogin(why);
  if (!state.me.guest_id) return h("div", { class: "narrow page center stack" }, h("h1", {}, "This is a host-only account"),
    h("p", { class: "muted" }, "Sign up with another email to book stays as a guest."));
  if (state.mode !== "guest") { setMode("guest"); renderHeader(); }
  return null;
}
const qsOf = (obj) => { const q = new URLSearchParams(); Object.entries(obj).forEach(([k, v]) => { if (v != null && v !== "") q.set(k, v); }); return q.toString(); };

// ================================================================== explore (home + search)
function searchBody(f, page) {
  const b = { page, page_size: 24, sort: f.sort || "relevance" };
  if (f.location) b.location = f.location;
  if (f.check_in && f.check_out) { b.check_in = f.check_in; b.check_out = f.check_out; b.available_only = true; }
  if (f.guests) b.guest_count = Number(f.guests);
  if (f.type) b.property_types = f.type.split(",");
  if (f.min) b.minimum_nightly_price = Number(f.min);
  if (f.max) b.maximum_nightly_price = Number(f.max);
  if (f.beds) b.minimum_bedrooms = Number(f.beds);
  if (f.amen) b.required_amenities = f.amen.split(",");
  if (f.rating) b.minimum_rating = Number(f.rating);
  return b;
}
function searchBar(f) {
  const where = h("select", {}, h("option", { value: "" }, "Anywhere"), CITIES.map((c) => h("option", { value: c, selected: f.location === c }, c)));
  const ci = h("input", { type: "date", min: today(), value: f.check_in || "" });
  const co = h("input", { type: "date", min: addDays(today(), 1), value: f.check_out || "" });
  const guests = h("input", { type: "number", min: 1, max: 16, placeholder: "Add guests", value: f.guests || "" });
  ci.addEventListener("change", () => { co.min = ci.value ? addDays(ci.value, 1) : addDays(today(), 1); if (co.value && co.value <= ci.value) co.value = addDays(ci.value, 1); });
  return h("form", { class: "searchbar", onsubmit: (e) => {
    e.preventDefault();
    if ((ci.value && !co.value) || (!ci.value && co.value)) { toast("Add both check-in and checkout dates", true); return; }
    location.hash = "#/s?" + qsOf({ ...f, location: where.value, check_in: ci.value, check_out: co.value, guests: guests.value });
  } },
    h("label", {}, h("small", {}, "Where"), where), h("label", {}, h("small", {}, "Check in"), ci),
    h("label", {}, h("small", {}, "Check out"), co), h("label", {}, h("small", {}, "Who"), guests),
    h("button", { class: "go", type: "submit" }, icon("search"), "Search"));
}
function filtersModal(f) {
  const min = h("input", { class: "input", type: "number", min: 0, placeholder: "No min", value: f.min || "" });
  const max = h("input", { class: "input", type: "number", min: 0, placeholder: "No max", value: f.max || "" });
  const types = new Set((f.type || "").split(",").filter(Boolean)), amen = new Set((f.amen || "").split(",").filter(Boolean));
  const box = (set, v) => h("label", { class: "check" }, h("input", { type: "checkbox", checked: set.has(v), onchange: (e) => e.target.checked ? set.add(v) : set.delete(v) }), titleCase(v));
  const beds = h("select", { class: "input" }, ["", "1", "2", "3", "4"].map((v) => h("option", { value: v, selected: (f.beds || "") === v }, v ? `${v}+` : "Any")));
  const rating = h("select", { class: "input" }, [["", "Any"], ["4", "4.0+"], ["4.5", "4.5+"], ["4.8", "4.8+"]].map(([v, l]) => h("option", { value: v, selected: (f.rating || "") === v }, l)));
  const sort = h("select", { class: "input" }, [["relevance", "Recommended"], ["price_asc", "Price: low to high"], ["price_desc", "Price: high to low"], ["rating_desc", "Top rated"]]
    .map(([v, l]) => h("option", { value: v, selected: (f.sort || "relevance") === v }, l)));
  let close;
  const body = h("div", { class: "stack-lg" },
    h("div", {}, h("h3", {}, "Price range"), h("p", { class: "muted small" }, "Nightly prices before fees"), h("div", { class: "grid2" },
      h("label", { class: "field" }, h("span", {}, "Minimum"), min), h("label", { class: "field" }, h("span", {}, "Maximum"), max))),
    h("div", {}, h("h3", {}, "Type of place"), h("div", { class: "grid3" }, TYPES.map((t) => box(types, t)))),
    h("div", { class: "grid2" }, h("label", { class: "field" }, h("span", {}, "Bedrooms"), beds), h("label", { class: "field" }, h("span", {}, "Guest rating"), rating)),
    h("div", {}, h("h3", {}, "Amenities"), h("div", { class: "grid3" }, AMENITIES.map((a) => box(amen, a)))),
    h("label", { class: "field" }, h("span", {}, "Sort by"), sort),
    h("div", { class: "row" }, h("button", { class: "btn ghost", onclick: () => { close(); location.hash = "#/s?" + qsOf({ location: f.location, check_in: f.check_in, check_out: f.check_out, guests: f.guests }); } }, "Clear all"),
      h("span", { class: "spacer" }), h("button", { class: "btn primary", onclick: () => {
        close(); location.hash = "#/s?" + qsOf({ ...f, cat: "", min: min.value, max: max.value, type: [...types].join(","), amen: [...amen].join(","), beds: beds.value, rating: rating.value, sort: sort.value });
      } }, "Show stays")));
  close = modal("Filters", body);
}
async function explore(m, q) {
  const f = Object.fromEntries(q.entries());
  const cat = CATEGORIES.find((c) => c[0] === (f.cat || "all")) || CATEGORIES[0];
  const eff = { ...f, ...cat[3] };
  const grid = h("div", { class: "cards" }, [...Array(8)].map(() => h("div", {}, h("div", { class: "ph skel" }), h("div", { class: "skel", style: "height:14px;margin-top:10px;width:70%" }))));
  const heading = h("div", { class: "muted" }, "Finding stays…");
  const more = h("div", { class: "center", style: "padding-bottom:40px" });
  const query = qsOf({ check_in: f.check_in, check_out: f.check_out, guests: f.guests });
  const nFilters = ["min", "max", "type", "amen", "beds", "rating"].filter((k) => f[k]).length + (f.sort && f.sort !== "relevance" ? 1 : 0);
  let page = 1;
  const load = async () => {
    try {
      const r = await api("property", "/properties/search", searchBody(eff, page));
      if (page === 1) put(grid);
      r.items.forEach((p) => { if (!state.props.has(p.property_id)) state.props.set(p.property_id, p); grid.append(listingCard(p, query)); });
      const place = f.location ? ` in ${f.location}` : "";
      heading.textContent = r.total ? `${r.total.toLocaleString()} ${r.total === 1 ? "stay" : "stays"}${place}${f.check_in ? ` · ${fmtRange(f.check_in, f.check_out)}` : ""}` : "";
      if (!r.total) put(grid, h("div", { class: "empty", style: "grid-column:1/-1" }, h("h2", {}, "No exact matches 🤔"),
        h("p", {}, "Try changing or removing some of your filters or dates."), h("a", { class: "btn", href: "#/" }, "Remove all filters")));
      put(more, page * r.page_size < r.total ? h("button", { class: "btn", onclick: (e) => { busy(e.target, true); page += 1; load(); } }, "Show more") : "");
    } catch (err) { put(grid, h("div", { style: "grid-column:1/-1" }, errorBox(err))); }
  };
  load();
  const catHref = (c) => "#/s?" + qsOf({ location: f.location, check_in: f.check_in, check_out: f.check_out, guests: f.guests, cat: c[0] === "all" ? "" : c[0] });
  const isHome = ![...q.keys()].length;
  const cats = h("div", { class: "cats-row" }, h("div", { class: "cats" }, CATEGORIES.map((c) => h("a", { class: "cat" + (c === cat ? " on" : ""), href: catHref(c), "data-c": c[0] },
      h("span", { class: "ic" }, icon(c[2])), c[1]))),
    h("button", { class: "chip" + (nFilters ? " on" : ""), onclick: () => filtersModal(f) }, icon("filter"), " Filters", nFilters ? ` (${nFilters})` : ""));
  if (!isHome) {
    return h("div", { class: "wrap" }, h("div", { class: "hero" }, searchBar(f)), cats,
      h("div", { class: "toolbar" }, heading, h("span", { class: "spacer" }),
        state.me && state.me.guest_id ? h("a", { class: "chip", href: "#/ai" }, icon("compass"), " Plan with AI") : null),
      grid, more);
  }
  // ---- home: hero, destinations, guest favorites, AI banner, trending grid
  const DEST = [["San Francisco", "/photos/apartment/05.jpg", "City lofts & views"], ["San Jose", "/photos/house/04.jpg", "Homes near downtown"],
    ["Santa Cruz", "/photos/condo/05.jpg", "Beach days"], ["Monterey", "/photos/cabin/02.jpg", "Coast & forest escapes"]];
  const counts = DEST.map(() => h("span", { class: "count" }, "\u00a0"));
  DEST.forEach(([city], i) => api("property", "/properties/search", { location: city, page: 1, page_size: 1 })
    .then((r) => { counts[i].textContent = `${r.total} stays`; }).catch(() => {}));
  const rail = h("div", { class: "rail" }, [...Array(4)].map(() => h("div", { class: "rail-item" }, h("div", { class: "ph skel" }))));
  // Guest favorites: top-rated stays that are not already in the first page of Trending below.
  Promise.all([api("property", "/properties/search", { sort: "rating_desc", page: 1, page_size: 40 }), api("property", "/properties/search", searchBody(eff, 1))]).then(([r, trending]) => {
    const shown = new Set(trending.items.map((p) => p.property_id));
    const picks = r.items.filter((p) => !shown.has(p.property_id) && p.review_count >= 3).slice(0, 10);
    put(rail, picks.map((p) => { state.props.set(p.property_id, state.props.get(p.property_id) || p); return h("div", { class: "rail-item" }, listingCard(p)); }));
  }).catch(() => put(rail));
  const railBy = (d) => () => rail.scrollBy({ left: d * rail.clientWidth * 0.8, behavior: "smooth" });
  return h("div", { class: "wrap" },
    h("section", { class: "hero big" },
      h("img", { class: "float f1", src: "/photos/cabin/10.jpg", alt: "" }), h("img", { class: "float f2", src: "/photos/living/03.jpg", alt: "" }),
      h("img", { class: "float f3", src: "/photos/condo/05.jpg", alt: "" }), h("img", { class: "float f4", src: "/photos/bedroom/02.jpg", alt: "" }),
      state.me ? h("span", { class: "eyebrow hi" }, avatar(state.me.display_name), `Welcome back, ${state.me.display_name.split(" ")[0]}! Where to next?`)
        : h("span", { class: "eyebrow" }, "✦ Stays across the Bay Area and the coast"),
      h("h1", {}, "Find a place that ", h("em", {}, "feels like you")),
      h("p", { class: "lead" }, "Redwood cabins, beach condos, city apartments. Book in a few taps."),
      searchBar(f)),
    cats,
    h("section", { class: "home-sec" }, h("div", { class: "sec-head" }, h("h2", {}, "Explore nearby"), h("span", { class: "muted" }, "Pick a city to see what's open")),
      h("div", { class: "dest" }, DEST.map(([city, img, tag], i) => h("a", { class: "dest-tile", href: "#/s?" + qsOf({ location: city }) },
        h("img", { src: img, alt: "" }), h("div", { class: "dest-txt" }, h("b", {}, city), h("span", {}, tag), counts[i]))))),
    h("section", { class: "home-sec" }, h("div", { class: "sec-head" }, h("h2", {}, "Guest favorites ✦"), h("span", { class: "muted" }, "Top-rated by people who stayed"),
        h("span", { class: "spacer" }), h("button", { class: "back", onclick: railBy(-1), "aria-label": "Scroll left" }, icon("left")),
        h("button", { class: "back", onclick: railBy(1), "aria-label": "Scroll right" }, icon("right"))), rail),
    h("section", { class: "ai-banner" }, h("div", {}, h("span", { class: "eyebrow" }, "🧭 New"), h("h2", {}, "Not sure where to go?"),
        h("p", {}, "Describe your trip in your own words. Our AI agents compare every stay and pick the best fit.")),
      h("a", { class: "btn primary", href: "#/ai" }, icon("compass"), " Plan with AI")),
    h("section", { class: "home-sec" }, h("div", { class: "sec-head" }, h("h2", {}, "Trending stays 🔥"), heading), grid, more));
}

// ================================================================== listing page
function lightbox(pics, title) {
  const close = () => { lb.remove(); document.body.style.overflow = ""; window.removeEventListener("hashchange", close); document.removeEventListener("keydown", esc); };
  const esc = (e) => { if (e.key === "Escape") close(); };
  const lb = h("div", { class: "lightbox", role: "dialog", "aria-label": "Photo tour" },
    h("div", { class: "bar-top" }, h("button", { class: "back", onclick: close, "aria-label": "Close" }, icon("left")), h("b", {}, "Photo tour"), h("span", { class: "spacer" }), h("span", { class: "muted small" }, title)),
    h("div", { class: "shots" }, pics.map((src, i) => h("img", { src, alt: "", class: i % 3 === 0 ? "wide" : "" }))));
  window.addEventListener("hashchange", close); document.addEventListener("keydown", esc);
  document.body.style.overflow = "hidden";
  document.body.append(lb);
}
function reviewCard(r, who) {
  const d = new Date(r.created_datetime);
  return h("div", { class: "review" },
    h("div", { class: "who" }, avatar(who), h("div", {}, h("b", {}, who), h("div", { class: "small muted" }, `${MONTHS_LONG[d.getMonth()]} ${d.getFullYear()}`))),
    h("div", { class: "stars" }, "★".repeat(r.rating) + "☆".repeat(5 - r.rating)), h("p", { style: "margin:6px 0 0" }, r.review_text),
    r.response_text ? h("div", { class: "reply" }, h("b", {}, "Response from host: "), r.response_text) : null);
}
async function room(m, q) {
  const id = m[1];
  const [p, rev, cal] = await Promise.all([
    getProperty(id),
    api("review", "/reviews/byProperty", { property_id: id, page_size: 6, sort: "newest" }).catch(() => null),
    api("booking", "/bookings/calendar", { property_id: id, from_date: today(), to_date: addDays(today(), 364) }).catch(() => ({ unavailable_nights: [] })),
  ]);
  const host = await getHost(p.host_id);
  const who = rev && rev.items.length ? await names(rev.items.map((r) => r.guest_id)) : (x) => x;
  const pics = photosFor(p);
  const taken = new Set(cal.unavailable_nights);
  const st = { ci: q.get("check_in"), co: q.get("check_out"), guests: Math.min(Number(q.get("guests") || 1), p.capacity) };
  const ownListing = state.me && state.me.host_id === p.host_id;
  const rangeOk = () => { if (!st.ci || !st.co) return false; for (let d = st.ci; d < st.co; d = addDays(d, 1)) if (taken.has(d)) return false; return true; };
  if (st.ci && st.co && !rangeOk()) { st.ci = st.co = null; }

  // booking box
  const ciIn = h("input", { type: "date", min: today() }), coIn = h("input", { type: "date", min: addDays(today(), 1) });
  const gSel = h("select", {}, [...Array(p.capacity)].map((_, i) => h("option", { value: i + 1, selected: i + 1 === st.guests }, plural(i + 1, "guest"))));
  const breakdown = h("div");
  const reserve = h("button", { class: "btn primary block" });
  const cal2 = calendar({ taken, start: st.ci, end: st.co, onPick: (s, e) => { st.ci = s; st.co = e; sync(); } });
  const calTitle = h("h2");
  function sync() {
    ciIn.value = st.ci || ""; coIn.value = st.co || ""; coIn.min = st.ci ? addDays(st.ci, 1) : addDays(today(), 1);
    const n = st.ci && st.co ? nightsBetween(st.ci, st.co) : 0;
    calTitle.textContent = n ? `${plural(n, "night")} in ${cityOf(p)}` : (st.ci ? "Select checkout date" : "Select check-in date");
    const qs = qsOf({ check_in: st.ci, check_out: st.co, guests: st.guests });
    history.replaceState(null, "", `#/rooms/${id}${qs ? "?" + qs : ""}`);
    if (!n) { reserve.textContent = "Check availability"; put(breakdown, h("p", { class: "small muted center" }, "Add your travel dates for exact pricing")); return; }
    if (n > 30) { reserve.textContent = "Change dates"; put(breakdown, h("div", { class: "notice warn" }, "Stays can be at most 30 nights.")); return; }
    if (!rangeOk()) { reserve.textContent = "Change dates"; put(breakdown, h("div", { class: "notice warn" }, "Some of those nights are already booked.")); return; }
    reserve.textContent = ownListing ? "This is your listing" : "Reserve";
    const sub = p.nightly_price * n;
    put(breakdown, h("p", { class: "small muted center" }, "You won't be charged yet"), h("div", { class: "breakdown" },
      h("div", {}, h("span", {}, `${money(p.nightly_price)} × ${plural(n, "night")}`), h("span", {}, money(sub))),
      h("div", {}, h("span", {}, "Cleaning fee"), h("span", {}, money(p.cleaning_fee || 0))),
      h("div", { class: "total" }, h("span", {}, "Total"), h("span", {}, money(sub + (p.cleaning_fee || 0))))));
  }
  ciIn.addEventListener("change", () => { st.ci = ciIn.value || null; if (st.co && st.co <= st.ci) st.co = null; cal2.set(st.ci, st.co); sync(); });
  coIn.addEventListener("change", () => { st.co = coIn.value || null; cal2.set(st.ci, st.co); sync(); });
  gSel.addEventListener("change", () => { st.guests = Number(gSel.value); sync(); });
  reserve.addEventListener("click", () => {
    if (ownListing) { location.hash = `#/hosting/listings/${id}`; return; }
    if (!st.ci || !st.co || !rangeOk() || nightsBetween(st.ci, st.co) > 30) { calTitle.scrollIntoView({ behavior: "smooth", block: "center" }); toast("Pick available dates first"); return; }
    requireLogin(() => { location.hash = `#/book/${id}?` + qsOf({ check_in: st.ci, check_out: st.co, guests: st.guests }); }, "Log in or sign up to book.");
  });
  sync();

  // reviews
  const summary = rev ? rev.summary : { review_count: 0 };
  const tags = Object.entries(summary.tag_counts || {}).sort((a, b) => b[1] - a[1]);
  const showAll = async () => {
    const body = h("div", {}, spinner());
    modal(`${plural(summary.review_count, "review")}`, body, { wide: true });
    const all = await api("review", "/reviews/byProperty", { property_id: id, page_size: 50, sort: "newest" });
    const nm = await names(all.items.map((r) => r.guest_id));
    put(body, h("div", { class: "stack-lg" }, all.items.map((r) => reviewCard(r, state.me ? nm(r.guest_id) : "Guest"))));
  };
  const hostYears = Math.max(1, new Date().getFullYear() - Number(String(host.host_since || "").slice(0, 4) || new Date().getFullYear()));
  const loc = p.location || {};
  const amenSet = new Set(p.amenities || []);

  return h("div", { class: "wrap listing" },
    h("div", { class: "listing-head" }, h("div", { style: "flex:1" }, h("h1", {}, p.title),
      h("div", { class: "row small", style: "margin-top:6px" }, icon("star"), h("b", {}, ratingText(p)), p.review_count ? h("a", { href: "#reviews", onclick: (e) => { e.preventDefault(); $("#reviews").scrollIntoView({ behavior: "smooth" }); } }, plural(p.review_count, "review")) : null,
        "·", h("span", {}, `${loc.city || cityOf(p)}, ${loc.state || "CA"}`))),
      h("button", { class: "btn ghost", onclick: () => { navigator.clipboard && navigator.clipboard.writeText(location.href).then(() => toast("Link copied"), () => toast(location.href)); } }, "Share"),
      (() => { const b = heartButton(p, "btn ghost heart-text"); b.innerHTML = ""; b.append(state.saved.has(p.property_id) ? "♥ Saved" : "♡ Save");
        b.addEventListener("click", () => setTimeout(() => { b.textContent = state.saved.has(p.property_id) ? "♥ Saved" : "♡ Save"; }, 400)); return b; })()),
    h("div", { class: "gallery" }, pics.slice(0, 5).map((src) => h("img", { src, alt: "", onclick: () => lightbox(pics, p.title) })),
      h("button", { class: "btn sm all", onclick: () => lightbox(pics, p.title) }, "Show all photos")),
    h("div", { class: "listing-main" },
      h("div", {},
        h("div", { class: "section hostline" }, h("div", { style: "flex:1" }, h("h2", {}, `${p.property_type === "room" ? "Private room" : "Entire " + p.property_type} in ${loc.city || cityOf(p)}`),
          h("div", { class: "muted" }, `${plural(p.capacity, "guest")} · ${plural(p.bedrooms, "bedroom")} · ${plural(p.bathrooms, "bath")}`)),
          avatar(host.name, "lg")),
        h("div", { class: "section highlights" },
          p.rating >= 4.8 && p.review_count >= 5 ? h("div", {}, icon("medal"), h("div", {}, h("b", {}, "Guest favorite"), h("div", { class: "muted small" }, "One of the most loved homes on Roam, according to guests"))) : null,
          h("div", {}, icon("key"), h("div", {}, h("b", {}, "Self check-in"), h("div", { class: "muted small" }, "Check yourself in after 3:00 PM."))),
          h("div", {}, icon("calendar"), h("div", {}, h("b", {}, "Free cancellation before check-in"), h("div", { class: "muted small" }, "Cancel any time before your stay starts.")))),
        h("div", { class: "section" }, h("p", { style: "margin:0;white-space:pre-wrap" }, p.description)),
        h("div", { class: "section" }, h("h2", {}, "What this place offers"), h("div", { class: "amenities" },
          AMENITIES.map((a) => h("div", { class: amenSet.has(a) ? "" : "no" }, icon(a === "pool" ? "pool" : a), titleCase(a))))),
        h("div", { class: "section" }, calTitle, h("p", { class: "muted small" }, st.ci && st.co ? fmtRange(st.ci, st.co) : "Add your travel dates for exact pricing"), cal2),
        h("div", { class: "section", id: "reviews" },
          summary.review_count ? h("div", {},
            h("div", { class: "score" }, icon("star"), `${Number(summary.average_rating).toFixed(2)} · ${plural(summary.review_count, "review")}`),
            h("div", { class: "tags" }, tags.map(([t, n]) => h("span", { class: "tag " + ((TAG_TEXT[t] || [])[1] || "") }, `${(TAG_TEXT[t] || [titleCase(t)])[0]} · ${n}`))),
            h("div", { class: "reviews" }, rev.items.map((r) => reviewCard(r, state.me ? who(r.guest_id) : "Guest"))),
            summary.review_count > rev.items.length ? h("button", { class: "btn", style: "margin-top:24px", onclick: showAll }, `Show all ${summary.review_count} reviews`) : null)
            : h("div", {}, h("h2", {}, "No reviews yet"), h("p", { class: "muted" }, "Be one of the first guests to stay here."))),
        h("div", { class: "section" }, h("h2", {}, "Where you'll be"), h("p", {}, `${loc.city || cityOf(p)}, ${loc.state || "CA"}, United States`),
          loc.latitude ? h("a", { href: `https://www.openstreetmap.org/?mlat=${loc.latitude}&mlon=${loc.longitude}#map=13/${loc.latitude}/${loc.longitude}`, target: "_blank", rel: "noopener" }, "View on map ↗") : null,
          h("p", { class: "muted small" }, "The exact address is shared after your booking is confirmed.")),
        h("div", { class: "section" }, h("h2", {}, "Meet your host"),
          h("div", { class: "row", style: "margin-top:16px" }, avatar(host.name, "lg"),
            h("div", {}, h("h3", {}, host.name), h("div", { class: "muted small" }, `${plural(hostYears, "year")} hosting · ${plural(host.listings || 1, "listing")}`,
              host.verification_status === "verified" ? " · Identity verified" : ""))),
          h("p", { class: "muted" }, `Response rate: ${Math.round((host.response_rate || 0) * 100)}%`, host.response_time ? ` · Responds within ${host.response_time < 60 ? host.response_time + " minutes" : Math.round(host.response_time / 60) + " hours"}` : ""),
          h("p", { class: "small muted" }, "You can message the host once you've requested a booking.")),
        h("div", { class: "section" }, h("h2", {}, "Things to know"), h("div", { class: "grid3", style: "margin-top:14px" },
          h("div", {}, h("b", {}, "House rules"), h("p", { class: "small muted" }, "Check-in after 3:00 PM", h("br"), "Checkout before 11:00 AM", h("br"), `${plural(p.capacity, "guest")} maximum`)),
          h("div", {}, h("b", {}, "Safety & property"), h("p", { class: "small muted" }, "Smoke alarm", h("br"), "Carbon monoxide alarm")),
          h("div", {}, h("b", {}, "Cancellation policy"), h("p", { class: "small muted" }, "Requests can be cancelled at any time. Confirmed stays can be cancelled before check-in."))))),
      h("aside", {}, h("div", { class: "bookbox" },
        h("div", {}, h("span", { class: "price" }, money(p.nightly_price)), " night"),
        h("div", { class: "dates" }, h("div", { class: "grid2" }, h("label", {}, h("small", {}, "Check-in"), ciIn), h("label", {}, h("small", {}, "Checkout"), coIn)),
          h("label", { class: "g" }, h("small", {}, "Guests"), gSel)),
        reserve, breakdown,
        h("p", { class: "small muted center", style: "margin-bottom:0" }, `This ${p.property_type} sleeps up to ${plural(p.capacity, "guest")}.`)))));
}

// ================================================================== request to book
const BOOKING_ERRORS = { DATES_UNAVAILABLE: "Those dates were just booked by someone else. Please pick other dates.",
  CAPACITY_EXCEEDED: "That's more guests than this place allows.", HOST_CANNOT_BOOK_OWN_PROPERTY: "You can't book your own listing.",
  RATE_LIMITED: "Too many requests. Please wait a minute and try again." };
async function book(m, q) {
  const gate = needGuest("Log in to book this place."); if (gate) return gate;
  const p = await getProperty(m[1]);
  const ci = q.get("check_in"), co = q.get("check_out"), guests = Number(q.get("guests") || 1);
  if (!ci || !co) { location.hash = `#/rooms/${p.property_id}`; return h("div"); }
  const n = nightsBetween(ci, co), sub = n * p.nightly_price, total = sub + (p.cleaning_fee || 0);
  const msg = h("textarea", { class: "input", placeholder: `Hi! I'm visiting ${cityOf(p)} for… (tell the host about your trip)` });
  const out = h("div");
  const send = h("button", { class: "btn primary block" }, "Request to book");
  send.addEventListener("click", async () => {
    put(out); busy(send, true);
    try {
      const body = { property_id: p.property_id, check_in: ci, check_out: co, guest_count: guests };
      if (msg.value.trim()) body.message_to_host = msg.value.trim();
      const r = await api("booking", "/bookings/create", body, { mode: "guest", key: send.dataset.key || (send.dataset.key = uuid()) });
      const br = send.getBoundingClientRect(); confetti(br.left + br.width / 2, br.top);
      refreshContext();
      location.hash = `#/trips/${r.reservation_id}?new=1`;
    } catch (err) { out.append(h("div", { class: "notice bad" }, BOOKING_ERRORS[err.code] || err.message)); busy(send, false); }
  });
  return h("div", { class: "wrap page" },
    h("div", { class: "page-head" }, h("a", { class: "back", href: `#/rooms/${p.property_id}?` + qsOf({ check_in: ci, check_out: co, guests }), "aria-label": "Back" }, icon("left")), h("h1", {}, "Request to book")),
    h("div", { class: "two" },
      h("div", { class: "stack-lg" },
        h("div", {}, h("h2", {}, "Your trip"),
          h("div", { class: "row", style: "margin-top:14px" }, h("div", { style: "flex:1" }, h("b", {}, "Dates"), h("div", {}, fmtRange(ci, co))),
            h("a", { href: `#/rooms/${p.property_id}?` + qsOf({ check_in: ci, check_out: co, guests }) }, "Edit")),
          h("div", { class: "row", style: "margin-top:14px" }, h("div", { style: "flex:1" }, h("b", {}, "Guests"), h("div", {}, plural(guests, "guest"))),
            h("a", { href: `#/rooms/${p.property_id}?` + qsOf({ check_in: ci, check_out: co, guests }) }, "Edit"))),
        h("hr"),
        h("div", {}, h("h2", {}, "Message the host"), h("p", { class: "muted" }, "Let the host know why you're traveling and when you'll check in."), msg),
        h("hr"),
        h("div", {}, h("h2", {}, "Cancellation policy"), h("p", {}, h("b", {}, "Free cancellation before check-in. "),
          "You can cancel while the request is pending. After the host confirms, you can still cancel any day before check-in.")),
        h("hr"),
        h("div", { class: "notice info" }, "Your reservation won't be confirmed until the host accepts your request (usually within 24 hours). ",
          h("b", {}, "You won't be charged until then.")),
        out, send),
      h("aside", { class: "panel" },
        h("div", { class: "row" }, h("img", { src: photosFor(p)[0], alt: "", style: "width:110px;height:90px;object-fit:cover;border-radius:10px" }),
          h("div", {}, h("b", {}, p.title), h("div", { class: "small muted" }, cardTitle(p)), h("div", { class: "small" }, icon("star"), ` ${ratingText(p)}`, p.review_count ? ` (${p.review_count})` : ""))),
        h("hr"), h("h3", {}, "Price details"),
        h("div", { class: "breakdown", style: "margin-top:12px" },
          h("div", {}, h("span", {}, `${money(p.nightly_price)} × ${plural(n, "night")}`), h("span", {}, money(sub))),
          h("div", {}, h("span", {}, "Cleaning fee"), h("span", {}, money(p.cleaning_fee || 0))),
          h("div", { class: "total" }, h("span", {}, "Total (USD)"), h("span", {}, money(total)))))));
}

// ================================================================== trips
async function tripRows(items, asHost) {
  await Promise.all([...new Set(items.map((r) => r.property_id))].map((id) => getProperty(id).catch(() => null)));
  const nm = asHost ? await names(items.map((r) => r.guest_id)) : null;
  return items.map((r) => {
    const p = state.props.get(r.property_id) || { property_id: r.property_id, property_type: "apartment", title: r.property_id };
    return h("a", { class: "trip", href: `#/trips/${r.reservation_id}` },
      h("img", { src: photosFor(p)[0], alt: "" }),
      h("div", {}, h("b", {}, asHost ? `${nm(r.guest_id)} · ${plural(r.guest_count || 1, "guest")}` : cardTitle(p)),
        h("div", { class: "muted small" }, asHost ? p.title : `Hosted at ${p.title}`), h("div", {}, fmtRange(r.check_in, r.check_out)),
        h("div", { class: "small muted" }, money(r.total_price), " total")),
      h("div", {}, statusBadge(r.status)));
  });
}
async function allPages(path, body, mode) {
  const out = [];
  for (let page = 1; page <= 6; page++) {
    const r = await api("booking", path, { ...body, page, page_size: 50 }, { mode });
    out.push(...r.items);
    if (page * 50 >= r.total) break;
  }
  return out;
}
async function trips() {
  const gate = needGuest("Log in to see your trips."); if (gate) return gate;
  const [items, prompts] = await Promise.all([allPages("/bookings/byGuest", {}, "guest"), api("review", "/reviews/prompts", {}, { mode: "guest" }).catch(() => ({ items: [] }))]);
  const t0 = today();
  const groups = {
    upcoming: items.filter((r) => ["requested", "pending_host", "confirmed"].includes(r.status) && r.check_out >= t0),
    past: items.filter((r) => r.status === "completed" || (r.status === "confirmed" && r.check_out < t0)),
    cancelled: items.filter((r) => ["rejected", "declined", "cancelled"].includes(r.status)),
  };
  groups.upcoming.sort((a, b) => a.check_in.localeCompare(b.check_in));
  const list = h("div");
  const tabs = h("div", { class: "tabs" });
  const show = async (k) => {
    [...tabs.children].forEach((b) => b.classList.toggle("on", b.dataset.k === k));
    put(list, spinner());
    put(list, ...(groups[k].length ? await tripRows(groups[k]) : [h("div", { class: "empty" },
      h("h2", {}, k === "upcoming" ? "No trips booked… yet ✈️" : "Nothing here yet"), h("p", {}, "Your next adventure is one search away."),
      h("a", { class: "btn primary", href: "#/" }, "Start searching"))]));
  };
  [["upcoming", "Upcoming"], ["past", "Past"], ["cancelled", "Cancelled"]].forEach(([k, l]) => tabs.append(h("button", { "data-k": k, onclick: () => show(k) }, `${l} (${groups[k].length})`)));
  await Promise.all(prompts.items.map((r) => getProperty(r.property_id).catch(() => null)));
  show("upcoming");
  return h("div", { class: "wrap page" }, h("div", { class: "page-head" }, h("h1", {}, "Trips")),
    prompts.items.length ? h("div", { class: "panel stack", style: "margin-bottom:24px" }, h("h3", {}, "How was your stay?"),
      prompts.items.slice(0, 3).map((r) => h("div", { class: "row" }, h("span", { style: "flex:1" }, `${cardTitle(state.props.get(r.property_id) || r)} · ${fmtRange(r.check_in, r.check_out)}`),
        h("a", { class: "btn sm primary", href: `#/review/${r.reservation_id}` }, "Write a review")))) : null,
    tabs, list);
}

const weekday = (s) => parseDay(s).toLocaleDateString("en-US", { weekday: "long" });
const STATUS_STORY = {
  requested: ["Request sent 📨", "We're checking the dates with the host's calendar."],
  pending_host: ["Waiting for the host", "The host usually responds within 24 hours. You'll get an update here right away."],
  confirmed: ["You're all set! 🎉", "Your reservation is confirmed. Pack your bags."],
  rejected: ["Those dates aren't available", "Someone else booked these nights first. Try other dates."],
  declined: ["The host declined", "Sorry, the host couldn't accept this request. Try another stay."],
  cancelled: ["Reservation cancelled", ""], completed: ["Trip completed", "We hope you had a great stay."],
};
async function tripDetail(m, q, alive) {
  if (!state.me) return needLogin("Log in to see this reservation.");
  const id = m[1];
  let res;
  try { res = await api("booking", "/bookings/get", { reservation_id: id }); }
  catch (err) {
    if (err.status !== 403 || !(state.me.guest_id && state.me.host_id)) throw err;
    setMode(state.mode === "host" ? "guest" : "host"); renderHeader();
    res = await api("booking", "/bookings/get", { reservation_id: id });
  }
  const asHost = state.me.host_id === res.host_id;
  if (asHost && state.mode !== "host") { setMode("host"); renderHeader(); }
  const p = await getProperty(res.property_id);
  const host = await getHost(res.host_id);
  const nm = await names([res.guest_id, res.host_id, ...res.status_history.map((x) => x.actor_id)]);
  const root = h("div", { class: "wrap page" });
  const isNew = q.get("new");
  const draw = () => {
    const [title, line] = STATUS_STORY[res.status] || [titleCase(res.status), ""];
    const actions = h("div", { class: "row wrapflex" });
    const party = asHost ? res.guest_id : res.host_id;
    actions.append(h("button", { class: "btn", onclick: () => openThread(res.reservation_id) }, asHost ? "Message guest" : "Message host"));
    if (asHost && res.status === "pending_host") {
      actions.append(h("button", { class: "btn primary", onclick: (e) => decide("approve", e.target) }, "Accept request"),
        h("button", { class: "btn danger", onclick: () => declineModal() }, "Decline"));
    }
    if (["requested", "pending_host"].includes(res.status) || (res.status === "confirmed" && res.check_in > today())) actions.append(h("button", { class: "btn ghost", onclick: cancelModal }, "Cancel reservation"));
    if (!asHost && res.status === "completed") actions.append(h("a", { class: "btn primary", href: `#/review/${res.reservation_id}` }, "Write a review"));
    const watching = ["requested", "pending_host"].includes(res.status);
    put(root, 
      h("div", { class: "page-head" }, h("a", { class: "back", href: asHost ? "#/hosting/reservations" : "#/trips", "aria-label": "Back" }, icon("left")), h("h1", { style: "flex:1" }, asHost ? "Reservation" : cardTitle(p)), statusBadge(res.status)),
      isNew && res.status === "requested" ? h("div", { class: "notice ok", style: "margin-bottom:20px" }, "Request sent! Your booking is being processed.") : null,
      h("div", { class: "two" },
        h("div", { class: "stack-lg" },
          h("div", { class: "panel stack" }, h("div", { class: "row" }, h("h2", { style: "flex:1" }, asHost && res.status === "pending_host" ? `${nm(res.guest_id)} wants to stay` : title),
            watching ? h("span", { class: "live" }, "Live") : null),
            h("p", { class: "muted", style: "margin:0" }, asHost && res.status === "pending_host" ? "Accept or decline this request. The guest is notified instantly." : (res.status === "cancelled" ? `Cancelled by the ${res.cancelled_by || "guest"}.` : line)),
            res.status_reason && res.status !== "cancelled" ? h("p", { class: "small muted" }, `Reason: ${titleCase(res.status_reason)}`) : null, actions),
          h("div", { class: "panel facts" },
            h("div", { class: "date-pair" },
              h("div", { class: "date-tile" }, h("span", { class: "lbl" }, "Check-in"), h("span", { class: "wk" }, weekday(res.check_in)),
                h("b", {}, fmtDay(res.check_in)), h("span", { class: "sub" }, "After 3:00 PM")),
              h("div", { class: "date-mid" }, h("span", { class: "nights" }, plural(res.nights, "night")), h("span", { class: "line" })),
              h("div", { class: "date-tile" }, h("span", { class: "lbl" }, "Checkout"), h("span", { class: "wk" }, weekday(res.check_out)),
                h("b", {}, fmtDay(res.check_out)), h("span", { class: "sub" }, "Before 11:00 AM"))),
            h("div", { class: "fact-row" },
              h("div", { class: "fact" }, h("span", { class: "fact-ic" }, "👥"), h("div", {}, h("span", { class: "lbl" }, "Guests"), h("b", {}, plural(res.guest_count, "guest")))),
              h("div", { class: "fact" }, avatar(nm(party)),
                h("div", {}, h("span", { class: "lbl" }, asHost ? "Your guest" : "Your host"), h("b", {}, nm(party)))),
              h("div", { class: "fact" }, h("span", { class: "fact-ic" }, "📍"), h("div", {}, h("span", { class: "lbl" }, "Where"), h("b", {}, `${cityOf(p)}, ${(p.location || {}).state || "CA"}`)))),
            res.message_to_host ? h("div", { class: "note" }, avatar(nm(res.guest_id)),
              h("div", { class: "bubble" }, h("span", { class: "lbl" }, asHost ? `${nm(res.guest_id)} wrote` : "You wrote to the host"), h("p", {}, res.message_to_host))) : null),
          h("div", { class: "panel" }, h("h3", { style: "margin-bottom:14px" }, "Activity"), h("ul", { class: "timeline" },
            res.status_history.map((x) => h("li", {}, h("b", {}, STATUS_LABEL[x.to_status] || titleCase(x.to_status)),
              h("div", { class: "small muted" }, fmtTime(x.changed_datetime), " · ", x.actor_id === "booking-worker" ? "Roam" : nm(x.actor_id), x.reason ? ` · ${x.reason}` : "")))))),
        h("aside", { class: "panel" }, h("a", { href: `#/rooms/${p.property_id}`, style: "text-decoration:none" },
          h("img", { src: photosFor(p)[0], alt: "", style: "width:100%;height:190px;object-fit:cover;border-radius:10px" }), h("h3", { style: "margin-top:12px" }, p.title)),
          h("div", { class: "small muted" }, `${cardTitle(p)} · hosted by ${host.name}`), h("hr"), h("h3", {}, "Payment"),
          h("div", { class: "breakdown", style: "margin-top:10px" },
            h("div", {}, h("span", {}, `${money(res.nightly_price)} × ${plural(res.nights, "night")}`), h("span", {}, money(res.nightly_price * res.nights))),
            h("div", {}, h("span", {}, "Cleaning fee"), h("span", {}, money(res.cleaning_fee))),
            h("div", { class: "total" }, h("span", {}, "Total"), h("span", {}, money(res.total_price)))))));
  };
  const reload = async () => { try { res = await api("booking", "/bookings/get", { reservation_id: id }); draw(); refreshContext(); } catch (_) { /* keep last view */ } };
  async function decide(action, btn, reason) {
    busy(btn, true);
    try {
      res = await api("booking", `/bookings/${action}`, { reservation_id: id, expected_version: res.version, ...(reason ? { reason } : {}) });
      if (action === "approve") { const br = btn.getBoundingClientRect(); confetti(br.left + br.width / 2, br.top); }
      await reload(); toast(action === "approve" ? "Confirmed! The guest just got the good news 🎉" : "Request declined");
    } catch (err) { toast(err.message, true); busy(btn, false); await reload(); }
  }
  function declineModal() {
    const reason = h("textarea", { class: "input", placeholder: "Optional: let the guest know why" });
    const go = h("button", { class: "btn danger block" }, "Decline request");
    let close;
    go.addEventListener("click", async () => { await decide("decline", go, reason.value.trim() || "Not available for these dates"); close(); });
    close = modal("Decline this request?", h("div", { class: "stack" }, reason, go));
  }
  function cancelModal() {
    const reason = h("textarea", { class: "input", placeholder: "Reason (optional)" });
    const go = h("button", { class: "btn danger block" }, "Cancel reservation");
    let close;
    go.addEventListener("click", async () => {
      busy(go, true);
      try { await api("booking", "/bookings/cancel", { reservation_id: id, expected_version: res.version, reason: reason.value.trim() || "Plans changed" }); close(); await reload(); toast("Reservation cancelled"); }
      catch (err) { toast(err.message, true); busy(go, false); }
    });
    close = modal("Cancel reservation", h("div", { class: "stack" }, h("p", {}, `${cardTitle(p)} · ${fmtRange(res.check_in, res.check_out)}`), reason, go));
  }
  onLeave(onBooking((ev) => { if (ev.reservation_id === id) reload(); }));
  const poll = setInterval(() => { if (["requested", "pending_host"].includes(res.status)) reload(); }, 5000);
  onLeave(() => clearInterval(poll));
  draw();
  return root;
}
async function openThread(reservationId) {
  try { const t = await api("platform", "/threads/open", { reservation_id: reservationId }); location.hash = `#/inbox/${t.conversation_id}`; }
  catch (err) { toast(err.message, true); }
}

// ================================================================== review
async function writeReview(m) {
  const gate = needGuest("Log in to write a review."); if (gate) return gate;
  const res = await api("booking", "/bookings/get", { reservation_id: m[1] }, { mode: "guest" });
  const p = await getProperty(res.property_id);
  let rating = 0;
  const stars = h("div", { class: "starpick" });
  const drawStars = () => put(stars, ...[1, 2, 3, 4, 5].map((n) => h("button", { class: n <= rating ? "on" : "", type: "button", "aria-label": `${n} stars`, onclick: () => { rating = n; drawStars(); } }, "★")));
  drawStars();
  const text = h("textarea", { class: "input", placeholder: "What did you like? What could be better?" });
  const out = h("div");
  const send = h("button", { class: "btn primary" }, "Submit review");
  send.addEventListener("click", async () => {
    put(out);
    if (!rating) { out.append(h("div", { class: "notice warn" }, "Pick a star rating.")); return; }
    if (text.value.trim().length < 10) { out.append(h("div", { class: "notice warn" }, "Write at least 10 characters.")); return; }
    busy(send, true);
    try {
      await api("review", "/reviews/create", { reservation_id: res.reservation_id, rating, review_text: text.value.trim() }, { mode: "guest", key: send.dataset.key || (send.dataset.key = uuid()) });
      confetti(); toast("Thanks! Your review is live ⭐"); location.hash = `#/rooms/${p.property_id}`;
    } catch (err) {
      const msg = { STAY_NOT_COMPLETED: "You can review a stay after checkout.", REVIEW_ALREADY_EXISTS: "You've already reviewed this stay." }[err.code] || err.message;
      out.append(errorBox({ message: msg })); busy(send, false);
    }
  });
  return h("div", { class: "narrow page stack-lg" }, h("h1", {}, "How was your stay? ⭐"),
    h("div", { class: "row" }, h("img", { src: photosFor(p)[0], alt: "", style: "width:120px;height:90px;object-fit:cover;border-radius:10px" }),
      h("div", {}, h("b", {}, p.title), h("div", { class: "muted" }, fmtRange(res.check_in, res.check_out)))),
    h("div", {}, h("h3", {}, "Overall rating"), stars), h("label", { class: "field" }, h("span", {}, "Your review"), text), out, send);
}

// ================================================================== wishlists
async function wishlists() {
  const gate = needGuest("Log in to see your wishlist."); if (gate) return gate;
  const r = await api("property", "/properties/saved", undefined, { mode: "guest" });
  state.saved = new Set(r.items.map((p) => p.property_id));
  return h("div", { class: "wrap page" }, h("div", { class: "page-head" }, h("h1", {}, "Wishlist")),
    r.items.length ? h("div", { class: "cards" }, r.items.map((p) => listingCard(p))) : h("div", { class: "empty" }, h("h2", {}, "Nothing saved yet 💭"),
      h("p", {}, "Tap the ♡ on any stay to keep it here for later."), h("a", { class: "btn primary", href: "#/" }, "Explore stays")));
}

// ================================================================== inbox
async function inbox(m, q, alive) {
  if (!state.me) return needLogin("Log in to see your messages.");
  const myId = isHostMode() ? state.me.host_id : state.me.guest_id;
  const r = await api("platform", "/threads/byUser", { page: 1, page_size: 50 });
  const threads = r.items.sort((a, b) => String(b.created_datetime).localeCompare(String(a.created_datetime)));
  // The list holds 50 threads; a guest or host with more (load tests create many) may not see the one just opened.
  if (m[1] && !threads.some((x) => x.conversation_id === m[1])) {
    try { threads.unshift(await api("platform", "/threads/get", { thread_id: m[1] })); } catch (_) { /* not a participant */ }
  }
  const nm = await names(threads.flatMap((t) => [t.guest_id, t.host_id]));
  const resv = new Map();
  await Promise.all(threads.map(async (t) => { if (t.reservation_id) { try { const x = await api("booking", "/bookings/get", { reservation_id: t.reservation_id }); resv.set(t.reservation_id, x); await getProperty(x.property_id); } catch (_) { /* ignore */ } } }));
  const current = m[1] || (threads[0] && threads[0].conversation_id);
  const other = (t) => (t.guest_id === myId ? t.host_id : t.guest_id);
  const list = h("div", { class: "threads" }, threads.length ? threads.map((t) => {
    const x = resv.get(t.reservation_id), p = x && state.props.get(x.property_id);
    return h("a", { class: "thread" + (t.conversation_id === current ? " on" : "") + (state.unread.has(t.conversation_id) && t.conversation_id !== current ? " unread" : ""), href: `#/inbox/${t.conversation_id}` },
      avatar(nm(other(t))),
      h("div", { style: "min-width:0" }, h("div", { class: "nm" }, nm(other(t))), h("div", { class: "pv" }, p ? cardTitle(p) : "Conversation"),
        x ? h("div", { class: "pv" }, `${fmtRange(x.check_in, x.check_out)} · ${STATUS_LABEL[x.status] || x.status}`) : null));
  }) : h("div", { class: "empty" }, h("p", {}, "No messages yet. Conversations start when you request a booking.")));
  const chat = h("div", { class: "chat" });
  const t = threads.find((x) => x.conversation_id === current);
  if (t) {
    const msgs = h("div", { class: "msgs" });
    const x = resv.get(t.reservation_id), p = x && state.props.get(x.property_id);
    let shown = "";
    const loadMsgs = async () => {
      const first = await api("platform", "/messages/list", { thread_id: t.conversation_id, page: 1, page_size: 50 });
      const last = first.total > 50 ? await api("platform", "/messages/list", { thread_id: t.conversation_id, page: Math.ceil(first.total / 50), page_size: 50 }) : first;
      const items = last.items;
      const got = items.filter((i) => i.sender_id !== myId).map((i) => i.created_datetime).sort().pop();
      markSeen(t.conversation_id, got);   // opening the conversation clears its unread dot
      const sig = items.map((i) => i.message_id).join();
      if (sig === shown) return;
      shown = sig;
      put(msgs, ...(items.length ? items.map((i) => h("div", { class: "msg" + (i.sender_id === myId ? " me" : "") }, i.body || i.message_text,
        h("time", {}, fmtTime(i.created_datetime || i.timestamp)))) : [h("p", { class: "muted center" }, "Say hi 👋 and share your plans.")]));
      msgs.scrollTop = msgs.scrollHeight;
    };
    const box = h("textarea", { class: "input", placeholder: "Write a message…" });
    const send = h("button", { class: "btn primary" }, "Send");
    const doSend = async () => {
      const body = box.value.trim(); if (!body) return;
      busy(send, true);
      try { await api("platform", "/messages/send", { conversation_id: t.conversation_id, recipient_id: other(t), reservation_id: t.reservation_id, body }); box.value = ""; await loadMsgs(); }
      catch (err) { toast(err.message, true); }
      busy(send, false); box.focus();
    };
    send.addEventListener("click", doSend);
    box.addEventListener("keydown", (e) => { if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); doSend(); } });
    chat.append(h("div", { class: "chat-head" }, avatar(nm(other(t))),
      h("div", { style: "flex:1" }, h("b", {}, nm(other(t))), p ? h("div", { class: "small muted" }, `${cardTitle(p)} · ${fmtRange(x.check_in, x.check_out)}`) : null),
      x ? h("a", { class: "btn sm", href: `#/trips/${x.reservation_id}` }, "Reservation") : null), msgs, h("div", { class: "composer" }, box, send));
    state.openConv = t.conversation_id;
    await loadMsgs();
    const poll = setInterval(() => { if (alive()) loadMsgs().catch(() => {}); }, 4000);
    onLeave(() => { clearInterval(poll); state.openConv = null; });
  } else chat.append(h("div", { class: "empty" }, h("h2", {}, "Messages"), h("p", {}, "Select a conversation.")));
  return h("div", { class: "wrap page" }, h("div", { class: "page-head" }, h("h1", {}, "Messages")), h("div", { class: "inbox" }, list, chat));
}

// ================================================================== account
async function account() {
  if (!state.me) return needLogin("Log in to manage your account.");
  const root = h("div", { class: "narrow page stack-lg" }, h("div", { class: "row" }, avatar(state.me.display_name, "lg"),
    h("div", {}, h("h1", {}, state.me.display_name), h("div", { class: "muted" }, state.me.email))));
  if (state.me.guest_id) {
    const g = await api("user", "/guests/get", { guest_id: state.me.guest_id }, { mode: "guest" });
    const pref = g.preferences || {};
    const phone = h("input", { class: "input", value: g.phone || "", placeholder: "+14085550101" });
    const loc = h("input", { class: "input", value: g.location || "", placeholder: "City, State" });
    const maxp = h("input", { class: "input", type: "number", value: pref.max_nightly_price || "", placeholder: "Any" });
    const types = new Set(pref.property_types || []), amen = new Set(pref.required_amenities || []);
    const box = (set, v) => h("label", { class: "check" }, h("input", { type: "checkbox", checked: set.has(v), onchange: (e) => e.target.checked ? set.add(v) : set.delete(v) }), titleCase(v));
    const out = h("div");
    const save = h("button", { class: "btn primary" }, "Save");
    save.addEventListener("click", async () => {
      put(out); busy(save, true);
      try {
        const body = { guest_id: g.guest_id, location: loc.value.trim() || null, preferences: { property_types: [...types], required_amenities: [...amen], max_nightly_price: maxp.value ? Number(maxp.value) : null } };
        if (phone.value.trim()) body.phone = phone.value.trim();
        await api("user", "/guests/update", body, { mode: "guest" });
        out.append(h("div", { class: "notice ok" }, "Saved. The AI planner uses these preferences too."));
      } catch (err) { out.append(errorBox(err)); }
      busy(save, false);
    });
    root.append(h("div", { class: "panel stack" }, h("h2", {}, "Personal info"),
      h("div", { class: "grid2" }, h("label", { class: "field" }, h("span", {}, "Phone"), phone), h("label", { class: "field" }, h("span", {}, "Home city"), loc)),
      h("h3", {}, "Travel preferences"), h("div", { class: "grid3" }, TYPES.map((t) => box(types, t))), h("div", { class: "grid3" }, AMENITIES.map((a) => box(amen, a))),
      h("label", { class: "field" }, h("span", {}, "Max nightly price"), maxp), out, h("div", {}, save),
      h("p", { class: "small muted" }, `Member since ${String(g.profile_created_datetime).slice(0, 4)} · ${plural(g.booking_count, "booking")} · ${plural(g.saved_properties_count, "saved stay")}`)));
  }
  if (state.me.host_id) {
    try {
      const hp = await api("user", "/hosts/get", { host_id: state.me.host_id }, { mode: "host" });
      root.append(h("div", { class: "panel stack" }, h("h2", {}, "Host profile"),
        h("p", { style: "margin:0" }, `Hosting since ${hp.host_since} · ${titleCase(hp.verification_status)} · Response rate ${Math.round(hp.response_rate * 100)}%`),
        h("div", {}, h("a", { class: "btn", href: "#/hosting" }, "Go to hosting"))));
    } catch (_) { /* host profile optional */ }
  } else root.append(h("div", { class: "panel stack" }, h("h2", {}, "Host your home"), h("p", { class: "muted", style: "margin:0" }, "Earn money by sharing your space."),
    h("div", {}, h("button", { class: "btn primary", onclick: becomeHost }, "Become a host"))));
  root.append(h("div", {}, h("button", { class: "btn", onclick: logout }, "Log out")));
  return root;
}

// ================================================================== AI planner
const AI_EXAMPLES = ["A cabin in Santa Cruz for 4 people under $300 a night with wifi",
  "2 guests in San Jose next month under $200 with parking and a kitchen",
  "A condo in Monterey for a family of 5 with a pool and washer",
  "Cheapest private room in San Francisco with wifi, rating at least 4"];
async function aiPlanner() {
  const gate = needGuest("Log in to plan a trip with AI."); if (gate) return gate;
  const text = h("textarea", { class: "input", style: "min-height:90px", placeholder: "Describe your ideal stay: where, how many people, budget, must-haves…" });
  // The AI parser needs explicit dates, so the planner always sends them (default: next Friday to Sunday).
  const fri = (() => { const d = new Date(); d.setDate(d.getDate() + ((5 - d.getDay() + 7) % 7 || 7)); return isoDay(d); })();
  const aiCi = h("input", { class: "input", type: "date", min: today(), value: fri });
  const aiCo = h("input", { class: "input", type: "date", min: addDays(today(), 1), value: addDays(fri, 2) });
  aiCi.addEventListener("change", () => { aiCo.min = addDays(aiCi.value, 1); if (aiCo.value <= aiCi.value) aiCo.value = addDays(aiCi.value, 2); });
  // The parser needs a budget; if the request doesn't name one, this field supplies it.
  const aiMax = h("input", { class: "input", type: "number", min: 30, step: 10, value: 300 });
  const out = h("div");
  const go = h("button", { class: "btn primary" }, icon("compass"), " Find my stay");
  const run = async () => {
    const typed = text.value.trim();
    if (typed.length < 10) { toast("Tell us a bit more about your trip", true); return; }
    if (!aiCi.value || !aiCo.value || aiCo.value <= aiCi.value) { toast("Pick your check-in and checkout dates", true); return; }
    const hasBudget = /\$\s*\d|\d+\s*(dollars|usd)\b|budget/i.test(typed);
    const budget = !hasBudget && Number(aiMax.value) > 0 ? `, under $${Number(aiMax.value)} a night` : "";
    const request_text = `${typed.replace(/[.\s]+$/, "")}${budget}, from ${aiCi.value} to ${aiCo.value}.`;
    busy(go, true);
    const agents = h("div", { class: "agents" });
    const status = h("p", { class: "muted" }, "Sending your request to the AI agents…");
    put(out, h("div", { class: "panel", style: "margin-top:24px" }, h("h3", {}, "Our agents are comparing stays"), status, agents));
    try {
      const t = await api("ai", "/ai/requests", { request_text, evaluation_config: "full_debate", round_deadline_ms: 10000 }, { mode: "guest" });
      let task;
      const started = Date.now();
      for (let i = 0; i < 200; i++) {
        task = await api("ai", `/ai/tasks/${t.task_id}`, undefined, { mode: "guest" });
        put(agents, ...(task.agent_status || []).map((a) => h("div", { class: "agent " + (a.status === "completed" ? "done" : "run") },
          h("b", {}, a.agent_id), a.status === "completed" ? "Done" : titleCase(a.status))));
        const secs = Math.round((Date.now() - started) / 1000);
        const step = titleCase((task.plan || []).find((s) => s.status !== "completed")?.step_id || "finishing");
        status.textContent = `Step: ${step} · ${secs}s` + (secs > 15 && step === "Parse" ? " (reading your request with the AI model can take 1-2 minutes)" : "");
        if (["awaiting_approval", "failed", "approved", "rejected", "edited"].includes(task.status)) break;
        await new Promise((r) => setTimeout(r, 1200));
      }
      const r = await api("ai", `/ai/results/${t.task_id}`, undefined, { mode: "guest" });
      if (!r.recommendation) { put(out, h("div", { class: "notice warn", style: "margin-top:24px" }, "We couldn't find a match for that request. ", (r.limitations || []).join("; "))); busy(go, false); return; }
      const top = await getProperty(r.recommendation.property_id);
      const alts = await Promise.all((r.final_ranking || []).filter((x) => x !== top.property_id).slice(0, 4).map((x) => getProperty(x).catch(() => null)));
      const decide = async (kind, body, btn) => {
        busy(btn, true);
        try { await api("ai", `/ai/results/${t.task_id}/${kind}`, body, { mode: "guest" }); toast(kind === "reject" ? "Thanks for the feedback" : "Saved your choice"); }
        catch (err) { toast(err.message, true); }
        busy(btn, false);
      };
      // Show listing names instead of raw IDs in the agents' text.
      await Promise.all([...new Set(JSON.stringify([r.explanation, r.dissent]).match(/property-\d+/g) || [])].map((x) => getProperty(x).catch(() => null)));
      const named = (s) => String(s || "").replace(/property-\d+/g, (x) => (state.props.get(x) ? `“${state.props.get(x).title}”` : "another listing"));
      const exp = named((r.explanation && r.explanation.text) || "");
      put(out, h("div", { class: "stack-lg", style: "margin-top:24px" },
        h("h2", {}, "Your top pick 🏆"),
        h("div", { class: "pick" }, h("img", { src: photosFor(top)[0], alt: "" }),
          h("div", {}, h("h3", {}, cardTitle(top)), h("div", { class: "muted" }, top.title, " · ", icon("star"), ` ${ratingText(top)}`),
            h("ul", { class: "reasons" }, (r.recommendation.reasons || []).map((x) => h("li", {}, x))),
            h("p", { class: "small muted" }, exp),
            h("div", { class: "row wrapflex" }, h("b", {}, `${money(top.nightly_price)} night`), h("span", { class: "spacer" }),
              h("button", { class: "btn", onclick: (e) => decide("reject", { decision: "rejected", reason: "Not what I'm looking for" }, e.target) }, "Not for me"),
              h("a", { class: "btn primary", href: `#/rooms/${top.property_id}?` + qsOf({ check_in: aiCi.value, check_out: aiCo.value }), onclick: () => decide("approve", { decision: "approved", selected_property_id: top.property_id, comment: "Guest opened the listing" }, go) }, "View & book")))),
        alts.filter(Boolean).length ? h("div", {}, h("h3", { style: "margin-bottom:14px" }, "Also worth a look"),
          h("div", { class: "cards" }, alts.filter(Boolean).map((p) => { const c = listingCard(p); c.addEventListener("click", () => decide("edit", { decision: "edited", selected_property_id: p.property_id, reason: "Guest preferred another option" }, go)); return c; }))) : null,
        h("details", { class: "panel how" }, h("summary", {}, "How the agents decided"),
          h("div", { class: "stack small", style: "margin-top:12px" },
            r.vote_summary ? h("div", {}, h("b", {}, "Votes: "), Object.entries(r.vote_summary).map(([k, n]) => `${titleCase(k)} ${n}`).join(" · ")) : null,
            r.adjudication ? h("div", {}, h("b", {}, "Decision rule: "), titleCase(r.adjudication.decision_rule || r.adjudication.method || "")) : null,
            (r.dissent || []).map((d) => h("div", {}, h("b", {}, `${titleCase(d.agent_id)} agent: `), named(d.reason))),
            h("div", { class: "muted" }, `Trace ${r.trace_id || t.task_id}`)))));
    } catch (err) { put(out, h("div", { style: "margin-top:24px" }, errorBox(err))); }
    busy(go, false);
  };
  go.addEventListener("click", run);
  return h("div", { class: "wrap page" },
    h("div", { class: "ai-hero stack" }, h("h1", {}, "Plan your stay with AI"),
      h("p", { class: "muted", style: "margin:0" }, "Describe your trip in your own words. A team of AI agents (matching, risk and fairness) compares every listing, debates, and recommends the best fit."),
      text, h("div", { class: "grid3", style: "max-width:720px" }, h("label", { class: "field" }, h("span", {}, "Check-in"), aiCi), h("label", { class: "field" }, h("span", {}, "Checkout"), aiCo),
        h("label", { class: "field" }, h("span", {}, "Max per night ($)"), aiMax)),
      h("div", { class: "examples" }, AI_EXAMPLES.map((x) => h("button", { class: "chip", onclick: () => { text.value = x; } }, x))), h("div", {}, go)),
    out);
}

// ================================================================== hosting
async function hostToday() {
  const gate = needHost(); if (gate) return gate;
  const [pending, confirmed, dash] = await Promise.all([
    api("booking", "/bookings/byHost", { status: ["pending_host"], page: 1, page_size: 50 }, { mode: "host" }),
    api("booking", "/bookings/byHost", { status: ["confirmed"], page: 1, page_size: 50 }, { mode: "host" }),
    api("booking", "/dashboards/host", { days: 30 }, { mode: "host" }).catch(() => ({}))]);
  const t0 = today();
  const upcoming = confirmed.items.filter((r) => r.check_in >= t0).sort((a, b) => a.check_in.localeCompare(b.check_in));
  const now = confirmed.items.filter((r) => r.check_in < t0 && r.check_out >= t0);
  const all = [...pending.items, ...upcoming, ...now];
  await Promise.all([...new Set(all.map((r) => r.property_id))].map((id) => getProperty(id).catch(() => null)));
  const nm = await names(all.map((r) => r.guest_id));
  const first = state.me.display_name.split(" ")[0];
  const hour = new Date().getHours();
  const next = upcoming[0];
  const inDays = (d) => { const n = nightsBetween(t0, d); return n === 0 ? "today" : n === 1 ? "tomorrow" : `in ${n} days`; };
  const tile = (cls, emoji, label, value, sub, href) => h(href ? "a" : "div", { class: `dtile ${cls}`, href }, h("span", { class: "k-ic" }, emoji),
    h("span", { class: "k-lbl" }, label), h("b", {}, value), h("span", { class: "k-note" }, sub));

  const decide = async (r, action, btn) => {
    busy(btn, true);
    try {
      const full = await api("booking", "/bookings/get", { reservation_id: r.reservation_id }, { mode: "host" });
      await api("booking", `/bookings/${action}`, { reservation_id: r.reservation_id, expected_version: full.version, ...(action === "decline" ? { reason: "Not available for these dates" } : {}) }, { mode: "host" });
      if (action === "approve") { const br = btn.getBoundingClientRect(); confetti(br.left + br.width / 2, br.top); toast(`Confirmed! ${nm(r.guest_id).split(" ")[0]} just got the good news 🎉`); }
      else toast("Request declined");
      refreshContext(); setTimeout(route, 600);
    } catch (err) { toast(err.message, true); busy(btn, false); }
  };
  const reqCard = (r) => {
    const p = state.props.get(r.property_id) || r;
    return h("div", { class: "req" },
      h("a", { class: "req-ph", href: `#/trips/${r.reservation_id}` }, h("img", { src: photosFor(p)[0], alt: "" })),
      h("div", { class: "req-main" },
        h("div", { class: "row" }, avatar(nm(r.guest_id)), h("div", {}, h("b", {}, nm(r.guest_id)), h("div", { class: "small muted" }, `${plural(r.guest_count || 1, "guest")} · ${cardTitle(p)}`))),
        h("div", { class: "req-dates" }, h("span", {}, "📅 ", fmtRange(r.check_in, r.check_out)), h("span", {}, `${plural(nightsBetween(r.check_in, r.check_out), "night")}`),
          h("span", { class: "earn" }, `+${money(r.total_price)}`))),
      h("div", { class: "req-act" },
        h("button", { class: "btn primary sm", onclick: (e) => decide(r, "approve", e.currentTarget) }, "Accept"),
        h("button", { class: "btn sm", onclick: (e) => decide(r, "decline", e.currentTarget) }, "Decline"),
        h("a", { class: "btn ghost sm", href: `#/trips/${r.reservation_id}` }, "Details")));
  };
  const stayCard = (r, label) => {
    const p = state.props.get(r.property_id) || r;
    return h("a", { class: "stay", href: `#/trips/${r.reservation_id}` },
      h("div", { class: "stay-ph" }, h("img", { src: photosFor(p)[0], alt: "" }), h("span", { class: "when" }, label)),
      h("div", { class: "stay-body" }, h("div", { class: "row" }, avatar(nm(r.guest_id)), h("div", {}, h("b", {}, nm(r.guest_id)),
        h("div", { class: "small muted" }, fmtRange(r.check_in, r.check_out))))));
  };
  return h("div", { class: "wrap page dash" },
    h("div", { class: "dash-hero" },
      h("div", {}, h("span", { class: "eyebrow" }, hour < 12 ? "☀️ Good morning" : hour < 18 ? "🌤️ Good afternoon" : "🌙 Good evening"),
        h("h1", {}, `Hey ${first}, `, pending.items.length ? h("em", {}, `${pending.items.length === 1 ? "a guest is" : `${pending.items.length} guests are`} waiting on you`) : h("em", {}, "you're all caught up")),
        h("p", { class: "muted" }, pending.items.length ? "Reply soon — fast hosts get more bookings." : "Nothing needs you right now. Maybe polish a listing?")),
      h("a", { class: "btn primary", href: "#/hosting/listings/new" }, "+ New listing")),
    h("div", { class: "kpi-row" },
      tile("peach", "📨", "Needs your OK", pending.items.length, pending.items.length ? "booking requests" : "all clear", "#/hosting/reservations"),
      tile("mint", "🧳", "Next check-in", next ? inDays(next.check_in) : "—", next ? `${nm(next.guest_id)} · ${fmtDay(next.check_in)}` : "no upcoming stays", next ? `#/trips/${next.reservation_id}` : null),
      tile("lilac", "🏡", "Upcoming stays", upcoming.length, now.length ? `${now.length} hosting right now` : "confirmed and on the way", "#/hosting/reservations"),
      tile("sky", "💸", "Earned (30 days)", money(dash.revenue || 0), "from confirmed stays", "#/hosting/insights")),
    h("section", { class: "home-sec" }, h("div", { class: "sec-head" }, h("h2", {}, "Booking requests"), h("span", { class: "muted" }, "Accept or decline — guests hear back instantly")),
      pending.items.length ? h("div", { class: "reqs" }, pending.items.map(reqCard))
        : h("div", { class: "calm" }, h("span", {}, "🌿"), h("div", {}, h("b", {}, "No requests right now"), h("span", { class: "muted" }, "New ones show up here (and as a pop-up) the moment a guest books.")))),
    now.length ? h("section", { class: "home-sec" }, h("div", { class: "sec-head" }, h("h2", {}, "Hosting right now")), h("div", { class: "stays" }, now.map((r) => stayCard(r, "Staying now")))) : null,
    h("section", { class: "home-sec" }, h("div", { class: "sec-head" }, h("h2", {}, "Coming up"), h("span", { class: "spacer" }), h("a", { class: "btn ghost sm", href: "#/hosting/reservations" }, "See all bookings")),
      upcoming.length ? h("div", { class: "stays" }, upcoming.slice(0, 8).map((r) => stayCard(r, `Arrives ${inDays(r.check_in)}`)))
        : h("div", { class: "calm" }, h("span", {}, "🗓️"), h("div", {}, h("b", {}, "No confirmed stays yet"), h("span", { class: "muted" }, "Accepted requests will line up here.")))));
}
async function hostReservations() {
  const gate = needHost(); if (gate) return gate;
  const items = await allPages("/bookings/byHost", {}, "host");
  const t0 = today();
  const groups = { pending: items.filter((r) => ["requested", "pending_host"].includes(r.status)),
    upcoming: items.filter((r) => r.status === "confirmed" && r.check_out >= t0).sort((a, b) => a.check_in.localeCompare(b.check_in)),
    completed: items.filter((r) => r.status === "completed" || (r.status === "confirmed" && r.check_out < t0)),
    cancelled: items.filter((r) => ["rejected", "declined", "cancelled"].includes(r.status)) };
  const list = h("div"), tabs = h("div", { class: "tabs" });
  const show = async (k) => { [...tabs.children].forEach((b) => b.classList.toggle("on", b.dataset.k === k)); put(list, spinner());
    put(list, ...(groups[k].length ? await tripRows(groups[k], true) : [h("p", { class: "muted" }, "Nothing here.")])); };
  [["pending", "Pending"], ["upcoming", "Upcoming"], ["completed", "Completed"], ["cancelled", "Cancelled / declined"]].forEach(([k, l]) => tabs.append(h("button", { "data-k": k, onclick: () => show(k) }, `${l} (${groups[k].length})`)));
  show(groups.pending.length ? "pending" : "upcoming");
  return h("div", { class: "wrap page" }, h("div", { class: "page-head" }, h("h1", {}, "Bookings")), tabs, list);
}
async function hostListings() {
  const gate = needHost(); if (gate) return gate;
  const r = await api("property", "/properties/mine", undefined, { mode: "host" });
  r.items.forEach((p) => state.props.set(p.property_id, p));
  return h("div", { class: "wrap page" },
    h("div", { class: "page-head" }, h("h1", { style: "flex:1" }, "Your listings"), h("a", { class: "btn primary", href: "#/hosting/listings/new" }, "+ Create listing")),
    r.items.length ? h("table", { class: "table" }, h("tr", {}, ["Listing", "Status", "Location", "Price", "Rating", ""].map((x) => h("th", {}, x))),
      r.items.map((p) => h("tr", { class: "listing-row" },
        h("td", {}, h("div", { class: "row" }, h("img", { src: photosFor(p)[0], alt: "" }), h("div", {}, h("b", {}, p.title), h("div", { class: "small muted" }, `${titleCase(p.property_type)} · ${plural(p.capacity, "guest")}`)))),
        h("td", {}, statusBadge(p.status)), h("td", {}, `${cityOf(p)}, ${(p.location || {}).state || "CA"}`), h("td", {}, money(p.nightly_price)),
        h("td", {}, p.review_count ? `★ ${Number(p.rating).toFixed(2)} (${p.review_count})` : "New"),
        h("td", {}, h("div", { class: "row" }, h("a", { class: "btn sm", href: `#/hosting/listings/${p.property_id}` }, "Edit"),
          h("a", { class: "btn sm", href: `#/hosting/calendar/${p.property_id}` }, "Calendar"), p.status === "active" ? h("a", { class: "btn sm ghost", href: `#/rooms/${p.property_id}` }, "View") : null)))))
      : h("div", { class: "empty" }, h("h2", {}, "Create your first listing"), h("p", {}, "It only takes a few minutes."), h("a", { class: "btn primary", href: "#/hosting/listings/new" }, "Get started")));
}
async function listingEditor(m) {
  const gate = needHost(); if (gate) return gate;
  const isNew = m[1] === "new";
  let p = isNew ? null : await api("property", "/properties/get", { property_id: m[1] }, { mode: "host" });
  const loc = (p && p.location) || {};
  const f = {
    title: h("input", { class: "input", value: p ? p.title : "", maxlength: 150, placeholder: "Sunny 2-bedroom near downtown" }),
    description: h("textarea", { class: "input", placeholder: "What makes your place special? (at least 20 characters)" }),
    property_type: h("select", { class: "input" }, TYPES.map((t) => h("option", { value: t, selected: p && p.property_type === t }, titleCase(t)))),
    address: h("input", { class: "input", value: loc.address_line_1 || "", placeholder: "Street address" }),
    city: h("select", { class: "input" }, CITIES.map((c) => h("option", { value: c, selected: (loc.city || "San Jose") === c }, c))),
    capacity: h("input", { class: "input", type: "number", min: 1, max: 30, value: p ? p.capacity : 2 }),
    bedrooms: h("input", { class: "input", type: "number", min: 0, max: 20, value: p ? p.bedrooms : 1 }),
    bathrooms: h("input", { class: "input", type: "number", min: 0.5, max: 20, step: 0.5, value: p ? p.bathrooms : 1 }),
    price: h("input", { class: "input", type: "number", min: 1, value: p ? p.nightly_price : 150 }),
    fee: h("input", { class: "input", type: "number", min: 0, value: p ? p.cleaning_fee : 40 }),
  };
  f.description.value = p ? p.description : "";
  const amen = new Set(p ? p.amenities : ["wifi", "kitchen"]);
  const out = h("div");
  const collect = () => {
    const [lat, lng, zip] = CITY_GEO[f.city.value];
    return { title: f.title.value.trim(), description: f.description.value.trim(), property_type: f.property_type.value,
      location: { address_line_1: f.address.value.trim() || "1 Main Street", city: f.city.value, state: "CA", postal_code: loc.postal_code || zip, country: "US",
        latitude: loc.city === f.city.value && loc.latitude ? loc.latitude : lat, longitude: loc.city === f.city.value && loc.longitude ? loc.longitude : lng },
      capacity: Number(f.capacity.value), bedrooms: Number(f.bedrooms.value), bathrooms: Number(f.bathrooms.value), amenities: [...amen],
      nightly_price: Number(f.price.value), cleaning_fee: Number(f.fee.value) };
  };
  const save = h("button", { class: "btn primary" }, isNew ? "Create listing" : "Save changes");
  save.addEventListener("click", async () => {
    put(out); busy(save, true);
    try {
      const body = collect();
      if (isNew) {
        const created = await api("property", "/properties/create", body, { mode: "host", key: save.dataset.key || (save.dataset.key = uuid()) });
        toast("Listing created as a draft. Publish it when you're ready.");
        location.hash = `#/hosting/listings/${created.property_id}`; return;
      }
      await api("property", "/properties/update", { property_id: p.property_id, expected_version: p.version, changes: body }, { mode: "host" });
      p = await api("property", "/properties/get", { property_id: p.property_id }, { mode: "host" }); state.props.set(p.property_id, p);
      out.append(h("div", { class: "notice ok" }, "Saved."));
    } catch (err) { out.append(errorBox(err)); }
    busy(save, false);
  });
  const setStatus = async (status, btn) => {
    busy(btn, true);
    try {
      if (status === "archived") await api("property", "/properties/delete", { property_id: p.property_id, expected_version: p.version }, { mode: "host" });
      else await api("property", "/properties/update", { property_id: p.property_id, expected_version: p.version, changes: { status } }, { mode: "host" });
      toast(status === "active" ? "Your listing is live" : status === "archived" ? "Listing archived" : "Listing unpublished"); route();
    } catch (err) { toast(err.code === "ACTIVE_RESERVATION_EXISTS" ? "This listing has upcoming reservations, so it can't be archived." : err.message, true); busy(btn, false); }
  };
  const reviewsBox = h("div");
  if (p) {
    api("review", "/reviews/byProperty", { property_id: p.property_id, page_size: 20 }, { mode: "host" }).then(async (rv) => {
      const nm = await names(rv.items.map((r) => r.guest_id));
      put(reviewsBox, h("h2", { style: "margin-bottom:14px" }, `Reviews (${rv.summary.review_count})`), ...(rv.items.length ? rv.items.map((r) => {
        const card = reviewCard(r, nm(r.guest_id));
        if (!r.response_text) {
          const txt = h("textarea", { class: "input", style: "min-height:60px", placeholder: "Write a public response" });
          const b = h("button", { class: "btn sm", onclick: async () => {
            if (!txt.value.trim()) return; busy(b, true);
            try { await api("review", "/reviews/respond", { review_id: r.review_id, response_text: txt.value.trim() }, { mode: "host" }); toast("Response posted"); route(); }
            catch (err) { toast(err.message, true); busy(b, false); }
          } }, "Respond");
          card.append(h("div", { class: "stack", style: "margin-top:10px" }, txt, h("div", {}, b)));
        }
        return h("div", { class: "panel", style: "margin-bottom:12px" }, card);
      }) : [h("p", { class: "muted" }, "No reviews yet.")]));
    }).catch(() => {});
  }
  return h("div", { class: "narrow page stack-lg" },
    h("div", { class: "page-head" }, h("a", { class: "back", href: "#/hosting/listings", "aria-label": "Back" }, icon("left")), h("h1", { style: "flex:1" }, isNew ? "Create a listing" : "Edit listing"), p ? statusBadge(p.status) : null),
    p ? h("div", { class: "row wrapflex" },
      p.status !== "active" && p.status !== "archived" ? h("button", { class: "btn primary", onclick: (e) => setStatus("active", e.target) }, "Publish listing") : null,
      p.status === "active" ? h("button", { class: "btn", onclick: (e) => setStatus("draft", e.target) }, "Unpublish") : null,
      p.status === "active" ? h("a", { class: "btn ghost", href: `#/rooms/${p.property_id}` }, "View listing") : null,
      h("a", { class: "btn ghost", href: `#/hosting/calendar/${p.property_id}` }, "Calendar"), h("span", { class: "spacer" }),
      p.status !== "archived" ? h("button", { class: "btn danger", onclick: (e) => { if (confirm("Archive this listing? Guests won't be able to find or book it.")) setStatus("archived", e.target); } }, "Archive") : null) : null,
    p ? h("div", { class: "gallery", style: "grid-template-rows:140px 140px" }, photosFor(p).slice(0, 5).map((src) => h("img", { src, alt: "" }))) : null,
    h("div", { class: "panel stack" }, h("h2", {}, "Basics"),
      h("label", { class: "field" }, h("span", {}, "Title"), f.title), h("label", { class: "field" }, h("span", {}, "Description"), f.description),
      h("div", { class: "grid2" }, h("label", { class: "field" }, h("span", {}, "Type of place"), f.property_type), h("label", { class: "field" }, h("span", {}, "City"), f.city)),
      h("label", { class: "field" }, h("span", {}, "Street address"), f.address)),
    h("div", { class: "panel stack" }, h("h2", {}, "Rooms and guests"),
      h("div", { class: "grid3" }, h("label", { class: "field" }, h("span", {}, "Guests"), f.capacity), h("label", { class: "field" }, h("span", {}, "Bedrooms"), f.bedrooms), h("label", { class: "field" }, h("span", {}, "Bathrooms"), f.bathrooms)),
      h("h3", {}, "Amenities"), h("div", { class: "grid3" }, AMENITIES.map((a) => h("label", { class: "check" }, h("input", { type: "checkbox", checked: amen.has(a), onchange: (e) => e.target.checked ? amen.add(a) : amen.delete(a) }), titleCase(a))))),
    h("div", { class: "panel stack" }, h("h2", {}, "Pricing"),
      h("div", { class: "grid2" }, h("label", { class: "field" }, h("span", {}, "Nightly price (USD)"), f.price), h("label", { class: "field" }, h("span", {}, "Cleaning fee (USD)"), f.fee))),
    out, h("div", {}, save), reviewsBox);
}
async function hostCalendar(m) {
  const gate = needHost(); if (gate) return gate;
  const mine = (await api("property", "/properties/mine", undefined, { mode: "host" })).items.filter((p) => p.status !== "archived");
  if (!mine.length) return h("div", { class: "narrow page empty" }, h("h2", {}, "No listings yet"), h("a", { class: "btn primary", href: "#/hosting/listings/new" }, "Create a listing"));
  const p = mine.find((x) => x.property_id === m[1]) || mine[0];
  const [cal, blocks] = await Promise.all([
    api("booking", "/bookings/calendar", { property_id: p.property_id, from_date: today(), to_date: addDays(today(), 364) }, { mode: "host" }),
    api("booking", "/availability/list", { property_id: p.property_id, include_released: false }, { mode: "host" })]);
  const blocked = new Map();
  blocks.items.filter((b) => b.status === "active").forEach((b) => { for (let d = b.start_date; d < b.end_date; d = addDays(d, 1)) blocked.set(d, b); });
  const taken = new Set(cal.unavailable_nights);
  const panel = h("div", { class: "panel stack" });
  const sel = { s: null, e: null };
  const drawPanel = () => {
    if (!sel.s) { put(panel, h("h3", {}, "Manage availability"), h("p", { class: "muted", style: "margin:0" }, "Select the first and last night you want to block. Click a blocked night to open it again."),
      h("div", { class: "row small" }, h("span", { class: "status confirmed" }, "Booked"), h("span", { class: "status pending_host" }, "Blocked by you"))); return; }
    const end = addDays(sel.e || sel.s, 1);
    const reason = h("input", { class: "input", placeholder: "Reason (e.g. maintenance, personal use)" });
    const go = h("button", { class: "btn primary" }, `Block ${plural(nightsBetween(sel.s, end), "night")}`);
    go.addEventListener("click", async () => {
      busy(go, true);
      try { await api("booking", "/availability/block", { property_id: p.property_id, start_date: sel.s, end_date: end, reason: reason.value.trim() || "Blocked by host" }, { mode: "host" }); toast("Dates blocked"); route(); }
      catch (err) { toast(err.code === "DATES_UNAVAILABLE" ? "Some of those nights are already booked." : err.message, true); busy(go, false); }
    });
    put(panel, h("h3", {}, fmtRange(sel.s, end)), h("p", { class: "muted", style: "margin:0" }, "Guests won't be able to book these nights."), reason, h("div", {}, go));
  };
  const c = calendar({ taken, blocked, mode: "host", onPick: (s, e) => { sel.s = s; sel.e = e; drawPanel(); },
    onBlockClick: (b) => {
      let close;
      const go = h("button", { class: "btn primary block" }, "Open these dates");
      go.addEventListener("click", async () => {
        busy(go, true);
        try { await api("booking", "/availability/unblock", { block_id: b.block_id, expected_version: b.version }, { mode: "host" }); close(); toast("Dates are open again"); route(); }
        catch (err) { toast(err.message, true); busy(go, false); }
      });
      close = modal("Blocked dates", h("div", { class: "stack" }, h("p", {}, `${fmtRange(b.start_date, b.end_date)} · ${plural(b.nights, "night")}`), h("p", { class: "muted" }, b.reason || ""), go));
    } });
  drawPanel();
  return h("div", { class: "wrap page" },
    h("div", { class: "page-head" }, h("h1", { style: "flex:1" }, "Calendar"),
      h("select", { class: "input", style: "max-width:360px", onchange: (e) => { location.hash = `#/hosting/calendar/${e.target.value}`; } },
        mine.map((x) => h("option", { value: x.property_id, selected: x.property_id === p.property_id }, x.title)))),
    h("div", { class: "two" }, h("div", { class: "panel" }, c), h("div", { class: "stack-lg" }, panel,
      h("div", { class: "panel" }, h("h3", {}, "Pricing"), h("p", { style: "margin:6px 0 0" }, `${money(p.nightly_price)} per night · ${money(p.cleaning_fee)} cleaning fee`),
        h("a", { href: `#/hosting/listings/${p.property_id}` }, "Edit pricing")))));
}
async function insights(m, q) {
  const gate = needHost(); if (gate) return gate;
  const days = Number(q.get("days") || 30);
  const [d, items, mine] = await Promise.all([
    api("booking", "/dashboards/host", { days }, { mode: "host" }),
    allPages("/bookings/byHost", {}, "host"),
    api("property", "/properties/mine", undefined, { mode: "host" }).then((r) => r.items).catch(() => [])]);
  mine.forEach((p) => state.props.set(p.property_id, p));
  const f = d.funnel || {};
  const NS = "http://www.w3.org/2000/svg";
  const svg = (tag, attrs, ...kids) => { const el = document.createElementNS(NS, tag); Object.entries(attrs).forEach(([k, val]) => el.setAttribute(k, val)); kids.forEach((k) => el.append(k)); return el; };

  // occupancy ring
  const occ = Math.max(0, Math.min(1, d.occupancy_rate || 0));
  const ring = svg("svg", { viewBox: "0 0 120 120", class: "ring" },
    svg("circle", { cx: 60, cy: 60, r: 50, fill: "none", stroke: "#e8efe9", "stroke-width": 12 }),
    svg("circle", { cx: 60, cy: 60, r: 50, fill: "none", stroke: "url(#rg)", "stroke-width": 12, "stroke-linecap": "round",
      "stroke-dasharray": `${occ * 314.16} 314.16`, transform: "rotate(-90 60 60)", class: "ring-val" }),
    svg("defs", {}, svg("linearGradient", { id: "rg", x1: 0, y1: 0, x2: 1, y2: 1 }, svg("stop", { offset: 0, "stop-color": "#34b087" }), svg("stop", { offset: 1, "stop-color": "#6b57c9" }))));

  // nights per month: 5 months back, this month, 6 ahead
  const now = new Date(); const months = [];
  for (let k = -5; k <= 6; k++) { const dt = new Date(now.getFullYear(), now.getMonth() + k, 1); months.push({ key: `${dt.getFullYear()}-${String(dt.getMonth() + 1).padStart(2, "0")}`, label: MONTHS[dt.getMonth()], past: k < 0, cur: k === 0, held: 0, pending: 0 }); }
  const byKey = Object.fromEntries(months.map((x) => [x.key, x]));
  items.forEach((r) => {
    const kind = ["confirmed", "completed"].includes(r.status) ? "held" : ["requested", "pending_host"].includes(r.status) ? "pending" : null;
    if (!kind) return;
    for (let n = r.check_in, i = 0; n < r.check_out && i < 31; n = addDays(n, 1), i++) { const mk = byKey[n.slice(0, 7)]; if (mk) mk[kind] += 1; }
  });
  const peak = Math.max(4, ...months.map((x) => x.held + x.pending));
  const W = 640, H = 200, bw = W / months.length;
  const chart = svg("svg", { viewBox: `0 0 ${W} ${H + 28}`, class: "bars" },
    ...[0.25, 0.5, 0.75, 1].map((t) => svg("line", { x1: 0, x2: W, y1: H - t * H, y2: H - t * H, stroke: "#eef1ee", "stroke-width": 1 })),
    ...months.flatMap((x, i) => {
      const hh = (x.held / peak) * H, hp = (x.pending / peak) * H, xx = i * bw + bw * 0.22, w = bw * 0.56;
      const t = svg("title", {}); t.textContent = `${x.label}: ${x.held} nights booked${x.pending ? `, ${x.pending} pending` : ""}`;
      return [svg("g", { class: "bar-g" }, t,
        svg("rect", { x: xx, y: H - hh - hp, width: w, height: Math.max(hp, 0), rx: 6, fill: "#f6c9a8" }),
        svg("rect", { x: xx, y: H - hh, width: w, height: Math.max(hh, x.held ? 3 : 0), rx: 6, fill: x.past ? "#9fd6be" : "url(#bg)" })),
        (() => { const tx = svg("text", { x: xx + w / 2, y: H + 20, "text-anchor": "middle", class: "bar-lbl" + (x.cur ? " cur" : "") }); tx.textContent = x.label; return tx; })()];
    }),
    svg("defs", {}, svg("linearGradient", { id: "bg", x1: 0, y1: 0, x2: 0, y2: 1 }, svg("stop", { offset: 0, "stop-color": "#2fa57d" }), svg("stop", { offset: 1, "stop-color": "#1f5c4d" }))));

  // status donut
  const groups = [["Confirmed & done", items.filter((r) => ["confirmed", "completed"].includes(r.status)).length, "#2fa57d"],
    ["Waiting", items.filter((r) => ["requested", "pending_host"].includes(r.status)).length, "#f29a3f"],
    ["Declined", items.filter((r) => ["declined", "rejected"].includes(r.status)).length, "#b8a9ff"],
    ["Cancelled", items.filter((r) => r.status === "cancelled").length, "#f6a6c1"]];
  const total = groups.reduce((s, g) => s + g[1], 0) || 1;
  let acc = 0;
  const donut = svg("svg", { viewBox: "0 0 120 120", class: "donut" }, svg("circle", { cx: 60, cy: 60, r: 44, fill: "none", stroke: "#f1f3f1", "stroke-width": 16 }),
    ...groups.filter((g) => g[1]).map(([, n, col]) => { const len = (n / total) * 276.46; const c = svg("circle", { cx: 60, cy: 60, r: 44, fill: "none", stroke: col, "stroke-width": 16,
      "stroke-dasharray": `${Math.max(len - 2, 0)} 276.46`, "stroke-dashoffset": -acc, transform: "rotate(-90 60 60)" }); acc += len; return c; }));

  // listings leaderboard
  const perProp = {};
  items.forEach((r) => { const s = (perProp[r.property_id] ||= { stays: 0, revenue: 0 }); if (["confirmed", "completed"].includes(r.status)) { s.stays += 1; s.revenue += r.total_price || 0; } });
  const board = mine.filter((p) => p.status !== "archived").map((p) => ({ p, ...(perProp[p.property_id] || { stays: 0, revenue: 0 }) })).sort((x, y) => y.revenue - x.revenue).slice(0, 5);
  const topRev = Math.max(1, ...board.map((x) => x.revenue));

  const steps = [["Views", f.views, "👀"], ["Saves", f.saves, "💚"], ["Requests", f.requests, "📨"], ["Confirmed", f.confirmed, "🎉"]];
  const fmax = Math.max(1, ...steps.map((s) => s[1] || 0));
  const rate = (a, b) => (a ? `${Math.round(((b || 0) / a) * 100)}%` : "—");
  const kpi = (cls, emoji, label, value, note) => h("div", { class: `kpi2 ${cls}` }, h("span", { class: "k-ic" }, emoji), h("span", { class: "k-lbl" }, label), h("b", {}, value), note ? h("span", { class: "k-note" }, note) : null);
  const resp = d.median_response_minutes;
  return h("div", { class: "wrap page analytics" },
    h("div", { class: "page-head" }, h("div", { style: "flex:1" }, h("h1", {}, "Analytics"), h("p", { class: "muted", style: "margin:4px 0 0" }, "How your listings are doing, at a glance.")),
      h("div", { class: "seg-ctl" }, [[30, "30 days"], [90, "90 days"], [365, "1 year"]].map(([n, l]) => h("a", { class: n === days ? "on" : "", href: `#/hosting/insights?days=${n}` }, l)))),
    h("div", { class: "kpi-row" },
      kpi("mint", "💸", "Earnings", money(d.revenue || 0), `from confirmed stays · last ${days} days`),
      h("div", { class: "kpi2 lilac occ" }, h("div", {}, h("span", { class: "k-ic" }, "🛏️"), h("span", { class: "k-lbl" }, "Occupancy"), h("b", {}, `${Math.round(occ * 100)}%`), h("span", { class: "k-note" }, "of available nights")), ring),
      kpi("peach", "⭐", "Rating", d.average_rating ? Number(d.average_rating).toFixed(2) : "—", "across your listings"),
      kpi("sky", "⚡", "Response time", resp == null ? "—" : resp < 120 ? `${resp} min` : `${Math.round(resp / 60)} h`, resp != null && resp < 60 ? "Speedy! guests love that" : "median reply to requests")),
    h("div", { class: "an-grid" },
      h("div", { class: "panel an-chart" }, h("div", { class: "row" }, h("h3", { style: "flex:1" }, "Nights booked by month"),
        h("span", { class: "legend" }, h("i", { style: "background:#2fa57d" }), "Booked", h("i", { style: "background:#f6c9a8" }), "Pending")), chart),
      h("div", { class: "panel an-donut" }, h("h3", {}, "Booking outcomes"), h("div", { class: "donut-wrap" }, donut, h("div", { class: "donut-mid" }, h("b", {}, items.length), h("span", {}, "bookings"))),
        h("div", { class: "donut-legend" }, groups.map(([l, n, col]) => h("div", {}, h("i", { style: `background:${col}` }), h("span", {}, l), h("b", {}, n)))))),
    h("div", { class: "an-grid" },
      h("div", { class: "panel" }, h("h3", { style: "margin-bottom:14px" }, "Booking funnel"),
        h("div", { class: "funnel2" }, steps.map(([l, val, e], i) => h("div", { class: "fstep" },
          h("div", { class: "frow" }, h("span", { class: "fe" }, e), h("span", { class: "fl" }, l), h("b", {}, val == null ? "—" : val),
            i ? h("span", { class: "conv" }, `${rate(steps[i - 1][1], val)} of ${steps[i - 1][0].toLowerCase()}`) : null),
          h("div", { class: "fbar" }, h("i", { style: `width:${Math.max(2, Math.round(((val || 0) / fmax) * 100))}%` })))))),
      h("div", { class: "panel" }, h("h3", { style: "margin-bottom:14px" }, "Top listings"),
        board.length ? h("div", { class: "board" }, board.map((x, i) => h("a", { class: "brow", href: `#/hosting/listings/${x.p.property_id}` },
          h("span", { class: "rank" }, ["🥇", "🥈", "🥉", "4", "5"][i]), h("img", { src: photosFor(x.p)[0], alt: "" }),
          h("div", { class: "bmain" }, h("b", {}, cardTitle(x.p)), h("div", { class: "bbar" }, h("i", { style: `width:${Math.round((x.revenue / topRev) * 100)}%` })),
            h("span", { class: "muted small" }, `${x.p.title} · ${plural(x.stays, "stay")} · ★ ${x.p.review_count ? Number(x.p.rating).toFixed(2) : "new"}`)),
          h("b", { class: "brev" }, money(x.revenue))))) : h("p", { class: "muted" }, "No listings yet."))),
    h("div", { class: "an-foot muted small" }, `Avg nightly rate ${d.average_nightly_price ? money(d.average_nightly_price) : "—"} · listed ${d.average_listed_price ? money(d.average_listed_price) : "—"} · `,
      `${d.declined || 0} declined · ${(d.cancellations || {}).by_guest || 0} cancelled by guests · ${(d.cancellations || {}).by_host || 0} by you`));
}

// ================================================================== router
const ROUTES = [
  [/^\/?$/, explore], [/^\/s$/, explore], [/^\/rooms\/([\w.-]+)$/, room], [/^\/book\/([\w.-]+)$/, book],
  [/^\/trips$/, trips], [/^\/trips\/([\w.-]+)$/, tripDetail], [/^\/review\/([\w.-]+)$/, writeReview], [/^\/wishlists$/, wishlists],
  [/^\/inbox(?:\/([\w.:-]+))?$/, inbox], [/^\/account$/, account], [/^\/ai$/, aiPlanner],
  [/^\/hosting$/, hostToday], [/^\/hosting\/reservations$/, hostReservations], [/^\/hosting\/listings$/, hostListings],
  [/^\/hosting\/listings\/(new|[\w.-]+)$/, listingEditor], [/^\/hosting\/calendar(?:\/([\w.-]+))?$/, hostCalendar], [/^\/hosting\/insights$/, insights],
];
async function route() {
  cleanups.forEach((fn) => { try { fn(); } catch (_) { /* ignore */ } });
  cleanups = [];
  const raw = location.hash.slice(1) || "/";
  const [path, qs] = raw.split("?");
  const q = new URLSearchParams(qs || "");
  // Like Airbnb: hosting mode has no explore page. Hosts land on their dashboard and switch to traveling to browse stays.
  if (isHostMode() && (path === "/" || path === "" || path === "/s")) { location.replace("#/hosting"); return; }
  const my = ++navId;
  const alive = () => my === navId;
  renderHeader();
  const main = $("#main");
  put(main, spinner());
  const hit = ROUTES.map(([rx, fn]) => [path.match(rx), fn]).find(([mm]) => mm);
  try {
    const view = hit ? await hit[1](hit[0], q, alive) : h("div", { class: "narrow page empty" }, h("h2", {}, "Page not found"), h("a", { class: "btn", href: "#/" }, "Go home"));
    if (!alive()) return;
    renderHeader();
    put(main, view);
    if (!q.get("keep")) window.scrollTo(0, 0);
  } catch (err) {
    if (!alive()) return;
    put(main, h("div", { class: "narrow page stack" }, errorBox(err), h("a", { class: "btn", href: "#/" }, "Back to home")));
  }
}
window.addEventListener("hashchange", route);
(async () => {
  try { await loadMe(); } catch (_) { state.me = null; }
  route();
})();
