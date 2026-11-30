import React, { useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import "./style.css";

const TYPES = ["apartment", "house", "condo", "cabin", "room"];
const AMENITIES = ["kitchen", "parking", "wifi", "washer", "pool"];
const money = (n) =>
  new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 2,
  }).format(n);
const title = (s) =>
  s ? s[0].toUpperCase() + s.slice(1).replaceAll("_", " ") : "";
const initialFilters = {
  location: "San Jose",
  guest_count: 2,
  minimum_nightly_price: 0,
  maximum_nightly_price: 250,
  minimum_bedrooms: 0,
  property_types: [],
  required_amenities: [],
  sort: "price_asc",
  page: 1,
  page_size: 12,
};
const keys = new Map();
export function claims(token) {
  try {
    const b = token.split(".")[1].replaceAll("-", "+").replaceAll("_", "/");
    return JSON.parse(
      new TextDecoder().decode(
        Uint8Array.from(atob(b), (c) => c.charCodeAt(0)),
      ),
    );
  } catch {
    return {};
  }
}
async function api(service, path, body, token = "", write = false) {
  const signature = JSON.stringify([token, service, path, body]);
  const headers = {
    "Content-Type": "application/json",
    "X-Trace-Id": "tr-ui-" + crypto.randomUUID().replaceAll("-", ""),
  };
  if (token) headers.Authorization = "Bearer " + token;
  if (write) {
    if (!keys.has(signature)) keys.set(signature, crypto.randomUUID());
    headers["Idempotency-Key"] = keys.get(signature);
  }
  let r;
  try {
    r = await fetch("/api/" + service + path, {
      method: body === undefined ? "GET" : "POST",
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch {
    throw new Error(
      "Could not reach the app. Check your connection and try again.",
    );
  }
  let data;
  try {
    data = await r.json();
  } catch {
    throw new Error(
      "The service returned an unreadable response. Please try again.",
    );
  }
  if (!r.ok) {
    const e = new Error(
      data.error?.message || "The request could not be completed.",
    );
    e.status = r.status;
    e.code = data.error?.code;
    e.trace = data.error?.trace_id || r.headers.get("x-trace-id");
    e.details = data.error?.details;
    if (r.status < 500) keys.delete(signature);
    throw e;
  }
  if (write) keys.delete(signature);
  return data;
}
function useLoad(loader, deps) {
  const [state, set] = useState({ loading: true, data: null, error: null });
  const [tick, reload] = useState(0);
  useEffect(() => {
    let active = true;
    set({ loading: true, data: null, error: null });
    Promise.resolve()
      .then(loader)
      .then(
        (data) => {
          if (active) set({ loading: false, data, error: null });
        },
        (error) => {
          if (active) set({ loading: false, data: null, error });
        },
      );
    return () => {
      active = false;
    };
  }, [...deps, tick]);
  return { ...state, reload: () => reload((x) => x + 1) };
}
function ErrorBox({ error, retry }) {
  return (
    error && (
      <div className="notice error" role="alert">
        <strong>{error.message}</strong>
        {error.status === 401 && (
          <p>Reconnect your account with a valid, unexpired token.</p>
        )}
        {error.status === 409 && (
          <p>Reload the latest information before trying again.</p>
        )}
        {Array.isArray(error.details) && (
          <ul>
            {error.details.map((d, i) => (
              <li key={i}>
                {d.field}: {d.message}
              </li>
            ))}
          </ul>
        )}
        {error.trace && <small>Reference: {error.trace}</small>}
        {retry && (
          <button className="text" onClick={retry}>
            Try again
          </button>
        )}
      </div>
    )
  );
}
function Field({ label, children, hint }) {
  return (
    <label className="field">
      <span>{label}</span>
      {children}
      {hint && <small>{hint}</small>}
    </label>
  );
}
function Input({ label, name, value, onChange, type = "text", ...props }) {
  return (
    <Field label={label}>
      <input
        name={name}
        type={type}
        value={value ?? ""}
        onChange={(e) => onChange(name, e.target.value)}
        {...props}
      />
    </Field>
  );
}
function Checks({ values, selected, onChange, label }) {
  return (
    <fieldset className="checks">
      <legend>{label}</legend>
      {values.map((v) => (
        <label key={v}>
          <input
            type="checkbox"
            checked={selected.includes(v)}
            onChange={() =>
              onChange(
                selected.includes(v)
                  ? selected.filter((x) => x !== v)
                  : [...selected, v],
              )
            }
          />
          {title(v)}
        </label>
      ))}
    </fieldset>
  );
}
function Loading() {
  return (
    <div className="loading" role="status">
      Finding the details…
    </div>
  );
}
function Empty({ title: heading, children }) {
  return (
    <div className="empty">
      <span className="empty-icon">⌂</span>
      <h2>{heading}</h2>
      <p>{children}</p>
    </div>
  );
}
function go(path) {
  location.hash = path;
  window.scrollTo({ top: 0, behavior: "smooth" });
}
function Art({ type, large = false }) {
  return (
    <div aria-hidden="true" className={"art " + type + (large ? " large" : "")}>
      <div className="sun" />
      <div className="hill back" />
      <div className="hill" />
      <svg viewBox="0 0 180 135">
        <path d="M32 66 90 20l58 46v57H32Z" />
        <path className="roof" d="m22 69 68-54 68 54" />
        <path className="door" d="M77 123V83h26v40" />
        <path className="window" d="M48 78h18v20H48zm66 0h18v20h-18z" />
      </svg>
      <span>{type === "room" ? "Private room" : title(type)}</span>
    </div>
  );
}
function Card({ p, saved, onSave, canSave }) {
  return (
    <article className="stay-card">
      <button
        className="card-open"
        onClick={() => go("/stays/" + encodeURIComponent(p.property_id))}
        aria-label={"View " + p.title}
      >
        <Art type={p.property_type} />
      </button>
      <div className="card-body">
        <div className="card-top">
          <span>
            {p.location.city} · {title(p.property_type)}
          </span>
          <span className="rating">
            ★ {p.review_count ? Number(p.rating).toFixed(2) : "New"}
          </span>
        </div>
        <button
          className="card-title"
          onClick={() => go("/stays/" + encodeURIComponent(p.property_id))}
        >
          {p.title}
        </button>
        <p>
          {p.capacity} guests · {p.bedrooms} bedrooms · {p.bathrooms} baths
        </p>
        <div className="amenity-line">{p.amenities.map(title).join(" · ")}</div>
        <div className="card-bottom">
          <span>
            <strong>{money(p.nightly_price)}</strong> / night
          </span>
          {canSave && (
            <button
              className={"save " + (saved ? "selected" : "")}
              aria-label={(saved ? "Unsave " : "Save ") + p.title}
              aria-pressed={saved}
              onClick={() => onSave(p, !saved)}
            >
              {saved ? "♥ Saved" : "♡ Save"}
            </button>
          )}
        </div>
        {p.available === true && (
          <small className="available">Available for your dates</small>
        )}
        {p.available === false && (
          <small className="unavailable">Unavailable for your dates</small>
        )}
      </div>
    </article>
  );
}
function App() {
  const [route, setRoute] = useState(location.hash.slice(1) || "/stays");
  const [sessions, setSessions] = useState(() => {
    try {
      return JSON.parse(sessionStorage.getItem("roam-sessions") || "{}");
    } catch {
      return {};
    }
  });
  const [role, setRole] = useState(() => {
    const selected = sessionStorage.getItem("roam-active-role");
    if (["guest", "host"].includes(selected) && sessions[selected]) return selected;
    return sessions.guest ? "guest" : sessions.host ? "host" : "guest";
  });
  useEffect(() => {
    sessionStorage.setItem("roam-active-role", role);
  }, [role]);
  const token = sessions[role] || "";
  const actor = claims(token);
  const [connect, setConnect] = useState(false);
  const [tokenInput, setTokenInput] = useState("");
  const [connectError, setConnectError] = useState("");
  const [filters, setFilters] = useState(initialFilters);
  const [notice, setNotice] = useState("");
  const [error, setError] = useState(null);
  const [busySave, setBusySave] = useState(false);
  const saved = useLoad(
    () =>
      token && role === "guest"
        ? api("property", "/properties/saved", undefined, token)
        : { items: [] },
    [token, role],
  );
  const savedIds = new Set((saved.data?.items || []).map((p) => p.property_id));
  useEffect(() => {
    const f = () => {
      setRoute(location.hash.slice(1) || "/stays");
      setError(null);
      setNotice("");
    };
    window.addEventListener("hashchange", f);
    return () => window.removeEventListener("hashchange", f);
  }, []);
  async function save(p, value) {
    if (busySave) return;
    setBusySave(true);
    setError(null);
    try {
      await api(
        "property",
        "/properties/save",
        { property_id: p.property_id, saved: value },
        token,
        true,
      );
      saved.reload();
      setNotice(
        value ? "Added to your saved stays." : "Removed from your saved stays.",
      );
    } catch (e) {
      setError(e);
    } finally {
      setBusySave(false);
    }
  }
  function connectAccount(e) {
    e.preventDefault();
    const value = tokenInput.trim().replace(/^Bearer\s+/i, "");
    const c = claims(value);
    if (!["guest", "host"].includes(c.role) || !c.sub) {
      setConnectError(
        "Use a guest or host token from the trusted development issuer.",
      );
      return;
    }
    const next = { ...sessions, [c.role]: value };
    setSessions(next);
    sessionStorage.setItem("roam-sessions", JSON.stringify(next));
    setRole(c.role);
    setConnect(false);
    setTokenInput("");
    setConnectError("");
    setNotice(
      "Account connected. Protected actions are verified by the services.",
    );
  }
  const auth = { token, actor, role, connect: () => setConnect(true) };
  return (
    <>
      <header>
        <a href="#/stays" className="brand">
          <span className="brand-mark">r.</span>roam
          <span className="brand-caption">STAY A LITTLE LONGER</span>
        </a>
        <nav aria-label="Main navigation">
          {[
            ["/stays", "Find a stay"],
            ["/saved", "Saved stays"],
            ["/host", "Host space"],
            ["/profile", "My profile"],
          ].map(([path, text]) => (
            <a
              key={path}
              className={route.startsWith(path) ? "active" : ""}
              href={"#" + path}
            >
              {text}
            </a>
          ))}
        </nav>
        <button className="account" onClick={() => setConnect(true)}>
          {token ? (
            <>
              <span className="avatar">{role === "host" ? "H" : "G"}</span>
              {title(role)} account
            </>
          ) : (
            "Connect account ↗"
          )}
        </button>
      </header>
      <main>
        {notice && (
          <div className="notice success" role="status">
            {notice}
            <button className="text" onClick={() => setNotice("")}>
              Dismiss
            </button>
          </div>
        )}
        <ErrorBox error={error} />
        {route.startsWith("/stays/") ? (
          <Detail
            key={route}
            id={decodeURIComponent(route.slice(7))}
            auth={auth}
            filters={filters}
            saved={savedIds}
            onSave={save}
          />
        ) : route === "/saved" ? (
          <>
            <div className="page-intro">
              <span className="eyebrow">YOUR SHORTLIST</span>
              <h1>Some places stay with you.</h1>
              <p>Keep your favorites together, then take your time choosing.</p>
            </div>
            {!token || role !== "guest" ? (
              <ConnectPrompt auth={auth} required="guest" />
            ) : (
              <>
                <ErrorBox error={saved.error} retry={saved.reload} />
                {saved.loading ? (
                  <Loading />
                ) : saved.data?.items.length ? (
                  <div className="grid">
                    {saved.data.items.map((p) => (
                      <Card
                        key={p.property_id}
                        p={p}
                        saved={true}
                        canSave
                        onSave={save}
                      />
                    ))}
                  </div>
                ) : (
                  !saved.error && (
                    <Empty title="Your next stay is out there.">
                      Tap Save on a listing to find it here.
                    </Empty>
                  )
                )}
              </>
            )}
          </>
        ) : route === "/host" ? (
          <Host auth={auth} notify={setNotice} />
        ) : route === "/profile" ? (
          <Profile key={token} auth={auth} notify={setNotice} />
        ) : (
          <Search
            filters={filters}
            setFilters={setFilters}
            auth={auth}
            saved={savedIds}
            onSave={save}
          />
        )}
      </main>
      <footer>
        <span className="brand small">roam.</span>
        <span>Group 6 · Airbnb-style rental platform</span>
        <span>Thoughtful stays. Your choice.</span>
      </footer>
      {connect && (
        <div className="overlay" onClick={() => setConnect(false)}>
          <section
            className="modal connection"
            role="dialog"
            aria-modal="true"
            aria-labelledby="connect-title"
            onClick={(e) => e.stopPropagation()}
          >
            <button
              className="close"
              aria-label="Close account settings"
              onClick={() => setConnect(false)}
            >
              ×
            </button>
            <span className="eyebrow">ACCOUNT ACCESS</span>
            <h2 id="connect-title">Bring your account along.</h2>
            <p>
              This local demo uses trusted development tokens. It does not
              provide public registration or password login.
            </p>
            <div className="session-switch">
              {["guest", "host"].map((r) => (
                <button
                  key={r}
                  disabled={!sessions[r]}
                  className={role === r ? "selected" : ""}
                  onClick={() => {
                    setRole(r);
                    setConnect(false);
                  }}
                >
                  {title(r)} {sessions[r] ? "connected" : "not connected"}
                </button>
              ))}
            </div>
            <form onSubmit={connectAccount}>
              <Field label="Guest or host token">
                <textarea
                  autoComplete="off"
                  spellCheck="false"
                  rows="3"
                  value={tokenInput}
                  onChange={(e) => setTokenInput(e.target.value)}
                  required
                  placeholder="Paste a token from the trusted issuer"
                />
              </Field>
              {connectError && (
                <p role="alert" className="error-text">
                  {connectError}
                </p>
              )}
              <button className="primary">Connect account</button>
            </form>
            {token && (
              <button
                className="text danger"
                onClick={() => {
                  const next = { ...sessions };
                  delete next[role];
                  keys.clear();
                  setRole(next.guest ? "guest" : next.host ? "host" : "guest");
                  setSessions(next);
                  sessionStorage.setItem("roam-sessions", JSON.stringify(next));
                  setConnect(false);
                }}
              >
                Disconnect {role}
              </button>
            )}
            <small>
              Tokens stay in this browser tab’s session storage. They are sent
              only to the local services.
            </small>
          </section>
        </div>
      )}
    </>
  );
}
function ConnectPrompt({ auth, required }) {
  return (
    <Empty title={"Connect your " + required + " account."}>
      <span>Use your {required} account to continue. </span>
      <button className="primary" onClick={auth.connect}>
        Connect account
      </button>
    </Empty>
  );
}
function Search({ filters, setFilters, auth, saved, onSave }) {
  const [draft, setDraft] = useState(filters);
  const [expanded, setExpanded] = useState(false);
  const [localError, setLocalError] = useState("");
  const result = useLoad(
    () => api("property", "/properties/search", filters, auth.token),
    [JSON.stringify(filters), auth.token],
  );
  const change = (name, value) => setDraft((d) => ({ ...d, [name]: value }));
  function submit(e) {
    e.preventDefault();
    if (!!draft.check_in !== !!draft.check_out) {
      setLocalError("Select both check-in and checkout dates.");
      return;
    }
    if (draft.check_in && draft.check_out <= draft.check_in) {
      setLocalError("Checkout must be after check-in.");
      return;
    }
    setLocalError("");
    const q = {
      ...draft,
      location: draft.location || null,
      page: 1,
      guest_count: Number(draft.guest_count),
      minimum_bedrooms: Number(draft.minimum_bedrooms || 0),
      minimum_nightly_price: Number(draft.minimum_nightly_price || 0),
      maximum_nightly_price:
        draft.maximum_nightly_price === ""
          ? null
          : Number(draft.maximum_nightly_price),
      minimum_rating: draft.minimum_rating
        ? Number(draft.minimum_rating)
        : null,
    };
    if (!q.check_in) {
      delete q.check_in;
      delete q.check_out;
      q.available_only = false;
    }
    setFilters(q);
  }
  return (
    <>
      <section className="hero">
        <div>
          <span className="eyebrow">A DIFFERENT KIND OF GETAWAY</span>
          <h1>
            Find a place.
            <br />
            <em>Make it yours.</em>
          </h1>
          <p>
            From a room for the weekend to a home for the whole crew.
            <br /> Find a stay that fits the way you travel.
          </p>
        </div>
        <div className="hero-art" aria-hidden="true">
          <span className="orbit">A LITTLE ROOM TO ROAM</span>
          <Art type="house" large />
          <span className="hero-note">
            Good days start
            <br />
            somewhere new.
          </span>
        </div>
      </section>
      <form className="search-box" onSubmit={submit}>
        <div className="search-main">
          <Field label="Where">
            <select
              value={draft.location}
              onChange={(e) => change("location", e.target.value)}
            >
              <option value="">Anywhere</option>
              {["San Jose", "Santa Cruz", "Monterey", "San Francisco"].map(
                (c) => (
                  <option key={c}>{c}</option>
                ),
              )}
            </select>
          </Field>
          <Input
            label="Check-in"
            name="check_in"
            type="date"
            value={draft.check_in}
            onChange={change}
          />
          <Input
            label="Checkout"
            name="check_out"
            type="date"
            value={draft.check_out}
            onChange={change}
          />
          <Input
            label="Guests"
            name="guest_count"
            type="number"
            min="1"
            max="30"
            required
            value={draft.guest_count}
            onChange={change}
          />
          <button className="primary" type="submit">
            Search stays ↗
          </button>
        </div>
        <div className="filter-bar">
          <button
            type="button"
            className="text"
            aria-expanded={expanded}
            onClick={() => setExpanded((x) => !x)}
          >
            ☷ {expanded ? "Hide filters" : "More filters"}
          </button>
          <span>
            {filters.required_amenities.length
              ? filters.required_amenities.map(title).join(" + ")
              : "A stay for every kind of trip"}
          </span>
        </div>
        {expanded && (
          <div className="advanced">
            <div className="form-grid">
              <Input
                label="Min price / night"
                type="number"
                min="0"
                step=".01"
                name="minimum_nightly_price"
                value={draft.minimum_nightly_price}
                onChange={change}
              />
              <Input
                label="Max price / night"
                type="number"
                min="0"
                step=".01"
                name="maximum_nightly_price"
                value={draft.maximum_nightly_price}
                onChange={change}
              />
              <Input
                label="Min bedrooms"
                type="number"
                min="0"
                max="20"
                name="minimum_bedrooms"
                value={draft.minimum_bedrooms}
                onChange={change}
              />
              <Field label="Minimum rating">
                <select
                  value={draft.minimum_rating || ""}
                  onChange={(e) => change("minimum_rating", e.target.value)}
                >
                  <option value="">Any rating, including new stays</option>
                  {[3, 3.5, 4, 4.5].map((r) => (
                    <option key={r} value={r}>
                      {r}+ stars
                    </option>
                  ))}
                </select>
              </Field>
              <Field label="Sort by">
                <select
                  value={draft.sort}
                  onChange={(e) => change("sort", e.target.value)}
                >
                  <option value="price_asc">Price: low to high</option>
                  <option value="price_desc">Price: high to low</option>
                  <option value="rating_desc">Highest rated</option>
                  <option value="property_id_asc">Listing ID</option>
                </select>
              </Field>
            </div>
            <Checks
              label="Property type"
              values={TYPES}
              selected={draft.property_types}
              onChange={(v) => change("property_types", v)}
            />
            <Checks
              label="Must-have amenities"
              values={AMENITIES}
              selected={draft.required_amenities}
              onChange={(v) => change("required_amenities", v)}
            />
            <label className="inline-check">
              <input
                type="checkbox"
                checked={!!draft.available_only}
                onChange={(e) => change("available_only", e.target.checked)}
                disabled={!draft.check_in || !draft.check_out}
              />
              Only available stays (select both dates)
            </label>
          </div>
        )}
        {localError && (
          <p className="error-text" role="alert">
            {localError}
          </p>
        )}
      </form>
      <div className="section-heading">
        <div>
          <span className="eyebrow">EXPLORE YOUR OPTIONS</span>
          <h2>
            {result.data
              ? `${result.data.total} stays to consider`
              : "Places worth a closer look"}
          </h2>
        </div>
        <p>All prices are per night · Cleaning fees shown in details</p>
      </div>
      <ErrorBox error={result.error} retry={result.reload} />
      {result.loading ? (
        <Loading />
      ) : result.data?.items.length ? (
        <>
          <div className="grid">
            {result.data.items.map((p) => (
              <Card
                key={p.property_id}
                p={p}
                saved={saved.has(p.property_id)}
                canSave={auth.token && auth.role === "guest"}
                onSave={onSave}
              />
            ))}
          </div>
          <div className="pagination">
            <button
              disabled={filters.page === 1}
              onClick={() => setFilters({ ...filters, page: filters.page - 1 })}
            >
              ← Previous
            </button>
            <span>
              Page {filters.page} of{" "}
              {Math.max(1, Math.ceil(result.data.total / filters.page_size))}
            </span>
            <button
              disabled={filters.page * filters.page_size >= result.data.total}
              onClick={() => setFilters({ ...filters, page: filters.page + 1 })}
            >
              Next →
            </button>
          </div>
        </>
      ) : (
        !result.error && (
          <Empty title="A little change could open doors.">
            No stays match these filters. Try another city, date range or
            budget.
          </Empty>
        )
      )}
    </>
  );
}
function Detail({ id, auth, filters, saved, onSave }) {
  const listing = useLoad(
    () =>
      api("property", "/properties/get", { property_id: id }, auth.token, true),
    [id, auth.token],
  );
  const [dates, setDates] = useState({
    check_in: filters.check_in || "",
    check_out: filters.check_out || "",
    guest_count: filters.guest_count || 1,
    message_to_host: "",
  });
  const [availability, setAvailability] = useState(null);
  const [booking, setBooking] = useState(null);
  const [error, setError] = useState(null);
  const [busy, setBusy] = useState(false);
  useEffect(() => {
    setAvailability(null);
    setBooking(null);
    setError(null);
  }, [id, auth.token]);
  const change = (n, v) => {
    setDates((d) => ({ ...d, [n]: v }));
    setAvailability(null);
  };
  async function act(e, reserve = false) {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      const body = {
        property_id: id,
        check_in: dates.check_in,
        check_out: dates.check_out,
        guest_count: Number(dates.guest_count),
      };
      if (!body.check_in || !body.check_out || body.check_out <= body.check_in)
        throw new Error("Choose a checkout date after check-in.");
      if (reserve)
        setBooking(
          await api(
            "booking",
            "/bookings/create",
            { ...body, message_to_host: dates.message_to_host || null },
            auth.token,
            true,
          ),
        );
      else
        setAvailability(
          await api("property", "/properties/availability", body, auth.token),
        );
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  }
  async function refresh() {
    setBusy(true);
    try {
      setBooking(
        await api(
          "booking",
          "/bookings/get",
          { reservation_id: booking.reservation_id },
          auth.token,
        ),
      );
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  }
  if (listing.loading) return <Loading />;
  if (listing.error)
    return <ErrorBox error={listing.error} retry={listing.reload} />;
  const p = listing.data;
  return (
    <>
      <a className="back-link" href="#/stays">
        ← Back to stays
      </a>
      <div className="detail-heading">
        <div>
          <span className="eyebrow">
            {p.location.city.toUpperCase()} ·{" "}
            {p.property_type === "room"
              ? "PRIVATE ROOM"
              : p.property_type.toUpperCase()}
          </span>
          <h1>{p.title}</h1>
          <p>
            ★{" "}
            {p.review_count
              ? `${Number(p.rating).toFixed(2)} · ${p.review_count} reviews`
              : "New listing · no reviews yet"}{" "}
            · {p.location.city}, {p.location.state}
          </p>
        </div>
        {auth.token && auth.role === "guest" && (
          <button
            className="secondary"
            onClick={() => onSave(p, !saved.has(id))}
          >
            {saved.has(id) ? "♥ Saved" : "♡ Save this stay"}
          </button>
        )}
      </div>
      <Art type={p.property_type} large />
      <div className="detail-columns">
        <section>
          <h2>A little more about your stay.</h2>
          <div className="facts">
            <span>{p.capacity} guests</span>
            <span>{p.bedrooms} bedrooms</span>
            <span>{p.bathrooms} bathrooms</span>
          </div>
          <p className="description">{p.description}</p>
          <h3>What’s included</h3>
          <div className="amenity-tags">
            {p.amenities.map((a) => (
              <span key={a}>✓ {title(a)}</span>
            ))}
          </div>
          <h3>Location</h3>
          <p>
            {p.location.address_line_1}
            <br />
            {p.location.city}, {p.location.state} {p.location.postal_code},{" "}
            {p.location.country}
          </p>
          <p className="muted">
            Host: {p.host_id} · Listing: {p.property_id}
          </p>
        </section>
        <aside className="booking-box">
          <h2>
            {money(p.nightly_price)} <small>/ night</small>
          </h2>
          <p>Cleaning fee: {money(p.cleaning_fee)}</p>
          <form onSubmit={(e) => act(e, false)}>
            <Input
              label="Check-in"
              type="date"
              name="check_in"
              required
              value={dates.check_in}
              onChange={change}
            />
            <Input
              label="Checkout"
              type="date"
              name="check_out"
              required
              value={dates.check_out}
              onChange={change}
            />
            <Input
              label="Guests"
              type="number"
              min="1"
              max={p.capacity}
              name="guest_count"
              required
              value={dates.guest_count}
              onChange={change}
            />
            <button className="secondary full" disabled={busy}>
              Check availability
            </button>
            {availability && (
              <p
                role="status"
                className={availability.available ? "available" : "unavailable"}
              >
                {availability.available
                  ? "Available when checked. Dates are not held yet."
                  : "These dates are unavailable. Please choose another stay or date range."}
              </p>
            )}
            {auth.token && auth.role === "guest" ? (
              <>
                <Field label="Message to host (optional)">
                  <textarea
                    maxLength="1000"
                    rows="2"
                    value={dates.message_to_host}
                    onChange={(e) => change("message_to_host", e.target.value)}
                  />
                </Field>
                <button
                  type="button"
                  className="primary full"
                  disabled={busy || !availability?.available || !!booking}
                  onClick={(e) => act(e, true)}
                >
                  {booking ? "Request submitted" : "Request to book"}
                </button>
                <small>
                  Check availability first. Your request is subject to
                  processing and host approval.
                </small>
              </>
            ) : (
              <button
                type="button"
                className="primary full"
                onClick={auth.connect}
              >
                Connect guest account to book
              </button>
            )}
          </form>
          <ErrorBox error={error} />
          {booking && (
            <div className="notice success" role="status">
              <strong>Booking: {title(booking.status)}</strong>
              <p className="break">{booking.reservation_id}</p>
              {booking.total_price != null && (
                <p>Total: {money(booking.total_price)}</p>
              )}
              <button className="text" disabled={busy} onClick={refresh}>
                Refresh booking status
              </button>
              <p>Accepted requests are not confirmed reservations.</p>
            </div>
          )}
        </aside>
      </div>
    </>
  );
}
const blankProperty = {
  title: "",
  description: "",
  property_type: "apartment",
  capacity: 2,
  bedrooms: 1,
  bathrooms: 1,
  nightly_price: 180,
  cleaning_fee: 0,
  amenities: ["kitchen", "wifi"],
  status: "draft",
  availability: "available",
  location: {
    address_line_1: "",
    city: "San Jose",
    state: "CA",
    postal_code: "",
    country: "US",
    latitude: 37.3382,
    longitude: -121.8863,
  },
};
function Host({ auth, notify }) {
  const listings = useLoad(
    () =>
      auth.token && auth.role === "host"
        ? api("property", "/properties/mine", undefined, auth.token)
        : null,
    [auth.token, auth.role],
  );
  const [editing, setEditing] = useState(null);
  const [form, setForm] = useState(blankProperty);
  const [error, setError] = useState(null);
  const [busy, setBusy] = useState(false);
  const [filter, setFilter] = useState("");
  const [status, setStatus] = useState("");
  const [archive, setArchive] = useState(null);
  useEffect(() => {
    setEditing(null);
    setArchive(null);
    setError(null);
  }, [auth.token]);
  const change = (n, v) => setForm((f) => ({ ...f, [n]: v }));
  const locationChange = (n, v) =>
    setForm((f) => ({ ...f, location: { ...f.location, [n]: v } }));
  function open(p) {
    setForm(
      p
        ? { ...p, location: { ...p.location }, amenities: [...p.amenities] }
        : JSON.parse(JSON.stringify(blankProperty)),
    );
    setEditing(p || "new");
    setError(null);
  }
  async function submit(e) {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      const body = {
        ...Object.fromEntries(
          ["title", "description", "property_type"].map((k) => [k, form[k]]),
        ),
        ...Object.fromEntries(
          [
            "capacity",
            "bedrooms",
            "bathrooms",
            "nightly_price",
            "cleaning_fee",
          ].map((k) => [k, Number(form[k])]),
        ),
        amenities: form.amenities,
        location: {
          ...form.location,
          latitude: Number(form.location.latitude),
          longitude: Number(form.location.longitude),
        },
      };
      let result;
      if (editing === "new")
        result = await api(
          "property",
          "/properties/create",
          body,
          auth.token,
          true,
        );
      else
        result = await api(
          "property",
          "/properties/update",
          {
            property_id: editing.property_id,
            expected_version: editing.version,
            changes: {
              ...body,
              status: form.status,
              availability: form.availability,
            },
          },
          auth.token,
          true,
        );
      setEditing(null);
      listings.reload();
      notify(
        editing === "new"
          ? "Draft created. Edit it to publish when ready."
          : "Listing updated.",
      );
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  }
  async function remove() {
    setBusy(true);
    setError(null);
    try {
      await api(
        "property",
        "/properties/delete",
        { property_id: archive.property_id, expected_version: archive.version },
        auth.token,
        true,
      );
      setArchive(null);
      listings.reload();
      notify("Listing archived. It is hidden from public searches.");
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  }
  if (!auth.token || auth.role !== "host")
    return (
      <>
        <div className="page-intro">
          <span className="eyebrow">HOST SPACE</span>
          <h1>Make room for someone’s next chapter.</h1>
        </div>
        <ConnectPrompt auth={auth} required="host" />
      </>
    );
  return (
    <>
      <div className="page-intro split">
        <div>
          <span className="eyebrow">HOST SPACE</span>
          <h1>Your places. Your way.</h1>
          <p>Manage your listings and welcome your next guest.</p>
        </div>
        <button className="primary" onClick={() => open(null)}>
          + Create listing
        </button>
      </div>
      <div className="host-tools">
        <input
          aria-label="Search your listings"
          placeholder="Search title, city or listing ID"
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
        />
        <select
          aria-label="Filter listing status"
          value={status}
          onChange={(e) => setStatus(e.target.value)}
        >
          <option value="">All statuses</option>
          {["draft", "active", "suspended", "archived"].map((s) => (
            <option key={s}>{s}</option>
          ))}
        </select>
        <button className="secondary" onClick={listings.reload}>
          Reload listings
        </button>
      </div>
      <ErrorBox error={listings.error} retry={listings.reload} />
      <ErrorBox error={!editing && !archive ? error : null} />
      {listings.loading ? (
        <Loading />
      ) : (
        listings.data && (
          <div className="host-list">
            {listings.data.items
              .filter(
                (p) =>
                  (!status || p.status === status) &&
                  [p.title, p.location.city, p.property_id]
                    .join(" ")
                    .toLowerCase()
                    .includes(filter.toLowerCase()),
              )
              .map((p) => (
                <article key={p.property_id}>
                  <Art type={p.property_type} />
                  <div>
                    <span className={"badge " + p.status}>
                      {title(p.status)}
                    </span>
                    <h3>{p.title}</h3>
                    <p>
                      {p.location.city} · {money(p.nightly_price)} / night ·{" "}
                      {p.capacity} guests
                    </p>
                    <small>{p.property_id}</small>
                  </div>
                  <div className="host-actions">
                    <button className="secondary" onClick={() => open(p)}>
                      Edit listing
                    </button>
                    <button
                      className="text danger"
                      disabled={p.status === "archived"}
                      onClick={() => {
                        setError(null);
                        setArchive(p);
                      }}
                    >
                      Archive
                    </button>
                  </div>
                </article>
              ))}
            {!listings.data.items.length && (
              <Empty title="Your first listing starts here.">
                Create a draft and add the details that make your place special.
              </Empty>
            )}
          </div>
        )
      )}
      {editing && (
        <div className="overlay">
          <section
            className="modal wide"
            role="dialog"
            aria-modal="true"
            aria-labelledby="listing-title"
          >
            <button
              className="close"
              disabled={busy}
              onClick={() => setEditing(null)}
              aria-label="Close listing editor"
            >
              ×
            </button>
            <span className="eyebrow">
              {editing === "new" ? "START SOMETHING GOOD" : "A LITTLE REFRESH"}
            </span>
            <h2 id="listing-title">
              {editing === "new" ? "Create your listing" : "Edit your listing"}
            </h2>
            <form onSubmit={submit}>
              <Input
                label="Title"
                name="title"
                minLength="5"
                maxLength="150"
                required
                value={form.title}
                onChange={change}
              />
              <Field label="Description">
                <textarea
                  rows="3"
                  minLength="20"
                  maxLength="5000"
                  required
                  value={form.description}
                  onChange={(e) => change("description", e.target.value)}
                />
              </Field>
              <div className="form-grid">
                <Field label="Property type">
                  <select
                    value={form.property_type}
                    onChange={(e) => change("property_type", e.target.value)}
                  >
                    {TYPES.map((t) => (
                      <option key={t}>{t}</option>
                    ))}
                  </select>
                </Field>
                {[
                  ["capacity", "Guest capacity", 1, 30, 1],
                  ["bedrooms", "Bedrooms", 0, 20, 1],
                  ["bathrooms", "Bathrooms", 0.5, 20, 0.01],
                  ["nightly_price", "Nightly price", 0.01, 99999999.99, 0.01],
                  ["cleaning_fee", "Cleaning fee", 0, 99999999.99, 0.01],
                ].map(([n, l, min, max, step]) => (
                  <Input
                    key={n}
                    label={l}
                    name={n}
                    type="number"
                    min={min}
                    max={max}
                    step={step}
                    required
                    value={form[n]}
                    onChange={change}
                  />
                ))}
              </div>
              <Checks
                label="Amenities"
                values={[...new Set([...AMENITIES, ...form.amenities])]}
                selected={form.amenities}
                onChange={(v) => change("amenities", v)}
              />
              <h3>Location</h3>
              <div className="form-grid">
                {[
                  ["address_line_1", "Street address"],
                  ["city", "City"],
                  ["state", "State / region"],
                  ["postal_code", "Postal code"],
                  ["country", "Country code"],
                ].map(([n, l]) => (
                  <Input
                    key={n}
                    label={l}
                    name={n}
                    required
                    value={form.location[n]}
                    onChange={locationChange}
                    {...(n === "country"
                      ? { pattern: "[A-Z]{2}", maxLength: 2 }
                      : {})}
                  />
                ))}
                {[
                  ["latitude", "Latitude", -90, 90],
                  ["longitude", "Longitude", -180, 180],
                ].map(([n, l, min, max]) => (
                  <Input
                    key={n}
                    label={l}
                    name={n}
                    type="number"
                    step=".000001"
                    min={min}
                    max={max}
                    required
                    value={form.location[n]}
                    onChange={locationChange}
                  />
                ))}
              </div>
              {editing !== "new" && (
                <div className="form-grid">
                  <Field label="Publication status">
                    <select
                      value={form.status}
                      onChange={(e) => change("status", e.target.value)}
                    >
                      {["draft", "active", "suspended", "archived"].map((s) => (
                        <option key={s}>{s}</option>
                      ))}
                    </select>
                  </Field>
                  <Field label="Listing availability summary">
                    <select
                      value={form.availability}
                      onChange={(e) => change("availability", e.target.value)}
                    >
                      {["available", "partially_available", "unavailable"].map(
                        (s) => (
                          <option key={s} value={s}>
                            {title(s)}
                          </option>
                        ),
                      )}
                    </select>
                  </Field>
                </div>
              )}
              <ErrorBox error={error} />
              {error?.status === 409 && (
                <button
                  type="button"
                  className="text"
                  onClick={() => {
                    setEditing(null);
                    listings.reload();
                  }}
                >
                  Close editor and reload latest listings
                </button>
              )}
              <div className="form-actions">
                <button
                  type="button"
                  className="secondary"
                  disabled={busy}
                  onClick={() => setEditing(null)}
                >
                  Cancel
                </button>
                <button className="primary" disabled={busy}>
                  {busy
                    ? "Saving…"
                    : editing === "new"
                      ? "Create draft"
                      : "Save changes"}
                </button>
              </div>
            </form>
          </section>
        </div>
      )}
      {archive && (
        <div className="overlay">
          <section
            className="modal"
            role="dialog"
            aria-modal="true"
            aria-labelledby="archive-title"
          >
            <h2 id="archive-title">Archive this listing?</h2>
            <p>
              {archive.title} will be hidden from public search. Active
              reservations may prevent this change.
            </p>
            <ErrorBox error={error} />
            <div className="form-actions">
              <button
                className="secondary"
                disabled={busy}
                onClick={() => setArchive(null)}
              >
                Keep listing
              </button>
              <button className="primary" disabled={busy} onClick={remove}>
                Archive listing
              </button>
            </div>
          </section>
        </div>
      )}
    </>
  );
}
function Profile({ auth, notify }) {
  const kind = auth.role === "host" ? "host" : "guest";
  const identifier = kind + "_id";
  const profile = useLoad(
    () =>
      auth.token
        ? api(
            "user",
            "/" + kind + "s/get",
            { [identifier]: auth.actor.sub },
            auth.token,
          )
        : null,
    [auth.token],
  );
  const [form, setForm] = useState({
    first_name: "",
    last_name: "",
    name: "",
    email: "",
    phone: "",
    location: "",
    profile_photo_url: "",
    preferences: {
      property_types: [],
      required_amenities: [],
      max_nightly_price: "",
    },
  });
  const [error, setError] = useState(null);
  const [busy, setBusy] = useState(false);
  const [confirm, setConfirm] = useState(false);
  const [deleted, setDeleted] = useState(false);
  useEffect(() => {
    if (profile.data)
      setForm({
        ...profile.data,
        preferences: {
          property_types: [],
          required_amenities: [],
          max_nightly_price: "",
          ...profile.data.preferences,
        },
      });
  }, [profile.data]);
  const change = (n, v) => setForm((f) => ({ ...f, [n]: v }));
  const pref = (n, v) =>
    setForm((f) => ({ ...f, preferences: { ...f.preferences, [n]: v } }));
  async function submit(e) {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      const body = {
        email: form.email,
        phone: form.phone || null,
        profile_photo_url: form.profile_photo_url || null,
        ...(kind === "guest"
          ? {
              first_name: form.first_name,
              last_name: form.last_name,
              location: form.location || null,
              preferences: {
                ...form.preferences,
                max_nightly_price:
                  form.preferences.max_nightly_price === "" ||
                  form.preferences.max_nightly_price == null
                    ? null
                    : Number(form.preferences.max_nightly_price),
              },
            }
          : { name: form.name }),
      };
      if (profile.data) body[identifier] = auth.actor.sub;
      await api(
        "user",
        "/" + kind + "s/" + (profile.data ? "update" : "create"),
        body,
        auth.token,
        true,
      );
      profile.reload();
      notify("Your profile has been saved.");
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  }
  async function remove() {
    setBusy(true);
    try {
      await api(
        "user",
        "/guests/delete",
        { guest_id: auth.actor.sub },
        auth.token,
        true,
      );
      setDeleted(true);
      setConfirm(false);
      notify("Your guest profile has been deleted.");
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  }
  if (!auth.token)
    return (
      <>
        <div className="page-intro">
          <span className="eyebrow">YOUR PROFILE</span>
          <h1>A stay that feels like you.</h1>
        </div>
        <ConnectPrompt auth={auth} required="guest" />
      </>
    );
  if (deleted)
    return (
      <Empty title="Your profile has been deleted.">
        Your account’s guest profile is no longer active.
      </Empty>
    );
  const creating = profile.error?.status === 404;
  return (
    <>
      <div className="page-intro">
        <span className="eyebrow">YOUR {kind.toUpperCase()} PROFILE</span>
        <h1>{creating ? "Let’s get acquainted." : "A little about you."}</h1>
        <p>Your details, preferences and plans — in one place.</p>
      </div>
      {profile.loading ? (
        <Loading />
      ) : profile.error && !creating ? (
        <ErrorBox error={profile.error} retry={profile.reload} />
      ) : (
        <div className="profile-columns">
          <aside className="profile-summary">
            <span className="profile-avatar">
              {(form.first_name || form.name || kind)[0]?.toUpperCase()}
            </span>
            <h2>{form.first_name || form.name || "Welcome"}</h2>
            <p>{title(kind)} account</p>
            <small className="break">{auth.actor.sub}</small>
            {profile.data && kind === "guest" && (
              <div className="profile-stats">
                <div>
                  <strong>{profile.data.saved_properties_count}</strong>
                  <span>Saved stays</span>
                </div>
                <div>
                  <strong>{profile.data.booking_count}</strong>
                  <span>Bookings</span>
                </div>
              </div>
            )}
          </aside>
          <form className="profile-form" onSubmit={submit}>
            <h2>{creating ? "Create your profile" : "Personal details"}</h2>
            <div className="form-grid">
              {(kind === "guest"
                ? [
                    ["first_name", "First name"],
                    ["last_name", "Last name"],
                  ]
                : [["name", "Name"]]
              ).map(([n, l]) => (
                <Input
                  key={n}
                  label={l}
                  name={n}
                  required
                  maxLength={kind === "guest" ? 100 : 150}
                  value={form[n]}
                  onChange={change}
                />
              ))}
              <Input
                label="Email"
                name="email"
                type="email"
                required
                value={form.email}
                onChange={change}
              />
              <Input
                label="Phone (optional)"
                name="phone"
                placeholder="+14085551234"
                pattern="\+[1-9][0-9]{1,14}"
                value={form.phone}
                onChange={change}
              />
              {kind === "guest" && (
                <Input
                  label="Location (optional)"
                  name="location"
                  maxLength="200"
                  value={form.location}
                  onChange={change}
                />
              )}
              <Input
                label="Photo URL (optional, HTTPS)"
                name="profile_photo_url"
                type="url"
                pattern="https://.*"
                value={form.profile_photo_url}
                onChange={change}
              />
            </div>
            {kind === "guest" && (
              <>
                <h3>Your travel preferences</h3>
                <Checks
                  label="Preferred property types"
                  values={TYPES}
                  selected={form.preferences.property_types}
                  onChange={(v) => pref("property_types", v)}
                />
                <Checks
                  label="Must-have amenities"
                  values={AMENITIES}
                  selected={form.preferences.required_amenities}
                  onChange={(v) => pref("required_amenities", v)}
                />
                <Input
                  label="Preferred maximum price / night (optional)"
                  name="max_nightly_price"
                  type="number"
                  min=".01"
                  step=".01"
                  value={form.preferences.max_nightly_price}
                  onChange={(n, v) => pref(n, v)}
                />
              </>
            )}
            <ErrorBox error={error} />
            <button className="primary" disabled={busy}>
              {busy ? "Saving…" : creating ? "Create profile" : "Save profile"}
            </button>
            {!creating && kind === "guest" && (
              <div className="delete-profile">
                <h3>Delete guest profile</h3>
                <p>Deletion is blocked while you have active reservations.</p>
                <button
                  type="button"
                  className="text danger"
                  onClick={() => {
                    setError(null);
                    setConfirm(true);
                  }}
                >
                  Delete my guest profile
                </button>
              </div>
            )}
          </form>
        </div>
      )}
      {confirm && (
        <div className="overlay">
          <section
            className="modal"
            role="dialog"
            aria-modal="true"
            aria-labelledby="delete-title"
          >
            <h2 id="delete-title">Delete your guest profile?</h2>
            <p>
              Your profile will no longer be available. This identity cannot
              create the same guest profile again.
            </p>
            <ErrorBox error={error} />
            <div className="form-actions">
              <button
                className="secondary"
                disabled={busy}
                onClick={() => setConfirm(false)}
              >
                Keep profile
              </button>
              <button className="primary" disabled={busy} onClick={remove}>
                Delete profile
              </button>
            </div>
          </section>
        </div>
      )}
    </>
  );
}
createRoot(document.getElementById("root")).render(<App />);
