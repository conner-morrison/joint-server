// Relay console: a static admin UI for a relay server. No build step.
// It talks straight to the server's /api with the admin token, and follows
// /api/stream for live presence and messages.
"use strict";

const STORE_KEY = "relay.console";
const WORKSPACES_KEY = "relay.workspaces";
const PAGE = 100;
const FEED_MAX = 500;
const NAME_PATTERN = "[A-Za-z0-9][A-Za-z0-9_.\\-]{0,63}";
const $ = (sel) => document.querySelector(sel);
const enc = encodeURIComponent;

const state = {
  url: "",
  token: "",
  workers: [],
  channels: [],
  online: new Set(),
  workspace: "",
  pending: [],
  bots: [],
  delivery: [],
  muted: [],
  hooks: {},
  routes: {},
  kinds: [],
  view: { kind: "channels" },
  feed: { channel: null, messages: [], hasOlder: false },
  unread: new Map(),
  stream: "down",
  streamCtrl: null,
  pollTimer: 0,
};

// --- dom -------------------------------------------------------------------
function h(tag, attrs, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue;
    if (k === "class") el.className = v;
    else if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (v === true) el.setAttribute(k, "");
    else el.setAttribute(k, v);
  }
  for (const c of children.flat(Infinity)) {
    if (c == null || c === false) continue;
    el.append(c instanceof Node ? c : String(c));
  }
  return el;
}

// replaceChildren() neither flattens arrays nor skips false, so conditional and
// mapped children go through here.
function fill(el, ...children) {
  el.replaceChildren(...children.flat(Infinity).filter((c) => c != null && c !== false));
}

const dot = (online) => h("span", { class: "dot" + (online ? " ok" : ""), title: online ? "online" : "offline" });
const empty = (title, text) => h("div", { class: "empty" }, h("strong", {}, title), text);
const brand = () => h("div", { class: "brand" }, h("span", { class: "mark" }), "relay");

function field(label, input, hint) {
  return h("label", { class: "field" }, h("span", { class: "field-label" }, label), input,
    hint && h("span", { class: "hint" }, hint));
}

function copyBlock(text) {
  const code = h("code", {}, text);
  const btn = h("button", {
    class: "btn small", type: "button",
    onclick: async () => {
      try {
        await navigator.clipboard.writeText(text);
        btn.textContent = "Copied";
      } catch {
        getSelection().selectAllChildren(code);
        btn.textContent = "Press Ctrl+C";
      }
      setTimeout(() => { btn.textContent = "Copy"; }, 1600);
    },
  }, "Copy");
  return h("div", { class: "copy" }, code, btn);
}

function toast(text, bad = false) {
  const el = h("div", { class: "toast" + (bad ? " bad" : ""), role: bad ? "alert" : "status" }, text);
  $("#toasts").append(el);
  setTimeout(() => el.remove(), bad ? 6000 : 3000);
}

function openDialog(title, content, actions, onsubmit) {
  const dlg = h("dialog", { class: "modal" });
  const form = h("form", {
    class: "modal-inner",
    onsubmit: async (e) => {
      e.preventDefault();
      if (!onsubmit) return dlg.close();
      const buttons = form.querySelectorAll("button");
      buttons.forEach((b) => { b.disabled = true; });
      try { await onsubmit(dlg); } finally { buttons.forEach((b) => { b.disabled = false; }); }
    },
  }, h("h2", {}, title), content, h("div", { class: "modal-actions" }, actions));
  dlg.append(form);
  dlg.addEventListener("close", () => dlg.remove());
  document.body.append(dlg);
  dlg.showModal();
  return dlg;
}

const cancel = () => h("button", { class: "btn", type: "button", onclick: (e) => e.target.closest("dialog").close() }, "Cancel");

function ago(ts) {
  if (!ts) return "never";
  const s = Math.max(0, Math.round(Date.now() / 1000 - ts));
  if (s < 60) return "just now";
  for (const [unit, size] of [["d", 86400], ["h", 3600], ["m", 60]]) {
    if (s >= size) return `${Math.floor(s / size)}${unit} ago`;
  }
  return "just now";
}

function clock(ts) {
  const d = new Date(ts * 1000);
  const time = d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  return d.toDateString() === new Date().toDateString() ? time : `${d.toLocaleDateString()} ${time}`;
}

// --- storage ---------------------------------------------------------------
// A workspace is a named relay: its address and admin token under a name you
// choose, so the console can be opened straight at /<name> instead of being
// told where to connect every time.
function loadWorkspaces() {
  try {
    const all = JSON.parse(storage("local")?.getItem(WORKSPACES_KEY) || "{}");
    return all && typeof all === "object" ? all : {};
  } catch { return {}; }
}

function saveWorkspace(name, entry) {
  const all = loadWorkspaces();
  all[name] = entry;
  try { storage("local")?.setItem(WORKSPACES_KEY, JSON.stringify(all)); } catch { /* private mode */ }
}

function removeWorkspace(name) {
  const all = loadWorkspaces();
  delete all[name];
  try { storage("local")?.setItem(WORKSPACES_KEY, JSON.stringify(all)); } catch { /* private mode */ }
}

// The path the console is served from, so it works at a domain root and under
// a sub-path alike.
function slugify(name) {
  return name.trim().toLowerCase().replace(/\s+/g, "").replace(/[^a-z0-9_.-]/g, "");
}

// The relay a workspace talks to, derived from where the console is served
// and the workspace's own slug.
function derivedUrl(slug) {
  const base = deploymentRoot();
  return slug ? `${base}/${slug}` : base;
}

// Files the console is itself made of, so a path ending in one is not a
// workspace. Everything else in the last segment is a workspace name, whether
// or not this device has heard of it.
const FILE_SUFFIX = /\.(html?|js|mjs|css|json|map|png|jpe?g|gif|svg|ico|webp|txt|xml|woff2?)$/i;

function workspaceFromUrl() {
  const seg = location.pathname.replace(/\/+$/, "").split("/").pop() || "";
  if (!seg || FILE_SUFFIX.test(seg)) return "";
  try { return decodeURIComponent(seg); } catch { return seg; }
}

// Where the deployment itself is served from, derived from the address alone.
// Working it out from what is saved locally meant that a workspace this
// browser had never opened sent the console looking for the deployment inside
// that workspace, where it found nothing.
function basePath() {
  let path = location.pathname.replace(/\/+$/, "");
  const last = path.split("/").pop() || "";
  if (last && FILE_SUFFIX.test(last)) path = path.slice(0, -(last.length + 1));
  const slug = workspaceFromUrl();
  if (slug && path.endsWith("/" + slug)) path = path.slice(0, -(slug.length + 1));
  return path || "/";
}

const deploymentRoot = () => (location.origin + basePath()).replace(/\/+$/, "");

function goToWorkspace(name) {
  const base = basePath().replace(/\/+$/, "");
  history.pushState({}, "", `${base}/${encodeURIComponent(name)}${location.hash}`);
  openWorkspace(name);
}

function goHome() {
  history.pushState({}, "", basePath().replace(/\/+$/, "") || "/");
  showHome();
}

// A workspace address is a place, not a request to be recognised. If this
// device knows the password, open it; if the server has it, ask for the
// password; only if it is nowhere does the question become whether to make it.
async function enterWorkspace(slug) {
  const saved = loadWorkspaces()[slug];
  if (saved?.token) return openWorkspace(slug);
  if (saved) return showWorkspaceSignIn(slug, saved.name || slug);
  let found = null;
  try {
    const res = await fetch(`${deploymentRoot()}/api/workspaces/${enc(slug)}`, { cache: "no-store" });
    if ((res.headers.get("content-type") || "").includes("json")) found = await res.json();
  } catch {
    /* offline, or not served by a relay */
  }
  if (found?.exists) return showWorkspaceSignIn(slug, found.name || slug);
  // The server answered and said no: this address is empty, which is a
  // different thing from a workspace this browser happens not to know.
  if (found) return showNotFound(slug);
  showHome({ error: `No workspace called "${slug}" on this device.`, prefill: slug });
}

// An address with nothing at it. Says so plainly, and offers the two things
// worth doing next rather than dropping the visitor at the front door.
function showNotFound(slug) {
  stopStream();
  state.workspace = "";
  $("#root").replaceChildren(h("div", { class: "connect" },
    h("div", { class: "connect-card" },
      brand(),
      h("p", { class: "notfound-code" }, "404"),
      h("h1", {}, "No workspace here"),
      h("p", {}, "This server has nothing at ", h("code", {}, "/" + slug), "."),
      h("p", { class: "muted small" },
        "Check the address, or make this one. Workspace names are chosen when "
        + "they are created, and the address is a lowercase form of the name."),
      h("button", { class: "btn primary block", onclick: () => openNewWorkspace(slug) },
        `Create /${slug}`),
      h("button", { class: "btn block", type: "button", onclick: () => goHome() }, "All workspaces"))));
}

// The front door of one workspace: its own page, asking only for its password.
function showWorkspaceSignIn(slug, name, message = "") {
  stopStream();
  state.workspace = "";
  const pass = h("input", { type: "password", required: true, autocomplete: "current-password" });
  const err = h("p", { class: "error", role: "alert", hidden: !message }, message);
  const btn = h("button", { class: "btn primary block", type: "submit" }, "Open");

  const form = h("form", {
    class: "connect-card",
    onsubmit: async (e) => {
      e.preventDefault();
      state.url = `${deploymentRoot()}/${enc(slug)}`;
      state.token = pass.value;
      btn.disabled = true;
      btn.textContent = "Opening…";
      try {
        await api("GET", "/api/channels");
      } catch (ex) {
        err.textContent = ex.status === 401 ? "That password does not open this workspace." : ex.message;
        err.hidden = false;
        btn.disabled = false;
        btn.textContent = "Open";
        return;
      }
      saveWorkspace(slug, { name, url: state.url, token: state.token });
      openWorkspace(slug);
    },
  },
    brand(),
    h("h1", {}, name),
    h("p", {}, "This workspace is on this server. Enter its password to open it here."),
    field("Password", pass),
    err,
    btn,
    h("button", { class: "btn block", type: "button", onclick: () => goHome() }, "All workspaces"));

  $("#root").replaceChildren(h("div", { class: "connect" }, form));
  pass.focus();
}

function openWorkspace(name) {
  const ws = loadWorkspaces()[name];
  if (!ws) return showHome({ error: `No workspace called "${name}" on this device.`, prefill: name });
  if (!ws.token) return showWorkspaceSignIn(name, ws.name || name);
  state.workspace = name;
  state.url = ws.url;
  state.token = ws.token;
  showApp();
}

function storage(kind) {
  try { return kind === "local" ? window.localStorage : window.sessionStorage; } catch { return null; }
}

function loadSaved() {
  for (const s of [storage("local"), storage("session")]) {
    try {
      const v = JSON.parse(s?.getItem(STORE_KEY) || "null");
      if (v?.url && v?.token) return v;
    } catch { /* unreadable: ignore */ }
  }
  return null;
}

function saveCreds(remember) {
  forget();
  try { storage(remember ? "local" : "session")?.setItem(STORE_KEY, JSON.stringify({ url: state.url, token: state.token })); } catch { /* private mode */ }
}

function forget() {
  for (const s of [storage("local"), storage("session")]) {
    try { s?.removeItem(STORE_KEY); } catch { /* ignore */ }
  }
}

// --- api -------------------------------------------------------------------
class ApiError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

function normalizeUrl(raw) {
  let url = raw.trim().replace(/\/+$/, "");
  if (url && !/^https?:\/\//i.test(url)) url = "https://" + url;
  return url;
}

function unreachable() {
  const local = /^http:\/\/(localhost|127\.0\.0\.1)(:|\/|$)/.test(state.url);
  if (location.protocol === "https:" && state.url.startsWith("http://") && !local) {
    return "This console is served over HTTPS, so the browser blocks an http:// server. Put the relay behind HTTPS.";
  }
  return `Could not reach ${state.url}. Check the URL, and that the server was started with RELAY_CORS_ORIGINS=${location.origin}`;
}

const api = (method, path, body) => apiAt(state.url, method, path, body);

async function apiAt(base, method, path, body) {
  const headers = { Authorization: `Bearer ${state.token}` };
  if (body !== undefined) headers["Content-Type"] = "application/json";
  let res;
  try {
    res = await fetch(base + path, {
      method, headers, cache: "no-store", body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch {
    throw new ApiError(0, unreachable());
  }
  let data = null;
  try { data = await res.json(); } catch { /* not JSON, or an empty body */ }

  // Every relay answer is JSON. Anything else means this address is not a
  // relay: static hosting serves the console for unknown paths, or a 404 page.
  // Reading it as data puts nulls into the app and breaks it far from here.
  const isJson = (res.headers.get("content-type") || "").includes("json");
  if (!isJson || data === null) {
    throw new ApiError(res.status, `${base} answered with a page, not a relay. `
      + "Check the URL points at the relay server itself.");
  }
  if (!res.ok) {
    const detail = typeof data?.message === "string" ? data.message
      : typeof data?.detail === "string" ? data.detail
      : Array.isArray(data?.detail) ? data.detail.map((d) => d.msg).join("; ") : "";
    throw new ApiError(res.status, res.status === 401 ? "The password was rejected." : detail || `${res.status} ${res.statusText}`);
  }
  return data;
}

function handleError(err) {
  if (err?.status === 401) return signOut(err.message);
  toast(err?.message || String(err), true);
}

// --- home ------------------------------------------------------------------
// The first page: the workspaces on this device, and the one button that
// makes another.
function showHome({ error = "", prefill = "" } = {}) {
  stopStream();
  state.workspace = "";
  const err = h("p", { class: "error", role: "alert", hidden: !error }, error);
  const list = h("div", { class: "ws-list" });

  const card = h("div", { class: "connect-card" },
    brand(),
    h("h1", {}, "Workspaces"),
    h("p", { class: "muted" }, "A workspace is a relay you can open by name."),
    err,
    list,
    h("button", { class: "btn primary block", onclick: () => openNewWorkspace(prefill) }, "Create a workspace"));

  $("#root").replaceChildren(h("div", { class: "connect" }, card));
  renderWorkspaceList(list, card, list);
}

// What this device has a password for, and what the deployment says it holds.
// The two overlap: a workspace can be on the server and remembered here, on
// the server and not remembered, or remembered from a relay somewhere else.
// What the deployment said when asked for its workspaces. A relay with no
// database answers every request with the reason, so the list is where that
// shows up: nothing has to ask separately.
function troubleNotice(answer) {
  if (!answer || answer.status !== "unconfigured" && answer.status !== "database_unreachable") return null;
  const unset = answer.status === "unconfigured";
  return h("div", { class: "notice", role: "alert" },
    h("strong", {}, unset ? "This deployment has no database yet"
      : "This deployment cannot reach its database"),
    h("span", {}, unset
      ? "Set DATABASE_URL to a Postgres connection string in this project's environment variables, then redeploy."
      : "The database is configured but is not answering."),
    // Only when it says something this does not: a driver's complaint is
    // worth reading, a restatement of the sentence above is not.
    !unset && answer.message ? h("code", {}, answer.message) : false);
}

async function renderWorkspaceList(list, card, errEl) {
  const saved = loadWorkspaces();
  const draw = (onServer) => {
    const slugs = [...new Set([...Object.keys(saved), ...onServer.map((w) => w.slug)])].sort();
    if (!slugs.length) {
      fill(list, h("p", { class: "muted small" }, "None yet. Make one to begin."));
      return;
    }
    const names = new Map(onServer.map((w) => [w.slug, w.name]));
    fill(list, slugs.map((slug) => {
      const known = saved[slug];
      const here = known?.token ? known : null;        // known, but can we open it?
      const label = known?.name || names.get(slug) || slug;
      return h("div", { class: "ws-row" },
        h("button", {
          class: "ws-open",
          onclick: () => (here ? goToWorkspace(slug) : openExistingWorkspace(slug, names.get(slug) || slug)),
        },
          h("span", { class: "strong" }, label),
          h("span", { class: "muted small truncate" },
            "/" + slug, here ? "" : " · password needed on this device")),
        known ? h("button", {
          class: "btn small danger", title: `Forget ${label} on this device`,
          onclick: () => { removeWorkspace(slug); showHome(); },
        }, "Forget") : false);
    }));
  };

  draw([]);                                   // what is known here, immediately
  try {
    const res = await fetch(deploymentRoot() + "/api/workspaces", { cache: "no-store" });
    if (!(res.headers.get("content-type") || "").includes("json")) return;
    const answer = await res.json();
    if (!list.isConnected) return;
    if (Array.isArray(answer)) return draw(answer);
    const notice = troubleNotice(answer);
    if (notice && card?.isConnected) card.insertBefore(notice, errEl);
  } catch {
    /* not a relay, or offline: what is saved here is the whole answer */
  }
}

// A workspace this deployment has, that this browser has never opened.
function openExistingWorkspace(slug, name) {
  const pass = h("input", { type: "password", required: true, autocomplete: "current-password" });
  const err = h("p", { class: "error", hidden: true });
  openDialog(`Open ${name}`,
    [h("p", { class: "muted small" }, `This workspace is on this server at /${slug}. `
      + "Enter its password to open it on this device."),
     field("Password", pass), err],
    [cancel(), h("button", { class: "btn primary", type: "submit" }, "Open")],
    async (dlg) => {
      state.url = `${deploymentRoot()}/${enc(slug)}`;
      state.token = pass.value;
      try {
        await api("GET", "/api/channels");
      } catch (ex) {
        err.textContent = ex.status === 401 ? "That password does not open this workspace." : ex.message;
        err.hidden = false;
        return;
      }
      saveWorkspace(slug, { name, url: state.url, token: state.token });
      dlg.close();
      goToWorkspace(slug);
    });
  pass.focus();
}


function openNewWorkspace(prefill = "") {
  const name = h("input", {
    type: "text", required: true, value: prefill,
    placeholder: "Acme jobs", autocomplete: "off", spellcheck: "false",
  });
  const urlIn = h("input", {
    type: "text", inputmode: "url", required: true,
    autocomplete: "url", spellcheck: "false", value: derivedUrl(slugify(prefill)),
  });
  const pass = h("input", { type: "password", required: true, autocomplete: "new-password" });
  const again = h("input", { type: "password", required: true, autocomplete: "new-password" });
  const err = h("p", { class: "error", hidden: true });
  const urlHint = h("span", {});

  // The address follows the name until the address is edited by hand, after
  // which it is left alone: a typed URL should not be overwritten by typing.
  let urlTouched = false;
  urlIn.addEventListener("input", () => { urlTouched = true; });
  const syncUrl = () => {
    const slug = slugify(name.value);
    if (!urlTouched) urlIn.value = derivedUrl(slug);
    urlHint.textContent = slug ? `Opens at /${slug}` : "";
  };
  name.addEventListener("input", syncUrl);
  syncUrl();

  openDialog("Create a workspace",
    [field("Workspace name", name, "Spaces are fine; the address uses a lowercase form of it."),
     field("Relay URL", urlIn, urlHint),
     field("Password", pass, "The relay's admin password."),
     field("Confirm password", again),
     err],
    [cancel(), h("button", { class: "btn primary", type: "submit" }, "Create")],
    async (dlg) => {
      const fail = (text, focus) => { err.textContent = text; err.hidden = false; focus?.focus(); };
      const slug = slugify(name.value);
      if (!slug) return fail("Give the workspace a name with at least one letter or digit.", name);
      if (loadWorkspaces()[slug]) return fail(`A workspace at /${slug} already exists on this device.`, name);
      if (!pass.value) return fail("Set a password.", pass);
      if (pass.value !== again.value) return fail("The passwords do not match.", again);

      state.url = normalizeUrl(urlIn.value);
      state.token = pass.value;
      // The deployment is whatever the workspace address sits under.
      const root = state.url.endsWith("/" + slug) ? state.url.slice(0, -(slug.length + 1)) : state.url;
      try {
        await apiAt(root, "POST", "/api/workspaces", { name: name.value.trim(), password: pass.value });
      } catch (ex) {
        if (ex.status !== 409) return fail(ex.message, urlIn);
        // It is already there. If this password opens it, this is someone
        // adding a workspace they already have to another device.
        try {
          await api("GET", "/api/channels");
        } catch (inner) {
          return fail(inner.status === 401
            ? `A workspace at /${slug} already exists and that password does not open it.`
            : inner.message, pass);
        }
      }
      saveWorkspace(slug, { name: name.value.trim(), url: state.url, token: state.token });
      dlg.close();
      goToWorkspace(slug);
    });
  name.focus();
}

// --- sign in ---------------------------------------------------------------
function showConnect({ url = "", error = "" } = {}) {
  stopStream();
  const urlIn = h("input", { type: "text", inputmode: "url", required: true, placeholder: "https://relay.example.com", value: url, autocomplete: "url", spellcheck: "false" });
  const tokenIn = h("input", { type: "password", required: true, placeholder: "RELAY_ADMIN_TOKEN", autocomplete: "current-password" });
  const remember = h("input", { type: "checkbox", checked: true });
  const err = h("p", { class: "error", role: "alert", hidden: !error }, error);
  const btn = h("button", { class: "btn primary block", type: "submit" }, "Connect");

  const form = h("form", {
    class: "connect-card",
    onsubmit: async (e) => {
      e.preventDefault();
      state.url = normalizeUrl(urlIn.value);
      state.token = tokenIn.value.trim();
      btn.disabled = true;
      btn.textContent = "Connecting…";
      try {
        await api("GET", "/api/workers");
        saveCreds(remember.checked);
        showApp();
      } catch (ex) {
        err.textContent = ex.message;
        err.hidden = false;
        btn.disabled = false;
        btn.textContent = "Connect";
      }
    },
  },
  brand(),
  h("h1", {}, "Connect to a relay"),
  h("p", {}, "Manage workers and channels, and watch messages move between them."),
  field("Server URL", urlIn),
  field("Admin token", tokenIn),
  h("label", { class: "check" }, remember, "Remember on this device"),
  err,
  btn,
  h("details", { class: "help" },
    h("summary", {}, "Server setup"),
    h("p", {}, "The relay must be reachable over HTTPS and must allow this page's origin. Start it with:"),
    copyBlock(`RELAY_CORS_ORIGINS=${location.origin}`)));

  $("#root").replaceChildren(h("div", { class: "connect" }, form));
  (url ? tokenIn : urlIn).focus();
}

// Signing out, or being turned away, drops the password and keeps the
// workspace. Only the Forget button removes one: a password that stopped
// working is a reason to ask for it again, never to lose the address, and a
// workspace that vanishes from the list looks like one that was never made.
function signOut(message) {
  const slug = state.workspace;
  stopStream();
  forget();
  const ws = slug ? loadWorkspaces()[slug] : null;
  if (ws) saveWorkspace(slug, { ...ws, token: "" });
  state.token = "";
  state.workers = [];
  state.channels = [];
  state.pending = [];
  state.unread.clear();
  const said = typeof message === "string" ? message : "";
  if (slug && ws) {
    history.pushState({}, "", `${basePath().replace(/\/+$/, "")}/${enc(slug)}`);
    return showWorkspaceSignIn(slug, ws.name || slug, said);
  }
  history.pushState({}, "", basePath().replace(/\/+$/, "") || "/");
  showHome({ error: said });
}

// --- app shell -------------------------------------------------------------
async function showApp() {
  $("#root").replaceChildren(
    h("header", { class: "topbar" },
      h("button", { class: "brand-home", title: "All workspaces", onclick: () => goHome() }, brand()),
      state.workspace && h("span", { class: "ws-tag" },
        (loadWorkspaces()[state.workspace] || {}).name || state.workspace),
      h("span", { class: "server truncate", title: state.url }, state.url.replace(/^https?:\/\//, "")),
      h("span", { class: "spacer" }),
      h("span", { class: "pill", id: "online-pill" }),
      h("span", { class: "pill", id: "stream-pill" }),
      h("button", { class: "btn small", onclick: () => signOut() }, "Sign out")),
    h("div", { class: "shell" },
      h("nav", { class: "sidebar", id: "sidebar", "aria-label": "Workers and channels" }),
      h("main", { id: "main" })));
  renderStreamPill();
  // A first load that fails leaves nothing to show, so go back to the list
  // with the reason rather than rendering an empty console.
  try {
    await refreshAll({ rethrow: true });
  } catch (err) {
    stopStream();
    return showHome({ error: err?.message || String(err) });
  }
  startStream();
  setView();
}

async function refreshAll({ rethrow = false } = {}) {
  try {
    const [workers, channels, pending, bots] = await Promise.all([
      api("GET", "/api/workers"), api("GET", "/api/channels"),
      // Older relays have neither a waiting list nor bots; empty is the right
      // answer for both.
      api("GET", "/api/pending").catch(() => []),
      api("GET", "/api/bots").catch(() => []),
    ]);
    api("GET", "/api/muted").then((rows) => {
      state.muted = Array.isArray(rows) ? rows : [];
      renderMembers();
    }).catch(() => { state.muted = []; });
    // What a worker can be. Asked of the server rather than written out here,
    // so the console never carries a second, older copy of the rules.
    if (!state.kinds.length) loadKinds();
    state.workers = workers;
    state.channels = channels;
    state.pending = Array.isArray(pending) ? pending : [];
    state.bots = Array.isArray(bots) ? bots : [];
    state.online = new Set(workers.filter((w) => w.online).map((w) => w.worker_id));
    renderSidebar();
    renderOnlinePill();
    if (state.view.kind === "workers") renderWorkersTable();
    else if (state.view.kind === "channels") renderChannelsList();
    else if (state.channels.some((c) => c.name === state.view.name)) { renderChannelHead(); renderMembers(); }
    else if ($("#feed")) renderMain();              // the open channel was deleted
  } catch (err) {
    if (rethrow) throw err;
    handleError(err);
  }
}

let refreshTimer = 0;
function scheduleRefresh() {
  clearTimeout(refreshTimer);
  refreshTimer = setTimeout(refreshAll, 150);
}

function go(hash) {
  if (location.hash === hash) setView();
  else location.hash = hash;
}

function setView() {
  const m = location.hash.match(/^#\/channel\/(.+)$/);
  if (m) {
    const name = decodeURIComponent(m[1]);
    state.view = { kind: "channel", name };
    state.unread.delete(name);
  } else if (location.hash === "#/workers") {
    state.view = { kind: "workers" };
  } else {
    state.view = { kind: "channels" };
  }
  renderSidebar();
  renderMain();
}

const currentChannel = () => state.view.kind === "channel" ? state.channels.find((c) => c.name === state.view.name) : null;

function renderOnlinePill() {
  const el = $("#online-pill");
  if (!el) return;
  el.replaceChildren(dot(state.online.size > 0),
    h("span", {}, `${state.online.size}/${state.workers.length}`),
    h("span", { class: "online-text" }, "online"));
}

function renderStreamPill() {
  const el = $("#stream-pill");
  if (!el) return;
  const [cls, text, title] = {
    live: ["ok", "Live", "Receiving updates as they happen"],
    polling: ["ok", "Polling", "This relay has no event stream, so the console checks every few seconds"],
    connecting: ["warn", "Connecting", "Opening the live event stream"],
    down: ["bad", "Reconnecting", "The live stream dropped; retrying"],
  }[state.stream];
  el.title = title;
  el.replaceChildren(h("span", { class: "dot " + cls }), text);
}

function renderSidebar() {
  const nav = $("#sidebar");
  if (!nav) return;
  const v = state.view;
  fill(nav,
    state.pending.length ? h("button", {
      class: "nav-item waiting" + (v.kind === "workers" ? " active" : ""),
      onclick: () => go("#/workers"),
    }, `${state.pending.length} waiting to join`) : false,
    h("div", { class: "nav-title" }, "Channels",
      h("button", { class: "btn icon", title: "New channel", "aria-label": "New channel", onclick: openNewChannel }, "+")),
    h("button", { class: "nav-item" + (v.kind === "channels" ? " active" : ""), onclick: () => go("#/channels") },
      "All channels", h("span", { class: "count" }, state.channels.length)),
    state.channels.length
      ? state.channels.map((c) => {
        const unread = state.unread.get(c.name) || 0;
        const active = v.kind === "channel" && v.name === c.name;
        return h("button", { class: "nav-item" + (active ? " active" : ""), onclick: () => go("#/channel/" + enc(c.name)) },
          h("span", { class: "hash" }, "#"), h("span", { class: "truncate" }, c.name),
          unread ? h("span", { class: "badge", title: `${unread} new` }, unread > 99 ? "99+" : unread)
            : h("span", { class: "count", title: "messages retained" }, c.messages));
      })
      : h("p", { class: "nav-empty" }, "No channels yet."),
    h("div", { class: "nav-title" }, "Workers",
      h("button", { class: "btn icon", title: "Add a Telegram bot", "aria-label": "Add a Telegram bot", onclick: openNewBot }, "+")),
    h("button", { class: "nav-item" + (v.kind === "workers" ? " active" : ""), onclick: () => go("#/workers") },
      "All workers", h("span", { class: "count" }, state.workers.length)));
}

// --- channels --------------------------------------------------------------
function renderChannelsView() {
  $("#main").replaceChildren(
    h("div", { class: "view-head" },
      h("div", { class: "grow" },
        h("h1", {}, "Channels"),
        h("p", {}, "A channel is the unit of delivery. Create one, then give workers membership of it.")),
      h("button", { class: "btn primary", onclick: openNewChannel }, "New channel")),
    h("div", { class: "scroll pad", id: "channels-list" }));
  renderChannelsList();
}

function renderChannelsList() {
  const box = $("#channels-list");
  if (!box) return;
  if (!state.channels.length) {
    // First run: a worker cannot do anything until a channel exists, so this
    // is the one action worth offering.
    box.replaceChildren(h("div", { class: "empty" },
      h("strong", {}, "Start with a channel"),
      h("p", {}, "Workers post to channels and receive from them. Nothing can be sent until one exists."),
      h("button", { class: "btn primary", onclick: openNewChannel }, "Create a channel")));
    return;
  }
  box.replaceChildren(h("div", { class: "table-wrap" }, h("table", {},
    h("thead", {}, h("tr", {}, ["Channel", "Members", "Messages", ""].map((t) => h("th", {}, t)))),
    h("tbody", {}, state.channels.map((c) => {
      const online = c.members.filter((m) => state.online.has(m.worker_id)).length;
      return h("tr", {},
        h("td", {}, h("div", {},
          h("div", { class: "strong" }, h("span", { class: "hash" }, "#"), c.name),
          c.description && h("div", { class: "muted small" }, c.description))),
        h("td", {}, c.members.length
          ? h("div", { class: "chips" }, c.members.map((m) => h("span", { class: "chip", title: m.worker_id },
            dot(state.online.has(m.worker_id)), m.name || m.worker_id)))
          : h("span", { class: "muted" }, "none")),
        h("td", { class: "muted nowrap" }, `${c.messages} retained`,
          c.members.length ? h("div", { class: "small" }, `${online}/${c.members.length} online`) : false),
        h("td", { class: "actions" },
          h("button", { class: "btn small", onclick: () => go("#/channel/" + enc(c.name)) }, "Open")));
    })))));
}

function renderMain() {
  if (state.view.kind === "workers") renderWorkersView();
  else if (state.view.kind === "channels") renderChannelsView();
  else renderChannelView(state.view.name);
}

// Two bots in one chat AND in one channel is two copies of every message in
// that channel. Sharing a chat is allowed and may be meant - alerts arriving
// under a second name - so what is worth saying is the doubling, not the
// sharing: only where their channels overlap, naming those channels, and only
// until it is waved away.
const HUSH_KEY = "relay.console.hushed";

function hushed() {
  try { return new Set(JSON.parse(storage("local")?.getItem(HUSH_KEY) || "[]")); }
  catch { return new Set(); }
}

function hush(key) {
  const keys = hushed();
  keys.add(key);
  try { storage("local")?.setItem(HUSH_KEY, JSON.stringify([...keys])); } catch { /* private mode */ }
}

function doubledChats() {
  const byChat = new Map();
  for (const b of state.bots) {
    const chat = String(b.chat_id || "");
    if (!byChat.has(chat)) byChat.set(chat, []);
    byChat.get(chat).push(b);
  }
  const found = [];
  for (const [chat, bots] of byChat) {
    if (bots.length < 2) continue;
    // Only the channels more than one of them is in: elsewhere each bot is
    // the only one sending, and nothing arrives twice.
    const times = new Map();
    for (const b of bots) for (const c of b.channels || []) times.set(c, (times.get(c) || 0) + 1);
    const both = [...times.entries()].filter(([, n]) => n > 1).map(([c]) => c);
    if (both.length) found.push({ chat, names: bots.map((b) => b.name).sort(), channels: both.sort() });
  }
  return found;
}

// "a and b", "a, b and c".
function listed(words) {
  return words.length < 3 ? words.join(" and ")
    : `${words.slice(0, -1).join(", ")} and ${words[words.length - 1]}`;
}

function sharedChats() {
  const quiet = hushed();
  const found = doubledChats()
    // Keyed by who and where: waving this away does not hide a different pair,
    // or the same pair once it reaches another channel.
    .map((d) => ({ ...d, key: `${d.chat}:${d.names.join(",")}:${d.channels.join(",")}` }))
    .filter((d) => !quiet.has(d.key));
  if (!found.length) return null;
  return h("div", { class: "notice" },
    h("div", { class: "notice-head" },
      h("strong", { class: "grow" }, "The same message arrives more than once"),
      h("button", {
        class: "btn icon hush", title: "Hide this", "aria-label": "Hide this",
        onclick: () => { found.forEach((d) => hush(d.key)); renderWorkersTable(); },
      }, "\u00d7")),
    found.map((d) => h("div", {},
      `${listed(d.names)} ${d.names.length > 2 ? "all" : "both"} send to chat ${d.chat}, `
      + `and ${d.names.length > 2 ? "all" : "both"} are in `
      + `${listed(d.channels.map((c) => "#" + c))}. `
      + `Every message there arrives ${d.names.length} times, once under each name.`)),
    h("div", {}, "If that is what you want, hide this. If not, take all but one of "
      + "them out of those channels - a bot can be in as many channels as you like."));
}

// --- workers ---------------------------------------------------------------
function renderWorkersView() {
  $("#main").replaceChildren(
    h("div", { class: "view-head" },
      h("div", { class: "grow" },
        h("h1", {}, "Workers"),
        h("p", {}, "Each worker signs in with its own token and can only use the channels it belongs to.")),
      h("button", { class: "btn primary", onclick: openNewBot }, "+ Telegram bot")),
    h("div", { class: "scroll pad", id: "workers-table" }));
  renderWorkersTable();
}

function renderWorkersTable() {
  const box = $("#workers-table");
  if (!box) return;
  const waiting = renderPending();
  if (!state.workers.length && !state.bots.length) {
    box.replaceChildren(waiting || empty("Nothing here yet",
      "Add a Telegram bot to be sent alerts, or point a worker at this workspace "
      + "and approve it when it asks to join."));
    return;
  }
  box.replaceChildren(waiting || "", sharedChats() || "", h("div", { class: "table-wrap" }, h("table", {},
    h("thead", {}, h("tr", {}, ["Worker", "Channels", "Last seen", ""].map((t) => h("th", {}, t)))),
    h("tbody", {},
      // Bots first: nothing about them changes minute to minute, and they are
      // the thing a person here adds by hand.
      state.bots.map((b) => h("tr", {},
        h("td", {}, h("div", { class: "who" }, h("span", { class: "bot-dot" }),
          h("div", {}, h("div", { class: "mono strong" }, b.name),
            h("div", { class: "muted small" }, "Telegram"
              + (b.label ? " \u00b7 @" + b.label : "") + " \u00b7 chat " + b.chat_id)))),
        h("td", {}, (b.channels || []).length
          ? h("div", { class: "chips" }, b.channels.map((c) => h("a", { class: "chip", href: "#/channel/" + enc(c) }, "#" + c)))
          : h("span", { class: "muted" }, "none")),
        h("td", { class: "muted nowrap" }, "sent to by the server"),
        h("td", { class: "actions" },
          h("button", { class: "btn small danger", onclick: () => removeBot(b.name) }, "Remove")))),
      state.workers.map((w) => {
      const online = state.online.has(w.worker_id);
      // The name is what this worker is called; the id is what it is. Both are
      // shown, because the name is what you read and the id is what the
      // server and the worker itself use.
      return h("tr", {},
        h("td", {}, h("div", { class: "who" }, dot(online),
          h("div", {},
            h("div", { class: "strong truncate" }, w.name || w.worker_id),
            h("div", { class: "muted small mono truncate", title: w.worker_id }, w.worker_id),
            w.label && h("div", { class: "muted small" }, w.label),
            w.legacy && h("div", { class: "muted small" }, "signs in with its old token")))),
        h("td", {}, w.channels.length
          ? h("div", { class: "chips" }, w.channels.map((c) => h("a", { class: "chip", href: "#/channel/" + enc(c) }, "#" + c)))
          : h("span", { class: "muted" }, "none")),
        h("td", { class: "muted nowrap" }, online ? "online now" : ago(w.last_seen)),
        h("td", { class: "actions" },
          h("button", {
            class: "btn small" + (w.kind ? " on" : ""),
            title: w.kind
              ? "What this worker is. Everything that follows from it - repeats, what a chat "
                + "here is told, who it hands work to - is set from this."
              : "Say what this worker is, and every rule that follows from it is set at once.",
            onclick: () => openKind(w.worker_id, w.name || w.worker_id, w.kind || ""),
          }, kindLabel(w.kind) || "Type"),
          h("button", { class: "btn small", onclick: () => renameWorker(w.worker_id, w.name || "") }, "Rename"),
          h("button", { class: "btn small", onclick: () => reissueId(w.worker_id, w.name || w.worker_id) }, "New id"),
          h("button", { class: "btn small danger", onclick: () => removeWorker(w.worker_id, w.name || w.worker_id) }, "Remove")));
    })))));
}

// Workers that turned up on their own and are waiting for a person. A request
// brings a name and nothing else; saying yes is what creates the worker and
// gives it the id it will use from then on.
function renderPending() {
  if (!state.pending.length) return null;
  return h("div", { class: "pending" },
    h("div", { class: "pending-head" },
      h("strong", {}, state.pending.length === 1 ? "A worker is asking to join"
        : `${state.pending.length} workers are asking to join`),
      h("span", { class: "muted small" },
        "Approve only what you recognise. A name proves nothing on its own, so compare the code "
        + "below with the one the worker printed when it asked.")),
    state.pending.map((p) => h("div", { class: "pending-row" },
      h("div", { class: "grow" },
        h("div", { class: "strong truncate" }, p.name),
        h("div", { class: "muted small" },
          p.label ? p.label + " · " : "", "fingerprint ", h("code", {}, p.fingerprint),
          " · asked ", ago(p.requested_at))),
      h("button", { class: "btn small primary", onclick: () => approveWorker(p.ref, p.name) }, "Approve"),
      h("button", { class: "btn small danger", onclick: () => rejectWorker(p.ref, p.name) }, "Reject"))));
}

async function approveWorker(ref, name) {
  try {
    const res = await api("POST", "/api/pending/" + enc(ref));
    await refreshAll();
    showId(res.name, res.worker_id, "registered");
  } catch (err) { handleError(err); }
}

async function rejectWorker(ref, name) {
  if (!confirm(`Refuse ${name}?\n\nIts request is discarded and it is given no id. `
    + "It can ask again.")) return;
  try {
    await api("DELETE", "/api/pending/" + enc(ref));
    await refreshAll();
  } catch (err) { handleError(err); }
}

// A bot is somewhere the server sends to, not something that connects. It is
// registered here with the workers because that is what it is: a recipient the
// workspace knows, added to whichever channels should reach it.
function openNewBot() {
  const name = h("input", { type: "text", required: true, pattern: NAME_PATTERN, placeholder: "my-phone", autocomplete: "off", spellcheck: "false" });
  const chat = h("input", { type: "text", required: true, placeholder: "8401438560", autocomplete: "off", spellcheck: "false" });
  const token = h("input", { type: "password", required: true, placeholder: "123456:AA...", autocomplete: "off" });
  const err = h("p", { class: "error", hidden: true });
  const create = h("button", { class: "btn primary", type: "submit" }, "Create");

  openDialog("Add a Telegram bot",
    [h("p", { class: "muted small" },
      "A welcome message is sent to prove the ID and token work. The bot is only "
      + "created if it arrives."),
     field("Name", name, "What to call it here."),
     field("Bot ID", chat, "The chat the message goes to."),
     field("Bot token", token, "From @BotFather."),
     err],
    [cancel(), create],
    async (dlg) => {
      err.hidden = true;
      create.disabled = true;
      create.textContent = "Sending a test\u2026";
      try {
        const made = await api("POST", "/api/bots", {
          name: name.value.trim(), chat_id: chat.value.trim(), token: token.value.trim(),
        });
        dlg.close();
        toast(`${made.name} is connected. Add it to a channel to start receiving.`);
        await refreshAll();
        go("#/workers");
      } catch (ex) {
        if (ex.status === 401) return handleError(ex);
        err.textContent = ex.status === 400
          ? "Invalid ID and token: Telegram would not deliver a message with them."
          : ex.message;
        err.hidden = false;
      } finally {
        create.disabled = false;
        create.textContent = "Create";
      }
    });
  name.focus();
}

async function removeBot(name) {
  if (!confirm(`Remove ${name}?\n\nIt stops receiving from every channel it is in.`)) return;
  try {
    await api("DELETE", "/api/bots/" + enc(name));
    toast(`Removed ${name}`);
    await refreshAll();
  } catch (err) { handleError(err); }
}

async function addBotMember(channel, bot, fromStart) {
  try {
    await api("PUT", `/api/channels/${enc(channel)}/bots/${enc(bot)}`, { from_start: fromStart });
    await refreshAll();
    renderMembers();
  } catch (err) { handleError(err); }
}

async function removeBotMember(channel, bot) {
  try {
    await api("DELETE", `/api/channels/${enc(channel)}/bots/${enc(bot)}`);
    await refreshAll();
    renderMembers();
  } catch (err) { handleError(err); }
}

function openNewWorker() {
  const name = h("input", { type: "text", required: true, maxLength: "64", placeholder: "Office PC", autocomplete: "off" });
  const label = h("input", { type: "text", placeholder: "the scraper on the 2nd floor" });
  const err = h("p", { class: "error", hidden: true });
  openDialog("New worker",
    [field("Name", name, "What you want to call it. Up to 64 characters, and it need not be unique."),
     field("Label", label, "Optional note for yourself."), err],
    [cancel(), h("button", { class: "btn primary", type: "submit" }, "Create")],
    async (dlg) => {
      try {
        const res = await api("POST", "/api/workers", { name: name.value.trim(), label: label.value.trim() });
        dlg.close();
        showId(res.name, res.worker_id, "registered");
        refreshAll();
      } catch (ex) {
        if (ex.status === 401) return handleError(ex);
        err.textContent = ex.message;
        err.hidden = false;
      }
    });
  name.focus();
}

// The id is the whole of a worker's identity: it says which worker this is and
// it is what lets it speak. So it is shown as something to be kept, not as a
// label to be read out.
function showId(name, workerId, how) {
  openDialog(how === "reissued" ? `New id for ${name}` : `${name} is registered`, [
    h("p", {}, "This is the id the server gave it. Treat it as a password: anything "
      + "holding it is this worker. A worker that asked to join collects it by itself; "
      + "copy it only if you are setting one up by hand."),
    copyBlock(workerId),
    how === "reissued"
      && h("p", { class: "muted small" }, "The old id has stopped working. The worker keeps its "
        + "name, its channels and its place in each of them."),
    h("h3", {}, "How a worker uses it"),
    copyBlock(`Authorization: Bearer ${workerId}`),
  ], [h("button", { class: "btn primary", type: "submit" }, "Done")]);
}

// Not under the workspace, so it is read without its password. The trailing
// slash matters: at a deployment root basePath() is "/", and "/" + "/api/..."
// is "//api/...", which a browser reads as a host rather than a path and sends
// the request to a machine that does not exist.
async function loadKinds() {
  try {
    const root = basePath().replace(/\/+$/, "");
    const res = await fetch(root + "/api/kinds", { cache: "no-store" });
    const rows = res.ok ? await res.json() : [];
    state.kinds = Array.isArray(rows) ? rows : [];
  } catch { state.kinds = []; }
  return state.kinds;
}

function kindLabel(kind) {
  return (state.kinds.find((k) => k.kind === kind) || {}).label || "";
}

// What a worker is, and what follows from it. Said once here instead of six
// switches set one at a time, each of which is quiet when it is wrong.
async function openKind(workerId, name, current) {
  if (!state.kinds.length) await loadKinds();
  if (!state.kinds.length) {
    return openDialog("Types could not be loaded", [
      h("p", {}, "The server did not answer with the list of what a worker can be. "
        + "It may be an older deployment, or still restarting - try again in a moment."),
    ], [h("button", { class: "btn primary", type: "submit" }, "Close")]);
  }
  const pick = h("select", { "aria-label": "What this worker is" },
    h("option", { value: "", ...(current ? {} : { selected: true }) }, "No type"),
    state.kinds.map((k) => h("option", { value: k.kind, ...(k.kind === current ? { selected: true } : {}) },
      k.label)));
  const note = h("p", { class: "hint" });
  const err = h("p", { class: "error", hidden: true });

  const draw = () => {
    const k = state.kinds.find((x) => x.kind === pick.value);
    if (!k) {
      note.textContent = "Nothing is set from this, and nothing already set is undone. "
        + "Every rule about this worker stays where you put it.";
      return;
    }
    const said = [k.about,
      k.repeats ? "May post a job a channel already has."
        : "A job a channel already has is refused.",
      k.chats_hear ? "A Telegram chat in its channels is told what it publishes."
        : "A Telegram chat in its channels is not told what it publishes.",
      (k.sends_to || []).length
        ? `In a channel it shares with one, it reaches only: ${k.sends_to.join(", ")}.`
        : "Reaches every member of its channels.",
      k.takes_turns ? "Takes a turn where a channel hands each message to one taker." : ""]
      .filter(Boolean);
    note.textContent = said.join(" ");
  };
  pick.addEventListener("change", draw);
  draw();

  openDialog(`What is ${name}?`, [
    field("Type", pick), note,
    h("p", { class: "muted small" },
      "Saying this sets every rule that follows from it, here and in each channel this "
      + "worker is in - and sets them again each time, so it is also how a channel is put "
      + "back in order after something was changed by hand."),
    err,
  ], [cancel(), h("button", { class: "btn primary", type: "submit" }, "Save")],
    async (dlg) => {
      try {
        await api("POST", `/api/workers/${enc(workerId)}/kind`, { kind: pick.value || null });
        dlg.close();
        toast(pick.value ? `${name} is a ${kindLabel(pick.value).toLowerCase()}`
          : `${name} has no type`);
        await refreshAll();
      } catch (ex) {
        if (ex.status === 401) return handleError(ex);
        err.textContent = ex.message;
        err.hidden = false;
      }
    });
}

async function setRepeats(workerId, name, allowed) {
  if (allowed && !confirm(`Let ${name} post a job this channel already has?\n\n`
    + "Normally two workers watching the same board post one job between them. Allow this "
    + "for a worker whose point is what it says about a job - a decision, a reason - because "
    + "its second posting is the judgement, not the job again.")) return;
  try {
    await api("POST", `/api/workers/${enc(workerId)}/repeats`, { allowed });
    toast(allowed ? `${name} may now repeat a job` : `${name} will not repeat a job`);
    refreshAll();
  } catch (err) { handleError(err); }
}

async function renameWorker(workerId, current) {
  const name = prompt("What should this worker be called?", current);
  if (name === null || !name.trim()) return;
  try {
    const res = await api("POST", `/api/workers/${enc(workerId)}/name`, { name: name.trim() });
    toast(`Now called ${res.name}`);
    refreshAll();
  } catch (err) { handleError(err); }
}

async function reissueId(workerId, name) {
  if (!confirm(`Issue a new id for ${name}?\n\nThe current id stops working immediately, and the `
    + "worker cannot reach the server until it is given the new one. It keeps its name and its "
    + "channels.")) return;
  try {
    const res = await api("POST", `/api/workers/${enc(workerId)}/id`);
    await refreshAll();
    showId(res.name, res.worker_id, "reissued");
  } catch (err) { handleError(err); }
}

async function removeWorker(workerId, name) {
  if (!confirm(`Remove worker ${name}?\n\nIts id stops working, it is disconnected, and it leaves every channel.`)) return;
  try {
    await api("DELETE", `/api/workers/${enc(workerId)}`);
    toast(`Removed ${name}`);
    refreshAll();
  } catch (err) { handleError(err); }
}

// --- channels --------------------------------------------------------------
function openNewChannel() {
  const name = h("input", { type: "text", required: true, pattern: NAME_PATTERN, placeholder: "jobs", autocomplete: "off", spellcheck: "false" });
  const desc = h("input", { type: "text", placeholder: "What gets posted here" });
  const err = h("p", { class: "error", hidden: true });
  openDialog("New channel",
    [field("Name", name, "Letters, digits, _ . - (up to 64)."), field("Description", desc), err],
    [cancel(), h("button", { class: "btn primary", type: "submit" }, "Create")],
    async (dlg) => {
      try {
        const res = await api("POST", "/api/channels", { name: name.value.trim(), description: desc.value.trim() });
        dlg.close();
        await refreshAll();
        go("#/channel/" + enc(res.name));
      } catch (ex) {
        if (ex.status === 401) return handleError(ex);
        err.textContent = ex.message;
        err.hidden = false;
      }
    });
  name.focus();
}

async function renderChannelView(name) {
  const main = $("#main");
  if (!state.channels.some((c) => c.name === name)) {
    main.replaceChildren(empty("Channel not found", `There is no channel named #${name}. It may have been deleted.`));
    return;
  }
  main.replaceChildren(
    h("div", { class: "view-head", id: "channel-head" }),
    h("div", { class: "channel-body" },
      h("section", { class: "feed-col", "aria-label": "Messages" },
        h("div", { class: "feed", id: "feed", "aria-live": "polite" }, h("p", { class: "muted center" }, "Loading messages…")),
        composer(name)),
      h("aside", { class: "members", id: "members" })));
  renderChannelHead();
  renderMembers();

  state.feed = { channel: name, messages: [], hasOlder: false };
  state.delivery = [];
  loadDelivery(name);
  loadHooks(name).then(() => renderMembers());
  loadRoutes(name).then(() => renderMembers());
  try {
    const page = await api("GET", `/api/channels/${enc(name)}/messages?limit=${PAGE}`);
    if (state.feed.channel !== name) return;             // navigated away meanwhile
    mergeMessages(page);
    state.feed.hasOlder = page.length === PAGE;
    renderFeed(true);
  } catch (err) {
    handleError(err);
    $("#feed")?.replaceChildren(empty("Could not load messages", err.message));
  }
}

function renderChannelHead() {
  const el = $("#channel-head");
  const ch = currentChannel();
  if (!el || !ch) return;
  const online = ch.members.filter((m) => state.online.has(m.worker_id)).length;
  el.replaceChildren(
    h("div", { class: "grow" },
      h("h1", {}, h("span", { class: "hash" }, "#"), ch.name),
      h("p", {}, ch.description || "No description", ` · ${ch.members.length} member${ch.members.length === 1 ? "" : "s"}, ${online} online`)),
    h("label", { class: "check inline",
                 title: "Off, a body reaches workers exactly as its publisher wrote it. On, the "
                      + "server also reads it into parts - title, client, work history, screening "
                      + "questions - so every worker gets the same answer instead of parsing it "
                      + "itself. For a channel of job postings; leave it off for one carrying "
                      + "replies or anything else." },
      h("input", {
        type: "checkbox", ...(ch.reads_jobs ? { checked: true } : {}),
        onchange: (e) => setReadsJobs(ch.name, e.target.checked),
      }),
      h("span", { class: "muted small" }, "Read as job postings")),
    h("label", { class: "check inline",
                 title: "For a channel where work is passed along. On, a worker is handed what "
                      + "others said about the same job alongside the message - so the one that "
                      + "acts last still has what the one before it found, even though routing "
                      + "means it never saw that message." },
      h("input", {
        type: "checkbox", ...(ch.carries_thread ? { checked: true } : {}),
        onchange: (e) => setCarriesThread(ch.name, e.target.checked),
      }),
      h("span", { class: "muted small" }, "Carry the thread")),
    h("label", { class: "check inline",
                 title: "On, each message goes to one taker instead of to every member. Takers "
                      + "are the members with a turn (set in a member's settings): the first in "
                      + "line that is idle takes up to 10, and the next takes what is left. "
                      + "Everyone else still hears everything. With a LinkedIn handler in the "
                      + "channel, it starts at the first lead nobody has fetched, oldest first." },
      h("input", {
        type: "checkbox", ...(ch.queue ? { checked: true } : {}),
        onchange: (e) => setQueue(ch.name, e.target.checked),
      }),
      h("span", { class: "muted small" }, "One taker per message")),
    h("button", { class: "btn danger", onclick: () => removeChannel(ch.name) }, "Delete channel"));
}

function renderMembers() {
  const el = $("#members");
  const ch = currentChannel();
  if (!el || !ch) return;
  const inAlready = new Set(ch.members.map((m) => m.worker_id));
  const others = state.workers.filter((w) => !inAlready.has(w.worker_id));
  const inChannel = state.bots.filter((b) => (b.channels || []).includes(ch.name));
  const freeBots = state.bots.filter((b) => !(b.channels || []).includes(ch.name));

  // Rebuilding this while it is being used throws away a chosen worker and a
  // ticked box, so when nothing about it has changed only the list is redrawn.
  const shape = `${ch.name}|${others.map((w) => w.worker_id).join(",")}`
    + `|${state.bots.map((b) => b.name + ":" + (b.channels || []).join("+")).join(",")}`
    + `|${inChannel.map((b) => ((b.deaf_to || {})[ch.name] || []).join("+")).join(",")}`
    + `|${state.muted.map((m) => m.key).join(",")}`
    + `|${(state.hooks[ch.name] || []).map((t) => t.name + ":" + t.fires + ":" + t.last_status).join(",")}`
    + `|${JSON.stringify(state.routes[ch.name] || {})}`;
  if (el.dataset.shape === shape) return renderMemberList();
  el.dataset.shape = shape;
  const select = h("select", { "aria-label": "Worker to add" },
    others.map((w) => h("option", { value: w.worker_id }, w.name || w.worker_id)));
  const history = h("input", { type: "checkbox" });

  fill(el,
    h("div", { class: "panel-top" },
      h("button", {
        class: "btn small", title: `Settings for #${ch.name}`,
        onclick: () => openChannelSettings(ch.name),
      }, "\u2699 Settings"),
      handlerChannel(ch)
        ? h("button", {
          class: "btn small", title: "Show the lead fetched most recently, by a handler or by hand",
          onclick: focusLastFetched,
        }, "Last fetched")
        : false),
    h("h2", {}, "Members"),
    h("div", { id: "member-list" }),

    // A bot in a channel is a member of it, so it is listed as one.
    inChannel.length ? h("h2", {}, "Telegram bots") : false,
    inChannel.length
      ? h("div", { id: "bot-list" }, inChannel.map((b) => h("div", { class: "member" },
        h("span", { class: "bot-dot", title: "The server sends to this chat" }),
        h("div", { class: "grow" },
          h("div", { class: "strong truncate" }, b.name),
          h("div", { class: "muted small truncate" }, "chat " + b.chat_id)),
        waitingFor(b.name)
          ? h("button", {
            class: "behind",
            title: `${waitingFor(b.name)} waiting. Click to skip them and start from now.`,
            onclick: () => skipBacklog(ch.name, b.name, waitingFor(b.name), true),
          }, waitingFor(b.name))
          : false,
        h("button", {
          class: "btn icon", title: `Remove ${b.name} from this channel`,
          "aria-label": `Remove ${b.name} from this channel`,
          onclick: () => removeBotMember(ch.name, b.name),
        }, "\u00d7"))).concat(hearsRow(ch, inChannel)))
      : false,
    freeBots.length ? h("h2", {}, "Add a bot") : false,
    freeBots.length
      ? h("div", { class: "stack" }, freeBots.map((b) => h("button", {
        class: "btn small", onclick: () => addBotMember(ch.name, b.name, false),
      }, `Add ${b.name}`)))
      : false,

    // A job silenced before it arrives. Pasting its link here is the whole
    // action: it is never stored, so nothing is alerted and nothing has to be
    // deleted afterwards.
    h("h2", {}, "Muted jobs"),
    triggerSection(ch),
    mutedSection(),

    h("h2", {}, "Add member"),
    others.length
      ? h("form", { class: "stack", onsubmit: (e) => { e.preventDefault(); addMember(ch.name, select.value, history.checked); } },
        select,
        // A new member starts from now. This is the one way to ask for what it
        // missed, so it says how much that is: "retained history" is easy to
        // tick without realising it means four hundred old messages.
        h("label", { class: "check small" }, history,
          ch.messages ? `Also send the ${ch.messages} already here` : "Also send what is already here"),
        h("button", { class: "btn", type: "submit" }, "Add to channel"))
      : h("p", { class: "muted small" }, state.workers.length
        ? "Every worker is already a member."
        : h("a", { href: "#/workers" }, "Point a worker at this workspace, or add a bot.")));
  renderMemberList();
}

// How far behind each member is. Without it, a worker that never joined and a
// worker that is merely asleep look identical from here: both silent, both
// apparently fine, and only one of them will ever receive anything.
async function loadDelivery(channel) {
  try {
    const rows = await api("GET", `/api/channels/${enc(channel)}/delivery`);
    if (state.feed.channel !== channel) return;          // navigated away meanwhile
    state.delivery = Array.isArray(rows) ? rows : [];
  } catch {
    state.delivery = [];             // an older relay cannot say; claim nothing
  }
  renderMemberList();
}

// A backlog is kept so a worker that was away misses nothing. For one that
// was away long enough, that is a stack of stale news it will read in order
// before reaching anything current, which is rarely what anyone wants.
async function skipBacklog(channel, name, waiting, isBot) {
  if (!confirm(`Skip ${waiting} message${waiting === 1 ? "" : "s"} waiting for ${name}?\n\n`
    + "They stay in the channel and stay visible here. "
    + `${name} will not receive them, and starts from what is posted next.`)) return;
  try {
    const done = await api("POST",
      `/api/channels/${enc(channel)}/skip/${enc(name)}${isBot ? "?bot=true" : ""}`);
    toast(`Skipped ${done.skipped} for ${name}`);
    await loadDelivery(channel);
  } catch (err) { handleError(err); }
}

// Sending the last message again, to answer "did that actually arrive".
// Nothing is republished: the member's place is put back, so the relay sends
// it what it already had. Everyone else is untouched.
async function resendLast(channel, name, isBot) {
  if (!confirm(`Send ${name} the last message in #${channel} again?`)) return;
  try {
    const done = await api("POST",
      `/api/channels/${enc(channel)}/resend/${enc(name)}${isBot ? "?bot=true" : ""}`);
    toast(done.resending ? `Resending 1 to ${name}` : "Nothing to send again");
    await loadDelivery(channel);
  } catch (err) { handleError(err); }
}

// Matched on the id, which is what a member is addressed by. A bot's id is its
// name, so the same lookup serves both.
function waitingFor(id) {
  const row = state.delivery.find((r) => r.worker_id === id);
  return row ? Number(row.waiting) || 0 : null;
}

// A worker's id says nothing to a person, so wherever one turns up in something
// written for people - a message's sender, a dialog - it is shown by name.
function workerName(id) {
  if (!id || id === "@server") return id;
  const found = state.workers.find((w) => w.worker_id === id);
  return found ? (found.name || id) : id;
}

function mutedSection() {
  const url = h("input", {
    type: "text", required: true, placeholder: "https://www.upwork.com/jobs/~01…",
    autocomplete: "off", spellcheck: "false",
  });
  const err = h("p", { class: "error", hidden: true });
  const add = h("button", { class: "btn", type: "submit" }, "Mute");

  return h("div", {},
    state.muted.length
      ? h("ul", { class: "member-list" }, state.muted.map((m) => h("li", {},
        h("span", { class: "muted small truncate", title: m.url || m.key }, m.url || m.key),
        h("button", {
          class: "btn icon", title: `Stop muting ${m.key}`, "aria-label": `Stop muting ${m.key}`,
          onclick: () => unmute(m.key),
        }, "\u00d7"))))
      : h("p", { class: "muted small" }, "None. Paste a job link to silence it before it arrives."),
    h("form", {
      class: "stack", onsubmit: async (e) => {
        e.preventDefault();
        err.hidden = true;
        add.disabled = true;
        try {
          const done = await api("POST", "/api/muted", { url: url.value.trim() });
          url.value = "";
          toast(`Muted ${done.key}`);
          state.muted = await api("GET", "/api/muted");
          renderMembers();
        } catch (ex) {
          if (ex.status === 401) return handleError(ex);
          err.textContent = ex.message;
          err.hidden = false;
        } finally {
          add.disabled = false;
        }
      },
    }, url, err, add));
}

async function unmute(key) {
  try {
    await api("DELETE", "/api/muted/" + enc(key));
    state.muted = await api("GET", "/api/muted");
    renderMembers();
  } catch (err) { handleError(err); }
}

// Which publishers each chat hears. Only worth asking about where there is
// more than one, because with one member the answer is the channel itself.
function hearsRow(ch, bots) {
  if (ch.members.length < 2 || !bots.length) return [];
  return bots.map((b) => h("div", { class: "hears" },
    h("span", { class: "muted small" }, `${b.name} hears`),
    h("div", { class: "chips" }, ch.members.map((m) => {
      const deaf = ((b.deaf_to || {})[ch.name] || []).includes(m.worker_id);
      return h("button", {
        class: "chip toggle" + (deaf ? " off" : ""),
        title: deaf
          ? `${m.name} is passed over for ${b.name}. Click to send it again.`
          : `Click to stop sending ${m.name}'s items to ${b.name}.`,
        onclick: () => setHears(ch.name, b.name, m.worker_id, deaf),
      }, m.name || m.worker_id);
    }))));
}

async function setHears(channel, bot, workerId, hears) {
  try {
    await api(hears ? "PUT" : "DELETE",
      `/api/channels/${enc(channel)}/bots/${enc(bot)}/hears/${enc(workerId)}`);
    await refreshAll();
    renderMembers();
  } catch (err) { handleError(err); }
}

// --- triggers -------------------------------------------------------------
// Somewhere to call when this channel gets something, for a worker that cannot
// hold a request open. It says there is work, not what the work is.
function triggerSection(ch) {
  const rows = state.hooks[ch.name] || [];
  const url = h("input", { type: "url", required: true, placeholder: "https://api.example.com/fire",
                           autocomplete: "off", spellcheck: "false" });
  const name = h("input", { type: "text", required: true, pattern: NAME_PATTERN,
                            placeholder: "claude", autocomplete: "off" });
  const headers = h("input", { type: "text", placeholder: '{"x-api-key": "sk-…"}',
                               autocomplete: "off", spellcheck: "false" });
  const payload = h("input", { type: "text", placeholder: '{"trigger_id": "trig_…"}  (optional)',
                               autocomplete: "off", spellcheck: "false" });
  const err = h("p", { class: "error", hidden: true });
  const add = h("button", { class: "btn", type: "submit" }, "Add trigger");

  return h("div", {},
    h("h2", {}, "Triggers"),
    h("p", { class: "muted small" },
      "Called when something arrives here, for anything that cannot wait on a request. "
      + "A burst is one call: it says there is work, and whatever it wakes collects the work "
      + "from this channel with its own id."),
    rows.length
      ? h("ul", { class: "member-list" }, rows.map((t) => h("li", {},
        dot(t.last_status >= 200 && t.last_status < 300),
        h("div", { class: "grow" },
          h("div", { class: "strong truncate" }, t.name),
          h("div", { class: "muted small truncate", title: t.url },
            t.method + " " + t.url + (t.has_headers ? " · with headers" : ""))),
        h("span", { class: "muted small nowrap" },
          t.last_at ? `${t.fires} fired · ${t.last_status || "no answer"}` : "not fired yet"),
        h("button", { class: "btn small", title: "Call it now, without marking anything as seen",
                      onclick: () => testTrigger(ch.name, t.name) }, "Test"),
        h("button", { class: "btn icon", title: `Remove ${t.name}`, "aria-label": `Remove ${t.name}`,
                      onclick: () => removeTrigger(ch.name, t.name) }, "\u00d7"))))
      : h("p", { class: "muted small" }, "None. Nothing is called when this channel gets something."),
    rows.some((t) => t.last_error)
      ? h("p", { class: "error" }, rows.filter((t) => t.last_error)
        .map((t) => `${t.name}: ${t.last_error}`).join(" · "))
      : false,
    h("form", {
      class: "stack", onsubmit: async (e) => {
        e.preventDefault();
        err.hidden = true;
        add.disabled = true;
        try {
          const sending = { name: name.value.trim(), url: url.value.trim() };
          if (headers.value.trim()) sending.headers = JSON.parse(headers.value);
          if (payload.value.trim()) sending.body = JSON.parse(payload.value);
          await api("POST", `/api/channels/${enc(ch.name)}/hooks`, sending);
          url.value = name.value = headers.value = payload.value = "";
          await loadHooks(ch.name);
          renderMembers();
        } catch (ex) {
          if (ex.status === 401) return handleError(ex);
          err.textContent = ex instanceof SyntaxError
            ? "Headers and body must be JSON objects." : ex.message;
          err.hidden = false;
        } finally {
          add.disabled = false;
        }
      },
    }, name, url, headers, payload, err, add));
}

async function loadHooks(channel) {
  try {
    state.hooks[channel] = await api("GET", `/api/channels/${enc(channel)}/hooks`);
  } catch { state.hooks[channel] = []; }
}

async function testTrigger(channel, trigger) {
  try {
    const said = await api("POST", `/api/channels/${enc(channel)}/hooks/${enc(trigger)}/test`);
    toast(said.ok ? `${trigger} answered ${said.status}`
      : `${trigger} did not answer: ${said.error || said.status}`, !said.ok);
    await loadHooks(channel);
    renderMembers();
  } catch (err) { handleError(err); }
}

async function removeTrigger(channel, trigger) {
  if (!confirm(`Remove trigger ${trigger}?\n\nNothing will be called when #${channel} gets `
    + "something. The channel itself is unchanged.")) return;
  try {
    await api("DELETE", `/api/channels/${enc(channel)}/hooks/${enc(trigger)}`);
    await loadHooks(channel);
    renderMembers();
  } catch (err) { handleError(err); }
}

async function setRoute(channel, sender, recipient, on) {
  await api(on ? "PUT" : "DELETE",
    `/api/channels/${enc(channel)}/routes/${enc(sender)}/${enc(recipient)}`);
}

// Who this worker reaches in this channel. A channel is normally a room, and
// stays one until a name is clicked here: the first click is not "also send
// to" but "send to these", so the wording says so before it is clicked rather
// than after.
function reachesField(channel, workerId) {
  const ch = currentChannel();
  const others = (ch?.members || []).filter((m) => m.worker_id !== workerId);
  if (!others.length) return false;
  let reaches = [...(((state.routes[channel] || {})[workerId]) || [])];
  const chips = h("div", { class: "chips" });
  const note = h("span", { class: "hint" });

  const draw = () => {
    const everyone = !reaches.length;
    note.textContent = everyone
      ? "Reaches every member here, as a channel does. Click a name to send only to it."
      : "Reaches only the names chosen. Unclick them all to go back to everyone.";
    fill(chips, others.map((m) => {
      const on = !everyone && reaches.includes(m.worker_id);
      return h("button", {
        type: "button", class: "chip toggle" + (everyone ? " faint" : (on ? "" : " off")),
        title: everyone ? `Send only to ${m.name}` : (on ? `Stop sending to ${m.name}`
                                                         : `Also send to ${m.name}`),
        onclick: async () => {
          const want = everyone || !on;
          try {
            await setRoute(channel, workerId, m.worker_id, want);
            reaches = everyone ? [m.worker_id]
              : (want ? [...reaches, m.worker_id] : reaches.filter((x) => x !== m.worker_id));
            draw();
            await loadRoutes(channel);
            renderMembers();
          } catch (err) { handleError(err); }
        },
      }, m.name || m.worker_id);
    }));
  };
  draw();
  return h("div", { class: "field" },
    h("span", { class: "field-label" }, `Reaches in #${channel}`), chips, note);
}

async function loadRoutes(channel) {
  try {
    state.routes[channel] = await api("GET", `/api/channels/${enc(channel)}/routes`);
  } catch { state.routes[channel] = {}; }
}

function renderMemberList() {
  const el = $("#member-list");
  const ch = currentChannel();
  if (!el || !ch) return;
  el.replaceChildren(ch.members.length
    ? h("ul", { class: "member-list" }, ch.members.map((m) => {
      const id = m.worker_id;
      const shown = m.name || id;
      const waiting = waitingFor(id);
      // A taker is owed nothing in particular, so there is no backlog to skip
      // or last message to resend: only its turn, the queue, and what it holds.
      if (ch.queue && m.priority != null) {
        const row = state.delivery.find((r) => r.worker_id === id) || {};
        return h("li", {},
          dot(state.online.has(id)),
          h("span", { class: "muted small", title: "Its turn among the takers" }, `#${m.priority}`),
          h("span", { class: "truncate", title: id }, shown),
          h("span", { class: "muted small",
                      title: "Waiting in the queue for it / handed to it and not yet acknowledged" },
            `${Number(row.waiting) || 0} queued · ${Number(row.holding) || 0} held`),
          h("button", {
            class: "btn icon", title: `${shown}'s settings in #${ch.name}`,
            "aria-label": `${shown}'s settings in #${ch.name}`,
            onclick: () => openMemberSettings(ch.name, id, shown),
          }, "⚙"));
      }
      return h("li", {},
        dot(state.online.has(id)),
        h("span", { class: "truncate", title: id }, shown),
        peopleOf(id) && (m.person
          ? h("span", { class: "muted small nowrap", title: "Handed only the jobs for this person" }, m.person)
          : h("span", { class: "muted small nowrap", title: "No person set: it is handed no jobs here" }, "no person")),
        waiting
          ? h("button", {
            class: "behind", title: `${waiting} waiting. Click to skip them and start from now.`,
            onclick: () => skipBacklog(ch.name, id, waiting, false),
          }, waiting)
          : waiting === 0
            ? h("button", {
              class: "caught-up",
              title: "Has everything posted here. Click to send the last one again.",
              onclick: () => resendLast(ch.name, id, false),
            }, "\u2713")
            : false,
        h("button", {
          class: "btn icon", title: `${shown}'s settings in #${ch.name}`,
          "aria-label": `${shown}'s settings in #${ch.name}`,
          onclick: () => openMemberSettings(ch.name, id, shown),
        }, "\u2699"));
    }))
    : h("p", { class: "muted small" }, "No members yet. Only members can post here and receive what is posted."));
}

// The people a worker can work for, where its kind works for one.
function peopleOf(workerId) {
  const kind = state.workers.find((w) => w.worker_id === workerId)?.kind;
  const people = (state.kinds.find((k) => k.kind === kind) || {}).people;
  return Array.isArray(people) && people.length ? people : null;
}

async function addMember(channel, workerId, fromStart) {
  if (!workerId) return;
  try {
    await api("PUT", `/api/channels/${enc(channel)}/members/${enc(workerId)}`, { from_start: fromStart });
    toast(`${workerId} joined #${channel}`);
    refreshAll();
  } catch (err) { handleError(err); }
}

// What a person can decide about one worker in one channel, in one place:
// whether it may post a job the channel already has, and whether it stays.
function openMemberSettings(channel, workerId, shown) {
  const worker = state.workers.find((w) => w.worker_id === workerId) || {};
  const member = (currentChannel()?.members || []).find((m) => m.worker_id === workerId) || {};
  const byWorker = Boolean(worker.may_repeat);
  const here = member.may_repeat === null || member.may_repeat === undefined
    ? "" : String(Boolean(member.may_repeat));
  // Three answers, not two: not decided here is not the same as decided no,
  // because a channel that has never been asked should follow a decision made
  // later on the worker.
  const repeats = h("select", { "aria-label": "Posting a job already here" },
    h("option", { value: "", ...(here === "" ? { selected: true } : {}) },
      `Follow the worker (${byWorker ? "allowed" : "refused"})`),
    h("option", { value: "true", ...(here === "true" ? { selected: true } : {}) },
      "Allow in this channel"),
    h("option", { value: "false", ...(here === "false" ? { selected: true } : {}) },
      "Refuse in this channel"));
  const everywhere = h("input", { type: "checkbox", ...(byWorker ? { checked: true } : {}) });
  const turnWas = member.priority == null ? "" : String(member.priority);
  const turn = h("input", { type: "number", min: "1", step: "1", value: turnWas,
                            placeholder: "Not a taker", "aria-label": "Turn" });
  // A worker that works for one person is told whose work is its, not a turn.
  const people = peopleOf(workerId);
  const personWas = member.person || "";
  const person = people && h("select", { "aria-label": "Person" },
    h("option", { value: "", ...(personWas === "" ? { selected: true } : {}) }, "No one (receives nothing)"),
    [...new Set([...people, ...(personWas ? [personWas] : [])])].map((p) =>
      h("option", { value: p, ...(p === personWas ? { selected: true } : {}) }, p)));
  const err = h("p", { class: "error", hidden: true });

  const dlg = openDialog(`${shown} in #${channel}`, [
    h("p", { class: "muted small mono truncate", title: workerId }, workerId),
    people
      ? field("Person", person,
        "Whose proposals this worker handles here. It is handed only the jobs whose person is "
        + "this one; set to no one, it is handed none of them.")
      : field("Turn", turn,
        "Where this channel hands each message to one taker, this worker's place in line: 1 is "
        + "asked first, and the next is asked when everyone ahead is busy or away. Empty, it is "
        + "not a taker and hears everything posted here."),
    field("Posting a job already here", repeats,
      "Refused, a job this channel already has is turned away however it is written, so two "
      + "workers watching the same board post it once between them. Allowed, this worker posts "
      + "it anyway - for one whose point is what it says about a job, a decision or a reason, "
      + "because that is not the job again."),
    reachesField(channel, workerId),
    h("label", { class: "check" }, everywhere,
      h("span", {},
        h("span", { class: "strong" }, "Allow it wherever this worker publishes"),
        h("span", { class: "hint" },
          "The worker's own setting, used by every channel that has not decided for itself."))),
    err,
    h("hr", {}),
    h("button", {
      class: "btn danger", type: "button",
      onclick: async () => {
        if (!confirm(`Remove ${shown} from #${channel}?\n\nIt stops receiving what is posted `
          + "here and can no longer publish here. The worker itself is kept, and so is "
          + "everything it has already posted.")) return;
        await removeMember(channel, workerId);
        dlg.close();
      },
    }, `Remove from #${channel}`),
  ], [cancel(), h("button", { class: "btn primary", type: "submit" }, "Save")],
    async (self) => {
      try {
        if (everywhere.checked !== byWorker) {
          await api("POST", `/api/workers/${enc(workerId)}/repeats`,
            { allowed: everywhere.checked });
        }
        if (repeats.value !== here) {
          await api("POST", `/api/channels/${enc(channel)}/members/${enc(workerId)}/repeats`,
            { allowed: repeats.value === "" ? null : repeats.value === "true" });
        }
        if (people && person.value !== personWas) {
          await api("PUT", `/api/channels/${enc(channel)}/members/${enc(workerId)}/person`,
            { person: person.value || null });
        }
        if (!people && turn.value.trim() !== turnWas) {
          await api("PUT", `/api/channels/${enc(channel)}/members/${enc(workerId)}/priority`,
            { priority: turn.value.trim() === "" ? null : Number(turn.value) });
        }
        self.close();
        await refreshAll();
        renderMembers();
      } catch (ex) {
        if (ex.status === 401) return handleError(ex);
        err.textContent = ex.message;
        err.hidden = false;
      }
    });
}

async function removeMember(channel, workerId) {
  try {
    await api("DELETE", `/api/channels/${enc(channel)}/members/${enc(workerId)}`);
    toast(`${workerName(workerId)} left #${channel}`);
    refreshAll();
  } catch (err) { handleError(err); }
}

async function setCarriesThread(channel, carries) {
  try {
    await api("POST", `/api/channels/${enc(channel)}/carries-thread`, { reads: carries });
    toast(carries ? `#${channel} carries what others said about the same job`
      : `#${channel} hands over each message on its own`);
    await refreshAll();
  } catch (err) { handleError(err); }
}

async function setQueue(channel, on) {
  if (on && !confirm(`Hand each message in #${channel} to one taker?\n\n`
    + "Takers are the members with a turn. They stop hearing everything and take their share "
    + "of what is posted from now on; what is already here is left alone.")) {
    return renderChannelHead();
  }
  try {
    await api("POST", `/api/channels/${enc(channel)}/queue`, { on });
    toast(on ? `#${channel} hands each message to one taker`
      : `#${channel} hands every message to every member`);
    await refreshAll();
  } catch (err) { handleError(err); }
}

async function setReadsJobs(channel, reads) {
  try {
    await api("POST", `/api/channels/${enc(channel)}/reads-jobs`, { reads });
    toast(reads ? `#${channel} is read as job postings`
      : `#${channel} is passed on exactly as written`);
    await refreshAll();
  } catch (err) { handleError(err); }
}

// How many messages a channel keeps. 0 is everything.
const KEEP_CHOICES = [[100, "100 (default)"], [1000, "1000"], [0, "No limit"]];
const keepLabel = (n) => (n === 0 ? "no limit" : `${n}`);

function openChannelSettings(name) {
  const ch = state.channels.find((c) => c.name === name);
  if (!ch) return;
  const current = ch.keep ?? 100;
  const choices = KEEP_CHOICES.some(([n]) => n === current)
    ? KEEP_CHOICES : [...KEEP_CHOICES, [current, `${current}`]];
  const keep = h("select", { "aria-label": "Messages kept" },
    choices.map(([n, label]) => h("option", { value: String(n), ...(n === current ? { selected: true } : {}) }, label)));
  const err = h("p", { class: "error", hidden: true });
  openDialog(`#${name} settings`,
    [field("Messages kept", keep,
      `When a new message arrives over the limit, the oldest is deleted. Now holding ${ch.messages}.`),
     err],
    [cancel(), h("button", { class: "btn primary", type: "submit" }, "Save")],
    async (dlg) => {
      const n = Number(keep.value);
      if (n === current) return dlg.close();
      const over = n > 0 ? ch.messages - n : 0;
      if (over > 0 && !confirm(`Keep only ${n} messages in #${name}?\n\nThe oldest ${over} are deleted now. This cannot be undone.`)) return;
      try {
        await api("PUT", `/api/channels/${enc(name)}/keep`, { keep: n });
        dlg.close();
        toast(`#${name} keeps ${keepLabel(n)} messages`);
        await refreshAll();
        // The feed may still be showing messages that were just dropped.
        if (over > 0 && state.feed.channel === name) renderChannelView(name);
      } catch (ex) {
        if (ex.status === 401) return handleError(ex);
        err.textContent = ex.message;
        err.hidden = false;
      }
    });
  keep.focus();
}

async function removeChannel(name) {
  if (!confirm(`Delete #${name}?\n\nEvery message in it is deleted and its members are removed. This cannot be undone.`)) return;
  try {
    await api("DELETE", `/api/channels/${enc(name)}`);
    toast(`Deleted #${name}`);
    await refreshAll();
    go("#/workers");
  } catch (err) { handleError(err); }
}

// --- messages --------------------------------------------------------------
function composer(name) {
  const ta = h("textarea", { rows: "3", "aria-label": "Message body", placeholder: '{"url": "https://example.com/job/1"}   or plain text' });
  const btn = h("button", { class: "btn primary", type: "submit" }, "Send");
  const form = h("form", {
    class: "composer",
    onsubmit: async (e) => {
      e.preventDefault();
      const raw = ta.value.trim();
      if (!raw) return;
      let body;
      try { body = JSON.parse(raw); } catch { body = { text: raw }; }
      btn.disabled = true;
      try {
        const res = await api("POST", `/api/channels/${enc(name)}/messages`, { body });
        ta.value = "";
        // The stream normally delivers our own post; add it directly if the stream is down.
        if (state.stream !== "live") addMessage({ channel: name, seq: res.seq, sender: "@server", body, ts: Date.now() / 1000 });
      } catch (err) {
        handleError(err);
      } finally {
        btn.disabled = false;
        ta.focus();
      }
    },
  }, ta, h("div", { class: "composer-foot" },
    h("span", { class: "muted small" }, "Posts as @server to every member. JSON, or text sent as {\"text\": …}. Ctrl+Enter sends."),
    btn));
  ta.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); form.requestSubmit(); }
  });
  return form;
}

function mergeMessages(list) {
  const bySeq = new Map(state.feed.messages.map((m) => [m.seq, m]));
  for (const m of list) bySeq.set(m.seq, m);
  let merged = [...bySeq.values()].sort((a, b) => a.seq - b.seq);
  // Pages the user loaded stay loaded: trimming them dropped the lead being
  // looked at the moment anything new arrived, a mark made on it included.
  if (merged.length > FEED_MAX && !state.feed.older) {
    merged = merged.slice(-FEED_MAX);
    state.feed.hasOlder = true;
  }
  state.feed.messages = merged;
}

function addMessage(m) {
  if (state.feed.channel !== m.channel || state.feed.messages.some((x) => x.seq === m.seq)) return;
  mergeMessages([m]);
  renderFeed(false);
}

async function loadOlder() {
  const { channel, messages } = state.feed;
  if (!messages.length) return;
  try {
    const page = await api("GET", `/api/channels/${enc(channel)}/messages?before=${messages[0].seq}&limit=${PAGE}`);
    if (state.feed.channel !== channel) return;
    const feed = $("#feed");
    const fromBottom = feed.scrollHeight - feed.scrollTop;
    state.feed.messages = [...page, ...messages];      // older pages are not capped: the user asked for them
    state.feed.hasOlder = page.length === PAGE;
    state.feed.older = true;
    renderFeed(false);
    feed.scrollTop = feed.scrollHeight - fromBottom;
  } catch (err) { handleError(err); }
}

// A job id is what ties one worker's answer to another worker's request.
// Whoever mentions it first is the thing being answered.
const JOB_ID_KEYS = ["jobId", "job_id", "job", "proposalId", "proposal_id"];

// What a worker called the job. Each worker writes what is natural to it, and
// one that spells it job_title is not sending something less worth showing, so
// the aliases are read rather than the item falling back to punctuation.
const TITLE_KEYS = ["title", "job_title", "jobTitle", "jobName", "job_name",
                    "heading", "name", "subject", "emailSubject"];

// A worker may send a job as a block of labelled text rather than as fields:
// "Job title: …" on one line, "Job description:" and then the posting. It is
// the same job, said differently, and reading the labels is all it takes to
// show it the way any other job is shown.
//
// Only these labels start a field. A job description is full of lines like
// "Community Engagement: identify niche communities", and treating every colon
// as a label would chop the description into nonsense.
const LABELS = [
  [["job title", "title"], "title"],
  [["job link", "job url", "link", "url"], "url"],
  [["job description", "description", "jd"], "description"],
  [["screening questions", "screening question", "screening", "questions"], "screeningQuestions"],
  [["project info", "project details", "project"], "projectInfo"],
  [["client info", "client details", "about the client"], "clientInfo"],
  [["work history", "client history", "history", "hire history"], "workHistory"],
  [["client name", "client"], "clientName"],
  [["skills", "skill", "required skills", "skills required"], "skills"],
  [["decision"], "decision"],
  [["reason", "why"], "reason"],
  [["project id", "projectid"], "projectId"],
  [["job id", "jobid"], "jobId"],
  [["budget", "rate"], "budget"],
  [["published"], "published"],
  [["posted"], "posted"],
  [["name", "full name", "contact", "lead"], "name"],
  [["headline"], "headline"],
  [["role", "position", "job title at company"], "role"],
  [["company", "organisation", "organization", "employer"], "company"],
  [["location", "based in", "country"], "location"],
  [["profile", "linkedin", "linkedin url", "profile url"], "profile"],
  [["email", "e-mail"], "email"],
  [["phone", "mobile"], "phone"],
  [["industry"], "industry"],
  [["connections"], "connections"],
  [["notes", "note", "summary", "about"], "notes"],
  [["status"], "status"],
  [["score", "fit"], "score"],
];
const LABEL_OF = new Map(LABELS.flatMap(([names, key]) => names.map((n) => [n, key])));
// A section runs until the next section begins. Its own lines are often
// "Key: value" too - "Location: Italy" inside a client's details - and those
// are part of the section, not the start of a new field. Only a section-level
// label may interrupt one.
const SECTION_KEYS = new Set(["description", "projectInfo", "clientInfo", "workHistory",
                              "screeningQuestions"]);
const WEAK_LABELS = new Set(["name", "headline", "role", "company", "location", "profile",
                             "email", "phone", "industry", "connections", "notes",
                             "status", "score"]);
// A heading often counts what it is about - "Work history (50 past contracts):"
// - so what is in brackets is set aside before the name is looked up, and the
// limit is generous enough to let a counted heading through. It is still only
// a label if the name that remains is one.
const LABEL_MAX = 60;                     // characters before the colon
const COUNTED = /\s*\([^)]*\)\s*$/;

function labelOf(head) {
  return LABEL_OF.get(head.replace(COUNTED, "").trim().toLowerCase());
}

// Which line, if any, is the posting's skills. Descriptions say "Skills:" too -
// a heading over a list of what the client wants - and taking that for the
// label would cut the description off there. A scraper puts its own after the
// posting, on one line with the skills on it, so only the last such line is.
function skillsLine(lines) {
  for (let i = lines.length - 1; i >= 0; i--) {
    const at = lines[i].indexOf(":");
    if (at > 0 && at <= LABEL_MAX && labelOf(lines[i].slice(0, at)) === "skills"
        && lines[i].slice(at + 1).trim()) return i;
  }
  return -1;
}

function labelled(text) {
  if (typeof text !== "string" || !text.includes(":")) return null;
  // A worker that encoded its text once too often sends the newlines as two
  // characters, so the whole job is one line and none of the labels after the
  // first can be seen. Reading it as it was meant costs one replacement.
  if (!text.includes("\n") && text.includes("\\n")) {
    text = text.replace(/\\r\\n/g, "\n").replace(/\\n/g, "\n");
  }
  const found = {};
  const lead = [];
  let current = null;
  const lines = text.split(/\r?\n/);
  const skillsAt = skillsLine(lines);
  lines.forEach((line, i) => {
    const at = line.indexOf(":");
    // A label counts the first time it appears and not after: a description
    // that happens to say "Reason:" partway through is still the description.
    let key = at > 0 && at <= LABEL_MAX ? labelOf(line.slice(0, at)) : null;
    if (key && found[key] !== undefined) key = null;
    if (key && SECTION_KEYS.has(current) && WEAK_LABELS.has(key)) key = null;
    // Inside a section it must also stand apart from it, after a blank line,
    // as a scraper's does: one ending a description is the client's own words.
    if (key === "skills" && (i !== skillsAt
        || (SECTION_KEYS.has(current) && i && lines[i - 1].trim()))) key = null;
    if (key === "skills") {
      // One line, and no section of its own: what follows it belongs to
      // whatever it interrupted.
      found[key] = line.slice(at + 1).trim();
    } else if (key) {
      current = key;
      found[key] = line.slice(at + 1).trim();
    } else if (current) {
      found[current] += "\n" + line;
    } else {
      lead.push(line);
    }
  });
  if (Object.keys(found).length < 2) return null;
  for (const key of Object.keys(found)) found[key] = found[key].trim();
  // Anything said before the first label is the posting speaking for itself.
  const said = lead.join("\n").trim();
  if (said && !found.description) found.description = said;
  return found;
}

function titleOf(body) {
  if (!body || typeof body !== "object" || Array.isArray(body)) return "";
  for (const key of TITLE_KEYS) {
    if (typeof body[key] === "string" && body[key].trim()) return body[key].trim();
  }
  return "";
}

function jobIdOf(body) {
  if (!body || typeof body !== "object" || Array.isArray(body)) return null;
  for (const key of JOB_ID_KEYS) {
    const value = body[key];
    if (typeof value === "string" && value.trim()) return value.trim();
    if (typeof value === "number") return String(value);
  }
  return null;
}

// Messages arranged as what happened and what came back. A later message
// carrying a job id already seen belongs under the one that introduced it,
// because that is what it is: an answer, not a new event.
//
// The job the server filed it under comes first, and the body only after. A
// worker that forgets to echo the job id is tied back by what it copied, and
// reading the id out of the body again would undo exactly that - the answer
// would stand on its own as though it had answered nothing.
//
// A message naming the one it answers, as a handler's mark names its lead with
// `reply_to`, goes under that one - or under whatever that one went under, so
// an answer to an answer stays with the card it is all about.
const REPLY_TO_KEYS = ["reply_to", "replyTo", "in_reply_to", "inReplyTo"];

function replyToOf(body) {
  if (!body || typeof body !== "object" || Array.isArray(body)) return null;
  for (const key of REPLY_TO_KEYS) {
    const said = String(body[key] ?? "").trim();
    if (/^\d+$/.test(said)) return Number(said);
  }
  return null;
}

//
// What it answers may be older than anything loaded: a handler working through
// a backlog marks leads from days ago. Then the answer is not shown at all
// until its card is: the feed is the channel's newest cards in their order,
// and a card from last week is not pulled up into it because it was fetched
// today. Loading older messages - or "Last fetched" - brings both in together.
function thread(messages) {
  const sources = new Map();          // job id -> the message that introduced it
  const replies = new Map();          // seq of that message -> answers to it
  const under = new Map();            // seq -> the card it is shown in
  const top = [];
  for (const m of messages) {
    const answers = replyToOf(m.body);
    if (answers !== null && !under.has(answers)) continue;     // its card is not loaded
    const id = m.job || jobIdOf(m.body);
    const source = answers !== null ? under.get(answers) : id ? sources.get(id) : null;
    under.set(m.seq, source || m);
    if (!source) {
      if (id) sources.set(id, m);
      top.push(m);
      continue;
    }
    if (!replies.has(source.seq)) replies.set(source.seq, []);
    // One answer per worker per item: what it said last. The mark the server
    // makes when it hands a lead over and the handler's own report are the
    // same answer, and two of them read as the lead fetched twice.
    const list = replies.get(source.seq);
    const before = answers === null ? -1
      : list.findIndex((r) => r.sender === m.sender && replyToOf(r.body) === answers);
    if (before >= 0) list.splice(before, 1);
    list.push(m);
  }
  return { top, replies };
}

function renderFeed(stick) {
  const feed = $("#feed");
  if (!feed) return;
  const nearBottom = feed.scrollHeight - feed.scrollTop - feed.clientHeight < 80;
  // The card at the top of the view stays where it is on screen, however the
  // cards above it change: a mark grows its card, a delete removes one.
  const view = feed.getBoundingClientRect().top;
  const anchor = [...feed.querySelectorAll("article.msg[data-seq]")]
    .find((el) => el.getBoundingClientRect().bottom > view);
  const anchorSeq = anchor && anchor.dataset.seq;
  const anchorAt = anchor && anchor.getBoundingClientRect().top;
  const { messages, hasOlder } = state.feed;
  const { top, replies } = thread(messages);
  fill(feed,
    hasOlder && h("div", { class: "older" }, h("button", { class: "btn small", onclick: loadOlder }, "Load older messages")),
    top.length ? top.map((m) => messageRow(m, replies.get(m.seq)))
      : empty("No messages yet", "What members post appears here as it happens. You can also post below."));
  if (stick || nearBottom) { feed.scrollTop = feed.scrollHeight; return; }
  const again = anchorSeq && feed.querySelector(`article.msg[data-seq="${anchorSeq}"]`);
  if (again) feed.scrollTop += again.getBoundingClientRect().top - anchorAt;
}

// Bodies are written by workers and the server never looks inside them, so a
// link made from one is a link chosen by whoever published it. Only http and
// https become links: anything else, `javascript:` above all, stays as text.
// Only something that says it is a URL. Resolving against the page turned
// every plain word into one - "apply" became a link to /apply on this host -
// and the damage was quiet: a fact that looked like a URL was dropped as a
// duplicate of a link, so budgets, decisions and dates simply stopped
// appearing, and a source of "vollna" arrived as a link chip.
function httpUrl(value) {
  if (typeof value !== "string") return null;
  const said = value.trim();
  return /^https?:\/\/\S/i.test(said) ? said : null;
}

// Decision first: where a worker has judged a job, that judgement is the thing
// a person is reading the card for.
const FACTS = [["Decision", "decision"], ["Verdict", "verdict"], ["Reason", "reason"],
               ["Budget", "budget"], ["Terms", "terms"], ["Published", "published"],
               ["Posted", "posted"], ["Project", "projectId"]];

// Every field a publisher might put a link in. An invitation carries its own,
// and `links` holds however many an item has.
// Named links, with what to call each. A reply from a worker says where the
// work was published and where its source is; both are worth their names.
const NAMED_LINKS = [["published", "Published"], ["deployed", "Published"], ["live", "Published"],
                     ["job_url", "Upwork"], ["jobUrl", "Upwork"], ["jobLink", "Upwork"],
                     ["linkedin", "LinkedIn"], ["linkedinUrl", "LinkedIn"],
                     ["linkedin_url", "LinkedIn"], ["profile", "Profile"],
                     ["profileUrl", "Profile"], ["profile_url", "Profile"],
                     ["website", "Website"], ["company_url", "Company"],
                     ["demo", "Demo"], ["source", "Source"], ["repo", "Source"],
                     ["repository", "Source"], ["homepage", "Homepage"],
                     ["upworkUrl", "Upwork"], ["inviteUrl", "Invitation"],
                     ["html_url", "Link"], ["htmlUrl", "Link"], ["url", "Link"], ["link", "Link"]];
const LINK_KEYS = NAMED_LINKS.map(([key]) => key);

// What to call a link when the publisher did not say. The end of the path
// usually names the thing; the host is a decent fallback for a bare domain.
function labelFor(url) {
  try {
    const at = new URL(url);
    const tail = at.pathname.split("/").filter(Boolean).slice(-2).join("/");
    return tail ? `${at.hostname.replace(/^www\./, "")}/${tail}` : at.hostname.replace(/^www\./, "");
  } catch {
    return url;
  }
}

// An item may carry no link, one, or several. Collected from wherever they
// were put, http and https only, in the order they were given and without
// repeats: the same URL under two field names is one link, not two.
function linksOf(body) {
  if (!body || typeof body !== "object" || Array.isArray(body)) return [];
  const found = [];
  const seen = new Set();
  const take = (value, label) => {
    if (Array.isArray(value)) return value.forEach((v) => take(v, label));
    if (value && typeof value === "object") {
      return take(value.url || value.href || value.link,
        value.label || value.title || value.name || label);
    }
    const url = httpUrl(value);
    if (!url || seen.has(url)) return;
    seen.add(url);
    // A named field is called by its name; a bare URL by where it points.
    found.push({ url, label: label && label !== "Link" ? `${label}: ${labelFor(url)}` : labelFor(url) });
  };
  for (const [key, label] of NAMED_LINKS) take(body[key], label);
  take(body.links);
  take(body.urls);
  return found;
}

// What is worth knowing about whoever posted the job, in the order it is worth
// reading. A field the publisher did not send is simply absent: none of this
// is invented for a message that does not carry it.
const CLIENT_FIELDS = [
  ["Name", "name"],
  ["Rank", "rank"],
  ["Rating", "rating"],
  ["Payment", "paymentVerified"],
  ["Location", "location"],
  ["Reviews", "reviews"],
  ["Jobs posted", "jobsPosted"],
  ["Hire rate", "hireRate"],
  ["Spent", "spent"],
  ["Registered", "registered"],
];

// Where a job description might be called home, most specific first.
const JD_KEYS = ["description", "jobDescription", "job_description", "jd", "snippet",
                 "summary", "details", "text"];

// What a client asks before reading a proposal. Optional, and the part a
// proposal is judged on, so it gets a place of its own rather than being left
// to whatever the leftovers happen to do with it.
const QUESTION_KEYS = ["screeningQuestions", "screening_questions", "screening", "questions"];

// What the work calls for, as the job board tagged it. A category of its own,
// shown as tags: it is what a proposal is matched against, and a pill holding
// a comma-separated sentence is hard to scan.
const SKILL_KEYS = ["skills", "requiredSkills", "required_skills", "skill"];

function skillsOf(body) {
  if (!body || typeof body !== "object") return [];
  for (const key of SKILL_KEYS) {
    const said = body[key];
    const parts = Array.isArray(said) ? said.filter((v) => v !== null && v !== undefined).map(String)
      : (typeof said === "string" ? said.split(/[,;|\n\u2022]/) : null);
    if (!parts) continue;
    const seen = new Set();
    const found = [];
    for (const part of parts) {
      const skill = part.replace(/^\s*[-*]\s*/, "").trim();
      if (skill && !seen.has(skill.toLowerCase())) { seen.add(skill.toLowerCase()); found.push(skill); }
    }
    if (found.length) return found;
  }
  return [];
}

function skillsBlock(body) {
  const skills = skillsOf(body);
  if (!skills.length) return null;
  return h("div", { class: "skills" },
    h("div", { class: "client-head" }, "Skills"),
    h("div", { class: "skill-tags" }, skills.map((s) => h("span", { class: "skill" }, s))));
}

function questionsIn(body) {
  if (!body || typeof body !== "object") return [];
  for (const key of QUESTION_KEYS) {
    const said = body[key];
    const lines = Array.isArray(said) ? said.map(String)
      : (typeof said === "string" ? said.split(/\r?\n/) : null);
    if (!lines) continue;
    // Numbering the publisher added is dropped, because it is numbered again
    // below and nobody wants "1. 1. How many years".
    const found = lines.map((line) => line.replace(/^\s*(?:\d+[.)]|[-*\u2022])\s*/, "").trim())
      .filter(Boolean);
    if (found.length) return found;
  }
  return [];
}

const SHOWN = new Set([...FACTS.map(([, key]) => key), ...JD_KEYS, ...LINK_KEYS,
                       ...JOB_ID_KEYS, ...TITLE_KEYS, ...QUESTION_KEYS, ...SKILL_KEYS,
                       "links", "urls",
                       "client_name", "clientName",
                       "type", "source", "index", "emailId", "receivedAt",
                       "client", ...CLIENT_FIELDS.map(([, key]) => "client" + key[0].toUpperCase() + key.slice(1))]);

function jdOf(body) {
  for (const key of JD_KEYS) {
    if (typeof body[key] === "string" && body[key].trim()) return body[key].trim();
  }
  return null;
}

// Accepts either a nested object or flat clientRank-style keys, so a worker
// can send whichever is natural to it.
function clientOf(body) {
  const nested = body.client && typeof body.client === "object" && !Array.isArray(body.client)
    ? body.client : {};
  const found = {};
  for (const [, key] of CLIENT_FIELDS) {
    const flat = body["client" + key[0].toUpperCase() + key.slice(1)];
    const value = nested[key] !== undefined ? nested[key] : flat;
    if (value !== undefined && value !== null && value !== "") found[key] = value;
  }
  // A plain string under `client` is a name, which is still worth showing.
  if (typeof body.client === "string" && body.client.trim()) found.name = body.client.trim();
  if (!found.name) {
    for (const key of ["client_name", "clientName"]) {
      if (typeof body[key] === "string" && body[key].trim()) { found.name = body[key].trim(); break; }
    }
  }
  return found;
}

function clientValue(key, value) {
  if (typeof value === "boolean") {
    return h("span", { class: value ? "yes" : "no" }, value ? "Verified" : "Not verified");
  }
  if (key === "paymentVerified") {
    const said = String(value).toLowerCase();
    if (["true", "yes", "verified"].includes(said)) return h("span", { class: "yes" }, "Verified");
    if (["false", "no", "unverified"].includes(said)) return h("span", { class: "no" }, "Not verified");
  }
  if (key === "rating" && typeof value === "number") return `${value.toFixed(2)} / 5`;
  return String(Array.isArray(value) ? value.join(", ") : value);
}

function clientBlock(body) {
  const client = clientOf(body);
  const rows = CLIENT_FIELDS
    // The name is the heading of this block, so it is not also a row in it.
    .filter(([, key]) => key !== "name" && client[key] !== undefined)
    .map(([label, key]) => h("div", { class: "client-row" },
      h("dt", {}, label), h("dd", {}, clientValue(key, client[key]))));
  if (!rows.length && !client.name) return null;
  return h("div", { class: "client" },
    h("div", { class: "client-head" }, "Client", client.name ? h("span", { class: "client-name" }, client.name) : false),
    rows.length ? h("dl", { class: "client-facts" }, rows) : false);
}

// A title is what makes something worth showing as itself rather than as
// JSON. Anything more is a bonus: requiring a known shape meant a message
// arranged even slightly differently - an invitation, say - arrived as
// punctuation, which is the one presentation nobody wants.
function looksLikeJob(body) {
  return Boolean(titleOf(body));
}

function when(value) {
  const at = new Date(value);
  return Number.isNaN(at.getTime()) ? String(value) : at.toLocaleString();
}

function jobCard(body) {
  const links = linksOf(body);
  const jobId = jobIdOf(body);
  // When an item carries a job id and links, the two are about different
  // things: the title names the work, the links point at where it was done.
  // Linking the title to the first of them would say they were the same.
  const separate = Boolean(jobId && links.length);
  const link = separate ? null : (links.length ? links[0].url : null);
  const listed = separate ? links : links.slice(1);
  // The description is the longest thing here and the least often wanted, so
  // it is behind a button: a list of jobs should stay a list.
  const jd = jdOf(body);
  const shortJd = jd && jd.length <= 240 && !jd.includes("\n\n") ? jd : null;
  const jdBox = jd && !shortJd ? h("div", { class: "jd", hidden: true }, jd) : null;
  // The questions are short, few, and the thing a person checks before
  // deciding to bid, so they get their own button rather than being buried at
  // the end of the description.
  const asked = questionsIn(body);
  const askedBox = asked.length
    ? h("ol", { class: "jd questions", hidden: true }, asked.map((q) => h("li", {}, q)))
    : null;
  const askedButton = askedBox ? h("button", {
    class: "btn small jd-toggle", type: "button",
    onclick: () => {
      askedBox.hidden = !askedBox.hidden;
      askedButton.textContent = (askedBox.hidden ? "View" : "Hide")
        + ` ${asked.length} question${asked.length === 1 ? "" : "s"}`;
    },
  }, `View ${asked.length} question${asked.length === 1 ? "" : "s"}`) : false;
  const jdButton = jdBox ? h("button", {
    class: "btn small jd-toggle", type: "button",
    onclick: () => {
      jdBox.hidden = !jdBox.hidden;
      jdButton.textContent = jdBox.hidden ? "View JD" : "Hide JD";
    },
  }, "View JD") : false;
  const facts = FACTS
    // `published` is a time on a job and a URL on a reply; a URL is a link,
    // already listed as one, not a fact to repeat.
    .filter(([, key]) => body[key] !== undefined && body[key] !== null && body[key] !== ""
      && !httpUrl(body[key]))
    .map(([label, key]) => h("span", { class: "fact" },
      h("b", {}, label), String(Array.isArray(body[key]) ? body[key].join(", ") : body[key])));
  if (body.receivedAt) {
    facts.push(h("span", { class: "fact" }, h("b", {}, "Received"), when(body.receivedAt)));
  }
  if (jobId) {
    facts.unshift(h("span", { class: "fact" }, h("b", {}, "Job"), h("code", {}, jobId)));
  }
  // Whatever the publisher sent that this has no particular place for. Laid
  // out rather than dumped, and never dropped: a body is the worker's, not the
  // console's, to decide.
  const extra = laidOut(body, SHOWN);

  const title = titleOf(body);
  return h("div", { class: "job" },
    link
      ? h("a", { class: "job-title", href: link, target: "_blank", rel: "noopener noreferrer" }, title)
      : h("div", { class: "job-title" }, title),
    facts.length ? h("div", { class: "job-facts" }, facts) : false,
    shortJd ? h("p", { class: "msg-text" }, shortJd) : false,
    listed.length || extra.extraLinks.length
      ? h("div", { class: "job-links" }, [...listed, ...extra.extraLinks].map((l) =>
        h("a", { class: "link-chip", href: l.url, target: "_blank", rel: "noopener noreferrer",
                 title: l.url }, l.label)))
      : false,
    extra.pills.length ? h("div", { class: "job-facts" }, extra.pills) : false,
    jdButton || askedButton || extra.panels.length
      ? h("div", { class: "job-actions" }, jdButton, askedButton,
          extra.panels.map(([button]) => button))
      : false,
    jdBox || false,
    askedBox || false,
    extra.panels.map(([, box]) => box),
    skillsBlock(body),
    clientBlock(body),
    extra.blocks);
}

// Where an alert came from decides how much attention it deserves, so it is
// said on every message rather than left inside the body for someone to open.
// An invitation is the one worth interrupting someone for: it means a client
// asked, rather than that a search matched.
const INVITATION_RE = /\binvit|\binterview\b|asked you to apply|wants to interview/i;

// What the sender said it was, and failing that what it says it is. Messages
// already stored were labelled by whatever rule was current when they arrived,
// so reading the subject as well means a rule fixed later still applies to
// them: nothing has to be re-sent to be classified correctly.
function looksLikeInvitation(body) {
  // Only where nothing better is known. A parsed job is a job however it is
  // worded, and "Build an interview scheduling app" is a job title, not an
  // invitation to interview.
  const type = String(body.type || "").toLowerCase();
  const source = httpUrl(body.source) ? "" : String(body.source || "").toLowerCase();
  if (type === "job" || source.startsWith("vollna")) return false;
  return INVITATION_RE.test(`${body.title || ""} ${body.emailSubject || ""}`);
}

function sourceTag(body) {
  if (!body || typeof body !== "object" || Array.isArray(body)) return null;
  const source = httpUrl(body.source) ? "" : String(body.source || "").toLowerCase();
  const type = String(body.type || "").toLowerCase();

  if (type === "invitation" || source.includes("invit") || looksLikeInvitation(body)) {
    return h("span", { class: "src invite", title: "A client invited you to apply" }, "Invitation");
  }
  if (source.startsWith("vollna")) return h("span", { class: "src" }, "Vollna");
  if (source.startsWith("upwork")) return h("span", { class: "src" }, "Upwork");
  if (!source) return null;
  return h("span", { class: "src" }, source.replace(/[-_]+/g, " "));
}

// --- anything else --------------------------------------------------------
// A channel the console has never been told about still has items in it, and
// JSON in a monospace block is not an item. Every field is shown as itself:
// short values as labelled pills, links as chips, long text behind a button.
// It costs nothing to know nothing about a shape and still lay it out.
const NICER = { url: "URL", id: "ID", jd: "JD", linkedin: "LinkedIn", ok: "OK" };

function humanise(key) {
  const words = String(key)
    .replace(/[_\-]+/g, " ")
    .replace(/([a-z\d])([A-Z])/g, "$1 $2")
    .trim().toLowerCase().split(/\s+/).filter(Boolean);
  if (!words.length) return String(key);
  return words
    .map((word, i) => NICER[word] || (i === 0 ? word[0].toUpperCase() + word.slice(1) : word))
    .join(" ");
}

// What a person looks for first in a lead or a contact, before anything the
// publisher happened to add.
const FIRST = ["name", "fullName", "full_name", "headline", "title", "role", "position",
               "company", "organisation", "organization", "location", "industry",
               "email", "phone", "status", "decision", "reason", "score", "connections"];
const HEADINGS = ["name", "fullName", "full_name", "title", "headline", "author",
                  "company"];
const LONG = 140;

// Whatever a card has no particular place for, laid out rather than dumped:
// short values as labelled pills, nested objects as blocks, long text behind a
// button of its own. The job card uses this for its leftovers and the plain
// card uses it for everything, so an unknown field looks the same either way.
// A section written as "Key: value" lines is a set of facts, not a paragraph,
// and reads far better as rows than as a wall behind a button. Deliberately
// strict: a short key, a colon, and most of the lines agreeing, so a
// description that happens to say "Note: ..." is not mistaken for a table.
function asRows(said) {
  if (typeof said !== "string" || !said.includes("\n")) return null;
  const lines = said.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
  if (lines.length < 2) return null;
  const rows = [];
  for (const line of lines) {
    const at = line.indexOf(":");
    if (at <= 0 || at > 32) return null;
    const value = line.slice(at + 1).trim();
    if (!value) return null;
    rows.push([line.slice(0, at).trim(), value]);
  }
  return rows;
}

function laidOut(body, skip) {
  const pills = [];
  const blocks = [];
  const long = [];
  const extraLinks = [];
  const order = [...FIRST.filter((k) => k in body),
                 ...Object.keys(body).filter((k) => !FIRST.includes(k))];
  for (const key of order) {
    if (skip.has(key)) continue;
    const value = body[key];
    if (value === null || value === undefined || value === "") continue;
    if (httpUrl(value)) {
      // A link under a name nobody listed is still a link, and dropping it
      // loses the one part of an item a person wants to click.
      extraLinks.push({ url: httpUrl(value), label: humanise(key) });
      continue;
    }
    if (Array.isArray(value) && value.length && value.every((v) => httpUrl(v))) {
      value.forEach((v) => extraLinks.push({ url: httpUrl(v), label: humanise(key) }));
      continue;
    }
    if (Array.isArray(value) && value.every((v) => !v || typeof v !== "object")) {
      const said = value.filter((v) => v !== null && v !== undefined && v !== "").join(", ");
      if (said) pills.push(h("span", { class: "fact" }, h("b", {}, humanise(key)), said));
      continue;
    }
    const asFacts = asRows(value);
    if (asFacts) {
      blocks.push(h("div", { class: "client" },
        h("div", { class: "client-head" }, humanise(key)),
        h("dl", { class: "client-facts" }, asFacts.map(([k, v]) =>
          h("div", { class: "client-row" }, h("dt", {}, k), h("dd", {}, v))))));
      continue;
    }
    if (value && typeof value === "object") {
      const rows = Object.entries(value)
        .filter(([, v]) => v !== null && v !== undefined && v !== "" && typeof v !== "object")
        .map(([k, v]) => h("div", { class: "client-row" },
          h("dt", {}, humanise(k)), h("dd", {}, String(v))));
      if (rows.length) {
        blocks.push(h("div", { class: "client" },
          h("div", { class: "client-head" }, humanise(key)),
          h("dl", { class: "client-facts" }, rows)));
      }
      continue;
    }
    if (Array.isArray(value) && value.some((v) => v && typeof v === "object")) continue;
    const said = Array.isArray(value) ? value.join(", ") : String(value);
    if (!said.trim()) continue;
    if (said.length > LONG || said.includes("\n")) long.push([key, said]);
    else pills.push(h("span", { class: "fact" }, h("b", {}, humanise(key)), said));
  }

  // The longest thing is the one worth a button rather than the whole card.
  const panels = long.map(([key, said]) => {
    const box = h("div", { class: "jd", hidden: true }, said);
    const button = h("button", {
      class: "btn small jd-toggle", type: "button",
      onclick: () => {
        box.hidden = !box.hidden;
        button.textContent = (box.hidden ? "View " : "Hide ") + humanise(key).toLowerCase();
      },
    }, "View " + humanise(key).toLowerCase());
    return [button, box];
  });
  return { pills, panels, blocks, extraLinks };
}

function fieldsCard(body) {
  const links = linksOf(body);
  const headingKey = HEADINGS.find((k) => typeof body[k] === "string" && body[k].trim()
    && !httpUrl(body[k]));
  const heading = headingKey ? body[headingKey].trim() : "";
  const link = links.length ? links[0].url : null;
  const { pills, panels, blocks, extraLinks } = laidOut(body, new Set(headingKey ? [headingKey] : []));
  const shown = [...(heading && link ? links.slice(1) : links), ...extraLinks];

  return h("div", { class: "job" },
    heading
      ? (link
        ? h("a", { class: "job-title", href: link, target: "_blank", rel: "noopener noreferrer" }, heading)
        : h("div", { class: "job-title" }, heading))
      : false,
    pills.length ? h("div", { class: "job-facts" }, pills) : false,
    shown.length
      ? h("div", { class: "job-links" }, shown.map((l) =>
        h("a", { class: "link-chip", href: l.url, target: "_blank", rel: "noopener noreferrer",
                 title: l.url }, l.label)))
      : false,
    panels.length ? h("div", { class: "job-actions" }, panels.map(([button]) => button)) : false,
    panels.map(([, box]) => box),
    blocks);
}

function messageBody(body) {
  // A job sent as labelled text is a job. Read into fields it is shown the way
  // every other job is, rather than as a wall of escaped newlines.
  if (typeof body === "string") {
    // A body encoded twice arrives as the text of some JSON rather than as the
    // thing it describes. What was meant is inside it.
    if (body[0] === '"' || body[0] === "{") {
      try { body = JSON.parse(body); } catch { /* it only looked like JSON */ }
    }
  }
  if (typeof body === "string") {
    const read = labelled(body);
    if (read) return jobCard(read);
  } else if (body && typeof body === "object" && !Array.isArray(body) && !titleOf(body)) {
    for (const key of ["text", "message", "raw"]) {
      const read = labelled(body[key]);
      if (read) return jobCard({ ...body, ...read });
    }
  }
  if (looksLikeJob(body)) return jobCard(body);
  const isPlain = body && typeof body === "object" && !Array.isArray(body)
    && typeof body.text === "string";
  if (isPlain) {
    // An alert that could not be split into jobs still has a subject, and
    // dropping it leaves a paragraph with nothing saying what it is about.
    const heading = body.title || body.emailSubject;
    const plainLinks = linksOf(body);
    const link = plainLinks.length ? plainLinks[0].url : null;
    return h("div", { class: "job" },
      heading
        ? (link
          ? h("a", { class: "job-title", href: link, target: "_blank", rel: "noopener noreferrer" }, heading)
          : h("div", { class: "job-title" }, heading))
        : false,
      h("p", { class: "msg-text" }, body.text),
      plainLinks.length > 1
        ? h("div", { class: "job-links" }, plainLinks.map((l) =>
          h("a", { class: "link-chip", href: l.url, target: "_blank", rel: "noopener noreferrer",
                   title: l.url }, l.label)))
        : false);
  }
  if (body && typeof body === "object" && !Array.isArray(body) && Object.keys(body).length) {
    return fieldsCard(body);
  }
  return h("pre", {}, JSON.stringify(body, null, 2));
}

// Handing one message to one worker again. Everything here has already been
// delivered to whoever was listening; this is for the times that was not
// enough - a worker that was down, or one whose answer went astray.
function sendAgain(m) {
  const ch = currentChannel();
  if (!ch) return;
  // Workers and chats both. A chat is where a person checks what a message
  // actually looks like, which is most of what sending one by hand is for.
  const others = [
    ...ch.members
      .filter((member) => member.worker_id !== m.sender)
      .map((member) => ({ to: member.worker_id, label: member.name || member.worker_id, bot: false })),
    ...state.bots
      .filter((b) => (b.channels || []).includes(ch.name))
      .map((b) => ({ to: b.name, label: `${b.name} (Telegram)`, bot: true })),
  ];
  if (!others.length) {
    return toast(m.sender ? `Only ${workerName(m.sender)} is in this channel, and it sent this.`
      : "Nothing is in this channel to send it to yet.", true);
  }
  // One obvious recipient needs no question asked.
  if (others.length === 1) return deliverAgain(ch.name, others[0].to, m, others[0].bot);

  const pick = h("select", { "aria-label": "Where to send it" },
    others.map((o) => h("option", { value: (o.bot ? "bot:" : "worker:") + o.to }, o.label)));
  const err = h("p", { class: "error", hidden: true });
  openDialog(`Send #${m.seq} again`,
    [h("p", { class: "muted small" },
      "Delivered again to whatever you choose, whether or not it already had it. "
      + "A Telegram chat gets it straight away; a worker gets it on its next poll. "
      + "Nothing is added to the channel."),
     field("Send to", pick), err],
    [cancel(), h("button", { class: "btn primary", type: "submit" }, "Send")],
    async (dlg) => {
      try {
        const [kind, ...rest] = pick.value.split(":");
        await deliverAgain(ch.name, rest.join(":"), m, kind === "bot");
        dlg.close();
      } catch (ex) {
        err.textContent = ex.message;
        err.hidden = false;
      }
    });
}

async function deliverAgain(channel, worker, m, isBot) {
  const done = await api("POST",
    `/api/channels/${enc(channel)}/send/${enc(worker)}?seq=${m.seq}${isBot ? "&bot=true" : ""}`);
  // A chat has it already; a worker has it waiting for its next poll.
  toast(isBot ? `#${done.seq} sent to ${worker}` : `#${done.seq} queued for ${workerName(worker)}`);
  loadDelivery(channel);
}

// A lead is a card with a LinkedIn profile on it that answers nothing itself.
function linkedinOf(body) {
  return linksOf(body).map((l) => l.url).find((url) => /^https?:\/\/([a-z]+\.)?linkedin\.com\//i.test(url))
    || null;
}

// A channel a LinkedIn handler works in. Only there does marking a lead as
// fetched mean anything: it is what such a handler skips.
function handlerChannel(ch) {
  return Boolean(ch && ch.members.some((mem) =>
    state.workers.find((w) => w.worker_id === mem.worker_id)?.kind === "linkedin-handler"));
}

function copyButton(text, label) {
  const btn = h("button", {
    class: "btn small", type: "button", title: text,
    onclick: async () => {
      try {
        await navigator.clipboard.writeText(text);
        btn.textContent = "Copied";
      } catch {
        prompt("Copy the URL:", text);
      }
      setTimeout(() => { btn.textContent = label; }, 1600);
    },
  }, label);
  return btn;
}

// Marked as fetched from here, as a handler's own mark is: an answer naming
// the lead with `reply_to`. Every handler skips a lead something has answered,
// whoever that was. The id makes a second click the same mark, not another.
async function markFetched(m, url, btn) {
  btn.disabled = true;
  try {
    const body = { status: "fetched manually", reply_to: m.seq, by: "console", url };
    const name = m.body && (m.body.name || m.body.first_name || m.body.firstName);
    if (name) body.name = name;
    const done = await api("POST", `/api/channels/${enc(m.channel)}/messages`,
      { body, id: `fetched-manually-${m.channel}-${m.seq}` });
    if (done.seq != null) {
      addMessage({ seq: done.seq, channel: m.channel, sender: "@server", body, ts: Date.now() / 1000 });
    }
    toast(`#${m.seq} marked as fetched`);
  } catch (err) {
    btn.disabled = false;
    handleError(err);
  }
}

function leadActions(m, replies) {
  if (replyToOf(m.body) !== null) return false;
  const url = linkedinOf(m.body);
  if (!url) return false;
  const fetched = (replies || []).some((r) => replyToOf(r.body) === m.seq);
  const mark = handlerChannel(currentChannel()) && !fetched
    ? h("button", {
      class: "btn small", type: "button",
      title: "Reply \"fetched manually\": every LinkedIn handler skips this lead from now on",
      onclick: (e) => markFetched(m, url, e.currentTarget),
    }, "Mark fetched")
    : false;
  return h("div", { class: "job-actions lead-actions" }, copyButton(url, "Copy LinkedIn URL"), mark);
}

// Gone from the channel for good, with the answers that name it: a worker that
// has not been handed it yet never will be.
async function deleteMessage(m, replies) {
  const marks = (replies || []).filter((r) => replyToOf(r.body) === m.seq).length;
  if (!confirm(`Delete #${m.seq}?\n\nIt is removed from the channel for good`
      + (marks ? `, with the ${marks} repl${marks === 1 ? "y" : "ies"} attached to it` : "")
      + ". A worker that has not received it yet never will.")) return;
  try {
    const { deleted } = await api("DELETE", `/api/channels/${enc(m.channel)}/messages/${m.seq}`);
    const gone = new Set(deleted);
    if (state.feed.channel === m.channel) {
      state.feed.messages = state.feed.messages.filter((x) => !gone.has(x.seq));
      renderFeed(false);
    }
    toast(`#${m.seq} deleted`);
  } catch (err) { handleError(err); }
}

// The lead most recently fetched here, by a handler or by hand, brought into
// view. Older pages are loaded until it is there, because a handler working a
// backlog fetches leads from long before anything on screen.
async function focusLastFetched() {
  const channel = state.feed.channel;
  try {
    const { last } = await api("GET", `/api/channels/${enc(channel)}/last-fetched`);
    if (!last) return toast("Nothing in this channel has been fetched yet.");
    const find = () => document.querySelector(`#feed article.msg[data-seq="${last.seq}"]`);
    let el = find();
    while (!el && state.feed.channel === channel && state.feed.hasOlder
           && state.feed.messages.length && state.feed.messages[0].seq > last.seq) {
      const before = state.feed.messages[0].seq;
      await loadOlder();
      if (state.feed.messages[0].seq === before) break;
      el = find();
    }
    if (!el) return toast(`#${last.seq} is no longer in this channel.`, true);
    // Kept on the feed, not the element: the feed is redrawn as messages
    // arrive, and the highlight should outlive that.
    state.feed.focus = { seq: last.seq, until: Date.now() + 4000 };
    el.classList.add("focused");
    el.scrollIntoView({ block: "center" });
    toast(`Last fetched: #${last.seq}, marked by ${workerName(last.by) === "@server"
      ? "hand" : workerName(last.by)} ${clock(last.ts)}`);
  } catch (err) { handleError(err); }
}

function messageRow(m, replies) {
  const focus = state.feed.focus;
  const focused = focus && focus.seq === m.seq && Date.now() < focus.until;
  return h("article", { class: "msg" + (focused ? " focused" : ""), "data-seq": m.seq },
    h("div", { class: "msg-meta" },
      h("span", { class: "msg-sender" + (m.sender === "@server" ? " server" : ""),
                  title: m.sender }, workerName(m.sender)),
      h("span", {}, "#" + m.seq),
      h("time", { datetime: new Date(m.ts * 1000).toISOString(), title: new Date(m.ts * 1000).toLocaleString() }, clock(m.ts)),
      sourceTag(m.body),
      // The job this message was filed under. Worth showing on its own: an
      // answer that forgot to echo the job id is tied back by what it copied,
      // and this is where you can see whether that worked.
      m.job ? h("span", { class: "src job", title: "Filed under job " + m.job }, "job " + m.job) : false,
      h("button", {
        class: "btn icon send-again", title: "Send this again, to a worker or a chat",
        "aria-label": "Send this again, to a worker or a chat", onclick: () => sendAgain(m),
      }, "\u2192"),
      h("button", {
        class: "btn icon delete-msg", title: "Delete this item",
        "aria-label": `Delete #${m.seq}`, onclick: () => deleteMessage(m, replies),
      }, "\u2715")),
    messageBody(m.body),
    leadActions(m, replies),
    replies && replies.length
      ? h("div", { class: "replies" }, replies.map((r) => replyRow(r, m)))
      : false);
}

// An answer to something above it. Short by nature: who, when, and what they
// said, which is usually one word.
// What a worker says it did, under whichever name it used. "event" belongs
// here: a worker reporting {"event": "done"} was saying the same thing as one
// reporting {"status": "done"}, and was read as having said nothing at all.
const SAID_KEYS = ["status", "state", "result", "event", "outcome", "text", "message"];
// A worker that did several things reports them as a list. The list is the
// answer - without it a reply says only that there was one.
const RESULT_KEYS = ["repos", "results", "items", "outputs", "published", "created"];

function resultsIn(body) {
  if (!body || typeof body !== "object" || Array.isArray(body)) return [];
  for (const key of RESULT_KEYS) {
    const said = body[key];
    if (Array.isArray(said) && said.some((item) => item && typeof item === "object")) {
      return said.filter((item) => item && typeof item === "object");
    }
  }
  return [];
}

function replyRow(m, parent) {
  const body = m.body;
  const plain = body && typeof body === "object" && !Array.isArray(body);
  const said = plain
    ? String(SAID_KEYS.map((k) => body[k]).find((v) => v !== undefined && v !== null && v !== "")
      || "")
    : String(body ?? "");
  const done = /^(done|ok|complete|completed|success|succeeded|finished|merged)$/i.test(said.trim());
  // A link the card above already shows says nothing more here: a mark that
  // echoes its lead's profile is about that profile, which is the card.
  const shown = new Set(linksOf(parent?.body).map((l) => l.url));
  const links = linksOf(body).filter((l) => !shown.has(l.url));
  const results = resultsIn(body);
  // What it managed, where a worker counted. A failure above zero is the one
  // number that must not be read as a complete answer.
  const counts = plain
    ? [["done", body.completed], ["failed", body.failed], ["skipped", body.skipped]]
      .filter(([, n]) => typeof n === "number")
      .map(([what, n]) => h("span", { class: "fact" + (what === "failed" && n > 0 ? " bad" : "") },
        h("b", {}, what), String(n)))
    : [];
  return h("div", { class: "reply" },
    h("span", { class: "reply-mark" + (done ? " done" : "") }, done ? "\u2713" : "\u203a"),
    h("div", { class: "grow" },
      h("div", { class: "reply-said" },
        said ? h("span", { class: done ? "strong" : "" }, said) : h("span", { class: "muted" }, "replied"),
        h("span", { class: "muted small", title: m.sender }, "\u00b7 " + workerName(m.sender)),
        h("time", { class: "muted small", title: new Date(m.ts * 1000).toLocaleString() },
          "\u00b7 " + clock(m.ts))),
      counts.length ? h("div", { class: "job-facts" }, counts) : false,
      links.length
        ? h("div", { class: "job-links" }, links.map((l) =>
          h("a", { class: "link-chip", href: l.url, target: "_blank", rel: "noopener noreferrer",
                   title: l.url }, l.label)))
        : false,
      results.length
        ? h("ul", { class: "results" }, results.map((item) => {
          const own = linksOf(item);
          const failed = item.error || /^(failed|error)$/i.test(String(item.status || ""));
          return h("li", {},
            h("span", { class: "reply-mark" + (failed ? " bad" : " done") }, failed ? "!" : "\u2713"),
            h("span", { class: "strong truncate" },
              item.name || item.title || item.id || labelFor(own.length ? own[0].url : "")),
            own.length
              ? h("div", { class: "job-links" }, own.map((l) =>
                h("a", { class: "link-chip", href: l.url, target: "_blank",
                         rel: "noopener noreferrer", title: l.url }, l.label)))
              : false,
            item.error ? h("span", { class: "muted small" }, String(item.error)) : false);
        }))
        : false));
}

// --- live stream -----------------------------------------------------------
function setStream(status) {
  state.stream = status;
  renderStreamPill();
}

function stopStream() {
  state.streamCtrl?.abort();
  state.streamCtrl = null;
  clearInterval(state.pollTimer);
  state.pollTimer = 0;
}

// Without a stream the console asks instead. Slower than being told, but the
// difference only shows as a few seconds' delay on a count or a new message.
function startPolling(every = 4000) {
  clearInterval(state.pollTimer);
  setStream("polling");
  state.pollTimer = setInterval(() => {
    refreshAll();
    pollFeed();
  }, every);
}

// Ask only for what is new and append it, the way an event would have
// arrived. Re-rendering the channel instead replaces the whole view every few
// seconds: the feed blinks through "Loading messages...", the scroll position
// jumps, and anything half-typed in the composer is thrown away.
async function pollFeed() {
  if (state.view.kind !== "channel") return;
  const name = state.view.name;
  const last = state.feed.channel === name && state.feed.messages.length
    ? state.feed.messages[state.feed.messages.length - 1].seq
    : 0;
  try {
    const newer = await api("GET", `/api/channels/${enc(name)}/messages?after=${last}&limit=${PAGE}`);
    // Moved on, or the feed was replaced while the request was in flight.
    if (state.view.kind !== "channel" || state.view.name !== name || state.feed.channel !== name) return;
    const seen = new Set(state.feed.messages.map((m) => m.seq));
    const fresh = newer.filter((m) => !seen.has(m.seq));
    if (!fresh.length) return;
    mergeMessages(fresh);
    renderFeed(false);
  } catch {
    /* the next tick tries again; refreshAll reports anything that matters */
  }
}

const sleep = (ms, signal) => new Promise((resolve) => {
  const t = setTimeout(resolve, ms);
  signal.addEventListener("abort", () => { clearTimeout(t); resolve(); }, { once: true });
});

async function startStream() {
  stopStream();
  const ctrl = new AbortController();
  state.streamCtrl = ctrl;
  let backoff = 1000;
  let connectedBefore = false;

  while (!ctrl.signal.aborted) {
    setStream(connectedBefore ? "down" : "connecting");
    // One controller per attempt, so the watchdog can drop a silent connection
    // (a proxy that buffers, a laptop that slept) without stopping the loop.
    const attempt = new AbortController();
    const onAbort = () => attempt.abort();
    ctrl.signal.addEventListener("abort", onAbort, { once: true });
    let lastByte = Date.now();
    const watchdog = setInterval(() => { if (Date.now() - lastByte > 45000) attempt.abort(); }, 5000);
    try {
      const res = await fetch(state.url + "/api/stream", {
        headers: { Authorization: `Bearer ${state.token}` }, signal: attempt.signal, cache: "no-store",
      });
      if (res.status === 401) { signOut("The password was rejected."); return; }
      if (res.status === 404 || res.status === 405) { startPolling(); return; }
      if (!res.ok || !res.body) throw new Error(`stream answered ${res.status}`);
      setStream("live");
      backoff = 1000;
      if (connectedBefore) resync();          // catch up on whatever happened while disconnected
      connectedBefore = true;
      const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
      let buf = "";
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        lastByte = Date.now();
        buf += value.replace(/\r\n/g, "\n");
        let i;
        while ((i = buf.indexOf("\n\n")) >= 0) {
          const block = buf.slice(0, i);
          buf = buf.slice(i + 2);
          const data = block.split("\n").filter((l) => l.startsWith("data:")).map((l) => l.slice(5).replace(/^ /, "")).join("\n");
          if (!data) continue;
          try { onEvent(JSON.parse(data)); } catch (err) { console.warn("bad stream event", err); }
        }
      }
    } catch {
      /* network error or watchdog: retry below */
    } finally {
      clearInterval(watchdog);
      ctrl.signal.removeEventListener("abort", onAbort);
    }
    if (ctrl.signal.aborted) return;
    setStream("down");
    await sleep(backoff, ctrl.signal);
    backoff = Math.min(backoff * 2, 30000);
  }
}

function resync() {
  refreshAll();
  if (state.view.kind === "channel") renderChannelView(state.view.name);
}

function renderPresence() {
  renderOnlinePill();
  if (state.view.kind === "workers") renderWorkersTable();
  else if (state.view.kind === "channels") renderChannelsList();
  else { renderChannelHead(); renderMemberList(); }
}

function onEvent(ev) {
  switch (ev.kind) {
    case "hello":
      state.online = new Set(ev.online);
      renderPresence();
      break;
    case "worker":
      if (ev.online) state.online.add(ev.worker_id);
      else {
        state.online.delete(ev.worker_id);
        const w = state.workers.find((x) => x.worker_id === ev.worker_id);
        if (w) w.last_seen = ev.ts;
      }
      renderPresence();
      break;
    case "message": {
      const ch = state.channels.find((c) => c.name === ev.channel);
      if (ch) ch.messages += 1;
      if (state.view.kind === "channel" && state.view.name === ev.channel) addMessage(ev);
      else state.unread.set(ev.channel, (state.unread.get(ev.channel) || 0) + 1);
      renderSidebar();
      break;
    }
    case "changed":
      scheduleRefresh();
      break;
    case "resync":
      resync();
      break;
  }
}

// --- boot ------------------------------------------------------------------
window.addEventListener("hashchange", () => { if ($("#main")) setView(); });
setInterval(() => { if (state.view.kind === "workers") renderWorkersTable(); }, 30000);   // keep "last seen" honest

// The workspace is in the path and the view is in the hash, so Back moves
// between workspaces as well as between views.
window.addEventListener("popstate", () => {
  const name = workspaceFromUrl();
  if (name) enterWorkspace(name);
  else showHome();
});

(function boot() {
  const name = workspaceFromUrl();
  if (name) return enterWorkspace(name);

  // Anyone arriving with credentials from before workspaces existed keeps
  // working; their relay becomes a workspace named after its host.
  const saved = loadSaved();
  if (saved && !Object.keys(loadWorkspaces()).length) {
    const guess = (saved.url.replace(/^https?:\/\//, "").split(/[:/]/)[0] || "relay")
      .replace(/[^A-Za-z0-9_.-]/g, "-").slice(0, 64);
    saveWorkspace(guess, { name: guess, url: saved.url, token: saved.token });
    forget();
    return goToWorkspace(guess);
  }
  showHome();
})();
