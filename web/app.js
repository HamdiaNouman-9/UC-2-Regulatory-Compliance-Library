"use strict";

/* ============================================================== *
 *  Regulatory Compliance Library -- demo UI                       *
 *  Talks directly to apis/pipeline_api.py (real DB, no mocking).  *
 * ============================================================== */

const DEFAULT_API_BASE = "http://localhost:8000";
const DEFAULT_FORMFILL_BASE = "http://localhost:8100";

const state = {
  apiBase: localStorage.getItem("rcl_api_base") || DEFAULT_API_BASE,
  formfillBase: localStorage.getItem("rcl_formfill_base") || DEFAULT_FORMFILL_BASE,
  formfillListLoaded: false,
  // browse (grid) state
  currentFolder: null,       // folderEntry(): {id, title, type, kind, has_regulations, regulation_count, child_count} | null = roots
  folderPath: [],            // breadcrumb stack of the same shape
  // detail state
  selectedRegulationId: null,
  activeTab: "regulation",
  sidebarManuallyHidden: false,
  mode: "library", // "library" | "pipeline" | "alerts" | "model"
  currentModel: null,
  currentModelSpend: null, // this app's spend on currentModel, from /llm/usage
  modelList: [],
};

const $ = (sel, root) => (root || document).querySelector(sel);
const $$ = (sel, root) => Array.from((root || document).querySelectorAll(sel));

/* ---------------------------------------------------------------- *
 *  API client                                                       *
 * ---------------------------------------------------------------- */

async function api(path, params) {
  const url = new URL(state.apiBase.replace(/\/$/, "") + path);
  if (params) {
    Object.entries(params).forEach(([k, v]) => {
      if (v === undefined || v === null) return;
      url.searchParams.set(k, v);
    });
  }
  const res = await fetch(url.toString());
  if (!res.ok) {
    const body = await res.text().catch(() => "");
    throw new Error(`${res.status} ${res.statusText} -- ${body.slice(0, 200)}`);
  }
  return res.json();
}

async function apiPut(path, body) {
  const res = await fetch(state.apiBase.replace(/\/$/, "") + path, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    const d = data.detail;
    throw new Error(typeof d === "string" ? d : `${res.status} ${res.statusText}`);
  }
  return data;
}

async function apiPost(path, opts) {
  const res = await fetch(state.apiBase.replace(/\/$/, "") + path, {
    method: "POST",
    ...opts,
  });
  return res.json().catch(() => ({}));
}

// dynamic_crawler/formfill/api.py -- a SEPARATE service, its own port, Excel
// output only. Never the same base as the main MSSQL-backed api().
async function formfillGet(path, params) {
  const url = new URL(state.formfillBase.replace(/\/$/, "") + path);
  if (params) Object.entries(params).forEach(([k, v]) => {
    if (v !== undefined && v !== null) url.searchParams.set(k, v);
  });
  const res = await fetch(url.toString());
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.detail || `${res.status} ${res.statusText}`);
  return body;
}

async function formfillPost(path, params) {
  const url = new URL(state.formfillBase.replace(/\/$/, "") + path);
  if (params) Object.entries(params).forEach(([k, v]) => {
    if (v !== undefined && v !== null) url.searchParams.set(k, v);
  });
  const res = await fetch(url.toString(), { method: "POST" });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.detail || `${res.status} ${res.statusText}`);
  return body;
}

async function checkHealth() {
  const dot = $("#healthDot");
  try {
    const h = await api("/health");
    dot.classList.toggle("ok", !!h.success);
    dot.classList.toggle("bad", !h.success);
    dot.title = `DB: ${h.database}`;
  } catch (e) {
    dot.classList.add("bad");
    dot.title = "API unreachable: " + e.message;
  }
}

/* ---------------------------------------------------------------- *
 *  Small helpers                                                    *
 * ---------------------------------------------------------------- */

function esc(s) {
  return String(s == null ? "" : s).replace(/[&<>"']/g, (c) => (
    { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]
  ));
}

/* ---------------------------------------------------------------- *
 *  Stored HTML display (CHG-002)                                    *
 *                                                                   *
 *  Two layers, so that a bypass of one gains nothing:               *
 *    1. DOMPurify decides what is SHOWN. Same allowlist as the      *
 *       ingestion cleaner (utils/html_clean.py), read from          *
 *       html_allowlist.js, which `python -m utils.html_clean`       *
 *       generates. Links open in a new tab with noopener.           *
 *    2. A sandboxed iframe decides what can RUN: nothing. No        *
 *       scripts, no same-origin, no forms; a CSP inside the frame   *
 *       allows only images and inline styles.                       *
 *  Rows stored before CHG-001 were never cleaned, so this layer is  *
 *  not optional even though storage is now clean.                   *
 * ---------------------------------------------------------------- */

const HTML_DISPLAY_LIMIT = 200000;   // characters of CLEANED html shown

let _purifier = null;

/** A configured DOMPurify instance, or null when the library or the
 *  allowlist did not load (the caller then shows plain text, never raw html). */
function purifier() {
  if (_purifier) return _purifier;
  const list = window.HTML_ALLOWLIST;
  const DP = window.DOMPurify;
  if (!list || !Array.isArray(list.tags) || !list.attributes || !DP || !DP.isSupported) return null;

  const perTag = list.attributes;                 // {"*": [...], "a": [...], ...}
  const globalAttrs = new Set(perTag["*"] || []);
  const everyAttr = new Set();
  Object.values(perTag).forEach((arr) => arr.forEach((a) => everyAttr.add(a)));
  const dataImg = list.data_image_prefixes || [];
  // http/https/mailto/tel, or a relative url (no scheme), exactly as nh3 allows.
  const uriRe = new RegExp(
    "^(?:(?:" + list.url_schemes.join("|") + "):|[^a-z]|[a-z+.\\-]+(?:[^a-z+.\\-:]|$))", "i");

  const p = DP();                                 // own instance: hooks are per instance
  p.setConfig({
    ALLOWED_TAGS: list.tags,
    ALLOWED_ATTR: Array.from(everyAttr),          // per-tag narrowing in the hook below
    ALLOWED_URI_REGEXP: uriRe,
    ALLOW_DATA_ATTR: false,
    ALLOW_ARIA_ATTR: false,
    ALLOW_UNKNOWN_PROTOCOLS: false,
    KEEP_CONTENT: true,                           // a removed <form> keeps its words
    FORBID_CONTENTS: (list.clean_content_tags || []).concat(["svg", "math", "foreignobject", "template"]),
    // Parse as a BODY fragment, as nh3 does. Without this a leading <noscript>
    // or <style> is parsed in head mode and its text falls out into the body.
    FORCE_BODY: true,
    WHOLE_DOCUMENT: false,
  });
  p.addHook("uponSanitizeAttribute", (node, data) => {
    const tag = node.nodeName.toLowerCase();
    const name = data.attrName;
    if (!globalAttrs.has(name) && !(perTag[tag] || []).includes(name)) {
      data.keepAttr = false;                      // allowed somewhere, not on this tag
      return;
    }
    if (tag === "img" && name === "src") {
      const v = String(data.attrValue || "").trim().toLowerCase();
      if (v.startsWith("data:")) {
        if (dataImg.some((pfx) => v.startsWith(pfx))) data.forceKeepAttr = true;   // inline raster image
        else data.keepAttr = false;               // any other data: url
      }
    }
  });
  p.addHook("afterSanitizeAttributes", (node) => {
    if (node.nodeName === "A" && node.hasAttribute("href")) {
      node.setAttribute("target", "_blank");
      node.setAttribute("rel", list.link_rel || "noopener noreferrer");
    }
  });
  _purifier = p;
  return p;
}

/** Clean stored html for display. Returns {html, truncated}, or null when
 *  no sanitiser is available. Truncation happens AFTER cleaning, at a tag
 *  boundary, and the cut piece is re-parsed so no element is left open. */
function cleanStoredHtml(raw) {
  const p = purifier();
  if (!p) return null;
  let out = p.sanitize(String(raw || ""));
  let truncated = false;
  if (out.length > HTML_DISPLAY_LIMIT) {
    const cut = out.lastIndexOf(">", HTML_DISPLAY_LIMIT);
    out = p.sanitize(out.slice(0, cut > 0 ? cut + 1 : HTML_DISPLAY_LIMIT));
    truncated = true;
  }
  return { html: out, truncated };
}

/** Words only, for the fallback when the sanitiser is missing. DOMParser
 *  builds an inert document: nothing in it runs or is fetched. */
function textOfHtml(raw) {
  try {
    return new DOMParser().parseFromString(String(raw || ""), "text/html").body.textContent || "";
  } catch (e) {
    return "";
  }
}

// What the frame's own document looks like: the old .desc-box rules, inlined
// because the frame has no access to style.css (and must not: no same-origin).
const DESC_FRAME_CSS = [
  'html,body{margin:0;padding:16px 18px;font-family:-apple-system,"Segoe UI",Roboto,Helvetica,Arial,sans-serif;',
  'font-size:13.5px;line-height:1.6;color:#1f2937;background:#fcfdfe;word-wrap:break-word;}',
  "p{margin:0 0 10px 0} table{border-collapse:collapse;margin:8px 0} td,th{vertical-align:top}",
  "img{max-width:100%;height:auto} a{color:#0b7a78}",
].join("");

/** The sandboxed frame that shows cleaned html. `sandbox` with no
 *  allow-scripts and no allow-same-origin: the content cannot run code,
 *  reach this page, its storage or its API, or submit a form. Popups are
 *  allowed so links open in a new tab, and that tab escapes the sandbox so
 *  the regulator's own site works normally there. */
function descriptionFrame(cleanHtml) {
  const f = document.createElement("iframe");
  f.className = "desc-frame";
  f.setAttribute("sandbox", "allow-popups allow-popups-to-escape-sandbox");
  f.setAttribute("referrerpolicy", "no-referrer");
  f.setAttribute("title", "Stored document content");
  f.srcdoc =
    '<!doctype html><html><head><meta charset="utf-8">' +
    '<meta http-equiv="Content-Security-Policy" content="default-src \'none\'; img-src https: http: data:; style-src \'unsafe-inline\'; form-action \'none\'">' +
    '<base target="_blank"><style>' + DESC_FRAME_CSS + "</style></head><body>" +
    cleanHtml + "</body></html>";
  return f;
}

/** Fill the description box for a regulation: sandboxed frame when the
 *  sanitiser is available, escaped plain text when it is not, a note when
 *  there is nothing stored. */
function mountDescription(box, detail) {
  const raw = detail.document_html || "";
  if (!raw) {
    box.innerHTML = '<span style="color:var(--muted);">No stored document content for this regulation.</span>';
    return;
  }
  const cleaned = cleanStoredHtml(raw);
  if (!cleaned) {
    box.innerHTML =
      '<div class="desc-fallback-note">Sanitiser not loaded (vendor/purify.min.js or html_allowlist.js missing); showing text only.</div>' +
      "<div class=\"desc-text\">" + esc(textOfHtml(raw)) + "</div>";
    return;
  }
  box.classList.add("has-frame");
  box.innerHTML = "";
  box.appendChild(descriptionFrame(cleaned.html));
  if (cleaned.truncated) {
    const note = document.createElement("div");
    note.className = "desc-truncated-note";
    note.innerHTML =
      `Showing the first ${HTML_DISPLAY_LIMIT.toLocaleString()} characters of the cleaned page (${raw.length.toLocaleString()} stored). ` +
      `<a href="${esc(detail.document_url || "#")}" target="_blank" rel="noopener noreferrer">Open full source document</a>`;
    box.insertAdjacentElement("afterend", note);
  }
}

const DISPOSITIONS = {
  OBL:  { label: "Obligation",         cls: "badge-obl" },
  COND: { label: "Conditional",        cls: "badge-cond" },
  REG:  { label: "Regulator-Directed", cls: "badge-reg" },
  DEF:  { label: "Definition",         cls: "badge-def" },
  INFO: { label: "Informational",      cls: "badge-info" },
};

function priorityClass(p) {
  const key = (p || "").toLowerCase();
  if (key === "high") return "badge-high";
  if (key === "medium") return "badge-medium";
  if (key === "low") return "badge-low";
  return "badge-type";
}

function statusPillClass(statusText) {
  const s = (statusText || "").toLowerCase();
  if (s.includes("quarantine")) return "pill-held";              // CHG-008
  if (s.includes("in-force") || s.includes("active")) return "pill-in-force";
  if (s.includes("supersed") || s.includes("withdraw") || s.includes("repeal")) return "pill-superseded";
  return "pill-neutral";
}

function fmtDate(d) {
  if (!d) return null;
  return String(d).slice(0, 10);
}

function fmtYear(y) {
  if (y === null || y === undefined || y === "") return null;
  const n = Number(y);
  return Number.isFinite(n) ? String(Math.trunc(n)) : String(y);
}

/* ---------------------------------------------------------------- *
 *  What a category node IS (CHG-032)                                *
 *                                                                   *
 *  One node can own a document AND have sub-categories: "Banking   *
 *  Control Law" is stored with its full text and is also the parent *
 *  of 26 Article nodes. The DB's one-letter `type` (F/R) cannot say *
 *  "both", so the API now sends, per node, has_regulations /        *
 *  regulation_count, has_children / child_count and a derived       *
 *  `kind`: "folder", "document" or "both". Everything below renders *
 *  from `kind`. Until CHG-032 this page fetched every R node's       *
 *  children to decide its icon, gave up guessing past 60 cards, and *
 *  hid a node's own document the moment it had children to show.    *
 * ---------------------------------------------------------------- */

// The API's answer when it sends one; otherwise the same rule applied to
// the counts, or, against an API older than CHG-032, the type letter
// (R = document, anything else = folder), which is what this page did before.
function nodeKind(node) {
  if (node.kind) return node.kind;
  const hasRegs = !!node.has_regulations;
  const hasKids = typeof node.child_count === "number" ? node.child_count > 0 : node.type !== "R";
  if (hasRegs && hasKids) return "both";
  return hasRegs ? "document" : "folder";
}

// A folder with nothing beneath it and no document of its own leads
// nowhere (crawl-time navigation items that were never populated). It is
// dropped from a listing on the counts alone, with no fetch. A folder whose
// children are all such dead ends still shows and says "(empty)" when opened;
// the real fix for those belongs in the category data, not here.
function dropEmpty(nodes) {
  return nodes.filter((n) => !(nodeKind(n) === "folder" && n.child_count === 0));
}

// The node's own document(s), fetched only for a "both" node. Empty on a
// fetch failure so the children still render.
async function ownDocuments(categoryId) {
  try {
    return await fetchRegulationsForCategory(categoryId);
  } catch (e) {
    return [];
  }
}

/* ---------------------------------------------------------------- *
 *  Tree (left sidebar)                                              *
 * ---------------------------------------------------------------- */

const GLYPH_FOLDER = "&#128193;";
const GLYPH_DOC = "&#128196;";

// Folder icon for anything you can drill into; a "both" node adds a small
// document badge so the reader sees it also has text of its own.
function iconHtml(kind, cls) {
  const glyph = kind === "document" ? GLYPH_DOC : GLYPH_FOLDER;
  const badge = kind === "both"
    ? `<span class="kind-badge" title="Has its own document and sub-sections">${GLYPH_DOC}</span>`
    : "";
  return `<span class="${cls}">${glyph}${badge}</span>`;
}

function ownDocLi(reg) {
  const li = document.createElement("li");
  li.className = "own-doc";
  li.innerHTML = `
    <div class="tree-node">
      <span class="tree-caret" style="visibility:hidden">&#9656;</span>
      <span class="tree-icon">${GLYPH_DOC}</span>
      <span class="tree-label" title="${esc(reg.title || "")}">${esc(reg.title || "")}</span>
    </div>`;
  li.querySelector(".tree-node").addEventListener("click", (ev) => {
    ev.stopPropagation();
    $$(".tree-node.selected").forEach((n) => n.classList.remove("selected"));
    li.querySelector(".tree-node").classList.add("selected");
    openRegulation(reg.id);
  });
  return li;
}

function treeNodeLi(node) {
  const kind = nodeKind(node);
  const li = document.createElement("li");
  li.dataset.id = node.compliancecategory_id;
  li.dataset.type = node.type;
  li.dataset.kind = kind;

  const row = document.createElement("div");
  row.className = "tree-node";
  row.innerHTML = `
    <span class="tree-caret"${kind === "document" ? ' style="visibility:hidden"' : ""}>&#9656;</span>
    ${iconHtml(kind, "tree-icon")}
    <span class="tree-label" title="${esc(node.title)}">${esc(node.title)}</span>
    ${node.regulation_count ? `<span class="tree-count">${node.regulation_count}</span>` : ""}
  `;
  li.appendChild(row);

  const caret = row.querySelector(".tree-caret");
  const childUl = document.createElement("ul");
  childUl.classList.add("hidden");
  li.appendChild(childUl);

  let loaded = false;

  async function toggle() {
    // A document with nothing beneath it: nothing to expand, open it.
    if (kind === "document") {
      openRegulationForCategory(node);
      return;
    }
    if (!childUl.classList.contains("hidden")) {
      childUl.classList.add("hidden");
      caret.style.transform = "rotate(0deg)";
      return;
    }
    if (!loaded) {
      childUl.innerHTML = '<li class="tree-loading">Loading&hellip;</li>';
      childUl.classList.remove("hidden");
      try {
        const resp = await api(`/categories/children/${node.compliancecategory_id}`);
        const kids = dropEmpty(resp.data || []);
        childUl.innerHTML = "";
        // "both": the node's own document(s) come first, then the
        // sub-sections. Nothing is hidden and nothing is duplicated.
        if (kind === "both") {
          (await ownDocuments(node.compliancecategory_id)).forEach((reg) =>
            childUl.appendChild(ownDocLi(reg)));
        }
        if (!kids.length && !childUl.childElementCount) {
          // Genuinely empty in the DB (every child was a dead end). Say so,
          // or an empty expand looks identical to a stuck fetch.
          caret.style.visibility = "hidden";
          const emptyLi = document.createElement("li");
          emptyLi.className = "tree-loading";
          emptyLi.textContent = "(empty)";
          childUl.appendChild(emptyLi);
        }
        kids.forEach((k) => childUl.appendChild(treeNodeLi(k)));
        loaded = true;
      } catch (e) {
        childUl.innerHTML = `<li class="tree-loading">Failed to load</li>`;
      }
    } else {
      childUl.classList.remove("hidden");
    }
    caret.style.transform = "rotate(90deg)";
  }

  caret.addEventListener("click", (ev) => { ev.stopPropagation(); toggle(); });

  row.addEventListener("click", () => {
    $$(".tree-node.selected").forEach((n) => n.classList.remove("selected"));
    row.classList.add("selected");
    toggle();
  });

  return li;
}

async function renderTreeRoots() {
  const root = $("#treeRoot");
  root.innerHTML = '<li class="tree-loading">Loading&hellip;</li>';
  try {
    const resp = await api("/categories/roots");
    root.innerHTML = "";
    dropEmpty(resp.data || []).forEach((n) => root.appendChild(treeNodeLi(n)));
  } catch (e) {
    root.innerHTML = `<li class="tree-loading">Could not load categories: ${esc(e.message)}</li>`;
  }
}

$("#treeFilter").addEventListener("input", (ev) => {
  const q = ev.target.value.trim().toLowerCase();
  $$("#treeRoot li").forEach((li) => {
    const label = li.querySelector(":scope > .tree-node .tree-label");
    if (!label) return;
    const match = !q || label.textContent.toLowerCase().includes(q);
    li.style.display = match ? "" : "none";
  });
});

/* ---------------------------------------------------------------- *
 *  Browse view (folder grid)                                        *
 * ---------------------------------------------------------------- */

function setCrumbs(parts) {
  $("#crumbs").innerHTML = parts.map(esc).join('<span class="sep">/</span>');
}

async function fetchRegulationsForCategory(categoryId) {
  const resp = await api(`/regulations/by-category/${categoryId}`);
  return resp.data || [];
}

// The breadcrumb entry for a category node: what the grid pushes when a
// card is clicked and what the detail view pushes to browse a law's articles.
function folderEntry(node) {
  return { id: node.compliancecategory_id, title: node.title, type: node.type,
           kind: nodeKind(node), has_regulations: node.has_regulations,
           regulation_count: node.regulation_count, child_count: node.child_count };
}

async function renderBrowse(folder) {
  state.currentFolder = folder;
  state.selectedRegulationId = null;
  showBrowseView();

  const grid = $("#folderGrid");
  const emptyEl = $("#browseEmpty");
  grid.innerHTML = '<div class="loading">Loading&hellip;</div>';
  emptyEl.classList.add("hidden");

  $("#pageTitle").textContent = "COMPLIANCE LIBRARY REGULATIONS";
  const crumbParts = ["Compliance Radar", "Compliance Library Regulations",
    ...state.folderPath.map((f) => f.title)];
  setCrumbs(crumbParts);

  try {
    // A document with nothing beneath it: skip the redundant single-card
    // screen and open it directly, with no children fetch.
    if (folder && folder.kind === "document") {
      const regs = await fetchRegulationsForCategory(folder.id);
      if (regs.length) {
        openRegulation(regs[0].id);
        return;
      }
    }

    let kids = [];
    if (!folder) {
      kids = (await api("/categories/roots")).data || [];
    } else {
      kids = (await api(`/categories/children/${folder.id}`)).data || [];
    }
    kids = dropEmpty(kids);

    grid.innerHTML = "";

    // "both": the folder's own document(s) are the first cards, then the
    // sub-sections. Opening one pushes the folder again so Back returns to
    // this listing rather than to the level above it.
    if (folder && folder.kind === "both") {
      (await ownDocuments(folder.id)).forEach((reg) => {
        const card = document.createElement("div");
        card.className = "folder-card own-doc";
        card.title = "This entry's own document";
        card.innerHTML = `
          <span class="ic">${GLYPH_DOC}</span>
          <span class="lbl">${esc(reg.title || "")}</span>
        `;
        card.addEventListener("click", () => {
          state.folderPath.push(folder);
          openRegulation(reg.id);
        });
        grid.appendChild(card);
      });
    }

    kids.forEach((k) => {
      const kind = nodeKind(k);
      const card = document.createElement("div");
      card.className = "folder-card";
      card.dataset.kind = kind;
      card.innerHTML = `
        ${iconHtml(kind, "ic")}
        <span class="lbl">${esc(k.title)}</span>
        ${k.regulation_count ? `<span class="cnt">${k.regulation_count}</span>` : ""}
      `;
      card.addEventListener("click", () => {
        const entry = folderEntry(k);
        state.folderPath.push(entry);
        renderBrowse(entry);
      });
      grid.appendChild(card);
    });

    if (!grid.childElementCount) emptyEl.classList.remove("hidden");
  } catch (e) {
    grid.innerHTML = `<div class="error-box">Failed to load: ${esc(e.message)}</div>`;
  }
}

async function openRegulationForCategory(node) {
  try {
    const regs = await fetchRegulationsForCategory(node.compliancecategory_id);
    if (regs.length) {
      openRegulation(regs[0].id);
    }
  } catch (e) {
    alert("Could not load regulation for this category: " + e.message);
  }
}

function showBrowseView() {
  $("#browseView").classList.remove("hidden");
  $("#detailView").classList.add("hidden");
  $("#backBtn").classList.toggle("hidden", state.folderPath.length === 0);
  updateSidebarVisibility();
}

// The left tree and the browse grid are two independent navigators that
// don't stay in sync with each other (clicking one doesn't move the
// other) -- so, matching the reference screens, the tree only appears
// once a regulation is open (sibling-navigation context); the grid is
// the sole navigator on the plain browse screen.
function updateSidebarVisibility() {
  const show = state.selectedRegulationId !== null && !state.sidebarManuallyHidden;
  $("#sidebar").style.display = show ? "" : "none";
}

$("#backBtn").addEventListener("click", () => {
  state.selectedRegulationId = null;
  // Pop the folder we're leaving -- if it's a leaf-only category (the
  // common case: a folder whose only content is one regulation), it
  // auto-opens that regulation the moment it's rendered, so re-rendering
  // it here without popping first would bounce straight back into the
  // regulation Back was meant to leave.
  state.folderPath.pop();
  renderBrowse(state.folderPath.length ? state.folderPath[state.folderPath.length - 1] : null);
});

/* ---------------------------------------------------------------- *
 *  Detail view -- Regulation tab                                    *
 * ---------------------------------------------------------------- */

function attachmentsList(detail) {
  const meta = detail.extra_meta || {};
  const links = String(meta.attachment_links || "").split("|").map((s) => s.trim()).filter(Boolean);
  const titles = String(meta.file_titles || "").split("|").map((s) => s.trim()).filter(Boolean);
  const rows = [];
  if (detail.document_url) rows.push({ label: detail.title || "Document", url: detail.document_url });
  links.forEach((url, i) => rows.push({ label: titles[i] || url.split("/").pop(), url }));
  if (!rows.length) return "<p style='color:var(--muted); font-size:12.5px;'>No attached documents on file.</p>";
  return `<ul class="attach-list">${rows.map((r) =>
    `<li>&#128206; <a href="${esc(r.url)}" target="_blank" rel="noopener">${esc(r.label)}</a></li>`).join("")}</ul>`;
}

function metaChips(detail) {
  const meta = detail.extra_meta || {};
  const labelled = {
    status: "Regulator status", sector: "Sector", doc_type: "Type", law: "Parent law",
    resolution_number: "Resolution No.", scope_of_application: "Scope",
    beneficiaries: "Beneficiaries", issue_date_hijri: "Issue date (Hijri)",
    release_date: "Release date", execution_date: "Execution date",
    last_update: "Last update", superseded_by: "Superseded by",
  };
  const chips = Object.entries(labelled)
    .filter(([k]) => meta[k])
    .map(([k, label]) => `<span class="meta-chip"><b>${esc(label)}:</b>${esc(meta[k])}</span>`);
  return chips.length ? `<div class="meta-chip-row">${chips.join("")}</div>` : "";
}

// CHG-032: a document whose category has sub-categories is a law or section
// whose articles are filed beneath it. The way back down to them.
function subSectionsNote(detail) {
  const cat = detail.category_info || {};
  const n = Number(cat.child_count || 0);
  if (!n || !cat.id) return "";
  return `<div class="sub-sections-note">${GLYPH_FOLDER} Contains ${n} sub-section${n === 1 ? "" : "s"}
    <a href="#" id="browseSubSections">Browse them</a></div>`;
}

function browseSubSections(detail) {
  const cat = detail.category_info || {};
  const entry = { id: cat.id, title: cat.title || detail.title || "", type: cat.type,
                  kind: "both", has_regulations: true, child_count: Number(cat.child_count || 0) };
  state.folderPath.push(entry);
  renderBrowse(entry);
}

function renderRegulationTab(detail) {
  const meta = detail.extra_meta || {};
  const statusText = meta.status || detail.status || "";
  const pillCls = statusPillClass(statusText);

  $("#tab-regulation").innerHTML = `
    <div class="reg-header">
      <div>
        <div class="reg-title">${esc(detail.title || "(untitled)")}</div>
        <div class="reg-subline">&#127970; ${esc(detail.regulator || "")} ${detail.source_system ? " / " + esc(detail.source_system) : ""}</div>
        ${detail.reference_no ? `<div class="reg-refno">Ref No: ${esc(detail.reference_no)}</div>` : ""}
      </div>
      ${statusText ? `<span class="pill ${pillCls}">${esc(statusText)}</span>` : ""}
    </div>

    ${metaChips(detail)}
    ${subSectionsNote(detail)}

    <div class="section-label">&#128196; Description</div>
    <div class="desc-box" id="descBox"></div>

    <div class="footer-cards">
      <div class="foot-card">
        <div class="fc-title">&#128279; Source</div>
        ${detail.document_url ? `<a href="${esc(detail.document_url)}" target="_blank" rel="noopener">View document</a>` : "<span style='color:var(--muted); font-size:13px;'>No document URL</span>"}
        ${detail.source_page_url ? `<div class="fc-row"><a href="${esc(detail.source_page_url)}" target="_blank" rel="noopener">Source page</a></div>` : ""}
      </div>
      <div class="foot-card">
        <div class="fc-title">&#128197; Publication</div>
        <div class="fc-row"><b>Published:</b> ${esc(fmtDate(detail.published_date) || "-")}</div>
        <div class="fc-row"><b>Created:</b> ${esc(fmtDate(detail.created_at) || "-")}</div>
        <div class="fc-row"><b>Updated:</b> ${esc(fmtDate(detail.updated_at) || "-")}</div>
      </div>
      <div class="foot-card">
        <div class="fc-title">&#8505;&#65039; Metadata</div>
        <div class="fc-row"><b>Year:</b> ${esc(fmtYear(detail.year) || "-")}</div>
        <div class="fc-row"><b>Department:</b> ${esc(detail.department || "-")}</div>
        <div class="fc-row"><b>Category:</b> ${esc(detail.category || "-")}</div>
      </div>
    </div>

    <div class="section-label">&#128193; Attached documents</div>
    ${attachmentsList(detail)}
  `;
  // The stored html never goes through the template string above: it is
  // cleaned and mounted in a sandboxed frame here (CHG-002).
  mountDescription($("#descBox"), detail);
  const link = $("#browseSubSections");
  if (link) link.addEventListener("click", (ev) => { ev.preventDefault(); browseSubSections(detail); });
}

/* ---------------------------------------------------------------- *
 *  Detail view -- Requirements & Activities tab                     *
 * ---------------------------------------------------------------- */

function renderActivityCard(a, idx) {
  const evidence = a.evidence_expected || [];
  return `
    <div class="act-card">
      <div class="act-num">${idx}</div>
      <div class="act-body">
        <div class="act-title">${esc(a.title)}</div>
        ${a.description ? `<div class="act-desc">${esc(a.description)}</div>` : ""}
        <div class="act-badges">
          ${a.priority ? `<span class="badge ${priorityClass(a.priority)}">${esc(a.priority)}</span>` : ""}
          ${a.frequency_type ? `<span class="badge badge-type">${esc(a.frequency_type)}${a.frequency && a.frequency !== a.frequency_type ? " &middot; " + esc(a.frequency) : ""}</span>` : ""}
          ${a.suggested_activity_type ? `<span class="badge badge-type">${esc(a.suggested_activity_type)}</span>` : ""}
        </div>
        <div class="act-meta">${a.suggested_department ? "&#128100; " + esc(a.suggested_department) : ""}</div>
        ${evidence.length ? `<div class="act-evidence"><b>Evidence expected:</b><ul>${evidence.map((e) => `<li>${esc(e)}</li>`).join("")}</ul></div>` : ""}
      </div>
    </div>
  `;
}

function renderRequirementCard(req) {
  const disp = DISPOSITIONS[req.disposition] || null;
  const spanStatus = req.superseded_in_version_id ? "Superseded" : "Active";
  const activities = req.activities || [];

  const card = document.createElement("div");
  card.className = "req-card";
  card.innerHTML = `
    <div class="req-card-head">
      <span class="req-caret">&#9656;</span>
      <span class="req-refkey">${esc(req.ref_key || req.requirement_id)}</span>
      <span class="req-title">${esc(req.title)}</span>
      <div class="req-badges">
        ${disp ? `<span class="badge ${disp.cls}">${esc(disp.label)}</span>` : ""}
        ${req.requirement_type ? `<span class="badge badge-type">${esc(req.requirement_type)}</span>` : ""}
        <span class="pill ${statusPillClass(spanStatus)}">${spanStatus}</span>
      </div>
    </div>
    <div class="req-card-body">
      <div class="req-fact-row">
        ${req.actor ? `<span><b>Actor:</b> ${esc(req.actor)}</span>` : ""}
        ${req.nature ? `<span><b>Nature:</b> ${esc(req.nature)}</span>` : ""}
        ${req.disposition_reason ? `<span><b>Why:</b> ${esc(req.disposition_reason)}</span>` : ""}
      </div>
      ${req.description ? `<div class="req-desc">${esc(req.description)}</div>` : ""}
      ${req.condition_text ? `<div class="req-desc"><b>Condition:</b> ${esc(req.condition_text)}</div>` : ""}
      ${req.source_reference ? `<div class="req-desc" style="color:var(--muted); font-size:12px;">&#128278; ${esc(req.source_reference)}</div>` : ""}

      <div class="act-section-label">Activities (${activities.length})</div>
      ${activities.length
        ? `<div class="act-list">${activities.map((a, i) => renderActivityCard(a, i + 1)).join("")}</div>`
        : `<div class="no-activities">No activities designed for this requirement yet.</div>`}
    </div>
  `;
  card.querySelector(".req-card-head").addEventListener("click", () => {
    card.classList.toggle("open");
  });
  return card;
}

const capitalize = (s) => s.charAt(0).toUpperCase() + s.slice(1);

async function loadRequirementsTab(regId, regTitle) {
  const container = $("#tab-reqact");
  container.innerHTML = `
    <div class="reqact-toolbar">
      <label style="font-size:12.5px; color:var(--muted);">
        <input type="checkbox" id="activeOnlyToggle" checked> Active only (hide superseded spans)
      </label>
      <select id="natureFilter" class="btn-sm">
        <option value="">All natures</option>
      </select>
      <button class="btn-sm" id="refreshReqBtn">Refresh</button>
      <button class="btn-sm primary" id="runAnalysisBtn">Run requirement/activity analysis</button>
      <span class="count" id="reqCount"></span>
    </div>
    <div id="analysisLog" class="analysis-log hidden"></div>
    <div class="req-list" id="reqList"><div class="loading">Loading&hellip;</div></div>
  `;

  let allReqs = [];

  function renderList() {
    const listEl = $("#reqList");
    const natureVal = $("#natureFilter").value;
    const filtered = natureVal ? allReqs.filter((r) => r.nature === natureVal) : allReqs;
    $("#reqCount").textContent = natureVal
      ? `${filtered.length} of ${allReqs.length} requirement(s)`
      : `${allReqs.length} requirement(s)`;
    listEl.innerHTML = "";
    if (!filtered.length) {
      listEl.innerHTML = allReqs.length
        ? `<div class="empty-state">No requirements have nature "${esc(natureVal)}".</div>`
        : `<div class="empty-state">No requirements stored yet for "${esc(regTitle)}".
            Use "Run requirement/activity analysis" above to extract them from the stored document.</div>`;
      return;
    }
    filtered.forEach((r) => listEl.appendChild(renderRequirementCard(r)));
  }

  async function load() {
    const activeOnly = $("#activeOnlyToggle").checked;
    const listEl = $("#reqList");
    listEl.innerHTML = '<div class="loading">Loading&hellip;</div>';
    try {
      const resp = await api(`/regulation/${regId}/requirements`, { active_only: activeOnly });
      allReqs = resp.data || [];

      // Options reflect whatever nature values are actually present on
      // this regulation's requirements, not a hardcoded list.
      const natureSelect = $("#natureFilter");
      const keepVal = natureSelect.value;
      const natures = Array.from(new Set(allReqs.map((r) => r.nature).filter(Boolean))).sort();
      natureSelect.innerHTML = '<option value="">All natures</option>' +
        natures.map((n) => `<option value="${esc(n)}">${esc(capitalize(n))}</option>`).join("");
      if (natures.includes(keepVal)) natureSelect.value = keepVal;

      renderList();
    } catch (e) {
      listEl.innerHTML = `<div class="error-box">Failed to load requirements: ${esc(e.message)}</div>`;
    }
  }

  $("#activeOnlyToggle").addEventListener("change", load);
  $("#natureFilter").addEventListener("change", renderList);
  $("#refreshReqBtn").addEventListener("click", load);
  $("#runAnalysisBtn").addEventListener("click", () => runAnalysis(regId, load));

  await load();
}

// Mirrors the 3 stages the backend actually walks through in
// _run_requirement_activity_analysis_for_regulation (apis/pipeline_api.py):
// pull text out of the document/attachments, run Stage A (requirements),
// then Stage B (activities). "queued" is the state right after triggering,
// before the background thread has picked a stage yet.
const ANALYSIS_STEPS = [
  { key: "extracting_text", label: "Extracting text from PDF" },
  { key: "generating_requirements", label: "Generating requirements" },
  { key: "generating_activities", label: "Generating activities" },
];

function renderAnalysisLog(stage, note) {
  const el = $("#analysisLog");
  el.classList.remove("hidden");
  const order = ANALYSIS_STEPS.map((s) => s.key);
  const currentIdx = stage === "done" ? order.length : order.indexOf(stage); // -1 while "queued"
  el.innerHTML = ANALYSIS_STEPS.map((s, i) => {
    let cls = "pending", icon = "&#9675;";
    if (currentIdx > i) { cls = "done"; icon = "&#10003;"; }
    else if (i === currentIdx) { cls = "active"; icon = '<span class="log-spinner"></span>'; }
    return `<div class="log-step ${cls}"><span class="log-icon">${icon}</span><span class="log-text">${esc(s.label)}</span></div>`;
  }).join("") + (note ? `<div class="log-note">${esc(note)}</div>` : "");
}

function renderAnalysisError(message) {
  const el = $("#analysisLog");
  el.classList.remove("hidden");
  el.innerHTML = `<div class="log-step failed"><span class="log-icon">&#10007;</span><span class="log-text">${esc(message)}</span></div>`;
}

async function runAnalysis(regId, onDone) {
  const btn = $("#runAnalysisBtn");
  btn.disabled = true;
  renderAnalysisLog("queued", "Starting…");
  try {
    const started = await apiPost(`/regulation/${regId}/analyze`);
    if (started && started.state === "held") {                     // CHG-008
      renderAnalysisError("Held for review: " + (started.reason || "quarantined by the injection guard") + ". Accept the row in the block above to release it.");
      btn.disabled = false;
      return;
    }
    let attempts = 0;
    const poll = async () => {
      attempts += 1;
      const st = await api(`/regulation/${regId}/analyze`);
      if (st.state === "done") {
        renderAnalysisLog("done", `Done -- ${st.requirements_extracted || 0} requirement(s), ${st.activities_extracted || 0} activity(ies) extracted.`);
        btn.disabled = false;
        onDone();
        return;
      }
      if (st.state === "failed") {
        renderAnalysisError(`Analysis failed: ${st.error || "unknown error"}`);
        btn.disabled = false;
        return;
      }
      if (attempts > 150) {
        renderAnalysisLog(st.stage || "queued", "Still running after several minutes -- check back later or click Refresh.");
        btn.disabled = false;
        return;
      }
      renderAnalysisLog(st.stage || "queued");
      setTimeout(poll, 4000);
    };
    setTimeout(poll, 1500);
  } catch (e) {
    renderAnalysisError("Could not start analysis: " + e.message);
    btn.disabled = false;
  }
}

/* ---------------------------------------------------------------- *
 *  Detail view -- shell / tabs                                      *
 * ---------------------------------------------------------------- */

function switchTab(tabName) {
  state.activeTab = tabName;
  $$(".tab-btn").forEach((b) => b.classList.toggle("active", b.dataset.tab === tabName));
  $("#tab-regulation").classList.toggle("hidden", tabName !== "regulation");
  $("#tab-reqact").classList.toggle("hidden", tabName !== "reqact");
}

$$(".tab-btn").forEach((btn) => btn.addEventListener("click", () => switchTab(btn.dataset.tab)));

async function openRegulation(regId) {
  state.selectedRegulationId = regId;
  $("#browseView").classList.add("hidden");
  $("#detailView").classList.remove("hidden");
  $("#backBtn").classList.remove("hidden");
  $("#pageTitle").textContent = "REGULATION DETAILS";
  setCrumbs(["Compliance Radar", "Compliance Library Regulations", "Regulation Details"]);
  updateSidebarVisibility();
  switchTab("regulation");
  $("#tab-regulation").innerHTML = '<div class="loading">Loading&hellip;</div>';
  $("#tab-reqact").innerHTML = "";

  try {
    const resp = await api(`/regulation/${regId}`);
    const detail = resp.data;
    renderRegulationTab(detail);
    await renderReviewHold(regId);                                 // CHG-008
    setCrumbs((detail.doc_path && detail.doc_path.length) ? detail.doc_path : ["Compliance Radar", detail.title || "Regulation"]);
    await loadRequirementsTab(regId, detail.title || "");
  } catch (e) {
    $("#tab-regulation").innerHTML = `<div class="error-box">Failed to load regulation ${regId}: ${esc(e.message)}</div>`;
  }
}

/* ---------------------------------------------------------------- *
 *  Formfill / generic-crawler sources (dynamic_crawler/formfill) -- *
 *  the ONLY trigger path now (the old direct SBP/SECP/SAMA/CBB      *
 *  MSSQL pipeline trigger was removed as stale). Separate service,  *
 *  Excel-only output -- see api.py's own docstring. Covers MISA,    *
 *  ZATCA, MOH, SDAIA, SIMAH, Tadawul, GOSI, CBB/CBE/CMA/LLOC/MC/     *
 *  MLCU/RERA/SIO's generic-crawler configs, etc. -- everything      *
 *  actually configured in the codebase.                             *
 * ---------------------------------------------------------------- */

const pipelineRunHistory = []; // session-only: {regulator, startedAt, status, message}

function renderPipelineHistory() {
  const el = $("#pipelineHistory");
  if (!pipelineRunHistory.length) {
    el.innerHTML = '<div class="empty-state">No pipelines triggered yet this session.</div>';
    return;
  }
  el.innerHTML = pipelineRunHistory.map((h) => `
    <div class="pipeline-run-row">
      <span class="pr-regulator">${esc(h.regulator)}</span>
      <span class="pr-status-${h.status}">${h.status.toUpperCase()}</span>
      <span class="pr-time">started ${esc(h.startedAt)}</span>
      <span class="pr-msg" title="${esc(h.message || "")}">${esc(h.message || "")}</span>
    </div>
  `).join("");
}

async function checkFormfillHealth() {
  const dot = $("#formfillHealthDot");
  try {
    await formfillGet("/");
    dot.classList.add("ok");
    dot.classList.remove("bad");
    dot.title = "Formfill API connected";
  } catch (e) {
    dot.classList.add("bad");
    dot.classList.remove("ok");
    dot.title = "Formfill API unreachable: " + e.message;
  }
}

// A run only reports new/modified/unchanged relative to whatever's already
// in ITS workbook -- a fresh filename has nothing to compare against, so
// the first run against any workbook always comes back "all new". Reusing
// the same name across runs is what makes "no new updates" reachable at
// all, so each source gets a stable default name instead of a random one.
function defaultFormfillWorkbook(name) {
  return `${name}.xlsx`;
}

async function loadFormfillSources() {
  const sel = $("#formfillSourceSelect");
  sel.innerHTML = '<option value="">Loading&hellip;</option>';
  await checkFormfillHealth();
  try {
    const [forms, sources] = await Promise.all([
      formfillGet("/forms"), formfillGet("/sources"),
    ]);
    const formOpts = Object.entries(forms)
      .map(([name, info]) => `<option value="form:${esc(name)}">${esc(info.regulator || name)} -- ${esc(name)}${info.approved ? "" : " (unapproved)"}</option>`)
      .join("");
    const sourceOpts = Object.entries(sources)
      .filter(([, info]) => !info.error)
      .map(([reg, info]) => `<option value="source:${esc(reg)}">${esc(reg)} (${info.n_sources} source${info.n_sources === 1 ? "" : "s"})${info.disabled ? " (disabled)" : ""}</option>`)
      .join("");
    sel.innerHTML =
      `<optgroup label="Form-shape sources (dynamic_crawler/hints)">${formOpts}</optgroup>` +
      `<optgroup label="Generic-crawler sources (config/sources)">${sourceOpts}</optgroup>`;
    state.formfillListLoaded = true;
    if (sel.value) {
      const [, name] = sel.value.split(/:(.+)/);
      $("#formfillWorkbookInput").value = defaultFormfillWorkbook(name);
    }
  } catch (e) {
    sel.innerHTML = `<option value="">Failed to load: ${esc(e.message)}</option>`;
  }
}

function renderFormfillResult(report) {
  const el = $("#formfillResult");
  const c = report.classified || {};
  const changed = (c.new || 0) + (c.modified || 0) + (c.disappeared || 0);
  const noUpdates = !!report.skipped || changed === 0;

  const summary = noUpdates
    ? `No new updates found for ${esc(report.regulator || "this source")} -- ` +
      `${report.crawled != null ? report.crawled : (c.unchanged || 0)} document(s) checked, all unchanged.`
    : `Found updates for ${esc(report.regulator || "this source")}: ` +
      `${c.new || 0} new, ${c.modified || 0} modified, ${c.disappeared || 0} disappeared ` +
      `(${c.unchanged || 0} unchanged).`;

  el.innerHTML = `
    <div class="ff-outcome ${noUpdates ? "no-updates" : "has-updates"}">
      ${noUpdates ? "&#10003;" : "&#9888;"} ${summary}
      <div class="ff-counts">
        crawled ${report.crawled ?? "?"} in ${report.seconds ?? "?"}s
        ${report.crawl_reused ? " -- reused an existing crawl" : " -- crawled the live site just now"}
        ${report.seeded_from_production_db ? ` -- checked against ${report.seeded_from_production_db} existing record(s) in the production DB` : ""}
        ${report.excel_download ? ` -- <a href="${state.formfillBase.replace(/\/$/, "")}${esc(report.excel_download)}" target="_blank" rel="noopener">download the Excel report</a>` : ""}
      </div>
    </div>
    <details class="ff-details">
      <summary>Full report JSON</summary>
      <pre>${esc(JSON.stringify(report, null, 2))}</pre>
    </details>
  `;
}

$("#formfillSourceSelect").addEventListener("change", () => {
  const val = $("#formfillSourceSelect").value;
  if (!val) return;
  const [kind, name] = val.split(/:(.+)/);
  $("#formfillWorkbookInput").value = defaultFormfillWorkbook(name);
  // The headed-browser option only exists for form-shape sources -- the
  // generic-crawler sources don't use Playwright, so there's no window to show.
  const headedCheckbox = $("#formfillHeaded");
  const isForm = kind === "form";
  headedCheckbox.disabled = !isForm;
  if (!isForm) headedCheckbox.checked = false;
  $("#formfillHeadedLabel").style.opacity = isForm ? "1" : ".5";
});

async function runFormfillTrigger() {
  const sel = $("#formfillSourceSelect");
  const val = sel.value;
  if (!val) return;
  const [kind, name] = val.split(/:(.+)/);
  const btn = $("#runFormfillBtn");
  const reuseLast = $("#formfillReuseLast").checked;
  const headed = $("#formfillHeaded").checked;
  const analyse = $("#formfillAnalyse").checked;
  const checkAgainstDb = $("#formfillCheckDb").checked;
  const workbook = $("#formfillWorkbookInput").value.trim() || undefined;

  const willShowBrowser = kind === "form" && headed && !reuseLast;
  const entry = {
    regulator: name, startedAt: new Date().toLocaleTimeString(), status: "running",
    message: reuseLast ? "replaying last crawl"
      : willShowBrowser ? "crawling live -- a browser window should open on this machine"
      : "crawling the live site -- can take a while",
  };
  pipelineRunHistory.unshift(entry);
  renderPipelineHistory();

  btn.disabled = true;
  $("#formfillResult").innerHTML = `<div class="loading">Running ${esc(name)}&hellip; ` +
    (willShowBrowser ? "a browser window should pop up on this machine any moment -- watch for it."
      : `this crawls the live site if "reuse last crawl" is off, so it can take a while.`) +
    `</div>`;
  try {
    const report = kind === "form"
      ? await formfillPost(`/trigger/${encodeURIComponent(name)}`, { reuse_last: reuseLast, analyse, workbook, headed, check_against_db: checkAgainstDb })
      : await formfillPost(`/trigger/source/${encodeURIComponent(name)}`, { analyse, workbook, check_against_db: checkAgainstDb }); // no reuse_last on this endpoint -- always crawls, no headed browser (no Playwright here)
    renderFormfillResult(report);
    const c = report.classified || {};
    const changed = (c.new || 0) + (c.modified || 0) + (c.disappeared || 0);
    entry.status = "done";
    entry.message = (!!report.skipped || changed === 0)
      ? "no new updates found"
      : `${c.new || 0} new, ${c.modified || 0} modified, ${c.disappeared || 0} disappeared`;
  } catch (e) {
    entry.status = "error";
    entry.message = e.message;
    $("#formfillResult").innerHTML = `<div class="error-box">Run failed: ${esc(e.message)}</div>`;
  }
  renderPipelineHistory();
  btn.disabled = false;
}

$("#runFormfillBtn").addEventListener("click", runFormfillTrigger);
$("#refreshFormfillListBtn").addEventListener("click", loadFormfillSources);

const formfillBaseInput = $("#formfillBaseInput");
formfillBaseInput.value = state.formfillBase;
formfillBaseInput.addEventListener("change", () => {
  state.formfillBase = formfillBaseInput.value.trim() || DEFAULT_FORMFILL_BASE;
  localStorage.setItem("rcl_formfill_base", state.formfillBase);
  state.formfillListLoaded = false;
  loadFormfillSources();
});

/* ---------------------------------------------------------------- *
 *  Alerts view                                                      *
 * ---------------------------------------------------------------- */

async function loadAlerts() {
  const box = $("#alertsResult");
  box.innerHTML = '<div class="muted-note">Checking&hellip;</div>';
  try {
    const r = await api("/monitoring/staleness");
    $("#alertsCheckedAt").textContent = "Checked " + new Date(r.checked_at).toLocaleString();
    if (!r.stale.length) {
      box.innerHTML = '<div class="ok-banner">Every regulator is within its interval.</div>';
      return;
    }
    box.innerHTML = r.stale.map(x => {
      const when = x.last_update
        ? `${x.days_since} days ago (${esc(x.last_update.slice(0, 10))})`
        : "never updated";
      return `<div class="alert-row">
        <span class="alert-name">${esc(x.regulator)}</span>
        <span>${when}</span>
        <span class="alert-meta">allowed ${esc(String(x.limit_days))} days</span></div>`;
    }).join("");
  } catch (e) {
    box.innerHTML = `<div class="err-banner">Could not load alerts: ${esc(e.message)}</div>`;
  }
}

/* ---------------------------------------------------------------- *
 *  Model & usage view                                               *
 * ---------------------------------------------------------------- */

// OpenRouter prices are USD per token; show them per million, the unit everyone quotes.
const per1m = v => (v == null || v === "" ? "?" : "$" + (parseFloat(v) * 1e6).toFixed(2));
const fmtCtx = n => (n ? (n >= 1000 ? Math.round(n / 1000) + "K" : String(n)) + " tokens" : "n/a");
const modelInfo = id => state.modelList.find(m => m.id === id) || null;

// The dashboard's top row: what the model is and what it costs.
function renderModelTiles() {
  const m = modelInfo(state.currentModel);
  const spend = state.currentModelSpend;
  $("#modelName").textContent = state.currentModel || "...";
  const chip = ([k, v]) =>
    `<div class="dash-chip"><span class="k">${esc(k)}</span><span class="v">${esc(String(v))}</span></div>`;
  $("#modelTiles").innerHTML = [
    ["Input / 1M", m ? per1m(m.prompt_price) : "n/a"],
    ["Output / 1M", m ? per1m(m.completion_price) : "n/a"],
    ["Context", m ? fmtCtx(m.context_length) : "n/a"],
    ["Spent by this app", spend == null ? "n/a" : "$" + Number(spend).toFixed(4)],
  ].map(chip).join("");
}

// Price of whatever is highlighted in the picker, before it is saved.
function renderModelPreview() {
  const id = $("#modelSelect").value;
  const m = modelInfo(id);
  $("#modelPreview").textContent = m
    ? `${m.id}: input ${per1m(m.prompt_price)} / output ${per1m(m.completion_price)} per 1M tokens, ` +
      `${fmtCtx(m.context_length)} context`
    : "";
}

function fillModelSelect() {
  const q = $("#modelSearchInput").value.trim().toLowerCase();
  const list = state.modelList.filter(m =>
    !q || m.id.toLowerCase().includes(q) || (m.name || "").toLowerCase().includes(q));
  $("#modelSelect").innerHTML = list.slice(0, 300).map(m =>
    `<option value="${esc(m.id)}"${m.id === state.currentModel ? " selected" : ""}>` +
    `${esc(m.id)}  (in ${per1m(m.prompt_price)} / out ${per1m(m.completion_price)} per 1M)</option>`
  ).join("") || '<option value="">No matches</option>';
  renderModelPreview();
}

async function loadModelPanel() {
  const msg = $("#modelMsg");
  msg.textContent = "";
  try {
    state.currentModel = (await api("/llm/settings")).model;
  } catch (e) {
    msg.textContent = "Could not read current model: " + e.message;
  }
  try {
    if (!state.modelList.length) state.modelList = (await api("/llm/models")).models;
    fillModelSelect();
  } catch (e) {
    msg.textContent = "Could not load OpenRouter model list: " + e.message;
  }
  renderModelTiles();
  loadUsage();
}

async function saveModel() {
  const id = $("#modelSelect").value;
  const msg = $("#modelMsg");
  if (!id) return;
  const btn = $("#saveModelBtn");
  btn.disabled = true;
  try {
    const r = await apiPut("/llm/settings", { model: id });
    state.currentModel = r.model;
    msg.textContent = "Saved. " + (r.note || "");
    loadUsage(); // re-derive "spent on it" for the newly chosen model
  } catch (e) {
    msg.textContent = "Not saved: " + e.message;
  } finally {
    btn.disabled = false;
  }
}

async function loadUsage() {
  const box = $("#usageResult");
  box.innerHTML = '<div class="muted-note">Loading&hellip;</div>';
  try {
    const group = $("#usageGroupSelect").value;
    // This app's usage only. include_openrouter=false skips the whole-key
    // figures, which the dashboard doesn't show, so there is no reason to
    // spend two outbound OpenRouter calls on every refresh.
    const fetchUsage = g => api("/llm/usage", { group_by: g, include_openrouter: false });
    const byModel = await fetchUsage("model");
    const u = group === "model" ? byModel : await fetchUsage(group);
    const usd = v => (v == null ? "n/a" : "$" + Number(v).toFixed(4));
    const num = v => Number(v || 0).toLocaleString();
    const tile = ([k, v]) =>
      `<div class="kpi"><div class="v">${esc(String(v))}</div><div class="k">${esc(k)}</div></div>`;

    // Feed the model hero: what this app has spent on the model in use now.
    const spent = byModel.uc.rows.find(r => r.group === state.currentModel);
    state.currentModelSpend = spent ? spent.cost_usd : 0;
    renderModelTiles();

    const uc = u.uc, t = uc.total;
    let html = '<div class="kpi-row">' + [
      ["Calls", num(t.calls)], ["Prompt tokens", num(t.prompt_tokens)],
      ["Completion tokens", num(t.completion_tokens)], ["Cached tokens", num(t.cached_tokens)],
      ["Total cost", usd(t.cost_usd)],
    ].map(tile).join("") + "</div>";
    if (uc.rows.length) {
      const max = Math.max(...uc.rows.map(r => Number(r.cost_usd) || 0), 1e-12);
      html += `<table class="usage-table wide"><thead><tr><th>${esc(group)}</th><th>Calls</th>
        <th>Prompt</th><th>Completion</th><th>Cached</th><th class="costcol">Cost</th></tr></thead><tbody>` +
        uc.rows.map(r => `<tr><td>${esc(r.group == null ? "(none)" : String(r.group))}</td>
          <td>${num(r.calls)}</td><td>${num(r.prompt_tokens)}</td><td>${num(r.completion_tokens)}</td>
          <td>${num(r.cached_tokens)}</td><td class="costcol"><div class="bar"><i style="width:${
            Math.max(2, Math.round((Number(r.cost_usd) || 0) / max * 100))}%"></i></div>${usd(r.cost_usd)}</td></tr>`).join("") +
        "</tbody></table>";
    }
    html += `<div class="muted-note" style="margin-top:8px;">${uc.tracking_since
      ? "Recorded since " + esc(new Date(uc.tracking_since + "Z").toLocaleString())
      : "Nothing recorded yet -- usage appears after the next analysis."}</div>`;
    box.innerHTML = html;
  } catch (e) {
    box.innerHTML = `<div class="err-banner">Could not load usage: ${esc(e.message)}</div>`;
  }
}

$("#refreshAlertsBtn").addEventListener("click", loadAlerts);
$("#saveModelBtn").addEventListener("click", saveModel);
$("#refreshUsageBtn").addEventListener("click", loadUsage);
$("#usageGroupSelect").addEventListener("change", loadUsage);
$("#modelSearchInput").addEventListener("input", fillModelSelect);
$("#modelSelect").addEventListener("change", renderModelPreview);

/* ---------------------------------------------------------------- *
 *  Mode switching                                                   *
 * ---------------------------------------------------------------- */

const OTHER_MODES = {
  pipeline: { nav: "#navPipelineBtn", view: "#pipelineView", title: "RUN PIPELINE", crumb: "Run Pipeline" },
  alerts:   { nav: "#navAlertsBtn",   view: "#alertsView",   title: "ALERTS", crumb: "Alerts" },
  model:    { nav: "#navModelBtn",    view: "#modelView",    title: "MODEL & USAGE", crumb: "Model & Usage" },
};

function setMode(mode) {
  state.mode = mode;
  $("#navLibraryBtn").classList.toggle("active", mode === "library");
  for (const [name, m] of Object.entries(OTHER_MODES)) {
    $(m.nav).classList.toggle("active", mode === name);
    $(m.view).classList.toggle("hidden", mode !== name);
  }

  if (mode !== "library") {
    const m = OTHER_MODES[mode];
    $("#browseView").classList.add("hidden");
    $("#detailView").classList.add("hidden");
    $("#backBtn").classList.add("hidden");
    $("#sidebar").style.display = "none";
    $("#pageTitle").textContent = m.title;
    setCrumbs(["Compliance Radar", m.crumb]);
    if (mode === "pipeline" && !state.formfillListLoaded) loadFormfillSources();
    if (mode === "alerts") loadAlerts();
    if (mode === "model") loadModelPanel();
  } else {
    // Restore whichever library view (browse or detail) was active before.
    if (state.selectedRegulationId !== null) {
      $("#detailView").classList.remove("hidden");
      $("#backBtn").classList.remove("hidden");
    } else {
      $("#browseView").classList.remove("hidden");
      $("#backBtn").classList.toggle("hidden", state.folderPath.length === 0);
    }
    updateSidebarVisibility();
  }
}

$("#navLibraryBtn").addEventListener("click", () => setMode("library"));
$("#navPipelineBtn").addEventListener("click", () => setMode("pipeline"));
$("#navAlertsBtn").addEventListener("click", () => setMode("alerts"));
$("#navModelBtn").addEventListener("click", () => setMode("model"));

/* ---------------------------------------------------------------- *
 *  Chrome: sidebar toggle, api base input                           *
 * ---------------------------------------------------------------- */

$("#sidebarToggle").addEventListener("click", () => {
  state.sidebarManuallyHidden = !state.sidebarManuallyHidden;
  updateSidebarVisibility();
});

const apiInput = $("#apiBaseInput");
apiInput.value = state.apiBase;
apiInput.addEventListener("change", () => {
  state.apiBase = apiInput.value.trim() || DEFAULT_API_BASE;
  localStorage.setItem("rcl_api_base", state.apiBase);
  checkHealth();
  state.folderPath = [];
  renderBrowse(null);
  renderTreeRoots();
});

/* ---------------------------------------------------------------- *
 *  Boot                                                             *
 * ---------------------------------------------------------------- */

checkHealth();
renderTreeRoots();
renderBrowse(null);

/* ---------------------------------------------------------------- *
 *  CHG-008: a row the injection guard held. The block says why, shows *
 *  the phrase in context, and offers the reviewer's accept / reject,  *
 *  which are the run's own decision endpoints; accept releases the    *
 *  row and starts the analysis it was held from.                      *
 * ---------------------------------------------------------------- */

const HOLD_REASONS = {
  instruction_phrase: "instruction phrases were found in the text",
  marker_copy: "a copy of the analyser's own prompt markers was found in the text",
  hidden_text_share: "a large share of the text is hidden from a reader",
};

async function renderReviewHold(regId) {
  let rv;
  try { rv = await api(`/regulations/${regId}/review`); } catch (e) { return; }
  if (!rv || !rv.held) return;
  const g = rv.guard || {};
  const reasons = (g.reasons || []).map(r => `<li>${esc(HOLD_REASONS[r] || r)}</li>`).join("");
  const hits = (g.hits || []).map(h => `
      <div class="hold-hit"><b>${esc(h.source)}</b> matched <code>${esc(h.match)}</code>
        <div class="hold-ctx">${esc(h.context)}</div></div>`).join("");
  const hidden = (g.hidden || []).map(x => `
      <div class="hold-hit"><b>${esc(x.source)}</b>: ${Math.round((x.ratio || 0) * 100)}% of ${(x.total_chars || 0).toLocaleString()} characters hidden from a reader</div>`).join("");
  const pc = rv.pending_change;
  const actions = pc
    ? `<div class="hold-actions">
         <button class="btn-sm primary" id="holdAcceptBtn">Accept: release and analyse</button>
         <button class="btn-sm" id="holdRejectBtn">Reject</button>
         <span class="hold-note">run ${pc.run_id}, change ${pc.change_id} (${esc(pc.type)})</span>
       </div>`
    : `<div class="hold-note">No pending change found for this row; decide it from its run's change list.</div>`;
  $("#tab-regulation").insertAdjacentHTML("afterbegin", `
    <div class="hold-box" id="holdBox">
      <div class="hold-title">&#9888;&#65039; Held for review: this document tried to instruct the analysis model</div>
      <div class="hold-sub">It was saved but not analysed (${esc(g.mode || "enforce")} mode${g.at ? ", " + esc(String(g.at).slice(0, 16).replace("T", " ")) : ""}).</div>
      <ul class="hold-reasons">${reasons}</ul>
      ${hits}${hidden}
      ${actions}
      <div class="hold-result" id="holdResult"></div>
    </div>`);
  if (pc) {
    $("#holdAcceptBtn").addEventListener("click", () => decideHeld(regId, pc, "accepted"));
    $("#holdRejectBtn").addEventListener("click", () => decideHeld(regId, pc, "rejected"));
  }
}

async function decideHeld(regId, change, decision) {
  let who = "";
  try { who = localStorage.getItem("reviewer_name") || ""; } catch (e) { /* storage may be unavailable */ }
  who = (window.prompt("Your name, recorded with the decision:", who) || "").trim();
  if (!who) return;
  try { localStorage.setItem("reviewer_name", who); } catch (e) { /* ignore */ }
  const out = $("#holdResult");
  out.textContent = "Recording\u2026";
  const res = await apiPost(`/runs/${change.run_id}/changes/${change.change_id}/decision`, {
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ decision, reviewed_by: who }),
  });
  if (res && res.decision === decision) {
    const a = res.analysis;
    out.textContent = decision === "accepted"
      ? "Released. " + (a && a.state ? "Analysis " + a.state + "." : (typeof a === "string" ? a : ""))
      : "Rejected; the row stays out of the library.";
    setTimeout(() => openRegulation(regId), 1500);
  } else {
    out.textContent = "Could not record the decision: " + ((res && (res.detail || res.error)) || "unknown error");
  }
}

