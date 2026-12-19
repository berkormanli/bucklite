/* ============================================================================
   Bucklite Site Interactions (Zero Dependencies, Progressive Enhancement)
   ============================================================================ */

// 1. Conditional polyfills (loaded strictly when native support is missing)
if (!Object.hasOwn(HTMLElement.prototype, "popover")) {
  import("https://unpkg.com/@oddbird/popover-polyfill@latest/dist/popover.min.js").catch(() => {});
}
if (!Object.hasOwn(HTMLElement.prototype, "focusGroup")) {
  import("https://unpkg.com/@microsoft/focusgroup-polyfill@latest/dist/index.js").catch(() => {});
}

// 2. Two-state dark mode toggle (synced with <meta name="color-scheme">)
function initThemeToggle() {
  const meta = document.querySelector('meta[name="color-scheme"]');
  const btn = document.querySelector("[data-theme-toggle]");
  if (!meta || !btn) return;

  const mq = window.matchMedia("(prefers-color-scheme: dark)");

  const getSystem = () => (mq.matches ? "dark" : "light");
  const getStored = () => {
    try {
      const v = localStorage.getItem("color-scheme");
      return v === "light" || v === "dark" ? v : null;
    } catch {
      return null;
    }
  };
  const applyMeta = (stored) => {
    meta.content = stored ?? "light dark";
  };

  btn.addEventListener("click", () => {
    const rendered = getStored() ?? getSystem();
    const target = rendered === "dark" ? "light" : "dark";
    const system = getSystem();
    try {
      if (target === system) {
        localStorage.removeItem("color-scheme");
        applyMeta(null);
      } else {
        localStorage.setItem("color-scheme", target);
        applyMeta(target);
      }
    } catch {
      applyMeta(target === system ? null : target);
    }
  });

  // Sync changes across tabs; never retroactively delete stored value on OS change
  window.addEventListener("storage", (e) => {
    if (e.key === "color-scheme") {
      applyMeta(e.newValue === "light" || e.newValue === "dark" ? e.newValue : null);
    }
  });
}

// 3. Dynamic responsive navbar (no hard-coded breakpoint)
function initNavbar() {
  const header = document.querySelector(".site-header");
  const inner = header?.querySelector(".header-inner");
  const menu = header?.querySelector("#site-menu");
  if (!header || !inner || !menu) return;

  let lastCollapsedWidth = 0;

  const measure = () => {
    const isWideNow = header.classList.contains("is-wide");
    const width = header.clientWidth;

    if (!isWideNow && width <= lastCollapsedWidth) {
      return;
    }

    const wasOpen = !isWideNow && menu.matches(":popover-open");
    header.classList.add("is-measuring", "is-wide");
    menu.removeAttribute("popover");

    const fits = inner.scrollWidth <= inner.clientWidth + 1;

    if (!fits) {
      header.classList.remove("is-wide");
      menu.setAttribute("popover", "auto");
      lastCollapsedWidth = width;
      if (wasOpen && typeof menu.showPopover === "function") {
        try {
          menu.showPopover();
        } catch {
          // ignore if polyfill not ready
        }
      }
    } else {
      lastCollapsedWidth = 0;
    }

    requestAnimationFrame(() => header.classList.remove("is-measuring"));
  };

  const ro = new ResizeObserver(measure);
  ro.observe(header);
  ro.observe(menu);
  if (document.fonts?.ready) {
    document.fonts.ready.then(measure);
  }
  measure();
}

// 4. Accessible Tabs (selection follows focus + hidden="until-found" + beforematch)
function initTabs() {
  const groups = document.querySelectorAll(".tabs");
  for (const group of groups) {
    const tablist = group.querySelector(".tablist");
    const tabs = [...group.querySelectorAll('[role="tab"]')];
    const panels = [...group.querySelectorAll('[role="tabpanel"]')];
    if (!tablist || !tabs.length || !panels.length) continue;

    const activate = (targetTab, { scroll = true } = {}) => {
      for (const tab of tabs) {
        const selected = tab === targetTab;
        tab.setAttribute("aria-selected", String(selected));
        tab.toggleAttribute("focusgroupstart", selected);
        tab.setAttribute("tabindex", selected ? "0" : "-1");
      }
      for (const panel of panels) {
        const match = panel.getAttribute("aria-labelledby") === targetTab.id;
        if (match) {
          panel.removeAttribute("hidden");
          panel.setAttribute("tabindex", "0");
        } else {
          panel.hidden = "until-found";
          panel.removeAttribute("tabindex");
        }
      }
      if (scroll) {
        targetTab.scrollIntoView({ block: "nearest", inline: "nearest", container: "nearest" });
      }
    };

    // Set initial accessible state without scrolling the page
    const initial = tabs.find((t) => t.getAttribute("aria-selected") === "true") || tabs[0];
    activate(initial, { scroll: false });

    for (const tab of tabs) {
      tab.addEventListener("click", () => activate(tab));
      tab.addEventListener("focus", () => activate(tab));
      tab.addEventListener("keydown", (e) => {
        const idx = tabs.indexOf(tab);
        let next = -1;
        if (e.key === "ArrowRight") next = (idx + 1) % tabs.length;
        else if (e.key === "ArrowLeft") next = (idx - 1 + tabs.length) % tabs.length;
        else if (e.key === "Home") next = 0;
        else if (e.key === "End") next = tabs.length - 1;
        if (next >= 0) {
          e.preventDefault();
          tabs[next].focus();
          activate(tabs[next]);
        }
      });
    }

    // Sync selection when browser find-in-page reveals a hidden="until-found" panel
    group.addEventListener("beforematch", (e) => {
      const panel = e.target.closest?.('[role="tabpanel"]');
      if (!panel) return;
      const tab = tabs.find((t) => t.id === panel.getAttribute("aria-labelledby"));
      if (tab) activate(tab);
    });

    // Edge-fade fallback when scroll-driven animations are unavailable
    if (!CSS.supports("animation-timeline", "scroll()") && tabs.length > 1) {
      const first = tabs[0];
      const last = tabs[tabs.length - 1];
      const obs = new IntersectionObserver(
        (entries) => {
          for (const { target, intersectionRatio } of entries) {
            tablist.classList.toggle(target === first ? "more-start" : "more-end", intersectionRatio < 1);
          }
        },
        { root: tablist, threshold: 1, rootMargin: "1px" }
      );
      obs.observe(first);
      obs.observe(last);
    }
  }
}

// 5. Interactive Architecture Blueprint Visualizer (landing page)
const ARCH_FLOWS = {
  write: {
    active: ["sdk", "local", "s3"],
    steps: [
      { n: "01", text: 'Slice bytes into 2 MiB blocks, hash each with <span class="bp-log-key">BLAKE3</span>.' },
      { n: "02", text: 'Compress (zstd) → wrap <span class="bp-log-key">BKC1</span> (optional <span class="bp-log-key">BKE1</span> AES-256-GCM) → PUT <span class="bp-log-key">chunks/fs/&lt;h[0..2]&gt;/&lt;h&gt;.chk</span>.' },
      { n: "03", text: 'Commit metadata row atomically in SQLite (<span class="bp-log-key">_vfs_nodes</span>, <span class="bp-log-key">_vfs_chunks</span>).' },
    ],
  },
  read: {
    active: ["local", "s3"],
    steps: [
      { n: "01", text: 'Resolve path in local SQLite (<span class="bp-log-key">_vfs_nodes</span>); instant <span class="bp-log-key">stat()</span> / <span class="bp-log-key">readdir()</span>.' },
      { n: "02", text: 'Cache miss on 4 KiB page → HTTP <span class="bp-log-key">Range</span> GET fetches 16-page block (O(1) <span class="bp-log-key">BKE1</span> frame decrypt).' },
      { n: "03", text: 'Verify <span class="bp-log-key">CRC-32C + BLAKE3</span>, decompress, store in local LRU, return slice.' },
    ],
  },
  sync: {
    active: ["sdk", "local", "s3"],
    steps: [
      { n: "01", text: '<strong>Mode A (Beta):</strong> Upload immutable <span class="bp-log-key">.ltx</span> segment → CAS PUT <span class="bp-log-key">manifests/head.json</span> (<span class="bp-log-key">If-Match</span>).' },
      { n: "02", text: '<strong>Mode B (Experimental):</strong> Emit <span class="bp-log-key">.chg</span> HLC batch → update <span class="bp-log-key">manifests/nodes/&lt;id&gt;.json</span>.' },
      { n: "03", text: 'Pull unseen peer segments & merge cell-level LWW updates inside one SQLite tx.' },
    ],
  },
};

function initArchVisualizer() {
  const buttons = [...document.querySelectorAll("[data-arch-mode]")];
  const nodes = [...document.querySelectorAll("[data-arch-node]")];
  const log = document.querySelector("[data-arch-log]");
  if (!buttons.length || !log) return;

  const setMode = (mode) => {
    const cfg = ARCH_FLOWS[mode];
    if (!cfg) return;
    for (const btn of buttons) {
      btn.setAttribute("aria-pressed", String(btn.dataset.archMode === mode));
    }
    for (const node of nodes) {
      node.classList.toggle("is-active", cfg.active.includes(node.dataset.archNode));
    }
    log.innerHTML = cfg.steps
      .map((s) => `<div class="bp-log-step"><span class="bp-log-num">${s.n}</span><span>${s.text}</span></div>`)
      .join("");
  };

  for (const btn of buttons) {
    btn.addEventListener("click", () => setMode(btn.dataset.archMode));
  }
  setMode("write");
}

// 6. Scrollspy TOC (native scroll-target-group + IntersectionObserver fallback)
function initScrollspy() {
  const toc = document.querySelector(".docs-toc");
  if (!toc) return;
  const links = [...toc.querySelectorAll('a[href^="#"]')];
  const sections = links
    .map((l) => document.querySelector(l.getAttribute("href")))
    .filter(Boolean);
  if (!sections.length) return;

  if (CSS.supports("scroll-target-group: auto")) {
    const syncAriaCurrent = () => {
      const current = toc.querySelector("a:target-current");
      for (const link of links) {
        link.setAttribute("aria-current", link === current ? "true" : "false");
      }
    };
    syncAriaCurrent();
    document.addEventListener("scrollend", syncAriaCurrent);
  } else {
    const observer = new IntersectionObserver(
      (entries) => {
        for (const entry of entries) {
          if (!entry.isIntersecting) continue;
          const id = entry.target.id;
          for (const link of links) {
            const active = link.getAttribute("href") === `#${id}`;
            link.classList.toggle("target-current", active);
            link.setAttribute("aria-current", String(active));
          }
        }
      },
      { rootMargin: "-20% 0px -70% 0px", threshold: 0 }
    );
    for (const s of sections) observer.observe(s);
  }
}

// 7. Scroll Progress Bar fallback (when animation-timeline: scroll() is absent)
function initScrollProgress() {
  const bar = document.querySelector("#scroll-progress");
  if (!bar) return;
  const reduced = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  if (reduced || CSS.supports("animation-timeline", "scroll()")) return;

  const update = () => {
    const scrollable = document.documentElement.scrollHeight - window.innerHeight;
    const pct = scrollable > 0 ? Math.min(1, Math.max(0, window.scrollY / scrollable)) : 0;
    bar.style.transform = `scaleX(${pct})`;
  };
  window.addEventListener("scroll", update, { passive: true });
  update();
}

// 8. Copy-to-clipboard buttons for code blocks
function initCopyButtons() {
  const live = document.createElement("span");
  live.className = "sr-only";
  live.setAttribute("aria-live", "polite");
  document.body.appendChild(live);

  for (const btn of document.querySelectorAll("[data-copy]")) {
    btn.addEventListener("click", async () => {
      const container = btn.closest(".code-surface");
      const code = container?.querySelector("pre code");
      if (!code) return;
      const text = code.textContent ?? "";
      try {
        await navigator.clipboard.writeText(text);
        const orig = btn.textContent;
        btn.textContent = "Copied";
        btn.classList.add("copied");
        live.textContent = "Code copied to clipboard";
        setTimeout(() => {
          btn.textContent = orig;
          btn.classList.remove("copied");
        }, 1600);
      } catch {
        btn.textContent = "Failed";
      }
    });
  }
}

initThemeToggle();
initNavbar();
initTabs();
initArchVisualizer();
initScrollspy();
initScrollProgress();
initCopyButtons();
