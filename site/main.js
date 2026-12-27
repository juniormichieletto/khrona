// Two-state color theme toggle (system default ↔ explicit opposite override)
(function initThemeToggle() {
  const button = document.getElementById('theme-toggle');
  const meta = document.querySelector('meta[name="color-scheme"]');
  if (!button || !meta) return;

  const mq = window.matchMedia('(prefers-color-scheme: dark)');

  function currentScheme() {
    if (meta.content === 'dark' || meta.content === 'light') return meta.content;
    return mq.matches ? 'dark' : 'light';
  }

  function apply(value) {
    meta.content = value === 'light' || value === 'dark' ? value : 'light dark';
  }

  button.addEventListener('click', () => {
    const target = currentScheme() === 'dark' ? 'light' : 'dark';
    const system = mq.matches ? 'dark' : 'light';
    try {
      if (target === system) {
        localStorage.removeItem('color-scheme');
        apply('light dark');
      } else {
        localStorage.setItem('color-scheme', target);
        apply(target);
      }
    } catch {
      apply(target);
    }
  });

  window.addEventListener('storage', (event) => {
    if (event.key === 'color-scheme') {
      apply(event.newValue);
    }
  });
})();

// Responsive header measurement (single nav tree; collapses only when row doesn't fit)
(function initHeader() {
  const header = document.getElementById('site-header');
  if (!header) return;
  const inner = header.querySelector('.header-inner');
  const menu = document.getElementById('site-menu');
  if (!inner || !menu) return;

  let lastWidth = 0;

  function measure() {
    const wasOpen = menu.matches?.(':popover-open') ?? false;
    const width = header.clientWidth;
    const currentlyWide = header.classList.contains('is-wide');

    if (!currentlyWide && width <= lastWidth && lastWidth !== 0) {
      return;
    }
    lastWidth = width;

    header.classList.add('is-measuring', 'is-wide');
    const fits = inner.scrollWidth <= inner.clientWidth;
    header.classList.toggle('is-wide', fits);

    if (fits) {
      menu.removeAttribute('popover');
    } else {
      menu.setAttribute('popover', 'auto');
      if (wasOpen && typeof menu.showPopover === 'function') {
        try { menu.showPopover(); } catch { /* already open */ }
      }
    }

    requestAnimationFrame(() => header.classList.remove('is-measuring'));
  }

  const ro = new ResizeObserver(measure);
  ro.observe(header);
  ro.observe(menu);
  measure();

  // Close mobile popover when clicking an in-page link
  menu.addEventListener('click', (event) => {
    const link = event.target.closest('a[href^="#"]');
    if (!link || header.classList.contains('is-wide')) return;
    if (typeof menu.hidePopover === 'function') {
      try { menu.hidePopover(); } catch { /* not open */ }
    }
  });
})();

// Accessible Tabs (supports hidden="until-found", beforematch, and arrow keys)
(function initTabs() {
  document.querySelectorAll('[data-tabs]').forEach((root) => {
    const tabs = Array.from(root.querySelectorAll('[role="tab"]'));
    const panels = Array.from(root.querySelectorAll('[role="tabpanel"]'));

    function select(selected, focusTab = false) {
      tabs.forEach((tab, index) => {
        const isCurrent = tab === selected;
        tab.setAttribute('aria-selected', String(isCurrent));
        tab.toggleAttribute('focusgroupstart', isCurrent);
        tab.tabIndex = isCurrent ? 0 : -1;

        const panel = panels[index];
        if (!panel) return;
        if (isCurrent) {
          panel.removeAttribute('hidden');
          panel.tabIndex = 0;
        } else {
          panel.hidden = 'until-found';
          panel.removeAttribute('tabindex');
        }
      });

      if (focusTab) {
        selected.focus();
        selected.scrollIntoView({ block: 'nearest', inline: 'nearest' });
      }
    }

    tabs.forEach((tab, index) => {
      tab.tabIndex = tab.getAttribute('aria-selected') === 'true' ? 0 : -1;
      tab.addEventListener('click', () => select(tab));
      tab.addEventListener('keydown', (event) => {
        let nextIndex = -1;
        if (event.key === 'ArrowRight') nextIndex = (index + 1) % tabs.length;
        else if (event.key === 'ArrowLeft') nextIndex = (index - 1 + tabs.length) % tabs.length;
        else if (event.key === 'Home') nextIndex = 0;
        else if (event.key === 'End') nextIndex = tabs.length - 1;
        if (nextIndex !== -1) {
          event.preventDefault();
          select(tabs[nextIndex], true);
        }
      });

      const panel = panels[index];
      if (panel) {
        panel.addEventListener('beforematch', () => select(tab));
      }
    });
  });
})();

// Copy button using Invoker Commands (with click fallback) & accessible live region
(function initCopyButtons() {
  const timers = new WeakMap();
  let lastMessage = '';

  function legacyCopy(text) {
    const previousFocus = document.activeElement;
    const field = Object.assign(document.createElement('textarea'), { value: text });
    field.setAttribute('readonly', '');
    field.style.cssText = 'position:fixed;inset-block-start:0;opacity:0';
    document.body.append(field);
    field.select();
    try {
      return document.execCommand('copy');
    } finally {
      field.remove();
      previousFocus?.focus({ preventScroll: true });
    }
  }

  function report(button, ok) {
    const tip = button.nextElementSibling;
    if (!tip) return;
    clearTimeout(timers.get(button));
    button.removeAttribute('data-copied');
    button.removeAttribute('data-failed');

    let message = ok ? 'Copied' : 'Copy failed';
    if (message === lastMessage) message += '\u00A0';
    lastMessage = message;

    tip.textContent = '';
    void button.offsetWidth;
    button.setAttribute(ok ? 'data-copied' : 'data-failed', '');
    requestAnimationFrame(() => {
      tip.textContent = message;
    });

    timers.set(
      button,
      setTimeout(() => {
        button.removeAttribute('data-copied');
        button.removeAttribute('data-failed');
        tip.textContent = '';
      }, 2000)
    );
  }

  async function copy(button, target) {
    const text = target.matches('input, textarea') ? target.value : target.innerText.trim();
    if (!text) return;
    try {
      if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(text);
      } else if (!legacyCopy(text)) {
        throw new Error('Copy failed');
      }
      report(button, true);
    } catch {
      report(button, legacyCopy(text));
    }
  }

  if ('CommandEvent' in window) {
    document.addEventListener(
      'command',
      (event) => {
        if (event.command === '--copy') copy(event.source, event.target);
      },
      true
    );
  } else {
    document.addEventListener('click', (event) => {
      if (event.defaultPrevented) return;
      const button = event.target.closest('button[command="--copy"]');
      if (!button) return;
      const target = document.getElementById(button.getAttribute('commandfor'));
      if (target) copy(button, target);
    });
  }
})();

// Interactive Fenced-Lease Lifecycle inspector
(function initLifecycle() {
  const STAGES = {
    pending: {
      kicker: 'Stage: PENDING',
      title: 'Deterministic persistence before polling',
      body: 'When a job is registered or manually triggered, Khrona persists a <code>PENDING</code> execution with its UTC <code>scheduled_at</code> instant, optional structured JSON payload, and <code>correlationId</code>. Misfired jobs are evaluated against <code>FIRE_NOW</code> or <code>IGNORE</code> before claiming.',
      spi: 'saveExecution() → listEligibleExecutions()',
      note: 'Recurring runs preserve cadence by computing the next occurrence from the previous <code>scheduledAt</code>; <code>MisfirePolicy.IGNORE</code> advances from current time instead.'
    },
    claimed: {
      kicker: 'Stage: CLAIMED',
      title: 'Atomic claim with unique worker fence token',
      body: 'Compete safely across any number of app instances. Claiming assigns a unique per-claim owner token (<code>&lt;workerId&gt;:&lt;claimId&gt;</code>) and lease expiry. On PostgreSQL and MySQL, <code>FOR UPDATE SKIP LOCKED</code> ensures only one node wins; Redis uses atomic Lua scripts.',
      spi: 'claimExecution(id, claimToken, leaseDuration)',
      note: 'Under <code>ConcurrencyPolicy.FORBID</code>, Khrona verifies no other unexpired execution holds the same <code>lockKey</code> before launching.'
    },
    running: {
      kicker: 'Stage: RUNNING',
      title: 'Heartbeat renewal and dual-clock lease watchdog',
      body: 'While your coroutine executes, Khrona extends the lease at half the lease duration. A rejected renewal—or an expired monotonic watchdog budget—cooperatively cancels the handler so a stalled JVM cannot silently overwrite a reclaimed execution.',
      spi: 'heartbeat(id, claimToken, leaseDuration) → Boolean',
      note: 'Call <code>checkpoint()</code> inside loops to yield cleanly to <code>PENDING</code> during graceful shutdown without waiting for lease expiry.'
    },
    retry: {
      kicker: 'Stage: RETRY',
      title: 'Exponential backoff with jitter',
      body: 'When a handler throws or exceeds its optional coroutine <code>timeout</code>, Khrona marks the attempt <code>FAILED</code> and schedules a brand-new <code>PENDING</code> execution with exponential backoff and randomization while preserving the original <code>correlationId</code>.',
      spi: 'updateExecutionStatus(FAILED) + saveExecution(retry)',
      note: 'Retries increment <code>attempt</code> and allocate a new <code>executionId</code>; keep external side effects idempotent.'
    },
    terminal: {
      kicker: 'Stage: TERMINAL',
      title: 'Auditable completion, dead-lettering, and cleanup',
      body: 'Completed runs settle as <code>SUCCESS</code> (and enqueue the next deterministic recurring run). Exhausted retries become <code>DEAD_LETTERED</code> with bounded diagnostic formatting, excluded from automatic retention cleanup until operators inspect or replay them.',
      spi: 'replayDeadLetter() · cleanupCompletedExecutions()',
      note: '<code>REPLAYED</code> executions remain audited while launching a fresh <code>PENDING</code> attempt with preserved payload and <code>correlationId</code>.'
    }
  };

  const buttons = Array.from(document.querySelectorAll('[data-stage]'));
  const panel = document.getElementById('lifecycle-detail');
  if (!panel || buttons.length === 0) return;

  const statusEl = document.getElementById('detail-status');
  const titleEl = document.getElementById('detail-title');
  const bodyEl = document.getElementById('detail-body');
  const spiEl = document.getElementById('detail-spi');
  const noteEl = document.getElementById('detail-note');

  function activate(btn, focus = false) {
    const key = btn.getAttribute('data-stage');
    const data = STAGES[key];
    if (!data) return;

    buttons.forEach((b) => {
      const selected = b === btn;
      b.setAttribute('aria-selected', String(selected));
      b.tabIndex = selected ? 0 : -1;
    });

    panel.setAttribute('aria-labelledby', btn.id);
    statusEl.textContent = data.kicker;
    titleEl.textContent = data.title;
    bodyEl.innerHTML = data.body;
    spiEl.textContent = data.spi;
    noteEl.innerHTML = data.note;

    if (focus) btn.focus();
  }

  buttons.forEach((btn, idx) => {
    btn.tabIndex = idx === 0 ? 0 : -1;
    btn.addEventListener('click', () => activate(btn));
    btn.addEventListener('keydown', (event) => {
      let next = -1;
      if (event.key === 'ArrowRight') next = (idx + 1) % buttons.length;
      else if (event.key === 'ArrowLeft') next = (idx - 1 + buttons.length) % buttons.length;
      else if (event.key === 'Home') next = 0;
      else if (event.key === 'End') next = buttons.length - 1;
      if (next !== -1) {
        event.preventDefault();
        activate(buttons[next], true);
      }
    });
  });
})();
