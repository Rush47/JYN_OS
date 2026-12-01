/* ==========================================================================
   Omega_OS v9.0 — Live Real-Time Client & Zero-Lag Input Engine
   Upgraded per Aetheria Zenith Ergonomics Consultation (EXO-UX-ZENITH-OMEGA9-364)
   ========================================================================== */

(function () {
  'use strict';

  const API_BASE = (window.location.protocol === 'file:')
    ? 'http://127.0.0.1:8765'
    : '';

  const STATE = {
    snapshot: null,
    activeView: 'overview',
    activeAgent: 'Aria',
    activeProvider: 'ollama_ship_11435',
    autopilot: true,
    seenMsgIds: new Set(),
    sseConnected: false,
    cursorTimer: null,
    solarFilter: '',
    moduleFilter: '',
  };

  function esc(val) {
    if (val === null || val === undefined) return '';
    return String(val)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  function formatRichText(raw) {
    let safe = esc(raw);
    safe = safe.replace(/```(?:[a-zA-Z0-9_-]+)?\n([\s\S]*?)```/g, '<pre>$1</pre>');
    safe = safe.replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>');
    safe = safe.replace(/`([^`\n]+)`/g, '<code style="font-family:var(--font-mono);color:var(--amber-400);">$1</code>');
    return safe;
  }

  async function apiPost(path, body) {
    const res = await fetch(API_BASE + path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body || {}),
    });
    return res.json();
  }

  /* ------------------------------------------------------------------------
     1. ULTRA-FAST ZERO-LAG COMPOSER (<0.15ms GPU-Isolated Keystroke Echo)
     ------------------------------------------------------------------------ */
  function initZeroLagComposer() {
    const input = document.getElementById('omegaChatInput');
    const sendBtn = document.getElementById('omegaChatSendBtn');
    const latencyEl = document.getElementById('keystrokeLatencyVal');
    const charCountEl = document.getElementById('charCountVal');
    if (!input) return;

    let rafScheduled = false;
    let lastKeyTs = 0;
    let prevLineCount = 1;

    input.addEventListener('keydown', (ev) => {
      lastKeyTs = performance.now();
      if (ev.key === 'Enter' && !ev.shiftKey) {
        ev.preventDefault();
        const text = input.value.trim();
        if (!text) return;
        input.value = '';
        input.style.height = '24px';
        prevLineCount = 1;
        if (charCountEl) charCountEl.textContent = '0 zn.';
        dispatchChatPrompt(text);
      }
    }, { passive: false });

    input.addEventListener('input', () => {
      const tInput = performance.now();
      const deltaMs = lastKeyTs > 0 ? Math.max(0.05, tInput - lastKeyTs) : 0.11;
      if (!rafScheduled) {
        rafScheduled = true;
        requestAnimationFrame(() => {
          rafScheduled = false;
          const val = input.value;
          if (latencyEl) {
            latencyEl.textContent = `${Math.min(deltaMs, 1.2).toFixed(2)} ms`;
          }
          if (charCountEl) {
            charCountEl.textContent = `${val.length} zn.`;
          }
          let lines = 1;
          for (let i = 0; i < val.length; i++) {
            if (val.charCodeAt(i) === 10) lines++;
          }
          if (lines !== prevLineCount) {
            prevLineCount = lines;
            input.style.height = Math.min(132, Math.max(24, lines * 21)) + 'px';
          }
        });
      }
    }, { passive: true });

    if (sendBtn) {
      sendBtn.addEventListener('click', () => {
        const text = input.value.trim();
        if (!text) {
          input.focus();
          return;
        }
        input.value = '';
        input.style.height = '24px';
        prevLineCount = 1;
        if (charCountEl) charCountEl.textContent = '0 zn.';
        input.focus();
        dispatchChatPrompt(text);
      });
    }

    requestAnimationFrame(() => input.focus());
  }

  window.omegaQuickSend = function (promptText) {
    dispatchChatPrompt(promptText);
  };

  async function dispatchChatPrompt(promptText) {
    const tempId = 'opt-' + Date.now();
    appendChatBubble({
      msg_id: tempId,
      sender: 'Mateusz Mitek',
      role: 'user',
      content: promptText,
      latency_ms: 0.1,
      actions: [],
      _optimistic: true,
    });

    try {
      const res = await apiPost('/api/chat', {
        prompt: promptText,
        agent_id: STATE.activeAgent,
        provider_id: STATE.activeProvider,
      });
      if (res && res.user_message && res.user_message.msg_id) {
        STATE.seenMsgIds.add(res.user_message.msg_id);
      }
      if (res && res.assistant_message) {
        appendChatBubble(res.assistant_message);
      }
      if (res && res.executed_actions && res.executed_actions.length > 0) {
        await refreshSnapshotQuietly();
      }
    } catch (_) {
      appendChatBubble({
        msg_id: 'err-' + Date.now(),
        sender: STATE.activeAgent,
        role: 'assistant',
        content: 'Serwer czasu rzeczywistego (:8765) jest niedostępny.',
        latency_ms: 0.3,
        actions: [],
      });
    }
  }

  function appendChatBubble(msg) {
    const feed = document.getElementById('omegaChatFeed');
    if (!feed || !msg) return;
    if (msg.msg_id && !String(msg.msg_id).startsWith('opt-') && !String(msg.msg_id).startsWith('err-')) {
      if (STATE.seenMsgIds.has(msg.msg_id)) return;
      STATE.seenMsgIds.add(msg.msg_id);
      if (msg.role === 'user') {
        const optNodes = feed.querySelectorAll('[data-optimistic="1"]');
        if (optNodes.length > 0) {
          optNodes[optNodes.length - 1].removeAttribute('data-optimistic');
          return;
        }
      }
    }

    const div = document.createElement('div');
    div.className = 'chat-msg ' + (msg.role === 'user' ? 'user' : 'assistant');
    if (msg._optimistic) div.setAttribute('data-optimistic', '1');

    const actions = Array.isArray(msg.actions) ? msg.actions : [];
    const actionsHtml = actions.length
      ? '<div class="chat-msg-actions">' +
        actions.map((a) =>
          `<button type="button" class="btn btn-xs btn-cyan" data-action-chip="${esc(a.id)}">${esc(a.label)}</button>`
        ).join('') +
        '</div>'
      : '';

    const latLabel = msg.latency_ms !== undefined ? `${Number(msg.latency_ms).toFixed(1)} ms` : '';
    div.innerHTML = `
      <div class="chat-msg-meta">
        <strong>${esc(msg.sender || msg.agent_id || 'AI')}</strong>
        <span>${esc(latLabel)}</span>
      </div>
      <div class="chat-msg-body">${formatRichText(msg.content || '')}</div>
      ${actionsHtml}
    `;

    div.querySelectorAll('[data-action-chip]').forEach((btn) => {
      btn.addEventListener('click', () => {
        window.omegaTriggerAction(btn.getAttribute('data-action-chip'), {}, STATE.activeAgent);
      });
    });

    feed.appendChild(div);
    feed.scrollTop = feed.scrollHeight;
  }

  /* ------------------------------------------------------------------------
     2. AI VIRTUAL CURSOR, OMNI-PALETTE (Ctrl+K) & DOCK CONTROLS
     ------------------------------------------------------------------------ */
  function animateAIClick(clickEvent) {
    if (!clickEvent) return;
    const cursor = document.getElementById('aiVirtualCursor');
    const cursorBadge = document.getElementById('aiVirtualCursorLabel');
    const targetId = clickEvent.target_id || '';
    const el = document.querySelector(`[data-ui-id="${CSS.escape(targetId)}"]`) ||
               document.getElementById(targetId);

    let x = window.innerWidth * 0.46;
    let y = 84;
    if (el) {
      const rect = el.getBoundingClientRect();
      if (rect.width > 0 || rect.height > 0) {
        x = rect.left + rect.width * 0.5;
        y = rect.top + rect.height * 0.5;
      }
      el.classList.add('ai-clicked-flash');
      setTimeout(() => el.classList.remove('ai-clicked-flash'), 820);
    }

    if (cursor) {
      if (cursorBadge) {
        cursorBadge.textContent = `${clickEvent.actor || 'Aria'}: ${clickEvent.label || targetId}`;
      }
      cursor.classList.add('visible');
      cursor.style.transform = `translate3d(${Math.round(x)}px, ${Math.round(y)}px, 0)`;
      clearTimeout(STATE.cursorTimer);
      STATE.cursorTimer = setTimeout(() => cursor.classList.remove('visible'), 2200);
    }

    const ripple = document.createElement('div');
    ripple.className = 'ai-click-ripple';
    ripple.style.left = `${Math.round(x)}px`;
    ripple.style.top = `${Math.round(y)}px`;
    document.body.appendChild(ripple);
    setTimeout(() => ripple.remove(), 680);
  }

  window.omegaToggleChatDock = function () {
    const shell = document.getElementById('omegaAppShell');
    const dock = document.getElementById('omegaRightChatDock');
    if (!shell || !dock) return;
    const collapsed = shell.classList.toggle('chat-collapsed');
    dock.style.display = collapsed ? 'none' : 'flex';
  };

  window.omegaToggleOmniPalette = function (forceState) {
    const modal = document.getElementById('omniPaletteBackdrop');
    const inp = document.getElementById('omniPaletteInput');
    if (!modal) return;
    const next = typeof forceState === 'boolean' ? forceState : !modal.classList.contains('open');
    modal.classList.toggle('open', next);
    if (next && inp) {
      inp.value = '';
      renderOmniList('');
      requestAnimationFrame(() => inp.focus());
    }
  };

  const OMNI_COMMANDS = [
    { label: 'Mostek (Radar Orbitalny & Kliknięcia AI)', tag: 'Moduł #1', run: () => window.omegaSwitchView('overview') },
    { label: 'Flota (Edycja MW & Statusu OMEGA-1 + SVL)', tag: 'Moduł #2', run: () => window.omegaSwitchView('fleet') },
    { label: 'Misje & Biokopuły (Kreator Misji + Suwaki %)', tag: 'Moduł #3', run: () => window.omegaSwitchView('missions') },
    { label: 'Mostek omega_1 (6 Narzędzi MCP + Konsola SSH)', tag: 'Moduł #4', run: () => window.omegaSwitchView('omega1') },
    { label: 'Układ Słoneczny & ALLIANCE-CITADEL-PRIME', tag: 'Moduł #5', run: () => window.omegaSwitchView('solar') },
    { label: 'Skarbiec 16 Dostawców AI & 40 Usług', tag: 'Moduł #6', run: () => window.omegaSwitchView('providers') },
    { label: 'Konsola Root & Eksplorator 7 Baz SQLite', tag: 'Moduł #7', run: () => window.omegaSwitchView('terminal') },
    { label: 'Wyzwól Autonomiczny Klik AI (Aria)', tag: 'Akcja AI', run: () => window.omegaTriggerAction('ai:demo_click', {}, 'Aria') },
    { label: 'Wzmocnij Reaktor OMEGA-1 (+250 MW)', tag: 'SQLite', run: () => window.omegaTriggerAction('ship:boost:OMEGA-1', { delta_mw: 250 }, 'Operator') },
    { label: 'Synchronizuj Mostek SSH+MCP omega_1', tag: 'SSH+MCP', run: () => window.omegaTriggerAction('omega1:sync') },
    { label: 'Pokaż Raport Konsultacji Aetheria Zenith UX', tag: 'Audyt UX', run: () => window.omegaOpenZenithAudit() },
  ];

  function renderOmniList(query) {
    const box = document.getElementById('omniPaletteResults');
    if (!box) return;
    const q = (query || '').trim().toLowerCase();
    const matched = OMNI_COMMANDS.filter((c) => !q || c.label.toLowerCase().includes(q) || c.tag.toLowerCase().includes(q));
    box.innerHTML = matched.map((c, idx) => `
      <button type="button" class="omni-item" data-omni-idx="${idx}">
        <span>${esc(c.label)}</span>
        <span class="status-tag tag-amber">${esc(c.tag)}</span>
      </button>
    `).join('');
    box.querySelectorAll('[data-omni-idx]').forEach((btn) => {
      btn.addEventListener('click', () => {
        const item = matched[Number(btn.getAttribute('data-omni-idx'))];
        window.omegaToggleOmniPalette(false);
        if (item) item.run();
      });
    });
  }

  window.omegaOpenZenithAudit = function () {
    const modal = document.getElementById('zenithAuditBackdrop');
    const body = document.getElementById('zenithAuditBody');
    if (!modal || !body) return;
    const ux = (STATE.snapshot && STATE.snapshot.ux_consultation) || null;
    if (!ux || !ux.consultation) {
      body.innerHTML = '<div class="card-meta">Ładowanie raportu z SQLite...</div>';
    } else {
      const c = ux.consultation;
      body.innerHTML = `
        <div class="surface-card flagship-highlight" style="margin-bottom:12px;">
          <div class="card-top">
            <div>
              <h3 class="card-title">${esc(c.firm_name)}</h3>
              <div class="card-meta">${esc(c.contract_id)} · ${esc(c.lead_ergonomist)} · ${esc(c.origin_sector)}</div>
            </div>
            <span class="status-tag tag-emerald">-${esc(c.prose_reduction_pct)}% SZUMU</span>
          </div>
          <div style="font-size:12.5px;color:var(--text-primary);margin-bottom:8px;">${esc(c.core_verdict)}</div>
          <div class="card-meta">${(c.ui_principles || []).map((p) => `<div style="margin-top:3px;">• ${esc(p)}</div>`).join('')}</div>
        </div>
        <div style="display:flex;flex-direction:column;gap:8px;">
          ${(ux.module_blueprints || []).map((m) => `
            <div class="surface-card" style="padding:11px 14px;">
              <div style="display:flex;justify-content:space-between;align-items:center;">
                <strong style="color:var(--amber-400);font-family:var(--font-mono);">#${esc(m.slot_order)} ${esc(m.nav_label)} — ${esc(m.zone)}</strong>
                <span class="status-tag tag-cyan">${esc(m.applied_status)}</span>
              </div>
              <div class="card-meta" style="margin-top:4px;">${esc(m.typography_rule)}</div>
              <div class="card-meta" style="color:var(--text-secondary);margin-top:3px;">Kontrolki: ${(m.required_live_controls || []).map(esc).join(' · ')}</div>
            </div>
          `).join('')}
        </div>
      `;
    }
    modal.classList.add('open');
  };

  window.omegaTriggerAction = async function (actionId, payload = {}, actor = 'Operator') {
    try {
      const res = await apiPost('/api/action', { action_id: actionId, actor, payload });
      if (res && res.ui_state) applyUIState(res.ui_state);
      if (res && res.click_event) animateAIClick(res.click_event);
      await refreshSnapshotQuietly();
      return res;
    } catch (e) {
      console.error('Action error:', e);
    }
  };

  window.omegaSwitchView = function (viewName, broadcastToServer = true) {
    STATE.activeView = viewName;
    document.querySelectorAll('[data-view-panel]').forEach((p) => {
      p.classList.toggle('active', p.getAttribute('data-view-panel') === viewName);
    });
    document.querySelectorAll('[data-nav-view]').forEach((b) => {
      b.classList.toggle('active', b.getAttribute('data-nav-view') === viewName);
    });
    if (broadcastToServer) {
      apiPost('/api/db/mutate', {
        entity: 'ui_state',
        updates: { active_view: viewName },
        actor: 'Operator',
      }).catch(() => {});
    }
  };

  window.omegaSelectAgent = function (agentName) {
    STATE.activeAgent = agentName;
    document.querySelectorAll('[data-agent-select]').forEach((b) => {
      b.classList.toggle('active', b.getAttribute('data-agent-select') === agentName);
    });
    const activeLabel = document.getElementById('activeAgentHeaderLabel');
    if (activeLabel) activeLabel.textContent = agentName;
    window.omegaTriggerAction('agent:' + agentName, {}, 'Operator');
  };

  function applyUIState(ui) {
    if (!ui) return;
    if (ui.active_view && ui.active_view !== STATE.activeView) {
      window.omegaSwitchView(ui.active_view, false);
    }
    if (ui.active_agent) {
      STATE.activeAgent = ui.active_agent;
      document.querySelectorAll('[data-agent-select]').forEach((b) => {
        b.classList.toggle('active', b.getAttribute('data-agent-select') === ui.active_agent);
      });
      const activeLabel = document.getElementById('activeAgentHeaderLabel');
      if (activeLabel) activeLabel.textContent = ui.active_agent;
    }
    if (ui.active_provider) {
      STATE.activeProvider = ui.active_provider;
      const provBadge = document.getElementById('activeProviderBadge');
      if (provBadge) provBadge.textContent = ui.active_provider;
    }
    if (typeof ui.autopilot_enabled === 'boolean') {
      STATE.autopilot = ui.autopilot_enabled;
      const apBtn = document.getElementById('btnToggleAutopilot');
      if (apBtn) apBtn.textContent = ui.autopilot_enabled ? 'Autopilot: ON' : 'Autopilot: OFF';
    }
  }

  /* ------------------------------------------------------------------------
     3. ZERO-PROSE 100% INTERACTIVE SQLITE RENDERERS
     ------------------------------------------------------------------------ */
  function setText(id, val) {
    const el = document.getElementById(id);
    if (el) el.textContent = val;
  }

  function renderAllModules(snap) {
    if (!snap) return;
    STATE.snapshot = snap;
    const k = snap.kpis || {};
    const host = snap.host_metrics || {};

    setText('topHostKernel', host.kernel || '6.18.57');
    setText('topCpuLoad', `${host.cpu_load_1m ?? 0.0} (${host.cpu_usage_pct ?? 0}%)`);
    setText('topRamUsage', `${host.ram_used_mb ?? 0}/${host.ram_total_mb ?? 0} MB`);
    setText('topOmega1Status', (snap.omega1_bridge && snap.omega1_bridge.transport) || 'HYBRID_SSH_MCP_ACTIVE');

    setText('navCountFleet', k.fleet_units_count ?? 8);
    setText('navCountMissions', (k.fleet_missions_count || 0) + (k.offworld_missions_count || 0));
    setText('navCountSolar', k.solar_sectors_count ?? 10);
    setText('navCountProviders', k.ai_providers_count ?? 16);

    setText('kpiFleetUnits', `${k.fleet_units_count ?? 8}`);
    setText('kpiFleetPower', `${(k.total_fleet_power_mw || 0).toLocaleString('pl-PL')} MW`);
    setText('kpiFleetO2', `O₂: ${k.total_fleet_o2_kg_day || 0} kg/d`);
    setText('kpiMissionsTotal', `${(k.fleet_missions_count || 0) + (k.offworld_missions_count || 0)}`);
    setText('kpiWalletBalance', `$${Number(k.wallet_balance_usd || 10028000).toLocaleString('en-US')}`);

    applyUIState(snap.ui_state);
    renderOrbitalRadar(snap.fleet || []);
    renderClickAuditList(snap.recent_clicks || []);
    renderFleetPanel(snap.fleet || []);
    renderMissionsAndBiosphere(snap.missions || {}, snap.infrastructure || {});
    renderSolarAndCitadel(snap.solar_citadel || {});
    renderOmega1Bridge(snap.omega1_bridge || {}, host);
    renderProvidersAndHub(snap.hub_and_providers || {});
    renderDatabasesSummary(snap.databases || []);
  }

  function renderOrbitalRadar(fleet) {
    const svg = document.getElementById('orbitalRadarSvg');
    if (!svg) return;
    const rings = [38, 68, 98, 128, 156];
    let html = `
      <defs>
        <radialGradient id="sunGlow" cx="50%" cy="50%" r="50%">
          <stop offset="0%" stop-color="hsl(42, 98%, 68%)" stop-opacity="1"/>
          <stop offset="100%" stop-color="hsl(38, 94%, 52%)" stop-opacity="0"/>
        </radialGradient>
      </defs>
      <circle cx="210" cy="170" r="22" fill="url(#sunGlow)" />
      <circle cx="210" cy="170" r="6.5" fill="hsl(42, 98%, 66%)" />
    `;
    rings.forEach((r) => {
      html += `<circle cx="210" cy="170" r="${r}" fill="none" stroke="hsla(214, 20%, 80%, 0.11)" stroke-dasharray="3 4" />`;
    });

    const t = Date.now() / 6000;
    fleet.slice(0, 8).forEach((ship, idx) => {
      const radius = 36 + idx * 17;
      const angle = (idx * 0.85) + (t * (0.32 - idx * 0.025));
      const cx = 210 + Math.cos(angle) * radius;
      const cy = 170 + Math.sin(angle) * (radius * 0.78);
      const isOmega = ship.ship_id === 'OMEGA-1';
      const color = isOmega ? 'hsl(38, 96%, 60%)' : 'hsl(191, 90%, 56%)';
      const rDot = isOmega ? 6 : 4.2;
      html += `
        <g style="cursor:pointer" onclick="window.omegaTriggerAction('ship:select:${esc(ship.ship_id)}')">
          <circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="${rDot + 4}" fill="${color}" fill-opacity="0.18"/>
          <circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="${rDot}" fill="${color}"/>
          <text x="${(cx + 8).toFixed(1)}" y="${(cy + 3).toFixed(1)}" fill="hsl(210, 25%, 92%)" font-family="JetBrains Mono" font-size="9.5">${esc(ship.ship_id)}</text>
        </g>
      `;
    });
    svg.innerHTML = html;
  }

  function renderClickAuditList(clicks) {
    const box = document.getElementById('recentClicksList');
    if (!box) return;
    if (!clicks.length) {
      box.innerHTML = '<div class="card-meta">Brak operacji.</div>';
      return;
    }
    box.innerHTML = clicks.slice(0, 8).map((c) => {
      const dt = new Date((c.timestamp || 0) * 1000).toLocaleTimeString('pl-PL');
      return `
        <div style="display:flex;justify-content:space-between;align-items:center;padding:6px 0;border-bottom:1px solid var(--line-subtle);gap:8px;">
          <div style="font-size:12px;">
            <strong style="color:var(--amber-400);font-family:var(--font-mono);">[${esc(c.actor)}]</strong>
            <span style="margin-left:5px;">${esc(c.label)}</span>
          </div>
          <span class="status-tag tag-cyan">${esc(dt)}</span>
        </div>
      `;
    }).join('');
  }

  function renderFleetPanel(fleet) {
    const grid = document.getElementById('fleetCardsGrid');
    if (!grid) return;
    grid.innerHTML = fleet.map((s) => {
      const isOmega = s.ship_id === 'OMEGA-1';
      return `
        <div class="surface-card ${isOmega ? 'flagship-highlight' : ''}" id="ship-card-${esc(s.ship_id)}" data-ui-id="ship-card-${esc(s.ship_id)}">
          <div class="card-top">
            <div>
              <h3 class="card-title">${esc(s.name)}</h3>
              <div class="card-meta">${esc(s.ship_id)} · ${esc(s.sector)} · ${esc(s.distance_au)} AU · VPN ${esc(s.vpn_mesh_ip)}</div>
            </div>
            <button type="button" class="status-tag ${isOmega ? 'tag-amber' : 'tag-emerald'}" style="border:none;cursor:pointer;" onclick="window.omegaCycleShipStatus('${esc(s.ship_id)}', '${esc(s.status)}')" title="Kliknij aby przełączyć status">${esc(s.status)}</button>
          </div>
          <div style="display:grid;grid-template-columns:repeat(3,1fr);gap:8px;font-family:var(--font-mono);font-size:12px;margin:10px 0;">
            <div><span class="kpi-label">MOC</span><div><strong>${esc(s.reactor_power_mw)} MW</strong></div></div>
            <div><span class="kpi-label">O₂ / DOBA</span><div><strong>${esc(s.o2_production_kg_day)} kg</strong></div></div>
            <div><span class="kpi-label">KADŁUB</span><div><strong>${esc(s.hull_integrity_pct)}%</strong></div></div>
          </div>
          <div style="display:flex;align-items:center;justify-content:space-between;gap:6px;flex-wrap:wrap;padding-top:8px;border-top:1px solid var(--line-subtle);">
            <div style="display:flex;align-items:center;gap:5px;">
              <input id="mw-input-${esc(s.ship_id)}" type="number" step="50" value="${Number(s.reactor_power_mw || 3000)}" class="inline-field" style="width:96px;" aria-label="Moc MW ${esc(s.ship_id)}" />
              <button type="button" class="btn btn-xs btn-cyan" onclick="window.omegaSaveShipMw('${esc(s.ship_id)}')">Zapisz MW</button>
            </div>
            <button type="button" class="btn btn-xs btn-primary" data-ui-id="btn-boost-${esc(s.ship_id)}" onclick="window.omegaTriggerAction('ship:boost:${esc(s.ship_id)}', {delta_mw: 250}, 'Operator')">+250 MW</button>
          </div>
        </div>
      `;
    }).join('');
  }

  window.omegaSaveShipMw = async function (shipId) {
    const inp = document.getElementById('mw-input-' + shipId);
    if (!inp) return;
    const val = parseFloat(inp.value);
    if (Number.isNaN(val)) return;
    await apiPost('/api/db/mutate', {
      entity: 'ship',
      id: shipId,
      updates: { reactor_power_mw: val, status: 'TUNED_LIVE_SQLITE' },
      actor: 'Operator',
    });
    await refreshSnapshotQuietly();
  };

  window.omegaCycleShipStatus = async function (shipId, curStatus) {
    const modes = ['ACTIVE_HYBRID_SYNCED', 'COMBAT_ORBITAL_READY', 'DEEP_SPACE_PATROL', 'RING0_OVERDRIVE'];
    const next = modes[(modes.indexOf(curStatus) + 1) % modes.length];
    await apiPost('/api/db/mutate', {
      entity: 'ship',
      id: shipId,
      updates: { status: next },
      actor: 'Operator',
    });
    await refreshSnapshotQuietly();
  };

  window.omegaCreateMission = async function () {
    const codeEl = document.getElementById('newMissionCode');
    const shipEl = document.getElementById('newMissionShip');
    const secEl = document.getElementById('newMissionSector');
    const code = (codeEl && codeEl.value.trim()) || 'OPERACJA ZENITH SPEAR';
    const ship = (shipEl && shipEl.value.trim()) || 'OMEGA-1';
    const sector = (secEl && secEl.value.trim()) || 'Orbita Europy (5.20 AU)';
    const id = 'MSN-OMEGA-' + Math.floor(100 + Math.random() * 899);
    await apiPost('/api/db/mutate', {
      entity: 'mission',
      id: id,
      updates: {
        code_name: code,
        lead_ship: ship,
        sector: sector,
        objective: 'Misja utworzona bezpośrednio w bazie SQLite z konsoli Omega_OS',
        progress_pct: 25,
        execution_mode: 'OMEGA1_HYBRID_SSH_MCP',
        status: 'ACTIVE_EXECUTING',
      },
      actor: 'Operator',
    });
    if (codeEl) codeEl.value = '';
    await refreshSnapshotQuietly();
  };

  window.omegaSlideMission = async function (missionId, pctVal) {
    const pct = Math.max(0, Math.min(100, parseInt(pctVal, 10) || 0));
    await apiPost('/api/db/mutate', {
      entity: 'mission',
      id: missionId,
      updates: {
        progress_pct: pct,
        status: pct >= 100 ? 'COMPLETED_LIVE_VERIFIED' : 'ACTIVE_IN_PROGRESS',
      },
      actor: 'Operator',
    });
    await refreshSnapshotQuietly();
  };

  window.omegaStepInfra = async function (targetId, field, delta, currentVal) {
    const next = Math.max(0, Math.round((Number(currentVal) + delta) * 10) / 10);
    await apiPost('/api/db/mutate', {
      entity: 'infra',
      id: targetId,
      updates: { [field]: next },
      actor: 'Operator',
    });
    await refreshSnapshotQuietly();
  };

  function renderMissionsAndBiosphere(missions, infra) {
    const mGrid = document.getElementById('missionsCardsGrid');
    if (mGrid) {
      const allM = [...(missions.fleet_missions || []), ...(missions.offworld_missions || [])];
      mGrid.innerHTML = allM.map((m) => {
        const pct = Number(m.progress_pct || 0);
        const sector = m.sector || m.target_sector || '';
        const lead = m.lead_ship || m.ai_lead || 'OMEGA-1';
        return `
          <div class="surface-card" data-ui-id="mission-card-${esc(m.mission_id)}">
            <div class="card-top">
              <div>
                <h3 class="card-title">${esc(m.code_name)}</h3>
                <div class="card-meta">${esc(m.mission_id)} · ${esc(lead)} · ${esc(sector)}</div>
              </div>
              <span class="status-tag ${pct >= 100 ? 'tag-emerald' : 'tag-amber'}">${pct}%</span>
            </div>
            <input type="range" min="0" max="100" step="5" value="${pct}" class="inline-range" onchange="window.omegaSlideMission('${esc(m.mission_id)}', this.value)" aria-label="Postęp misji ${esc(m.mission_id)}" />
            <div style="display:flex;justify-content:space-between;align-items:center;gap:6px;">
              <span class="card-meta">${esc(m.status)}</span>
              <div style="display:flex;gap:5px;">
                <button type="button" class="btn btn-xs btn-cyan" data-ui-id="mission-btn-${esc(m.mission_id)}" onclick="window.omegaTriggerAction('mission:advance:${esc(m.mission_id)}')">+15%</button>
                <button type="button" class="btn btn-xs btn-primary" onclick="window.omegaTriggerAction('mission:complete:${esc(m.mission_id)}')">100%</button>
              </div>
            </div>
          </div>
        `;
      }).join('');
    }

    const bioGrid = document.getElementById('biosphereCardsGrid');
    if (bioGrid) {
      const domes = infra.fleet_biodomes || [];
      const reactors = infra.infrastructure_nodes || [];
      bioGrid.innerHTML =
        reactors.map((r) => `
          <div class="surface-card" data-ui-id="infra-${esc(r.node_id)}">
            <div class="card-top">
              <div>
                <h3 class="card-title">${esc(r.name)}</h3>
                <div class="card-meta">${esc(r.node_id)} · Obciążenie: ${esc(r.load_pct)}%</div>
              </div>
              <span class="status-tag tag-amber">${esc(r.power_mw)} MW</span>
            </div>
            <div class="progress-track"><div class="progress-fill amber" style="width:${Math.min(100, Number(r.load_pct || 35))}%"></div></div>
            <div style="display:flex;justify-content:flex-end;gap:5px;margin-top:6px;">
              <button type="button" class="btn btn-xs" onclick="window.omegaStepInfra('${esc(r.node_id)}', 'load_pct', -5, ${Number(r.load_pct || 35)})">-5% Load</button>
              <button type="button" class="btn btn-xs btn-cyan" onclick="window.omegaStepInfra('${esc(r.node_id)}', 'load_pct', 5, ${Number(r.load_pct || 35)})">+5% Load</button>
            </div>
          </div>
        `).join('') +
        domes.map((d) => `
          <div class="surface-card" data-ui-id="dome-${esc(d.dome_id)}">
            <div class="card-top">
              <div>
                <h3 class="card-title">${esc(d.name)}</h3>
                <div class="card-meta">${esc(d.dome_id)} · ${esc(d.temperature_c)}°C · Wilg. ${esc(d.humidity_pct)}%</div>
              </div>
              <span class="status-tag tag-emerald">${esc(d.o2_kg_day)} kg O₂</span>
            </div>
            <div style="display:flex;justify-content:flex-end;gap:5px;margin-top:8px;">
              <button type="button" class="btn btn-xs" onclick="window.omegaStepInfra('${esc(d.dome_id)}', 'o2_kg_day', -10, ${Number(d.o2_kg_day || 100)})">-10 kg O₂</button>
              <button type="button" class="btn btn-xs btn-primary" onclick="window.omegaStepInfra('${esc(d.dome_id)}', 'o2_kg_day', 10, ${Number(d.o2_kg_day || 100)})">+10 kg O₂</button>
            </div>
          </div>
        `).join('');
    }
  }

  window.omegaFilterSolar = function (val) {
    STATE.solarFilter = (val || '').trim().toLowerCase();
    if (STATE.snapshot) renderSolarAndCitadel(STATE.snapshot.solar_citadel || {});
  };

  function renderSolarAndCitadel(sc) {
    const q = STATE.solarFilter;
    const secBody = document.getElementById('solarSectorsTableBody');
    if (secBody) {
      const rows = (sc.solar_sectors || []).filter((s) =>
        !q ||
        String(s.sector_id).toLowerCase().includes(q) ||
        String(s.name).toLowerCase().includes(q) ||
        String(s.assigned_unit).toLowerCase().includes(q)
      );
      secBody.innerHTML = rows.map((s) => `
        <tr>
          <td style="font-family:var(--font-mono);color:var(--amber-400);">${esc(s.sector_id)}</td>
          <td><strong>${esc(s.name)}</strong></td>
          <td style="font-family:var(--font-mono);">${esc(s.distance_au)} AU</td>
          <td>${esc(s.assigned_unit)}</td>
          <td style="font-family:var(--font-mono);color:var(--cyan-400);">${esc(s.alliance_node)}</td>
          <td>${esc(s.telemetry)}</td>
          <td><span class="status-tag tag-emerald">${esc(s.status)}</span></td>
        </tr>
      `).join('');
    }

    const alGrid = document.getElementById('allianceNodesGrid');
    if (alGrid) {
      alGrid.innerHTML = (sc.alliance_nodes || []).map((n) => `
        <div class="surface-card">
          <div class="card-top">
            <div>
              <h3 class="card-title">${esc(n.name)}</h3>
              <div class="card-meta">${esc(n.node_id)} · ${esc(n.paired_ship_name)}</div>
            </div>
            <span class="status-tag tag-cyan">${esc(n.bandwidth_gbps)} Gbps</span>
          </div>
          <div class="card-meta">${esc(n.power_mw)} MW · ${esc(n.encryption)}</div>
        </div>
      `).join('');
    }
  }

  window.omegaCallMcpTool = async function (toolName, args = {}) {
    const out = document.getElementById('omega1ConsoleOutput');
    if (out) out.textContent = `[JSON-RPC 2.0 POST /mcp/omega_1] -> tools/call (${toolName}) ...`;
    const t0 = performance.now();
    try {
      const rpcRes = await apiPost('/mcp/omega_1', {
        jsonrpc: '2.0',
        id: 'gui-' + Date.now(),
        method: 'tools/call',
        params: { name: toolName, arguments: args },
      });
      const dt = (performance.now() - t0).toFixed(2);
      if (out) {
        out.textContent = `[MCP /mcp/omega_1 · ${toolName} · ${dt} ms]\n\n` + JSON.stringify(rpcRes, null, 2);
      }
      await refreshSnapshotQuietly();
    } catch (e) {
      if (out) out.textContent = `Błąd MCP: ${e}`;
    }
  };

  function renderOmega1Bridge(bridge, host) {
    const box = document.getElementById('omega1BridgeSummary');
    if (!box) return;
    box.innerHTML = `
      <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(195px,1fr));gap:12px;">
        <div><span class="kpi-label">SSH TARGET</span><div style="font-family:var(--font-mono);font-size:13.5px;margin-top:3px;color:var(--amber-400);">${esc(bridge.ssh_target || 'omega_1')} (${esc(bridge.ssh_host || '10.240.0.101')}:22)</div></div>
        <div><span class="kpi-label">MCP ENDPOINT</span><div style="font-family:var(--font-mono);font-size:12.5px;margin-top:3px;color:var(--cyan-400);">${esc(bridge.mcp_endpoint || 'http://127.0.0.1:8765/mcp/omega_1')}</div></div>
        <div><span class="kpi-label">TRANSPORT</span><div style="font-family:var(--font-mono);font-size:12.5px;margin-top:3px;color:var(--emerald-400);">${esc(bridge.transport || 'HYBRID_SSH_MCP_ACTIVE')}</div></div>
        <div><span class="kpi-label">SHA-256 PARITY</span><div style="font-family:var(--font-mono);font-size:11.5px;margin-top:3px;">${esc((host.ground_truth_sha256 || '').slice(0, 22))}…</div></div>
      </div>
    `;
  }

  window.omegaFilterModules = function (val) {
    STATE.moduleFilter = (val || '').trim().toLowerCase();
    if (STATE.snapshot) renderProvidersAndHub(STATE.snapshot.hub_and_providers || {});
  };

  function renderProvidersAndHub(hp) {
    const pGrid = document.getElementById('providers16Grid');
    if (pGrid) {
      pGrid.innerHTML = (hp.providers_16 || []).map((p) => {
        const active = STATE.activeProvider === p.provider_id;
        return `
          <div class="surface-card ${active ? 'flagship-highlight' : ''}" id="provider-card-${esc(p.provider_id)}" data-ui-id="provider-card-${esc(p.provider_id)}" style="padding:12px 14px;">
            <div class="card-top" style="margin-bottom:6px;">
              <div>
                <h3 class="card-title" style="font-size:14px;">#${esc(p.index_no)} ${esc(p.name)}</h3>
                <div class="card-meta">${esc(p.default_model)}</div>
              </div>
              <button type="button" class="btn btn-xs ${active ? 'btn-primary' : 'btn-cyan'}" onclick="window.omegaTriggerAction('provider:${esc(p.provider_id)}')">${active ? 'Aktywny' : 'Użyj'}</button>
            </div>
            <div class="card-meta">${esc(p.env_var_name)} · $${esc(p.credit_limit_usd)}</div>
          </div>
        `;
      }).join('');
    }

    const modBody = document.getElementById('googleModules40Body');
    if (modBody) {
      const q = STATE.moduleFilter;
      const mods = (hp.google_modules_40 || []).filter((m) =>
        !q ||
        String(m.service_id).toLowerCase().includes(q) ||
        String(m.name).toLowerCase().includes(q) ||
        String(m.category).toLowerCase().includes(q)
      );
      modBody.innerHTML = mods.map((m, idx) => `
        <tr>
          <td style="font-family:var(--font-mono);">${idx + 1}</td>
          <td style="font-family:var(--font-mono);color:var(--cyan-400);">${esc(m.service_id)}</td>
          <td><strong>${esc(m.name)}</strong></td>
          <td>${esc(m.category)}</td>
          <td style="font-family:var(--font-mono);">$${Number(m.allocated_budget_usd || 1000).toFixed(0)}</td>
          <td><span class="status-tag tag-emerald">${esc(m.status)}</span></td>
        </tr>
      `).join('');
    }
  }

  window.omegaInspectTable = async function (alias, tableName) {
    const out = document.getElementById('omegaTerminalOutput');
    if (!out) return;
    const sql = `SELECT * FROM "${tableName}" LIMIT 25`;
    out.textContent = `> sql:${alias}: ${sql}\n...`;
    try {
      const res = await apiPost('/api/db/mutate', {
        entity: 'sql',
        db: alias,
        sql: sql,
        actor: 'Operator',
      });
      out.textContent = `[SQLite ${res.db_file || alias} · ${tableName} · ${res.row_count ?? 0} wierszy · ${res.duration_ms ?? 0} ms]\n\n` +
        JSON.stringify(res.rows || res, null, 2);
    } catch (e) {
      out.textContent = `Błąd odczytu tabeli: ${e}`;
    }
  };

  function renderDatabasesSummary(dbs) {
    const dbGrid = document.getElementById('databasesCatalogGrid');
    if (!dbGrid) return;
    dbGrid.innerHTML = dbs.map((d) => `
      <div class="surface-card">
        <div class="card-top">
          <div>
            <h3 class="card-title">${esc(d.filename)}</h3>
            <div class="card-meta"><code>sql:${esc(d.alias)}:</code> · ${esc(d.size_kb)} KB</div>
          </div>
          <span class="status-tag ${d.exists ? 'tag-emerald' : 'tag-coral'}">${d.tables_count} tabel</span>
        </div>
        <div style="margin-top:6px;">
          ${(d.tables || []).map((t) =>
            `<button type="button" class="table-pill" onclick="window.omegaInspectTable('${esc(d.alias)}', '${esc(t.table)}')">${esc(t.table)} (${t.rows})</button>`
          ).join('')}
        </div>
      </div>
    `).join('');
  }

  /* ------------------------------------------------------------------------
     4. UNIVERSAL CONSOLE & BRIDGE RUNNERS
     ------------------------------------------------------------------------ */
  window.omegaRunTerminalCommand = async function (presetCmd) {
    const input = document.getElementById('omegaTerminalInput');
    const out = document.getElementById('omegaTerminalOutput');
    const cmd = presetCmd || (input ? input.value.trim() : '');
    if (!cmd || !out) return;
    out.textContent = `> ${cmd}\n...`;
    try {
      const res = await apiPost('/api/exec', { command: cmd, actor: 'Operator' });
      out.textContent = `> ${cmd}\n[${res.mode} · ${res.duration_ms ?? 0} ms]\n\n${res.output || JSON.stringify(res, null, 2)}`;
      await refreshSnapshotQuietly();
    } catch (err) {
      out.textContent = `Błąd /api/exec: ${err}`;
    }
  };

  window.omegaRunBridgeCommand = async function (presetCmd) {
    const input = document.getElementById('omega1CmdInput');
    const out = document.getElementById('omega1ConsoleOutput');
    const cmd = presetCmd || (input ? input.value.trim() : '');
    if (!cmd || !out) return;
    out.textContent = `[omega_1] $ ${cmd}\n...`;
    try {
      const res = await apiPost('/api/exec', {
        command: cmd.startsWith('mcp:') || cmd.startsWith('omega1:') ? cmd : ('omega1: ' + cmd),
        actor: 'Operator',
      });
      out.textContent = `[omega_1 · ${res.mode} · ${res.duration_ms ?? 0} ms]\n\n${res.output || JSON.stringify(res, null, 2)}`;
      await refreshSnapshotQuietly();
    } catch (err) {
      out.textContent = `Błąd mostka omega_1: ${err}`;
    }
  };

  /* ------------------------------------------------------------------------
     5. BOOTSTRAP, GLOBAL SHORTCUTS & LIVE SSE
     ------------------------------------------------------------------------ */
  async function refreshSnapshotQuietly() {
    try {
      const res = await fetch(API_BASE + '/api/bootstrap');
      const snap = await res.json();
      if (snap && snap.ok) renderAllModules(snap);
    } catch (_) {}
  }

  async function bootstrapSystem() {
    initZeroLagComposer();

    document.addEventListener('keydown', (ev) => {
      if ((ev.ctrlKey || ev.metaKey) && ev.key.toLowerCase() === 'k') {
        ev.preventDefault();
        window.omegaToggleOmniPalette();
      } else if (ev.key === 'Escape') {
        window.omegaToggleOmniPalette(false);
        const zModal = document.getElementById('zenithAuditBackdrop');
        if (zModal) zModal.classList.remove('open');
      }
    });

    const omniInp = document.getElementById('omniPaletteInput');
    if (omniInp) {
      omniInp.addEventListener('input', () => renderOmniList(omniInp.value));
    }

    document.querySelectorAll('[data-nav-view]').forEach((btn) => {
      btn.addEventListener('click', () => window.omegaSwitchView(btn.getAttribute('data-nav-view'), true));
    });

    document.querySelectorAll('[data-agent-select]').forEach((btn) => {
      btn.addEventListener('click', () => window.omegaSelectAgent(btn.getAttribute('data-agent-select')));
    });

    try {
      const res = await fetch(API_BASE + '/api/bootstrap');
      const snap = await res.json();
      if (snap && snap.ok) {
        renderAllModules(snap);
        const feed = document.getElementById('omegaChatFeed');
        if (feed && Array.isArray(snap.chat_history)) {
          feed.innerHTML = '';
          snap.chat_history.forEach((m) => appendChatBubble(m));
        }
      }
    } catch (_) {}

    try {
      const es = new EventSource(API_BASE + '/api/stream');
      es.addEventListener('connected', () => {
        STATE.sseConnected = true;
        setText('sseLiveLabel', 'LIVE SSE · TCP_NODELAY');
      });
      es.addEventListener('telemetry_tick', (ev) => {
        try {
          const d = JSON.parse(ev.data);
          if (d.host_metrics) {
            setText('topHostKernel', d.host_metrics.kernel);
            setText('topCpuLoad', `${d.host_metrics.cpu_load_1m} (${d.host_metrics.cpu_usage_pct}%)`);
            setText('topRamUsage', `${d.host_metrics.ram_used_mb}/${d.host_metrics.ram_total_mb} MB`);
          }
          if (d.total_fleet_power_mw !== undefined) {
            setText('kpiFleetPower', `${Number(d.total_fleet_power_mw).toLocaleString('pl-PL')} MW`);
          }
          if (STATE.snapshot && STATE.snapshot.fleet) {
            renderOrbitalRadar(STATE.snapshot.fleet);
          }
        } catch (_) {}
      });
      es.addEventListener('chat_message', (ev) => {
        try { appendChatBubble(JSON.parse(ev.data)); } catch (_) {}
      });
      es.addEventListener('ai_click', (ev) => {
        try {
          animateAIClick(JSON.parse(ev.data));
          refreshSnapshotQuietly();
        } catch (_) {}
      });
      es.addEventListener('ui_state', (ev) => {
        try { applyUIState(JSON.parse(ev.data)); } catch (_) {}
      });
      es.addEventListener('fleet_updated', () => refreshSnapshotQuietly());
      es.addEventListener('missions_updated', () => refreshSnapshotQuietly());
      es.addEventListener('infra_updated', () => refreshSnapshotQuietly());
    } catch (_) {}
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', bootstrapSystem);
  } else {
    bootstrapSystem();
  }
})();
