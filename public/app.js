// Agent Platform — Command Center Chat Logic

// ─── Streaming chat helper ──────────────────────────────────────────────────
// Reads an SSE stream from /api/chat/stream and dispatches events to
// callbacks. Each SSE frame is `data: <JSON>\n\n`. The server emits:
//   { type: 'meta',           conversation_id, agent }
//   { type: 'thinking_delta', delta }                ← adaptive-thinking reasoning
//   { type: 'text_delta',     delta }                ← assistant prose
//   { type: 'tool_start',     name, input }
//   { type: 'tool_end',       name, error?, rowCount?, durationMs? }
//   { type: 'correction',     reason }
//   { type: 'done' }
//   { type: 'error',          message }
//
// EventSource only supports GET, so we use fetch + body.getReader() for POST.
async function streamChat(body, handlers) {
    const resp = await fetch('/api/chat/stream', {
        method:  'POST',
        headers: { 'Content-Type': 'application/json' },
        body:    JSON.stringify(body),
    });
    if (!resp.ok || !resp.body) {
        const text = await resp.text().catch(() => '');
        throw new Error(`stream failed: HTTP ${resp.status} ${text.slice(0, 200)}`);
    }

    const reader  = resp.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    let finalText = '';

    while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });

        // SSE frames are separated by \n\n
        const frames = buffer.split('\n\n');
        buffer = frames.pop() || '';
        for (const frame of frames) {
            if (!frame.startsWith('data: ')) continue;
            let event;
            try { event = JSON.parse(frame.slice(6)); } catch { continue; }
            switch (event.type) {
                case 'meta':           handlers.onMeta?.(event); break;
                case 'turn_start':     handlers.onTurnStart?.(event); break;
                case 'thinking_delta': handlers.onThinking?.(event.delta); break;
                case 'text_delta':     finalText += event.delta; handlers.onText?.(event.delta, finalText); break;
                case 'tool_planning':  handlers.onToolPlanning?.(event); break;
                case 'tool_start':     handlers.onToolStart?.(event); break;
                case 'tool_end':       handlers.onToolEnd?.(event);   break;
                case 'correction':     finalText = ''; handlers.onCorrection?.(event); break;
                case 'done':           handlers.onDone?.(finalText);  break;
                case 'error':          handlers.onError?.(new Error(event.message)); break;
            }
        }
    }
    return finalText;
}


const AGENTS = {
    // ── Bakery & Cafe LOB ──────────────────────────────────────────────────────
    bakery: {
        name: 'Bakery',
        icon: '\uD83E\uDD50',
        hint: 'Bakery & Cafe — LOB overview',
        greeting: null,
        autoBrief: null, // renderBakeryDashboard handles briefing
    },
    'bakery-sales': {
        name: 'Sales',
        icon: '\uD83D\uDCC8',
        hint: 'Bakery · Revenue, location ranking & dayparts — 15 locations',
        greeting: null,
        autoBrief: null, // renderOpsDashboard handles briefing
    },
    'bakery-menu': {
        name: 'Menu',
        icon: '\uD83C\uDF73',
        hint: 'Bakery · Item performance, category mix & top sellers',
        greeting: null,
        autoBrief: null, // renderMenuDashboard streams the data
    },
    'bakery-labor': {
        name: 'Labor',
        icon: '\uD83D\uDC65',
        hint: 'Bakery · Labor %, hours, cost & scheduling — 15 locations',
        greeting: null,
        autoBrief: null, // renderLaborDashboard streams the data
    },
    'bakery-finance': {
        name: 'Finance',
        icon: '\uD83D\uDCB0',
        hint: 'Bakery · P&L, food cost, cash & reconciliation',
        greeting: null,
        autoBrief: null, // renderFinanceDashboard handles briefing
    },
    'bakery-uber': {
        name: 'Uber',
        // Takeout box (U+1F961). Distinct from Email/Finance icons; signals
        // 3rd-party-delivery domain at a glance.
        icon: '\uD83E\uDD61',
        hint: 'Bakery \u00b7 Weekly Uber Eats payout ledger \u2014 review & approve',
        greeting: null,           // renderUberLedger handles the initial view
        // No autoBrief \u2014 switching to the agent renders the ledger UI directly.
        // The user interacts via per-row Approve / Reject / Re-queue buttons,
        // not free-form chat. Matches the Sportsbook-Finance pattern.
    },
    email: {
        name: 'Email',
        icon: '\u2709',
        hint: 'Bakery · Unified inbox — triaged, prioritized, searchable',
        greeting: null,
        autoBrief: "Proactively brief me. Show: 1) Total unread count and urgent count. 2) My top 5 highest priority emails with sender, subject, and what action I need to take — ranked by urgency. 3) Any emails requiring a response today. 4) Key stats: emails by category, attachment count. Be direct — lead with what matters most, not a greeting.",
        // useEmailApi flipped off 2026-05-09: email is now a standard chat
        // agent on the streaming tool-use loop, with full RAG (search_emails)
        // + triaged inbox tools (get_inbox / get_account_emails /
        // list_email_accounts) — same chain-of-thought + parallel tool fan-in
        // as Sales / Labor / Finance.
        useEmailApi: false,
    },
    'bakery-reconciliation': {
        name: 'Reconciliation',
        icon: '\u2705',
        hint: 'Bakery · DSS daily close — Toast vs R365 reconciliation',
        greeting: null,
        autoBrief: null, // renderReconciliationDashboard handles this
    },
    // ── Sportsbook LOB ─────────────────────────────────────────────────────────
    sportsbook: {
        name: 'Sportsbook',
        icon: '\uD83C\uDFC6',
        hint: 'Sportsbook — LOB overview · PRGC',
        greeting: "I'm the Sportsbook Agent. I provide an overview of the sportsbook LOB across finance, compliance, and marketing. What do you need?",
    },
    'sportsbook-finance': {
        name: 'Finance',
        icon: '\uD83D\uDCB0',
        hint: 'Sportsbook · Winin deposit ledger & P&L',
        greeting: null,            // renderWininLedger handles the initial view
        autoBrief: null,
    },
    'sportsbook-compliance': {
        name: 'Compliance',
        icon: '\u2696',
        hint: 'Sportsbook · PRGC, FinCEN, IRS — hourly digest',
        greeting: null,
    },
    'sportsbook-marketing': {
        name: 'Marketing',
        icon: '\uD83D\uDCC8',
        hint: 'Sportsbook · Player acquisition & campaigns',
        greeting: "I'm the Sportsbook Marketing Agent. I'll track player acquisition, Google Ads performance, and Extreme Push campaigns for the Puerto Rico market. Data integrations coming in Phase 1. What do you need?",
    },
    // ── Executive Ops ──────────────────────────────────────────────────────────
    executive: {
        name: 'Executive',
        icon: '\u26A1',
        hint: 'Cross-LOB strategy & consolidated reporting',
        greeting: "I'm the Executive Operations Agent. I provide cross-LOB strategic analysis — Bakery, Sportsbook, and emerging lines. What do you need?",
    },
    // ── Property LOB (Phase 2) ─────────────────────────────────────────────────
    property: {
        name: 'Property',
        icon: '\uD83C\uDFF0',
        hint: 'Property — LOB overview · RPM — Phase 2',
        greeting: "I'm the Property Management Agent (RPM). Data integrations are in development (Phase 2). I'll manage your full portfolio across finance, operations, and leasing. What are you planning?",
    },
    'property-finance': {
        name: 'Finance',
        icon: '\uD83D\uDCB0',
        hint: 'Property · Rent roll, NOI & cash flow — Phase 2',
        greeting: "I'm the Property Finance Agent. Phase 2 — I'll track rent roll, NOI, and cash flow when data is connected.",
    },
    'property-ops': {
        name: 'Operations',
        icon: '\uD83C\uDFED',
        hint: 'Property · Maintenance & vendor management — Phase 2',
        greeting: "I'm the Property Operations Agent. Phase 2 — I'll handle maintenance requests and vendor management when connected.",
    },
    'property-leasing': {
        name: 'Leasing',
        icon: '\uD83D\uDCC4',
        hint: 'Property · Lease expirations & renewals — Phase 2',
        greeting: "I'm the Property Leasing Agent. Phase 2 — I'll track lease expirations, renewal windows, and tenant communications when connected.",
    },
    // ── Fitness LOB (Phase 2) ──────────────────────────────────────────────────
    fitness: {
        name: 'Fitness',
        icon: '\uD83E\uDD3B',
        hint: 'Fitness & Wellness — LOB overview · Dual — Phase 2',
        greeting: "I'm the Fitness & Wellness Agent (Dual). Data integrations are in development (Phase 2). What are you planning to track?",
    },
    'fitness-finance': {
        name: 'Finance',
        icon: '\uD83D\uDCB0',
        hint: 'Fitness · Membership revenue & package mix — Phase 2',
        greeting: "I'm the Fitness Finance Agent. Phase 2 — I'll track membership revenue and package mix when data is connected.",
    },
    'fitness-ops': {
        name: 'Operations',
        icon: '\uD83C\uDFED',
        hint: 'Fitness · Class attendance & equipment — Phase 2',
        greeting: "I'm the Fitness Operations Agent. Phase 2 — I'll track class attendance and equipment maintenance when connected.",
    },
    'fitness-marketing': {
        name: 'Marketing',
        icon: '\uD83D\uDCC8',
        hint: 'Fitness · Member acquisition & churn — Phase 2',
        greeting: "I'm the Fitness Marketing Agent. Phase 2 — I'll track member acquisition and churn analysis when data is connected.",
    },
    // ── Legacy ─────────────────────────────────────────────────────────────────
    assistant: {
        name: 'Assistant',
        icon: '\u26A1',
        hint: 'General assistant',
        greeting: "I'm your general assistant. I can coordinate across all agents or help with anything else. What's on your mind?",
    },
};

// Register service worker for PWA standalone mode (full-screen on mobile)
if ('serviceWorker' in navigator) {
    navigator.serviceWorker.register('/sw.js').catch(() => {});
}

let currentAgent = null;
let conversations = {};
let emailConversationHistory = [];
let agentThreads = {};       // preserve chat thread HTML per agent
let agentBriefed = {};       // track which agents have already been briefed
let agentChartData = {};     // preserve chart configs per agent for re-rendering
let agentRendering = {};     // true while a background render is in-flight for that agent
// _financeRefreshScheduled / _salesRefreshScheduled removed — AJAX shell pattern uses stopFinRefresh / stopOpsRefresh
let agentUserEngaged = {};             // true once user sends a message to that agent
let userName = 'User';
let userPicture = null;

// Load user session from server
(async function loadSession() {
    try {
        const resp = await fetch('/api/me');
        if (!resp.ok) {
            window.location.href = '/';
            return;
        }
        const data = await resp.json();
        userName = data.user.name;
        userPicture = data.user.picture || null;

        // Pre-populate static agents immediately — no API call needed
        for (const [id, agent] of Object.entries(AGENTS)) {
            if (agent.greeting) {
                agentThreads[id] = `
                    <div class="msg msg-agent">
                        <div class="msg-avatar">${agent.icon}</div>
                        <div class="msg-body">
                            <span class="msg-sender">${agent.name} Agent</span>
                            <p>${agent.greeting}</p>
                        </div>
                    </div>`;
                agentBriefed[id] = true;
            }
        }

        const topbarUser = document.getElementById('topbar-user');
        if (topbarUser) {
            if (userPicture) {
                topbarUser.innerHTML = `<img src="${userPicture}" alt="" style="width:24px;height:24px;border-radius:50%;vertical-align:middle;margin-right:6px">${userName}`;
            } else {
                topbarUser.textContent = userName;
            }
        }

        // Session loaded — Bakery master is the default view; everything else pre-loads in background
        loadAccountMenu();
        const defaultAgent = document.querySelector('[data-agent="bakery"]');
        if (defaultAgent) switchAgent(defaultAgent);
        pollEmailBadge();

        // Pre-load all other agent dashboards silently into agentThreads
        backgroundWarmup();
    } catch {
        window.location.href = '/';
    }
})();

// ─── Account menu ────────────────────────────────────────────────────────────

function toggleAccountMenu() {
    const menu = document.getElementById('account-menu');
    if (menu) menu.classList.toggle('open');
}

// Close menu when clicking outside
document.addEventListener('click', (e) => {
    const menu = document.getElementById('account-menu');
    const trigger = document.getElementById('topbar-account');
    if (menu && trigger && !trigger.contains(e.target)) {
        menu.classList.remove('open');
    }
});

async function editAccountLabel(accountId, el) {
    const bizEl = el.querySelector('.account-menu-item-biz');
    if (!bizEl) return;
    const current = bizEl.textContent;
    const newLabel = prompt('Business line label for this inbox:', current);
    if (!newLabel || newLabel === current) return;

    try {
        const resp = await fetch(`/api/email/accounts/${accountId}`, {
            method: 'PATCH',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ businessLine: newLabel }),
        });
        if (resp.ok) {
            bizEl.textContent = newLabel;
        }
    } catch (err) {
        console.error('[accounts] Update failed:', err);
    }
}

async function disconnectAccount(accountId, email) {
    if (!confirm(`Disconnect ${email}?\n\nThis removes the OAuth token and stops fetching this mailbox. Messages already in your inbox will stay until the next refresh. The email account itself in Gmail/Outlook is untouched — you can reconnect anytime.`)) return;
    try {
        const resp = await fetch(`/api/email/accounts/${accountId}`, { method: 'DELETE' });
        if (resp.ok) {
            await loadAccountMenu();
        } else {
            const data = await resp.json().catch(() => ({}));
            alert(`Could not disconnect: ${data.detail || resp.statusText}`);
        }
    } catch (err) {
        console.error('[disconnectAccount] failed:', err);
        alert('Network error while disconnecting.');
    }
}

async function loadAccountMenu() {
    try {
        const resp = await fetch('/api/email/accounts');
        if (!resp.ok) return;
        const data = await resp.json();
        const accounts = data.accounts || [];

        const list = document.getElementById('account-list');
        if (!list) return;

        if (accounts.length === 0) {
            list.innerHTML = '<div class="account-menu-empty">No accounts connected</div>';
        } else {
            list.innerHTML = accounts.map(a => {
                const connected = a.hasToken !== false;
                const emailEsc = (a.email || '').replace(/'/g, "\\'");
                return `<div class="account-menu-item ${connected ? 'account-menu-item-connected' : ''}" onclick="event.stopPropagation(); editAccountLabel('${a.id}', this)">
                    <div class="account-menu-item-icon">${connected ? '&#9993;' : '&#10060;'}</div>
                    <div class="account-menu-item-info">
                        <div class="account-menu-item-label">${a.label || a.email}</div>
                        <div class="account-menu-item-email">${a.email}</div>
                        <div class="account-menu-item-biz">${a.businessLine || 'General'}</div>
                    </div>
                    <span class="account-menu-item-status ${connected ? 'connected' : 'disconnected'}">${connected ? 'Active' : 'No token'}</span>
                    <button class="account-menu-item-disconnect" title="Disconnect this mailbox" onclick="event.stopPropagation(); disconnectAccount('${a.id}', '${emailEsc}')">&#10005;</button>
                </div>`;
            }).join('');
        }

        // Set the add account URLs
        const addBtn = document.getElementById('add-account-btn');
        if (addBtn && data.addAccountUrl) {
            addBtn.href = data.addAccountUrl;
        }
        const addOutlookBtn = document.getElementById('add-outlook-btn');
        if (addOutlookBtn && data.addOutlookUrl) {
            addOutlookBtn.href = data.addOutlookUrl;
        }
    } catch (err) {
        console.error('[accounts] Failed to load:', err);
    }
}

// ── Mobile drawer ─────────────────────────────────────────────────────────────
function openDrawer() {
    document.querySelector('.teams-sidebar').classList.add('drawer-open');
    document.querySelector('.drawer-overlay').classList.add('visible');
}

function closeDrawer() {
    document.querySelector('.teams-sidebar').classList.remove('drawer-open');
    document.querySelector('.drawer-overlay').classList.remove('visible');
}

function switchAgent(btn) {
    // Close drawer on mobile when an agent is selected
    if (window.innerWidth <= 640) closeDrawer();
    const thread = document.getElementById('chat-thread');

    // Save current agent's thread before switching (only if it has content)
    if (currentAgent && thread.innerHTML.trim()) {
        agentThreads[currentAgent] = thread.innerHTML;
    }
    // Reset engaged + refresh-scheduled flags when leaving an agent so the next
    // visit schedules a fresh auto-refresh timer rather than skipping it.
    if (currentAgent) {
        agentUserEngaged[currentAgent] = false;
        if (currentAgent === 'bakery')                stopBakeryRefresh();
        if (currentAgent === 'bakery-finance')        stopFinRefresh();
        if (currentAgent === 'bakery-sales')          stopOpsRefresh();
        if (currentAgent === 'bakery-menu')           stopMenuRefresh();
        if (currentAgent === 'bakery-labor')          stopLaborRefresh();
        if (currentAgent === 'bakery-reconciliation') stopReconQueueRefresh();
        if (currentAgent === 'sportsbook-finance')    stopWininRefresh();
        if (currentAgent === 'sportsbook-compliance') stopComplianceRefresh();
        if (currentAgent === 'bakery-uber')           stopUberRefresh();
    }

    document.querySelectorAll('.agent-item').forEach(b => b.classList.remove('active'));
    btn.classList.add('active');

    const agentId = btn.dataset.agent;
    currentAgent = agentId;

    // The Uber agent hides the chat compose bar entirely (no chat surface);
    // every other agent restores it so leaving Uber doesn't break chat.
    const composeEl_top = document.getElementById('chat-form');
    if (composeEl_top) composeEl_top.style.display = agentId === 'bakery-uber' ? 'none' : '';
    const agent = AGENTS[agentId];

    document.getElementById('chat-agent-icon').textContent = agent.icon;
    document.getElementById('chat-agent-name').textContent = agent.name;
    document.getElementById('chat-agent-hint').textContent = agent.hint;

    // Remove any stale typing indicator from a previous agent's async request
    const staleTyping = document.getElementById('typing-indicator');
    if (staleTyping && staleTyping.dataset.agentId !== agentId) staleTyping.remove();

    // Agents with a live data view always re-render on entry so the user
    // sees fresh state, not a cached snapshot from the previous visit.
    const liveAgents = new Set(['sportsbook-finance', 'sportsbook-compliance', 'bakery-sales', 'bakery-finance', 'bakery', 'bakery-menu', 'bakery-labor', 'bakery-reconciliation', 'bakery-uber']);
    const hasSaved = !liveAgents.has(agentId)
                   && agentThreads[agentId] && agentThreads[agentId].trim();
    if (hasSaved) {
        thread.innerHTML = agentThreads[agentId];
        reRenderCharts(agentId);
    } else if (agentRendering[agentId]) {
        // Render already in-flight from backgroundWarmup — show spinner and let it land
        thread.innerHTML = `
            <div class="msg msg-agent">
                <div class="msg-avatar">${agent.icon}</div>
                <div class="msg-body">
                    <span class="msg-sender">${agent.name} Agent</span>
                    <div class="typing-dots"><span></span><span></span><span></span></div>
                </div>
            </div>`;
    } else if (agentId === 'bakery') {
        thread.innerHTML = '';
        agentBriefed[agentId] = true;
        renderBakeryDashboard();
    } else if (agentId === 'bakery-sales') {
        thread.innerHTML = '';
        agentBriefed[agentId] = true;
        renderOpsDashboard();
    } else if (agentId === 'bakery-finance') {
        thread.innerHTML = '';
        agentBriefed[agentId] = true;
        renderFinanceDashboard();
    } else if (agentId === 'bakery-menu') {
        thread.innerHTML = '';
        agentBriefed[agentId] = true;
        renderMenuDashboard();
    } else if (agentId === 'bakery-labor') {
        thread.innerHTML = '';
        agentBriefed[agentId] = true;
        renderLaborDashboard();
    } else if (agentId === 'bakery-reconciliation') {
        thread.innerHTML = '';
        agentBriefed[agentId] = true;
        renderReconciliationDashboard();
    } else if (agentId === 'sportsbook-finance') {
        // Always re-render the ledger on switch so returning to the tab shows
        // live data, not the cached snapshot from the previous visit.
        thread.innerHTML = '';
        agentBriefed[agentId] = true;
        renderWininLedger();
    } else if (agentId === 'sportsbook-compliance') {
        thread.innerHTML = '';
        agentBriefed[agentId] = true;
        renderComplianceTile();
    } else if (agentId === 'bakery-uber') {
        thread.innerHTML = '';
        // The Uber surface has no chat — it's a pure live dashboard. Wipe
        // any persisted thread + agent state so nothing from a previous
        // chat-agent incarnation bleeds through, and hide the chat compose
        // bar entirely. Restored on switching to any other agent.
        delete agentThreads[agentId];
        agentBriefed[agentId] = true;
        const composeEl = document.getElementById('chat-form');
        if (composeEl) composeEl.style.display = 'none';
        renderUberLedger();
    } else if (agent.autoBrief && !agentBriefed[agentId]) {
        thread.innerHTML = '';
        agentBriefed[agentId] = true;
        // Try to restore prior conversation first; only fall back to autoBrief
        // when there's nothing to restore. The persisted thread IS the briefing
        // when the user has talked to this agent before.
        restoreConversation(agentId).then(restored => {
            if (!restored && currentAgent === agentId) {
                requestBriefing(agentId, agent.autoBrief);
            }
        });
    } else {
        thread.innerHTML = '';
        // Pure-chat agents with no autoBrief — restore in place.
        restoreConversation(agentId);
    }

    // For dashboard agents the dashboard render owns the top of the thread;
    // we still want the past chat to show below it. hasSaved already covers
    // re-entry from the in-memory cache, so only fire when we haven't either
    // restored above or pulled from cache.
    //
    // EXCEPT bakery-uber, which has NO chat surface at all — the dashboard
    // IS the entire view. Don't append a conversation tail below it.
    if (!hasSaved && liveAgents.has(agentId) && agentId !== 'bakery-uber') {
        restoreConversation(agentId);
    }

    thread.scrollTop = thread.scrollHeight;
    // The Uber surface has no chat input so the focus call is a no-op there.
    if (agentId !== 'bakery-uber') document.getElementById('chat-input')?.focus();
}

async function requestBriefing(agentId, prompt) {
    const agent = AGENTS[agentId];
    // Only touch the DOM if this agent is still active
    const isActive = () => currentAgent === agentId;

    if (isActive()) appendTyping();

    try {
        if (agent.useEmailApi) {
            const resp = await fetch('/api/email/chat', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ message: prompt, history: [] }),
            });
            const data = await resp.json();
            if (resp.ok) {
                emailConversationHistory.push({ role: 'user', content: prompt });
                emailConversationHistory.push({ role: 'assistant', content: data.response });
                updateEmailBadge(data.urgentCount);
            }
            if (isActive()) removeTyping();
            const text = data.response || data.detail || 'Could not load briefing.';
            if (isActive()) {
                appendMessage('agent', text);
                setTimeout(() => reRenderCharts(agentId), 80);
            } else {
                agentThreads[agentId] = (agentThreads[agentId] || '') + `
                    <div class="msg msg-agent">
                        <div class="msg-avatar">${agent.icon}</div>
                        <div class="msg-body msg-body-md">
                            <span class="msg-sender">${agent.name} Agent</span>
                            ${formatMarkdown(text)}
                        </div>
                    </div>`;
            }
        } else {
            // Streaming briefing. Bubble created on first delta if the user
            // is still on this tab; otherwise we consume the stream silently
            // and cache the final result for when they return.
            let bubble = null;

            // Same lazy-bubble pattern as the chat path: create on first
            // signal (thinking / tool / text) so the chain-of-thought is
            // visible before the prose starts.
            const ensureBubble = () => {
                if (isActive() && !bubble) {
                    removeTyping();
                    bubble = createStreamingBubble(agent);
                }
                return bubble;
            };

            await streamChat(
                {
                    message:         prompt,
                    agent:           agentId,
                    conversation_id: conversations[agentId] || null,
                    user:            userName,
                },
                {
                    onMeta: (e) => {
                        conversations[agentId] = e.conversation_id;
                        const b = ensureBubble();
                        if (b) markStreamConnected(b, { model: e.model || 'connecting…' });
                    },
                    onTurnStart: (e) => {
                        const b = ensureBubble();
                        if (b) markStreamConnected(b, e);
                    },
                    onThinking: (delta) => {
                        const b = ensureBubble();
                        if (b) streamThinkingDelta(b, delta);
                    },
                    onToolPlanning: (e) => {
                        const b = ensureBubble();
                        if (b) planToolPill(b, e);
                    },
                    onToolStart: (e) => {
                        const b = ensureBubble();
                        if (b) startToolPill(b, e);
                    },
                    onToolEnd: (e) => {
                        if (bubble) endToolPill(bubble, e);
                    },
                    onText: (_delta, accumulated) => {
                        const b = ensureBubble();
                        if (b) {
                            finalizeThinking(b);
                            renderStreamingBubble(b, accumulated);
                        }
                    },
                    onCorrection: () => {
                        if (bubble) renderStreamingBubble(bubble, '');
                    },
                    onDone: (finalText) => {
                        const text = finalText || 'Could not load briefing.';
                        if (isActive()) {
                            if (!bubble) { removeTyping(); appendMessage('agent', text); }
                            else renderStreamingBubble(bubble, text);
                            setTimeout(() => reRenderCharts(agentId), 80);
                        } else {
                            // User switched away — cache for their return.
                            agentThreads[agentId] = (agentThreads[agentId] || '') + `
                                <div class="msg msg-agent">
                                    <div class="msg-avatar">${agent.icon}</div>
                                    <div class="msg-body msg-body-md">
                                        <span class="msg-sender">${agent.name} Agent</span>
                                        ${formatMarkdown(text)}
                                    </div>
                                </div>`;
                        }
                    },
                    onError: (err) => {
                        if (isActive()) {
                            if (!bubble) { removeTyping(); appendMessage('agent', `Error: ${err.message}`); }
                            else renderStreamingBubble(bubble, `Error: ${err.message}`);
                        }
                    },
                },
            );
        }
    } catch (err) {
        console.error('[briefing] Error:', err);
        if (isActive()) {
            removeTyping();
            appendMessage('agent', 'Could not reach the server.');
        }
    }
}

function appendMessage(role, text) {
    const thread = document.getElementById('chat-thread');
    const agent = AGENTS[currentAgent];

    // Use insertAdjacentHTML to avoid destroying existing canvas elements (chart.js)
    if (role === 'user') {
        thread.insertAdjacentHTML('beforeend', `
            <div class="msg msg-user">
                <div class="msg-body">
                    <p>${escapeHtml(text)}</p>
                </div>
                <div class="msg-avatar msg-avatar-user">${userName[0].toUpperCase()}</div>
            </div>
        `);
    } else {
        thread.insertAdjacentHTML('beforeend', `
            <div class="msg msg-agent">
                <div class="msg-avatar">${agent.icon}</div>
                <div class="msg-body msg-body-md">
                    <span class="msg-sender">${agent.name} Agent</span>
                    ${formatMarkdown(text)}
                </div>
            </div>
        `);
    }
    thread.scrollTop = thread.scrollHeight;
}

function appendTyping(forAgentId) {
    const agentId = forAgentId || currentAgent;
    if (agentId !== currentAgent) return; // don't inject into wrong panel
    const thread = document.getElementById('chat-thread');
    const agent = AGENTS[agentId];
    const el = document.createElement('div');
    el.className = 'msg msg-agent msg-typing';
    el.id = 'typing-indicator';
    el.dataset.agentId = agentId;
    el.innerHTML = `
        <div class="msg-avatar">${agent.icon}</div>
        <div class="msg-body">
            <span class="msg-sender">${agent.name} Agent</span>
            <div class="typing-dots"><span></span><span></span><span></span></div>
        </div>
    `;
    thread.appendChild(el);
    thread.scrollTop = thread.scrollHeight;
}

function removeTyping() {
    const el = document.getElementById('typing-indicator');
    if (el) el.remove();
}

function escapeHtml(text) {
    const d = document.createElement('div');
    d.textContent = text;
    return d.innerHTML;
}

// Global chart counter for unique canvas IDs
let _chartCounter = 0;

function formatMarkdown(text) {
    // Extract chart blocks before processing markdown
    const chartPlaceholders = [];
    text = text.replace(/```chart\s*\n([\s\S]*?)```/g, (match, json) => {
        const id = `chart-${_chartCounter++}`;
        chartPlaceholders.push({ id, json: json.trim() });
        return `<!--CHART:${id}-->`;
    });

    const lines = text.split('\n');
    let html = '';
    let inTable = false;
    let tableRows = [];

    function flushTable() {
        if (tableRows.length < 2) {
            html += tableRows.map(r => `<p>${r}</p>`).join('');
            tableRows = [];
            inTable = false;
            return;
        }
        const headers = tableRows[0].split('|').map(c => c.trim()).filter(Boolean);
        const dataRows = tableRows.slice(2);
        html += '<div class="md-table-wrap"><table class="md-table"><thead><tr>';
        headers.forEach(h => { html += `<th>${inlineFormat(h)}</th>`; });
        html += '</tr></thead><tbody>';
        dataRows.forEach(row => {
            const cells = row.split('|').map(c => c.trim()).filter(Boolean);
            html += '<tr>';
            cells.forEach(c => { html += `<td>${inlineFormat(c)}</td>`; });
            html += '</tr>';
        });
        html += '</tbody></table></div>';
        tableRows = [];
        inTable = false;
    }

    for (const line of lines) {
        const trimmed = line.trim();

        // Chart placeholder
        const chartMatch = trimmed.match(/<!--CHART:(chart-\d+)-->/);
        if (chartMatch) {
            if (inTable) flushTable();
            html += `<div class="chart-container"><canvas id="${chartMatch[1]}" style="max-height:300px"></canvas></div>`;
            continue;
        }

        if (trimmed.startsWith('|') && trimmed.endsWith('|')) {
            inTable = true;
            tableRows.push(trimmed);
            continue;
        } else if (inTable) {
            flushTable();
        }

        if (!trimmed) { html += '<div class="md-spacer"></div>'; continue; }
        if (trimmed.startsWith('#### ')) { html += `<h4 class="md-h4">${inlineFormat(trimmed.slice(5))}</h4>`; continue; }
        if (trimmed.startsWith('### ')) { html += `<h3 class="md-h3">${inlineFormat(trimmed.slice(4))}</h3>`; continue; }
        if (trimmed.startsWith('## ')) { html += `<h2 class="md-h2">${inlineFormat(trimmed.slice(3))}</h2>`; continue; }
        if (trimmed === '---' || trimmed === '***') { html += '<hr class="md-hr">'; continue; }
        if (trimmed.startsWith('> ')) { html += `<blockquote class="md-quote">${inlineFormat(trimmed.slice(2))}</blockquote>`; continue; }
        if (trimmed.startsWith('- ') || trimmed.startsWith('* ')) {
            html += `<div class="md-li">${inlineFormat(trimmed.slice(2))}</div>`;
            continue;
        }
        const numMatch = trimmed.match(/^(\d+)\.\s+(.*)$/);
        if (numMatch) {
            html += `<div class="md-li"><span class="md-num">${numMatch[1]}.</span> ${inlineFormat(numMatch[2])}</div>`;
            continue;
        }
        html += `<p>${inlineFormat(trimmed)}</p>`;
    }
    if (inTable) flushTable();

    // Schedule chart rendering after DOM update
    if (chartPlaceholders.length > 0) {
        setTimeout(() => {
            for (const { id, json } of chartPlaceholders) {
                renderChart(id, json);
            }
        }, 50);
    }

    return html;
}

/**
 * Re-render all charts for an agent after restoring saved thread HTML.
 * Chart.js instances are destroyed when innerHTML is replaced — this rebuilds them.
 */
function reRenderCharts(agentId) {
    const configs = agentChartData[agentId];
    if (!configs) return;

    setTimeout(() => {
        for (const [canvasId, config] of Object.entries(configs)) {
            const canvas = document.getElementById(canvasId);
            if (!canvas || typeof Chart === 'undefined') continue;

            renderChartFromConfig(canvas, config);
        }
    }, 50);
}

/**
 * Render a Chart.js chart from a parsed config object onto a canvas.
 * Update-aware: if a Chart already exists on the canvas, mutate its data
 * and call .update() so it animates in place. Only creates a new instance
 * on first render. This is what makes AJAX-style tile updates non-flickery.
 */
function renderChartFromConfig(canvas, config) {
    const chartType = config.type || 'bar';
    const datasets = (config.datasets || []).map(ds => ({
        label: ds.label || '',
        data: ds.data || [],
        backgroundColor: ds.backgroundColor || '#4f8ff7',
        borderColor: ds.borderColor || ds.backgroundColor || '#4f8ff7',
        borderWidth: ds.borderWidth || (chartType === 'line' ? 2 : 0),
        fill: ds.fill !== undefined ? ds.fill : (chartType === 'line' ? false : undefined),
        tension: ds.tension || 0.3,
        borderRadius: ds.borderRadius || 0,
        pointRadius: ds.pointRadius || 3,
        pointBackgroundColor: ds.pointBackgroundColor || ds.borderColor || '#4f8ff7',
    }));

    const existing = (typeof Chart !== 'undefined' && Chart.getChart) ? Chart.getChart(canvas) : null;
    if (existing && existing.config?.type === chartType) {
        // In-place update — no new instance, no animation flash.
        existing.data.labels   = config.labels || [];
        existing.data.datasets = datasets;
        if (existing.options?.plugins?.title) {
            existing.options.plugins.title.text    = config.title || '';
            existing.options.plugins.title.display = !!config.title;
        }
        existing.update('none');
        return;
    }
    if (existing) existing.destroy();

    new Chart(canvas.getContext('2d'), {
        type: chartType,
        data: {
            labels: config.labels || [],
            datasets,
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                title: {
                    display: !!config.title,
                    text: config.title || '',
                    color: 'rgba(255,255,255,0.8)',
                    font: { size: 14, family: 'Nunito', weight: '600' },
                },
                legend: {
                    display: (config.datasets || []).length > 1 || ['pie', 'doughnut', 'polarArea'].includes(chartType),
                    labels: { color: 'rgba(255,255,255,0.6)', font: { family: 'Nunito' } },
                },
            },
            scales: ['pie', 'doughnut', 'polarArea', 'radar'].includes(chartType) ? {} : {
                x: {
                    ticks: { color: 'rgba(255,255,255,0.5)', font: { family: 'Nunito' } },
                    grid: { color: 'rgba(255,255,255,0.06)' },
                },
                y: {
                    ticks: { color: 'rgba(255,255,255,0.5)', font: { family: 'Nunito' }, ...(config.yOptions?.ticks || {}) },
                    grid: { color: 'rgba(255,255,255,0.06)' },
                    beginAtZero: true,
                    ...(config.yOptions ? { suggestedMin: config.yOptions.suggestedMin, suggestedMax: config.yOptions.suggestedMax } : {}),
                },
            },
        },
    });
}

/**
 * Render a Chart.js chart from JSON config into a canvas element.
 */
function renderChart(canvasId, jsonStr) {
    const canvas = document.getElementById(canvasId);
    if (!canvas || typeof Chart === 'undefined') return;

    try {
        const config = JSON.parse(jsonStr);

        // Save config for re-rendering when switching back to this agent
        if (!agentChartData[currentAgent]) agentChartData[currentAgent] = {};
        agentChartData[currentAgent][canvasId] = config;
        const chartType = config.type || 'bar';

        new Chart(canvas.getContext('2d'), {
            type: chartType,
            data: {
                labels: config.labels || [],
                datasets: (config.datasets || []).map(ds => ({
                    label: ds.label || '',
                    data: ds.data || [],
                    backgroundColor: ds.backgroundColor || '#4f8ff7',
                    borderColor: ds.borderColor || ds.backgroundColor || '#4f8ff7',
                    borderWidth: ds.borderWidth || (chartType === 'line' ? 2 : 0),
                    fill: ds.fill !== undefined ? ds.fill : (chartType === 'line' ? false : undefined),
                    tension: ds.tension || 0.3,
                })),
            },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                plugins: {
                    title: {
                        display: !!config.title,
                        text: config.title || '',
                        color: 'rgba(255,255,255,0.8)',
                        font: { size: 14, family: 'Nunito', weight: '600' },
                    },
                    legend: {
                        display: (config.datasets || []).length > 1 || ['pie', 'doughnut', 'polarArea'].includes(chartType),
                        labels: { color: 'rgba(255,255,255,0.6)', font: { family: 'Nunito' } },
                    },
                },
                scales: ['pie', 'doughnut', 'polarArea', 'radar'].includes(chartType) ? {} : {
                    x: {
                        ticks: { color: 'rgba(255,255,255,0.5)', font: { family: 'Nunito' } },
                        grid: { color: 'rgba(255,255,255,0.06)' },
                    },
                    y: {
                        ticks: { color: 'rgba(255,255,255,0.5)', font: { family: 'Nunito' } },
                        grid: { color: 'rgba(255,255,255,0.06)' },
                        beginAtZero: true,
                    },
                },
            },
        });
    } catch (err) {
        console.error(`[chart] Failed to render ${canvasId}:`, err);
        canvas.parentElement.innerHTML = `<p style="color:#ff6b6b;font-size:0.85rem">Chart render error</p>`;
    }
}

function inlineFormat(text) {
    return text
        .replace(/\*\*(.+?)\*\*/g, '<strong>$1</strong>')
        .replace(/`(.+?)`/g, '<code>$1</code>');
}

async function sendMessage(e) {
    e.preventDefault();
    const input = document.getElementById('chat-input');
    const msg = input.value.trim();
    if (!msg) return;

    input.value = '';
    agentUserEngaged[currentAgent] = true;
    appendMessage('user', msg);
    appendTyping();

    const sendBtn = document.getElementById('chat-send');
    sendBtn.disabled = true;

    try {
        const agent = AGENTS[currentAgent];
        let data;

        if (agent.useEmailApi) {
            // Email agent uses its own endpoint with rolling history (no
            // streaming yet — separate worker pipeline).
            emailConversationHistory.push({ role: 'user', content: msg });
            const resp = await fetch('/api/email/chat', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    message: msg,
                    history: emailConversationHistory.slice(-10),
                }),
            });
            data = await resp.json();
            if (resp.ok) {
                emailConversationHistory.push({ role: 'assistant', content: data.response });
                updateEmailBadge(data.urgentCount);
            }
            removeTyping();
            if (data.response) {
                appendMessage('agent', data.response);
            } else {
                appendMessage('agent', `Error: ${data.detail || 'Something went wrong.'}`);
            }
        } else {
            // Streaming path. The agent message bubble is created on the
            // first text_delta so the typing indicator stays visible until
            // we have something to render.
            const agentMeta = AGENTS[currentAgent];
            let bubble = null;
            const startedAgent = currentAgent;

            // Lazily create the bubble on the FIRST signal — thinking,
            // tool-call, or text — whichever arrives first. That way the
            // user sees the chain-of-thought (thoughts + tool pills)
            // before the answer text starts streaming, instead of dead
            // silence under the typing indicator.
            const ensureBubble = () => {
                if (!bubble) {
                    removeTyping();
                    bubble = createStreamingBubble(agentMeta);
                }
                return bubble;
            };

            await streamChat(
                {
                    message:         msg,
                    agent:           currentAgent,
                    conversation_id: conversations[currentAgent] || null,
                    user:            userName,
                },
                {
                    onMeta: (e) => {
                        conversations[currentAgent] = e.conversation_id;
                        // Create the bubble on meta — that's the first SSE
                        // byte and arrives before any Neo4j writes block
                        // the response. Without this the user stares at
                        // typing dots while ensureConversation /
                        // loadHistoryWindow run on a contended Neo4j.
                        const b = ensureBubble();
                        if (b) markStreamConnected(b, { model: e.model || 'connecting…' });
                    },
                    onTurnStart: (e) => {
                        // Anthropic stream opened — refine the status pill
                        // with the real model id (might match the meta hint).
                        const b = ensureBubble();
                        markStreamConnected(b, e);
                    },
                    onThinking: (delta) => {
                        streamThinkingDelta(ensureBubble(), delta);
                    },
                    onToolPlanning: (e) => {
                        // Pill appears the moment the model decides to call a
                        // tool — *before* it finishes streaming the tool's
                        // JSON args. Critical UX on Haiku where there are no
                        // thinking deltas to fill the silence.
                        planToolPill(ensureBubble(), e);
                    },
                    onToolStart: (e) => {
                        startToolPill(ensureBubble(), e);
                    },
                    onToolEnd: (e) => {
                        if (bubble) endToolPill(bubble, e);
                    },
                    onText: (_delta, accumulated) => {
                        ensureBubble();
                        // Once prose starts the user no longer needs the
                        // thoughts panel expanded — collapse it to a chip
                        // they can re-open. Tool trail stays inline.
                        finalizeThinking(bubble);
                        renderStreamingBubble(bubble, accumulated);
                    },
                    onCorrection: () => {
                        // Server retracted the false-start text; clear the bubble
                        // so the corrected re-answer streams in clean.
                        if (bubble) renderStreamingBubble(bubble, '');
                    },
                    onDone: (finalText) => {
                        if (!bubble) {
                            removeTyping();
                            appendMessage('agent', finalText || '(no response)');
                        } else {
                            // Final markdown re-render + chart materialization.
                            renderStreamingBubble(bubble, finalText);
                            setTimeout(() => reRenderCharts(startedAgent), 80);
                        }
                    },
                    onError: (err) => {
                        if (!bubble) { removeTyping(); appendMessage('agent', `Error: ${err.message}`); }
                        else renderStreamingBubble(bubble, `Error: ${err.message}`);
                    },
                },
            );
        }
    } catch (err) {
        removeTyping();
        appendMessage('agent', 'Could not reach the server. Please try again.');
    } finally {
        sendBtn.disabled = false;
        input.focus();
    }
}

// ─── Streaming bubble helpers ───────────────────────────────────────────────
// createStreamingBubble inserts an empty agent message and returns the
// .msg-body element so subsequent renders can replace its inner HTML
// without disturbing other DOM. renderStreamingBubble re-runs markdown
// on the accumulated text — same pipeline as the non-streaming path,
// just called repeatedly.

function createStreamingBubble(agent) {
    const thread = document.getElementById('chat-thread');
    const wrapper = document.createElement('div');
    wrapper.className = 'msg msg-agent';
    // Three stacked sections inside the body:
    //   .msg-thoughts — collapsible "Thinking…" panel for adaptive-thinking deltas
    //   .msg-tool-trail — inline pills, one per tool call, showing live status
    //   .msg-stream-content — the actual assistant prose (markdown-rendered)
    // All three populate live as SSE events arrive; .msg-tool-trail and
    // .msg-thoughts stay visible after the answer lands so the user has a
    // record of how the agent worked.
    wrapper.innerHTML = `
        <div class="msg-avatar">${agent.icon}</div>
        <div class="msg-body msg-body-md">
            <span class="msg-sender">${agent.name} Agent</span>
            <details class="msg-thoughts" hidden>
                <summary>💭 <span class="msg-thoughts-label">Thinking…</span></summary>
                <div class="msg-thoughts-body"></div>
            </details>
            <div class="msg-tool-trail"></div>
            <div class="msg-stream-content"></div>
        </div>`;
    thread.appendChild(wrapper);
    thread.scrollTop = thread.scrollHeight;
    const stream = wrapper.querySelector('.msg-stream-content');
    // Stash sibling refs on the stream element so handlers can find them
    // without needing a separate parent reference.
    stream._toolTrail   = wrapper.querySelector('.msg-tool-trail');
    stream._thoughts    = wrapper.querySelector('.msg-thoughts');
    stream._thoughtsBody = wrapper.querySelector('.msg-thoughts-body');
    stream._thoughtsLabel = wrapper.querySelector('.msg-thoughts-label');
    stream._toolPills   = new Map();   // tool-call-instance → pill element
    return stream;
}

function renderStreamingBubble(el, text) {
    el.innerHTML = formatMarkdown(text);
    const thread = document.getElementById('chat-thread');
    thread.scrollTop = thread.scrollHeight;
}

// ─── Conversation restore ───────────────────────────────────────────────────
//
// When the user switches to an agent we fetch their most recent conversation
// for that agent from Neo4j and rebuild the thread DOM — text bubbles +
// collapsed thoughts + collapsed tool pills — so a click-off / click-on
// round-trip never loses context. The conversation_id is pinned so any
// follow-up message continues the same thread instead of starting fresh.
//
// Returns true if a conversation was restored, false if there was nothing
// to restore. The caller can use that to decide whether to fire autoBrief.

async function restoreConversation(agentId) {
    if (currentAgent !== agentId) return false;
    let data;
    try {
        const resp = await fetch(`/api/conversations/${encodeURIComponent(agentId)}/latest`);
        if (!resp.ok) return false;
        data = await resp.json();
    } catch {
        return false;
    }
    if (!data?.conversation || !Array.isArray(data.turns) || data.turns.length === 0) return false;
    if (currentAgent !== agentId) return false; // user switched away during fetch

    conversations[agentId] = data.conversation.id;

    const thread = document.getElementById('chat-thread');
    if (!thread) return false;

    const agent = AGENTS[agentId];

    // If the dashboard already painted cards at the top of the thread, mark
    // the boundary so restored chat below feels intentional, not piled on.
    const hasContent = thread.innerHTML.trim().length > 0;
    if (hasContent) {
        const sep = document.createElement('div');
        sep.className = 'conversation-restore-sep';
        const when = formatRestoreTime(data.conversation.lastTurnAt);
        sep.innerHTML = `<span>— continued from ${escapeHtml(when)} —</span>`;
        thread.appendChild(sep);
    }

    for (const turn of data.turns) {
        if (turn.role === 'user') {
            appendMessage('user', turn.text);
        } else {
            appendRestoredAgentTurn(agent, turn);
        }
    }
    thread.scrollTop = thread.scrollHeight;
    // Cache the painted thread so a subsequent switch-back is instant
    // (and we don't re-fetch the conversation from Neo4j on every tab flip).
    agentThreads[agentId] = thread.innerHTML;
    return true;
}

// Render one persisted assistant turn — text + collapsed thoughts + done
// tool pills. Mirrors the live createStreamingBubble shape so the restored
// view is visually identical to the just-streamed one.
function appendRestoredAgentTurn(agent, turn) {
    const thread = document.getElementById('chat-thread');
    if (!thread) return;
    const wrapper = document.createElement('div');
    wrapper.className = 'msg msg-agent msg-restored';

    let thoughtsHtml = '';
    if (turn.thinking && turn.thinking.trim().length > 0) {
        thoughtsHtml = `
            <details class="msg-thoughts">
                <summary>💭 <span class="msg-thoughts-label">Thoughts</span></summary>
                <div class="msg-thoughts-body">${escapeHtml(turn.thinking)}</div>
            </details>`;
    }

    let toolPillsHtml = '';
    if (Array.isArray(turn.toolCalls) && turn.toolCalls.length > 0) {
        const pills = turn.toolCalls.map(tc => {
            const isError = !!tc.error;
            const cls    = isError ? 'tool-pill-error' : 'tool-pill-done';
            const icon   = isError ? '✗' : '✓';
            const stats  = [];
            const rows   = pillRowCount(tc.result);
            if (rows != null)            stats.push(`${rows} rows`);
            if (tc.durationMs != null)   stats.push(`${tc.durationMs} ms`);
            const argsPrev = formatToolInputPreview(tc.input);
            return `<div class="tool-pill ${cls}">
                        <span class="tool-pill-spinner">${icon}</span>
                        <span class="tool-pill-name">${escapeHtml(tc.name)}</span>
                        ${argsPrev ? `<span class="tool-pill-args">· ${escapeHtml(argsPrev)}</span>` : ''}
                        ${stats.length ? `<span class="tool-pill-stat"> · ${escapeHtml(stats.join(' · '))}</span>` : ''}
                        ${isError ? `<span class="tool-pill-stat tool-pill-error-text"> · ${escapeHtml(String(tc.error).slice(0, 80))}</span>` : ''}
                    </div>`;
        }).join('');
        toolPillsHtml = `<div class="msg-tool-trail">${pills}</div>`;
    }

    wrapper.innerHTML = `
        <div class="msg-avatar">${agent?.icon || '🤖'}</div>
        <div class="msg-body msg-body-md">
            <span class="msg-sender">${agent?.name || 'Agent'} Agent</span>
            ${thoughtsHtml}
            ${toolPillsHtml}
            <div class="msg-stream-content">${formatMarkdown(turn.text || '')}</div>
        </div>`;
    thread.appendChild(wrapper);
}

// Best-effort row count from a persisted tool result — same heuristic the
// live tool_end pill uses, applied to the cached result blob.
function pillRowCount(result) {
    if (!result) return null;
    if (Array.isArray(result))                       return result.length;
    if (Array.isArray(result?.results))              return result.results.length;
    if (Array.isArray(result?.records))              return result.records.length;
    if (Array.isArray(result?.summary))              return result.summary.length;
    if (Array.isArray(result?.ranking))              return result.ranking.length;
    if (Array.isArray(result?.items))                return result.items.length;
    if (Array.isArray(result?.trend))                return result.trend.length;
    if (typeof result?.count === 'number')           return result.count;
    return null;
}

function formatRestoreTime(iso) {
    if (!iso) return 'earlier';
    const d = new Date(iso);
    if (isNaN(d.getTime())) return 'earlier';
    const diffMs = Date.now() - d.getTime();
    const mins   = Math.round(diffMs / 60000);
    if (mins < 2)         return 'just now';
    if (mins < 60)        return `${mins} minutes ago`;
    const hrs = Math.round(mins / 60);
    if (hrs < 24)         return `${hrs} hour${hrs === 1 ? '' : 's'} ago`;
    const days = Math.round(hrs / 24);
    if (days < 7)         return `${days} day${days === 1 ? '' : 's'} ago`;
    return d.toLocaleDateString('en-US', { month: 'short', day: 'numeric' });
}

// ─── Chain-of-thought UI helpers ────────────────────────────────────────────
// Called from the streamChat handlers as events arrive. Designed to be
// agent-agnostic — every chat agent's bubble gets the same treatment.

// Fires once when the SSE stream's first turn_start event arrives. Puts
// a tiny status line at the top of the bubble ("● live · sonnet-4-6")
// so the user knows the request is connected even before the model
// starts emitting reasoning. Replaces the typing dots immediately.
function markStreamConnected(streamEl, event) {
    if (!streamEl) return;
    const wrapper = streamEl.parentElement;
    if (!wrapper) return;
    let status = wrapper.querySelector('.msg-stream-status');
    if (!status) {
        status = document.createElement('div');
        status.className = 'msg-stream-status';
        wrapper.insertBefore(status, wrapper.querySelector('.msg-thoughts'));
    }
    const modelShort = (event.model || '').replace('claude-', '').replace(/-(\d+)-(\d+)$/, ' $1.$2');
    status.innerHTML = `<span class="msg-stream-dot">●</span> live · ${escapeHtml(modelShort || 'agent')}`;
}

function streamThinkingDelta(streamEl, delta) {
    if (!streamEl?._thoughts) return;
    const t = streamEl._thoughts;
    if (t.hidden) {
        t.hidden = false;
        t.open   = true;            // start expanded; user can collapse
    }
    streamEl._thoughtsBody.textContent += delta;
    const thread = document.getElementById('chat-thread');
    thread.scrollTop = thread.scrollHeight;
}

function finalizeThinking(streamEl) {
    if (!streamEl?._thoughts || streamEl._thoughts.hidden) return;
    streamEl._thoughts.open = false; // collapse once the answer starts arriving
    if (streamEl._thoughtsLabel) streamEl._thoughtsLabel.textContent = 'Thoughts';
}

// ─── Tool-pill state machine ─────────────────────────────────────────────────
// Pills go through three phases driven by SSE events:
//
//   tool_planning  →  pill appears the moment the model decides to call X,
//                     spinner + "preparing X". Fires within ~200ms of
//                     stream open — the fix for "blinking bubble silence"
//                     on Haiku (no thinking deltas to fill the gap while
//                     the model assembles tool JSON).
//   tool_start     →  full input arrived, execution started. Pill flips to
//                     "running X" and surfaces the args preview.
//   tool_end       →  execution complete. Pill flips to ✓ done / ✗ error
//                     with row count + duration.
//
// Pills are keyed by `(name, index)` so concurrent same-name calls (the
// agent runs tool batches in Promise.all) each get their own pill.

function pillKey(event) {
    const idx = typeof event?.index === 'number' ? event.index : '?';
    return `${event.name}#${idx}`;
}

function planToolPill(streamEl, event) {
    if (!streamEl?._toolTrail) return;
    const pill = document.createElement('div');
    pill.className = 'tool-pill tool-pill-planning';
    pill.innerHTML = `
        <span class="tool-pill-spinner">⟳</span>
        <span class="tool-pill-name">${escapeHtml(event.name)}</span>
        <span class="tool-pill-args">· preparing…</span>
    `;
    streamEl._toolTrail.appendChild(pill);
    streamEl._toolPills.set(pillKey(event), pill);
}

function startToolPill(streamEl, event) {
    if (!streamEl?._toolTrail) return;
    // Reuse the planning pill if it exists — we want one pill per call,
    // not two. If no planning event arrived (older server, fallback path),
    // create the pill fresh.
    const key = pillKey(event);
    let pill = streamEl._toolPills.get(key);
    if (!pill) {
        pill = document.createElement('div');
        pill.className = 'tool-pill';
        streamEl._toolTrail.appendChild(pill);
        streamEl._toolPills.set(key, pill);
    }
    pill.classList.remove('tool-pill-planning');
    pill.classList.add('tool-pill-running');
    const argsPreview = formatToolInputPreview(event.input);
    pill.innerHTML = `
        <span class="tool-pill-spinner">⟳</span>
        <span class="tool-pill-name">${escapeHtml(event.name)}</span>
        ${argsPreview ? `<span class="tool-pill-args">· ${escapeHtml(argsPreview)}</span>` : ''}
    `;
    streamEl._lastPillByName = streamEl._lastPillByName || {};
    streamEl._lastPillByName[event.name] = pill;
}

function endToolPill(streamEl, event) {
    if (!streamEl?._toolTrail) return;
    // Prefer the indexed pill (matches the planning + start pair); fall
    // back to last-by-name if the index didn't round-trip for some reason.
    const pill = streamEl._toolPills.get(pillKey(event)) || streamEl._lastPillByName?.[event.name];
    if (!pill) return;
    pill.classList.remove('tool-pill-running');
    pill.classList.add(event.error ? 'tool-pill-error' : 'tool-pill-done');
    const spinner = pill.querySelector('.tool-pill-spinner');
    if (spinner) spinner.textContent = event.error ? '✗' : '✓';
    if (!event.error) {
        const stat = document.createElement('span');
        stat.className = 'tool-pill-stat';
        const parts = [];
        if (event.rowCount   != null) parts.push(`${event.rowCount} rows`);
        if (event.durationMs != null) parts.push(`${event.durationMs} ms`);
        if (parts.length) {
            stat.textContent = ` · ${parts.join(' · ')}`;
            pill.appendChild(stat);
        }
    } else {
        const err = document.createElement('span');
        err.className = 'tool-pill-stat tool-pill-error-text';
        err.textContent = ` · ${event.error.slice(0, 60)}`;
        pill.appendChild(err);
    }
}

// Compact 1-line summary of the tool input. For RAG calls this is "search
// 'over short' · 2026-05-01..2026-05-08 · Quail Roost · top 200" etc.
function formatToolInputPreview(input) {
    if (!input || typeof input !== 'object') return '';
    const parts = [];
    if (input.query)    parts.push(`"${String(input.query).slice(0, 38)}"`);
    if (input.location) parts.push(input.location);
    if (input.dateFrom && input.dateTo) parts.push(`${input.dateFrom}..${input.dateTo}`);
    else if (input.dateFrom)            parts.push(`from ${input.dateFrom}`);
    else if (input.startDate && input.endDate) parts.push(`${input.startDate}..${input.endDate}`);
    if (input.topK)     parts.push(`top ${input.topK}`);
    if (input.days)     parts.push(`${input.days}d`);
    if (input.limit && !input.topK) parts.push(`limit ${input.limit}`);
    return parts.join(' · ');
}

function triggerSync() {
    const badge = document.getElementById('sync-badge');
    badge.className = 'sync-badge sync-syncing';
    badge.textContent = 'syncing';
    // Simulate sync completion
    setTimeout(() => {
        badge.className = 'sync-badge sync-complete';
        badge.textContent = 'ready';
    }, 2000);
}

function updateEmailBadge(urgentCount) {
    const badge = document.getElementById('email-badge');
    if (!badge) return;
    if (urgentCount > 0) {
        badge.textContent = urgentCount;
        badge.style.display = 'inline-flex';
    } else {
        badge.style.display = 'none';
    }
}

// ─── Email modal ──────────────────────────────────────────────────────────────

let _currentEmail = null; // email context for the open modal
let _modalOpenedAt = 0;   // epoch ms — used to gate dismiss-on-close (quick peeks shouldn't auto-triage)
const DISMISS_ON_CLOSE_THRESHOLD_MS = 4000;
const _emailStore = {};   // id → email data, avoids encoding issues in onclick attrs
let _emailStoreCounter = 0;

function emailRow(e, num, actionNeeded) {
    // Store email data by ID — passing JSON through onclick attrs breaks on special chars
    const id = ++_emailStoreCounter;
    _emailStore[id] = {
        uid: e.uid, accountId: e.accountId, subject: e.subject,
        from: e.from, fromName: e.fromName, summary: e.summary,
        actionNeeded: e.actionNeeded, suggestedReply: e.suggestedReply,
    };
    const action = actionNeeded && actionNeeded !== 'None'
        ? `<br><strong>Action:</strong> ${actionNeeded}` : '';
    return `<div class="md-li email-row-clickable" data-email-uid="${e.uid}" onclick="openEmailById(${id})">
        <strong>${num}. ${e.subject}</strong>
        <br><span style="opacity:0.6">From: ${e.fromName || e.from} &nbsp;|&nbsp; ${e.accountLabel}</span>
        <br>${e.summary || ''}${action}
        <br><span style="opacity:0.4;font-size:0.78rem">&#9993; Click to open &amp; reply</span>
    </div>`;
}

/** Remove a single email row from the rendered list without re-fetching the
 *  whole inbox (which would re-pull from Gmail/Outlook + re-run LLM triage —
 *  way too expensive to do on every send). Backend has already marked the
 *  email replied in Mongo + busted the inbox cache, so the next natural
 *  refresh (page reload, tile switch, manual sync) won't bring it back. */
function removeEmailRowByUid(uid) {
    const rows = document.querySelectorAll(`[data-email-uid="${CSS.escape(uid)}"]`);
    rows.forEach(row => {
        row.style.transition = 'opacity 250ms ease-out, max-height 250ms ease-out, margin 250ms, padding 250ms';
        row.style.opacity = '0';
        row.style.maxHeight = '0';
        row.style.marginTop = '0';
        row.style.marginBottom = '0';
        row.style.paddingTop = '0';
        row.style.paddingBottom = '0';
        row.style.overflow = 'hidden';
        setTimeout(() => row.remove(), 280);
    });
    // Drop the in-memory entry so memory doesn't accumulate stale rows.
    for (const id of Object.keys(_emailStore)) {
        if (_emailStore[id]?.uid === uid) delete _emailStore[id];
    }
    // After the row animates out, if the visible inbox is empty (and we still
    // have unhandled emails queued server-side), re-render the briefing so
    // backfilled rows from the over-fetch land in the UI without a manual
    // page reload.
    setTimeout(() => maybeRefreshInboxIfEmpty(), 320);
}

let _refreshingInbox = false;
async function maybeRefreshInboxIfEmpty() {
    if (currentAgent !== 'email') return;
    const thread = document.getElementById('chat-thread');
    if (!thread) return;
    const remaining = thread.querySelectorAll('[data-email-uid]').length;
    if (remaining > 0) return;
    if (_refreshingInbox) return;
    _refreshingInbox = true;
    try {
        agentBriefed['email'] = false;
        agentRendering['email'] = false;
        await renderCEOBriefing();
    } finally {
        _refreshingInbox = false;
    }
}

function openEmailById(id) {
    const email = _emailStore[id];
    if (email) openEmailModal(email);
}

function openEmailModal(emailData) {
    _currentEmail = emailData;
    _modalOpenedAt = Date.now();

    document.getElementById('modal-subject').textContent = emailData.subject || '(no subject)';
    document.getElementById('modal-from').textContent = `From: ${emailData.fromName || emailData.from} <${emailData.from}>`;
    document.getElementById('modal-date').textContent = '';
    document.getElementById('modal-body').textContent = 'Loading…';
    document.getElementById('reply-textarea').value = emailData.suggestedReply || '';
    document.getElementById('send-status').textContent = '';
    document.getElementById('send-status').className = 'email-send-status';

    // Defensive: prior modal session may have left buttons disabled (e.g. send
    // succeeded → modal auto-closed before re-enabling). Reset on every open.
    const sendBtnEl = document.getElementById('send-btn');
    if (sendBtnEl) sendBtnEl.disabled = false;
    const draftBtnEl = document.getElementById('draft-btn');
    if (draftBtnEl) { draftBtnEl.disabled = false; draftBtnEl.textContent = '✨ Draft with AI'; }

    document.getElementById('email-modal-overlay').classList.add('open');

    // Fetch full body in background
    fetch(`/api/email/message/${emailData.accountId}/${emailData.uid}`)
        .then(r => r.json())
        .then(msg => {
            _currentEmail = { ..._currentEmail, ...msg };
            renderEmailBody(msg);
            document.getElementById('modal-from').textContent =
                `From: ${msg.fromName || msg.from} <${msg.from}>  →  To: ${msg.to}`;
            if (msg.receivedAt) {
                document.getElementById('modal-date').textContent =
                    new Date(msg.receivedAt).toLocaleString();
            }
        })
        .catch(() => {
            document.getElementById('modal-body').textContent =
                emailData.summary || '(Could not load full body)';
        });
}

// Render the email body. If the source had an HTML part, drop it into a
// sandboxed iframe so the original formatting + images survive without giving
// the sender's <script> any access to our dashboard's DOM. Falls back to a
// monospace plain-text block when only text is available.
function renderEmailBody(msg) {
    const container = document.getElementById('modal-body');
    container.innerHTML = '';

    if (msg.bodyHtml && msg.bodyHtml.trim()) {
        const iframe = document.createElement('iframe');
        // allow-same-origin lets us read scrollHeight to size the frame after
        // load. allow-popups + escape-sandbox keep links clickable in a new tab
        // (without those, target=_blank from inside the frame is silently dropped).
        // Critically: NO allow-scripts → sender's JS can't run.
        iframe.setAttribute('sandbox', 'allow-same-origin allow-popups allow-popups-to-escape-sandbox');
        iframe.style.width = '100%';
        iframe.style.border = '0';
        iframe.style.background = '#fff';
        iframe.style.minHeight = '200px';

        // Wrap the email HTML in a minimal document. <base target="_blank"> means
        // any link click opens in a new tab instead of replacing the iframe (which
        // would otherwise nuke the modal and look broken).
        iframe.srcdoc = `<!DOCTYPE html><html><head>
<base target="_blank">
<meta charset="utf-8">
<style>
  html, body { margin: 0; padding: 0; }
  body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", system-ui, sans-serif; color: #1f1f1f; background: #fff; line-height: 1.5; padding: 14px 16px; word-wrap: break-word; overflow-wrap: break-word; }
  img { max-width: 100%; height: auto; }
  a { color: #1a73e8; }
  table { max-width: 100% !important; }
  pre, code { white-space: pre-wrap; }
  blockquote { border-left: 3px solid rgba(0,0,0,0.15); margin: 8px 0; padding: 4px 12px; color: #555; }
</style>
</head><body>${msg.bodyHtml}</body></html>`;

        iframe.onload = () => {
            try {
                const doc = iframe.contentDocument;
                if (doc?.documentElement) {
                    iframe.style.height = (doc.documentElement.scrollHeight + 24) + 'px';
                }
            } catch (e) { /* same-origin lost — leave the min-height */ }
        };

        container.appendChild(iframe);
    } else {
        const pre = document.createElement('pre');
        pre.style.whiteSpace = 'pre-wrap';
        pre.style.wordWrap = 'break-word';
        pre.style.fontFamily = 'inherit';
        pre.style.margin = '0';
        pre.textContent = msg.body || '(no body)';
        container.appendChild(pre);
    }
}

function closeEmailModal() {
    document.getElementById('email-modal-overlay').classList.remove('open');
    // Closing the dialog without sending counts as triaged — the user has
    // looked at the email and chosen not to act, so it disappears from the
    // dashboard view. Source mailbox in Gmail/Outlook is untouched (only the
    // dashboard's dismissedAt flag is set). The post-send path nulls
    // _currentEmail before calling close so it never double-fires.
    // Recovery for accidental dismisses: POST /api/admin/undismiss-recent.
    const dismissed = _currentEmail;
    _currentEmail = null;
    _modalOpenedAt = 0;
    if (dismissed && dismissed.uid) {
        removeEmailRowByUid(dismissed.uid);
        fetch('/api/email/dismiss', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ accountId: dismissed.accountId, uid: dismissed.uid }),
        }).catch(err => console.warn('[closeEmailModal] dismiss persist failed:', err));
    }
}

async function draftReply() {
    if (!_currentEmail) return;
    const btn = document.getElementById('draft-btn');
    btn.disabled = true;
    btn.textContent = 'Drafting…';

    try {
        const resp = await fetch('/api/email/draft-reply', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                subject: _currentEmail.subject,
                from: _currentEmail.from,
                fromName: _currentEmail.fromName,
                body: document.getElementById('modal-body').textContent,
                summary: _currentEmail.summary,
                actionNeeded: _currentEmail.actionNeeded,
            }),
        });
        const data = await resp.json();
        if (data.draft) {
            document.getElementById('reply-textarea').value = data.draft;
        }
    } catch (err) {
        console.error('[draftReply]', err);
    } finally {
        btn.disabled = false;
        btn.textContent = '✨ Draft with AI';
    }
}

async function sendReply() {
    if (!_currentEmail) return;
    const replyBody = document.getElementById('reply-textarea').value.trim();
    if (!replyBody) return;

    const sendBtn = document.getElementById('send-btn');
    const status = document.getElementById('send-status');
    sendBtn.disabled = true;
    status.textContent = 'Sending…';
    status.className = 'email-send-status';

    let succeeded = false;
    try {
        const resp = await fetch('/api/email/send-reply', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                accountId: _currentEmail.accountId,
                uid: _currentEmail.uid,
                to: _currentEmail.from,
                subject: _currentEmail.subject,
                threadId: _currentEmail.threadId || '',
                messageId: _currentEmail.messageId || '',
                replyBody,
                provider: _currentEmail.provider || 'gmail',
            }),
        });
        const data = await resp.json();

        if (resp.ok && data.ok) {
            succeeded = true;
            status.textContent = 'Sent!';
            status.className = 'email-send-status success';
            const repliedUid = _currentEmail?.uid;
            // Clear _currentEmail BEFORE the deferred close so closeEmailModal's
            // dismiss path doesn't double-fire on an already-replied email.
            _currentEmail = null;
            setTimeout(() => {
                closeEmailModal();
                // Local DOM removal — instant, no network call. Backend has
                // already persisted repliedAt + busted the inbox cache, so a
                // future full refresh won't bring this email back either.
                if (repliedUid) removeEmailRowByUid(repliedUid);
            }, 1500);
        } else if (resp.status === 401 && data.error === 'reauth_required') {
            // Account's OAuth token is dead. Surface clearly so the user can
            // act, instead of bouncing them off a generic "Send failed".
            const addr = data.accountAddress || _currentEmail.accountId;
            status.innerHTML =
                `Cannot send — <strong>${addr}</strong> needs to be reconnected. ` +
                `Open <a href="/auth/setup" style="color:#4da6ff;text-decoration:underline">Email setup</a> to reauthorize.`;
            status.className = 'email-send-status error';
        } else {
            throw new Error(data.detail || `Send failed (HTTP ${resp.status})`);
        }
    } catch (err) {
        status.textContent = `Error: ${err.message}`;
        status.className = 'email-send-status error';
    } finally {
        // Always re-enable on failure; on success the modal auto-closes after 1.5s
        // and openEmailModal() resets the button defensively for the next email.
        if (!succeeded) sendBtn.disabled = false;
    }
}

// Dismiss modal on Escape key
document.addEventListener('keydown', e => {
    if (e.key === 'Escape') closeEmailModal();
});

// ─── Re-auth prompt ───────────────────────────────────────────────────────────

function showReauthPrompt(accounts) {
    // Remove any existing banner
    document.querySelectorAll('.reauth-banner').forEach(b => b.remove());

    const thread = document.getElementById('chat-thread');
    if (!thread) return;

    const banner = document.createElement('div');
    banner.className = 'reauth-banner';

    const names = accounts.map(a => a.label || a.accountId).join(', ');
    const links = accounts.map(a => {
        const url = a.provider === 'outlook' ? '/auth/microsoft' : '/auth/login';
        const label = a.provider === 'outlook' ? 'Reconnect Outlook' : 'Reconnect Gmail';
        return `<a href="${url}" class="reauth-link">${label} (${a.label || a.accountId})</a>`;
    }).join('');

    banner.innerHTML = `
        <span class="reauth-icon">&#9888;</span>
        <span class="reauth-text">Email access expired for <strong>${names}</strong>. Please reconnect to restore inbox access.</span>
        <span class="reauth-actions">${links}</span>
        <button class="reauth-dismiss" onclick="this.parentElement.remove()">&#10005;</button>
    `;

    // Insert before the first message
    thread.insertBefore(banner, thread.firstChild);
}

// Poll inbox stats silently on load to show badge
async function pollEmailBadge() {
    try {
        const resp = await fetch('/api/email/inbox');
        if (resp.ok) {
            const data = await resp.json();
            updateEmailBadge(data.urgentCount || 0);
        }
    } catch { /* silent */ }
}

/**
 * CEO Briefing — auto-renders on load with 3-tier priority system.
 * Fetches inbox summary directly (no LLM call) for instant display,
 * then fires the AI briefing in the background for deeper analysis.
 */
async function renderCEOBriefing() {
    const agentId = 'email';
    const isActive = () => currentAgent === agentId;
    const thread = document.getElementById('chat-thread');
    if (!thread) return;
    if (agentRendering[agentId]) return;  // already in-flight
    agentRendering[agentId] = true;

    if (isActive()) thread.innerHTML = `
        <div class="msg msg-agent">
            <div class="msg-avatar">\u2709</div>
            <div class="msg-body">
                <span class="msg-sender">Email Agent</span>
                <div class="email-progress">
                    <div class="email-progress-label" id="email-progress-label">Connecting\u2026</div>
                    <div class="email-progress-bar"><div class="email-progress-fill" id="email-progress-fill"></div></div>
                    <div class="typing-dots"><span></span><span></span><span></span></div>
                </div>
            </div>
        </div>`;

    const updateProgress = (label, fraction) => {
        if (!isActive()) return;
        const labelEl = document.getElementById('email-progress-label');
        const fillEl = document.getElementById('email-progress-fill');
        if (labelEl && label) labelEl.textContent = label;
        if (fillEl && typeof fraction === 'number') {
            fillEl.style.width = Math.max(2, Math.min(100, fraction * 100)) + '%';
        }
    };

    try {
        // Stream stage events from the SSE endpoint so the user sees what's
        // actually happening (accounts \u2192 tokens \u2192 fetching X \u2192 analyzing X \u2192
        // indexing). Falls back to the non-streaming endpoint if EventSource fails.
        const data = await new Promise((resolve, reject) => {
            let resolved = false;
            let es;
            try {
                es = new EventSource('/api/email/inbox/stream?refresh=true');
            } catch (e) {
                reject(e);
                return;
            }
            es.addEventListener('progress', (ev) => {
                try {
                    const p = JSON.parse(ev.data);
                    updateProgress(p.label, p.fraction);
                } catch {}
            });
            es.addEventListener('complete', (ev) => {
                try {
                    resolved = true;
                    es.close();
                    resolve(JSON.parse(ev.data));
                } catch (e) { reject(e); }
            });
            es.addEventListener('error', () => {
                // EventSource fires a generic 'error' on disconnect with no data.
                if (resolved) return;
                es.close();
                // Fallback: one-shot fetch so the user still gets the inbox if
                // the stream broke (e.g. a proxy ate the connection).
                fetch('/api/email/inbox?refresh=true')
                    .then(r => r.ok ? r.json() : Promise.reject(new Error('Failed to load inbox')))
                    .then(resolve)
                    .catch(reject);
            });
        });

        const high = data.urgent || [];
        const medium = data.high || [];
        const totalUnread = data.totalUnread || 0;
        const urgentCount = data.urgentCount || 0;
        const highCount = data.highCount || 0;
        const normalCount = data.normalCount || 0;

        updateEmailBadge(urgentCount);

        // Show re-auth prompt if any accounts have expired tokens
        if (data.reauthRequired && data.reauthRequired.length > 0) {
            showReauthPrompt(data.reauthRequired);
        }

        // Build the 3-tier briefing
        let html = `<div class="msg msg-agent"><div class="msg-avatar">\u2709</div><div class="msg-body msg-body-md"><span class="msg-sender">Email Agent</span>`;

        // Stats bar
        html += `<div class="md-h2">Dashboard — ${new Date().toLocaleDateString('en-US', { weekday: 'long', month: 'short', day: 'numeric' })}</div>`;
        html += `<p><strong>${totalUnread}</strong> unread &nbsp;|&nbsp; <strong style="color:#ff6b6b">${urgentCount}</strong> urgent &nbsp;|&nbsp; <strong>${highCount}</strong> high &nbsp;|&nbsp; <strong>${normalCount}</strong> normal</p>`;

        // Tier 1: HIGH PRIORITY (urgent)
        html += `<div class="md-h3" style="color:#ff6b6b">HIGH PRIORITY — Action Required Today</div>`;
        if (high.length > 0) {
            high.forEach((e, i) => {
                html += emailRow(e, i + 1, e.actionNeeded);
            });
        } else {
            html += `<p style="opacity:0.5">No urgent items.</p>`;
        }

        // Tier 2: MEDIUM PRIORITY (high)
        html += `<div class="md-h3" style="color:#f0a500">MEDIUM PRIORITY — Needs Attention</div>`;
        if (medium.length > 0) {
            medium.forEach((e, i) => {
                html += emailRow(e, i + 1, null);
            });
        } else {
            html += `<p style="opacity:0.5">Nothing at medium priority.</p>`;
        }

        // Tier 3: LOW PRIORITY — now also rendered as clickable rows so the
        // user can keep triaging once urgent + high are cleared. Capped server
        // side at 30; if there are more, surface that in the heading.
        const normalRows = data.normal || [];
        const moreNormal = Math.max(0, normalCount - normalRows.length);
        html += `<div class="md-h3" style="color:#00b894">LOW PRIORITY — Informational ${moreNormal > 0 ? `<span style="opacity:0.5;font-weight:400;font-size:0.85em">(showing ${normalRows.length} of ${normalCount})</span>` : ''}</div>`;
        if (normalRows.length > 0) {
            normalRows.forEach((e, i) => {
                html += emailRow(e, i + 1, null);
            });
        } else {
            html += `<p style="opacity:0.5">${normalCount === 0 ? 'Nothing in normal queue.' : `${normalCount} normal emails in queue.`}</p>`;
        }

        // Accounts summary
        if (data.byAccount) {
            html += `<div class="md-h3">By Account</div>`;
            for (const [id, acct] of Object.entries(data.byAccount)) {
                const a = acct;
                html += `<div class="md-li">${a.label}: <strong>${a.unread}</strong> unread / ${a.total} total</div>`;
            }
        }

        html += `<hr class="md-hr"><p style="opacity:0.5">Ask me to draft a reply, search for a sender, or dig into any email above.</p>`;
        html += `</div></div>`;

        agentThreads['email'] = html;
        agentBriefed['email'] = true;
        agentRendering['email'] = false;

        if (isActive()) {
            thread.innerHTML = html;
            thread.scrollTop = thread.scrollHeight;
        }

    } catch (err) {
        console.error('[CEO briefing]', err);
        agentRendering['email'] = false;
        if (isActive()) {
            thread.innerHTML = `
                <div class="msg msg-agent">
                    <div class="msg-avatar">\u2709</div>
                    <div class="msg-body">
                        <span class="msg-sender">Email Agent</span>
                        <p>Could not load inbox. Try sending a message.</p>
                    </div>
                </div>`;
        }
    }
}

/**
 * Operations Dashboard — KPI cards, revenue trend, location ranking, email intel, then AI analysis.
 */
// ─── Bakery Sales — AJAX-style tile ──────────────────────────────────────────
// Shell renders once on agent switch; loadOpsData() pulls fresh numbers every
// 15s and per-section painters mutate only their own subtree. Charts use
// Chart.update() in place — see renderChartFromConfig.

let _opsRefreshTimer = null;

function stopOpsRefresh() {
    if (_opsRefreshTimer) { clearInterval(_opsRefreshTimer); _opsRefreshTimer = null; }
}

function renderOpsDashboard() {
    const agentId = 'bakery-sales';
    const thread  = document.getElementById('chat-thread');
    if (!thread) return;

    const today = new Date().toLocaleDateString('en-US', { weekday: 'long', month: 'short', day: 'numeric' });

    const shellHtml = `
        <div class="msg msg-agent" id="ops-tile">
            <div class="msg-avatar">📈</div>
            <div class="msg-body msg-body-md">
                <span class="msg-sender">Sales Agent</span>
                <div class="md-h2">Sales — <span id="ops-today-label">${today}</span></div>

                <div id="ops-kpis" style="display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin:12px 0">
                    ${opsKpiSkeleton('Today Revenue')}${opsKpiSkeleton('7-Day Revenue')}${opsKpiSkeleton('Avg Check (7d)')}
                </div>
                <div id="ops-today-drill" data-open="0" style="max-height:0;opacity:0;overflow:hidden;transition:max-height .3s ease,opacity .3s ease,margin .3s ease"></div>

                <div id="ops-trend-section" style="display:none">
                    <div class="md-h3">7-Day Revenue Trend</div>
                    <div class="chart-container"><canvas id="ops-trend-chart" style="max-height:240px"></canvas></div>
                </div>

                <div id="ops-ranking-section" style="display:none">
                    <div class="md-h3">Location Performance (7-day revenue)</div>
                    <div class="chart-container"><canvas id="ops-ranking-chart" style="max-height:320px"></canvas></div>
                </div>

                <div id="ops-channels-section" style="display:none">
                    <div class="md-h3">Order Channels (7-day)</div>
                    <div id="ops-channels-grid" style="display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-bottom:14px">
                        <div class="chart-container"><canvas id="ops-source-chart" style="max-height:220px"></canvas></div>
                        <div class="chart-container"><canvas id="ops-dining-chart" style="max-height:220px"></canvas></div>
                    </div>
                </div>

                <div id="ops-empty" style="display:none;padding:24px;text-align:center;opacity:0.5;font-size:0.9rem">Loading sales data…</div>
                <div id="ops-footer" style="margin-top:14px;font-size:0.72rem;opacity:0.35;display:flex;justify-content:space-between;gap:10px;flex-wrap:wrap"></div>

                <hr class="md-hr">
                <p style="opacity:0.4;font-size:0.82rem">Ask me anything about sales — locations, dayparts, channels, slow movers.</p>
            </div>
        </div>`;

    thread.innerHTML = shellHtml;
    agentThreads[agentId] = shellHtml;
    agentRendering[agentId] = false;
    agentChartData['bakery-sales'] = {};

    loadOpsData();
    stopOpsRefresh();
    _opsRefreshTimer = setInterval(() => {
        if (currentAgent !== agentId) { stopOpsRefresh(); return; }
        loadOpsData();
    }, 15000);
}

function opsKpiSkeleton(label) {
    return `<div style="background:rgba(255,255,255,0.06);border-radius:10px;padding:14px 16px">
        <div style="font-size:0.7rem;text-transform:uppercase;letter-spacing:.06em;opacity:.5;margin-bottom:4px">${label}</div>
        <div style="font-size:1.35rem;font-weight:700;opacity:0.5">…</div>
        <div style="font-size:0.72rem;opacity:.45;margin-top:3px">&nbsp;</div>
    </div>`;
}

async function loadOpsData() {
    const agentId = 'bakery-sales';
    if (currentAgent !== agentId) return;
    try {
        const resp = await fetch('/api/ops/dashboard');
        if (!resp.ok) throw new Error(`/api/ops/dashboard ${resp.status}`);
        const data = await resp.json();
        const toast = data.toast || {};
        paintOpsKpis(toast);
        paintOpsTrend(toast.trend || []);
        paintOpsRanking(toast.ranking || []);
        paintOpsChannels(toast.sourceBreakdown || [], toast.diningBreakdown || []);
        paintOpsFooter(toast);
        const tile = document.getElementById('ops-tile');
        if (tile) agentThreads[agentId] = tile.outerHTML;
    } catch (err) {
        console.error('[ops] load failed:', err);
        const empty = document.getElementById('ops-empty');
        if (empty) {
            empty.style.display = 'block';
            empty.textContent = `Could not load sales data: ${err.message || err}`;
        }
    }
}

function _opsFmt(v) {
    return v != null ? '$' + Number(v).toLocaleString('en-US', { minimumFractionDigits: 0, maximumFractionDigits: 0 }) : '—';
}
function _opsDeltaSpan(now, prev) {
    if (now == null || prev == null || prev === 0) return '';
    const d = ((now - prev) / prev) * 100;
    const sign = d >= 0 ? '▲' : '▼';
    const color = d >= 0 ? '#00b894' : '#ff6b6b';
    return ` <span style="color:${color};font-size:0.78rem">${sign}${Math.abs(d).toFixed(1)}%</span>`;
}

function paintOpsKpis(toast) {
    const ranking = toast.ranking || [];
    const total7d = toast.totalRevenue7d || ranking.reduce((s, r) => s + (r.totalRevenue || 0), 0);
    const totalOrders7d = ranking.reduce((s, r) => s + (r.totalOrders || 0), 0);
    const avgCheck7d = totalOrders7d > 0 ? total7d / totalOrders7d : null;
    const todayRev = toast.todayRevenue;
    const yestRev  = toast.yesterdayRevenue;

    const kpis = document.getElementById('ops-kpis');
    if (!kpis) return;
    kpis.innerHTML = `
        <div style="background:rgba(255,255,255,0.06);border-radius:10px;padding:14px 16px;cursor:pointer" onclick="toggleTodayDrill('ops-today-drill','ops-today-chev')">
            <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:4px">
                <div style="font-size:0.7rem;text-transform:uppercase;letter-spacing:.06em;opacity:.5">Today Revenue</div>
                <svg id="ops-today-chev" width="18" height="18" viewBox="0 0 18 18" fill="none" style="flex-shrink:0;transition:transform .2s;transform:rotate(0deg)"><polyline points="5,7 9,11 13,7" stroke="#00b894" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/></svg>
            </div>
            <div style="font-size:1.35rem;font-weight:700">${_opsFmt(todayRev)}${_opsDeltaSpan(todayRev, yestRev)}</div>
            <div style="font-size:0.72rem;opacity:.45;margin-top:3px">vs. yesterday · tap to expand</div>
        </div>
        <div style="background:rgba(255,255,255,0.06);border-radius:10px;padding:14px 16px">
            <div style="font-size:0.7rem;text-transform:uppercase;letter-spacing:.06em;opacity:.5;margin-bottom:4px">7-Day Revenue</div>
            <div style="font-size:1.35rem;font-weight:700">${_opsFmt(total7d)}</div>
            <div style="font-size:0.72rem;opacity:.45;margin-top:3px">${totalOrders7d.toLocaleString()} orders</div>
        </div>
        <div style="background:rgba(255,255,255,0.06);border-radius:10px;padding:14px 16px">
            <div style="font-size:0.7rem;text-transform:uppercase;letter-spacing:.06em;opacity:.5;margin-bottom:4px">Avg Check (7d)</div>
            <div style="font-size:1.35rem;font-weight:700">${avgCheck7d != null ? '$' + avgCheck7d.toFixed(2) : '—'}</div>
            <div style="font-size:0.72rem;opacity:.45;margin-top:3px">${ranking.length} locations</div>
        </div>`;
}

function paintOpsTrend(trend) {
    const section = document.getElementById('ops-trend-section');
    if (!section) return;
    if (!trend || trend.length === 0) { section.style.display = 'none'; return; }
    section.style.display = '';
    const config = {
        type: 'line',
        title: '7-Day Revenue Trend',
        labels: trend.map(t => { const s = String(t.date); return `${s.slice(4,6)}/${s.slice(6,8)}`; }),
        datasets: [{
            label: 'Revenue',
            data: trend.map(t => t.revenue || 0),
            borderColor: '#4f8ff7',
            backgroundColor: 'rgba(79,143,247,0.12)',
            fill: true, tension: 0.35, borderWidth: 2.5, pointRadius: 4,
            pointBackgroundColor: trend.map((t, i) => i === trend.length - 1 ? '#f0a500' : '#4f8ff7'),
        }],
    };
    agentChartData['bakery-sales']['ops-trend-chart'] = config;
    const canvas = document.getElementById('ops-trend-chart');
    if (canvas) renderChartFromConfig(canvas, config);
}

function paintOpsRanking(ranking) {
    const section = document.getElementById('ops-ranking-section');
    if (!section) return;
    if (!ranking || ranking.length === 0) { section.style.display = 'none'; return; }
    section.style.display = '';
    const sorted = [...ranking].sort((a, b) => (b.totalRevenue || 0) - (a.totalRevenue || 0));
    const config = {
        type: 'bar',
        title: 'Revenue by Location (7 days)',
        labels: sorted.map(r => r.location),
        datasets: [{
            label: 'Revenue',
            data: sorted.map(r => r.totalRevenue || 0),
            backgroundColor: sorted.map((_, i) => i === 0 ? '#00b894' : i >= sorted.length - 2 ? '#ff6b6b' : '#4f8ff7'),
            borderRadius: 5,
        }],
    };
    agentChartData['bakery-sales']['ops-ranking-chart'] = config;
    const canvas = document.getElementById('ops-ranking-chart');
    if (canvas) renderChartFromConfig(canvas, config);
}

function paintOpsChannels(sources, dining) {
    const section = document.getElementById('ops-channels-section');
    const grid    = document.getElementById('ops-channels-grid');
    if (!section || !grid) return;
    const hasSources = sources && sources.length > 0;
    const hasDining  = dining  && dining.length  > 1;
    if (!hasSources && !hasDining) { section.style.display = 'none'; return; }
    section.style.display = '';
    grid.style.gridTemplateColumns = hasSources && hasDining ? '1fr 1fr' : '1fr';
    document.getElementById('ops-source-chart').parentElement.style.display = hasSources ? '' : 'none';
    document.getElementById('ops-dining-chart').parentElement.style.display = hasDining  ? '' : 'none';

    if (hasSources) {
        const config = {
            type: 'doughnut',
            title: 'Orders by Source',
            labels: sources.map(s => s.source),
            datasets: [{ data: sources.map(s => s.orders), backgroundColor: ['#4f8ff7','#00b894','#f0a500','#ff6b6b','#8b8b8b','#a855f7'] }],
        };
        agentChartData['bakery-sales']['ops-source-chart'] = config;
        const canvas = document.getElementById('ops-source-chart');
        if (canvas) renderChartFromConfig(canvas, config);
    }
    if (hasDining) {
        const config = {
            type: 'doughnut',
            title: 'Orders by Dining Type',
            labels: dining.map(d => d.diningOption),
            datasets: [{ data: dining.map(d => d.orders), backgroundColor: ['#4a90d9','#00b894','#f0a500','#ff6b6b','#8b8b8b','#a855f7'] }],
        };
        agentChartData['bakery-sales']['ops-dining-chart'] = config;
        const canvas = document.getElementById('ops-dining-chart');
        if (canvas) renderChartFromConfig(canvas, config);
    }
}

function paintOpsFooter(toast) {
    const el = document.getElementById('ops-footer');
    if (!el) return;
    const fetched = toast.fetchedAt ? new Date(toast.fetchedAt) : new Date();
    el.innerHTML = `<div>Source: Toast POS · refreshed ${formatRelativeTime(fetched)}</div><div>${toast.todayIsLive ? '<span style="color:#00b894">● live</span>' : '<span>historical</span>'}</div>`;
}


/**
 * Build the HTML for the reconciliation panel.
 * Called once recon data is available.
 */
function buildReconPanelHtml(recon, _brief) {
    const stats = recon.byStatus || {};
    const total = Object.values(stats).reduce((s, v) => s + Number(v), 0);
    const matchRate = total > 0 ? Math.round((stats.matched || 0) / total * 100) : 0;
    const hasDiscrepancies = (stats.discrepancy || 0) > 0;
    const hasPending       = (stats.r365_pending || 0) > 0;

    const statusColor = hasDiscrepancies ? '#ff6b6b' : hasPending ? '#f0a500' : '#00b894';
    const statusLabel = hasDiscrepancies ? 'Discrepancies Found' : hasPending ? 'Pending Approvals' : 'All Matched';
    const statusIcon  = hasDiscrepancies ? '⚠' : hasPending ? '⏳' : '✓';

    let html = `<div class="md-h3">Toast ↔ R365 Reconciliation <span style="font-size:0.75rem;opacity:.5;font-weight:400">${recon.dateRange?.from} – ${recon.dateRange?.to}</span></div>`;

    // Summary stat strip
    html += `<div style="display:grid;grid-template-columns:repeat(5,1fr);gap:8px;margin-bottom:12px">`;
    const statCells = [
        { label: 'Matched',       value: stats.matched       || 0, color: '#00b894' },
        { label: 'Discrepancy',   value: stats.discrepancy   || 0, color: '#ff6b6b' },
        { label: 'R365 Pending',  value: stats.r365_pending  || 0, color: '#f0a500' },
        { label: 'Missing R365',  value: stats.missing_r365  || 0, color: '#8b8b8b' },
        { label: 'Missing Toast', value: stats.missing_toast || 0, color: '#8b8b8b' },
    ];
    for (const cell of statCells) {
        html += `<div style="background:rgba(255,255,255,0.05);border-radius:8px;padding:10px 12px;text-align:center">
            <div style="font-size:1.3rem;font-weight:700;color:${cell.color}">${cell.value}</div>
            <div style="font-size:0.65rem;opacity:.5;text-transform:uppercase;letter-spacing:.04em;margin-top:2px">${cell.label}</div>
        </div>`;
    }
    html += `</div>`;

    // Location match rate table
    const byLoc = (recon.byLocation || []).slice(0, 15);
    if (byLoc.length > 0) {
        html += `<div style="overflow-x:auto;margin-bottom:14px">`;
        html += `<table style="width:100%;border-collapse:collapse;font-size:0.8rem">`;
        html += `<thead><tr style="opacity:.45;text-transform:uppercase;font-size:0.65rem;letter-spacing:.06em">
            <th style="text-align:left;padding:4px 8px">Location</th>
            <th style="text-align:right;padding:4px 8px">Match Rate</th>
            <th style="text-align:right;padding:4px 8px">Net Delta (7d)</th>
            <th style="text-align:right;padding:4px 8px">Worst Day</th>
            <th style="text-align:right;padding:4px 8px">Worst Delta</th>
        </tr></thead><tbody>`;

        for (const loc of byLoc) {
            const mr = loc.matchRate || 0;
            const mrColor = mr >= 90 ? '#00b894' : mr >= 70 ? '#f0a500' : '#ff6b6b';
            const deltaColor = loc.totalDelta == null ? 'inherit'
                : Math.abs(loc.totalDelta) < 50 ? 'inherit'
                : loc.totalDelta > 0 ? '#f0a500' : '#ff6b6b';
            const wdColor = loc.worstDelta == null ? 'inherit'
                : Math.abs(loc.worstDelta) < 20 ? 'inherit'
                : loc.worstDelta > 0 ? '#f0a500' : '#ff6b6b';

            const fmtDelta = v => v == null ? '—' : (v > 0 ? '+' : '') + '$' + Math.abs(v).toFixed(0);

            html += `<tr style="border-top:1px solid rgba(255,255,255,0.06)">
                <td style="padding:5px 8px;font-weight:600">${loc.location}</td>
                <td style="padding:5px 8px;text-align:right;color:${mrColor}">${mr.toFixed(0)}%</td>
                <td style="padding:5px 8px;text-align:right;color:${deltaColor}">${fmtDelta(loc.totalDelta)}</td>
                <td style="padding:5px 8px;text-align:right;opacity:.6">${loc.worstDate || '—'}</td>
                <td style="padding:5px 8px;text-align:right;color:${wdColor}">${fmtDelta(loc.worstDelta)}</td>
            </tr>`;
        }
        html += `</tbody></table></div>`;
    }

    // Discrepancy list (top 5)
    const discrepancies = recon.discrepancies || [];
    if (discrepancies.length > 0) {
        html += `<div class="md-h3" style="color:#ff6b6b">Discrepancies — Toast vs R365</div>`;
        html += `<div style="display:flex;flex-direction:column;gap:5px;margin-bottom:14px">`;
        for (const d of discrepancies.slice(0, 5)) {
            const sign = d.delta > 0 ? '+' : '';
            const dColor = Math.abs(d.delta) > 100 ? '#ff6b6b' : '#f0a500';
            html += `<div style="background:rgba(255,107,107,0.08);border-left:3px solid #ff6b6b;border-radius:6px;padding:7px 12px;font-size:0.8rem;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px">
                <span><strong>${d.location}</strong> <span style="opacity:.5">${d.date}</span></span>
                <span>Toast: <strong>$${Number(d.toast || 0).toFixed(0)}</strong> · R365: <strong>$${Number(d.r365 || 0).toFixed(0)}</strong> · <span style="color:${dColor}">${sign}$${Math.abs(d.delta || 0).toFixed(0)} (${d.deltaPct != null ? d.deltaPct.toFixed(1) + '%' : 'N/A'})</span></span>
            </div>`;
        }
        if (discrepancies.length > 5) {
            html += `<div style="opacity:.4;font-size:0.75rem;padding:4px 8px">+${discrepancies.length - 5} more discrepancies — ask the Operations Agent for details</div>`;
        }
        html += `</div>`;
    }

    return html;
}

/**
 * Reports Dashboard — auto-discovers topics, renders as interactive cards.
 * Adapts based on detected user role (executive vs individual).
 */
async function renderReportsDashboard() {
    const agentId = 'bakery-menu';
    const isActive = () => currentAgent === agentId;
    const thread = document.getElementById('chat-thread');
    if (!thread) return;
    if (agentRendering[agentId]) return;
    agentRendering[agentId] = true;

    if (isActive()) thread.innerHTML = `
        <div class="msg msg-agent">
            <div class="msg-avatar">&#127859;</div>
            <div class="msg-body">
                <span class="msg-sender">Menu Agent</span>
                <div class="typing-dots"><span></span><span></span><span></span></div>
            </div>
        </div>`;

    try {
        const resp = await fetch('/api/menu/items');
        const data = resp.ok ? await resp.json() : null;

        agentChartData['bakery-menu'] = {};

        const fmt  = n => n != null ? '$' + Number(n).toLocaleString('en-US', { minimumFractionDigits: 0, maximumFractionDigits: 0 }) : '\u2014';
        const fmtD = n => n != null ? '$' + Number(n).toFixed(2) : '\u2014';
        const CAT_COLORS = ['#4f8ff7','#00b894','#f0a500','#ff6b6b','#a855f7','#e17055','#74b9ff','#fd79a8','#00cec9','#6c5ce7'];

        const topItems      = data?.topItems      || [];
        const topItemsWeek  = data?.topItemsWeek  || [];
        const topItemsToday = data?.topItemsToday || [];
        const building      = data?.building || false;

        const barId = `chart-menu-${_chartCounter++}`;
        const catId = `chart-menu-${_chartCounter++}`;
        const wkId  = `chart-menu-${_chartCounter++}`;

        const now = new Date();
        const dateLabel = now.toLocaleDateString('en-US', { weekday: 'long', month: 'short', day: 'numeric' });

        let html = `<div class="msg msg-agent"><div class="msg-avatar">&#127859;</div><div class="msg-body msg-body-md"><span class="msg-sender">Menu Agent</span>`;

        // ── Hero header ──────────────────────────────────────────────────────────
        html += `<div style="
            background: linear-gradient(135deg, rgba(245,166,35,0.18) 0%, rgba(79,143,247,0.14) 60%, rgba(168,85,247,0.10) 100%);
            border: 1px solid rgba(245,166,35,0.2);
            border-radius: 14px;
            padding: 20px 22px 18px;
            margin: 8px 0 16px;
            position: relative;
            overflow: hidden;
        ">
            <div style="font-size:0.65rem;text-transform:uppercase;letter-spacing:.1em;opacity:.5;margin-bottom:6px">Restaurant Bakery & Cafe</div>
            <div style="font-size:1.5rem;font-weight:800;line-height:1.15;margin-bottom:4px">Menu Performance</div>
            <div style="font-size:0.82rem;opacity:.55">${dateLabel} &nbsp;&#183;&nbsp; 15 locations &nbsp;&#183;&nbsp; 28-day view</div>
        </div>`;

        if (building) {
            // ── Building state ───────────────────────────────────────────────────
            html += `<div style="
                background: rgba(245,166,35,0.08);
                border: 1px solid rgba(245,166,35,0.25);
                border-radius: 12px;
                padding: 22px 20px;
                text-align: center;
                margin: 8px 0;
            ">
                <div style="font-size:1.6rem;margin-bottom:10px">&#9201;</div>
                <div style="font-weight:700;font-size:1rem;margin-bottom:6px">Building Menu Database</div>
                <div style="opacity:0.55;font-size:0.85rem;line-height:1.5">
                    Importing 7 days of item-level data across all 15 locations.<br>
                    This takes 3\u20135 minutes. The page will update automatically.
                </div>
            </div>`;
            // Auto-retry after 60s
            setTimeout(() => {
                agentRendering['bakery-menu'] = false;
                agentBriefed['bakery-menu'] = false;
                if (currentAgent === 'bakery-menu') renderReportsDashboard();
            }, 60000);
        } else if (topItems.length > 0) {
            const totalQty = topItems.reduce((s, i) => s + (i.totalQty || 0), 0);
            const totalRev = topItems.reduce((s, i) => s + (i.totalRevenue || 0), 0);
            const top5Rev  = topItems.slice(0, 5).reduce((s, i) => s + (i.totalRevenue || 0), 0);
            const top5Pct  = totalRev > 0 ? Math.round((top5Rev / totalRev) * 100) : 0;
            const topItem  = topItems[0];

            // ── Period toggle tabs ───────────────────────────────────────────────
            html += `<div style="display:flex;gap:6px;margin-bottom:14px">`;
            for (const [label, active] of [['Today', topItemsToday.length > 0], ['This Week', true], ['28 Days', false]]) {
                const isActive2 = label === 'This Week';
                html += `<div style="
                    padding: 5px 14px;
                    border-radius: 20px;
                    font-size: 0.75rem;
                    font-weight: 600;
                    cursor: pointer;
                    border: 1px solid ${isActive2 ? 'rgba(79,143,247,0.6)' : 'rgba(255,255,255,0.1)'};
                    background: ${isActive2 ? 'rgba(79,143,247,0.15)' : 'transparent'};
                    color: ${isActive2 ? '#7cb8ff' : 'rgba(255,255,255,0.45)'};
                    transition: all .15s;
                ">${label}</div>`;
            }
            html += `</div>`;

            // ── KPI cards ────────────────────────────────────────────────────────
            html += `<div style="display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin-bottom:16px">`;

            const kpis = [
                { label: '#1 Seller', value: topItem.item, sub: `${(topItem.totalQty||0).toLocaleString()} sold`, accent: '#f0a500' },
                { label: 'Total Units', value: totalQty.toLocaleString(), sub: `top ${topItems.length} items · 28d`, accent: '#4f8ff7' },
                { label: 'Top-5 Share', value: `${top5Pct}%`, sub: 'of tracked revenue', accent: top5Pct > 60 ? '#ff6b6b' : '#00b894' },
            ];
            for (const k of kpis) {
                html += `<div style="
                    background: rgba(255,255,255,0.05);
                    border: 1px solid rgba(255,255,255,0.08);
                    border-top: 2px solid ${k.accent};
                    border-radius: 12px;
                    padding: 14px 16px;
                ">
                    <div style="font-size:0.65rem;text-transform:uppercase;letter-spacing:.07em;opacity:.45;margin-bottom:6px">${k.label}</div>
                    <div style="font-size:${k.label==='#1 Seller'?'0.95':'1.3'}rem;font-weight:800;line-height:1.2;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${k.value}</div>
                    <div style="font-size:0.7rem;opacity:.4;margin-top:4px">${k.sub}</div>
                </div>`;
            }
            html += `</div>`;

            // ── Today's movers (if data) ─────────────────────────────────────────
            if (topItemsToday.length > 0) {
                html += `<div style="margin-bottom:14px">`;
                html += `<div style="font-size:0.7rem;text-transform:uppercase;letter-spacing:.08em;opacity:.45;margin-bottom:8px">Today&#8217;s Top Sellers</div>`;
                html += `<div style="display:flex;flex-wrap:wrap;gap:6px">`;
                for (let i = 0; i < Math.min(topItemsToday.length, 6); i++) {
                    const it = topItemsToday[i];
                    const color = CAT_COLORS[i % CAT_COLORS.length];
                    html += `<div style="
                        background: rgba(255,255,255,0.05);
                        border: 1px solid ${color}40;
                        border-left: 3px solid ${color};
                        border-radius: 8px;
                        padding: 6px 12px;
                        font-size: 0.78rem;
                    ">
                        <span style="font-weight:700">${it.item}</span>
                        <span style="opacity:.45;margin-left:6px">${(it.totalQty||0).toLocaleString()} sold</span>
                    </div>`;
                }
                html += `</div></div>`;
            }

            // ── Bar chart: top 10 by revenue (week) ─────────────────────────────
            const weekItems = topItemsWeek.length > 0 ? topItemsWeek : topItems;
            html += `<div style="font-size:0.7rem;text-transform:uppercase;letter-spacing:.08em;opacity:.45;margin-bottom:8px">Top Items by Revenue &mdash; ${topItemsWeek.length > 0 ? 'This Week' : '28 Days'}</div>`;
            html += `<div class="chart-container"><canvas id="${barId}" style="max-height:240px"></canvas></div>`;

            agentChartData['bakery-menu'][barId] = {
                type: 'bar',
                title: 'Top Items by Revenue',
                labels: weekItems.slice(0, 10).map(i => i.item.length > 16 ? i.item.slice(0, 14) + '\u2026' : i.item),
                datasets: [{ label: 'Revenue ($)', data: weekItems.slice(0, 10).map(i => Math.round(i.totalRevenue || 0)), backgroundColor: CAT_COLORS }],
            };

            // ── Items table ──────────────────────────────────────────────────────
            html += `<div style="font-size:0.7rem;text-transform:uppercase;letter-spacing:.08em;opacity:.45;margin:14px 0 8px">28-Day Item Detail</div>`;
            html += `<table style="width:100%;border-collapse:collapse;font-size:0.8rem">`;
            html += `<thead><tr style="border-bottom:1px solid rgba(255,255,255,0.08)">
                <th style="text-align:left;padding:7px 8px;opacity:.4;font-weight:600;font-size:.7rem;text-transform:uppercase">#</th>
                <th style="text-align:left;padding:7px 8px;opacity:.4;font-weight:600;font-size:.7rem;text-transform:uppercase">Item</th>
                <th style="text-align:right;padding:7px 8px;opacity:.4;font-weight:600;font-size:.7rem;text-transform:uppercase">Qty</th>
                <th style="text-align:right;padding:7px 8px;opacity:.4;font-weight:600;font-size:.7rem;text-transform:uppercase">Revenue</th>
                <th style="text-align:right;padding:7px 8px;opacity:.4;font-weight:600;font-size:.7rem;text-transform:uppercase">Avg</th>
                <th style="text-align:right;padding:7px 8px;opacity:.4;font-weight:600;font-size:.7rem;text-transform:uppercase">Mix</th>
            </tr></thead><tbody>`;

            const medal = ['&#127947;','&#129352;','&#129353;'];
            for (let i = 0; i < Math.min(topItems.length, 15); i++) {
                const it  = topItems[i];
                const avg = it.totalQty > 0 ? it.totalRevenue / it.totalQty : null;
                const pct = totalRev > 0 ? (it.totalRevenue / totalRev * 100) : 0;
                const barW = Math.round(pct / (totalRev > 0 ? (topItems[0].totalRevenue / totalRev * 100) : 1) * 100);
                html += `<tr style="border-bottom:1px solid rgba(255,255,255,0.04)" class="menu-row">
                    <td style="padding:7px 8px;opacity:.35;font-size:.75rem">${i < 3 ? medal[i] : i+1}</td>
                    <td style="padding:7px 8px;font-weight:${i < 3 ? 600 : 400}">${it.item}${it.category ? `<span style="font-size:.65rem;opacity:.35;margin-left:6px">${it.category}</span>` : ''}</td>
                    <td style="padding:7px 8px;text-align:right">${(it.totalQty||0).toLocaleString()}</td>
                    <td style="padding:7px 8px;text-align:right;font-weight:${i < 5 ? 600 : 400}">${fmt(it.totalRevenue)}</td>
                    <td style="padding:7px 8px;text-align:right;opacity:.6">${fmtD(avg)}</td>
                    <td style="padding:7px 8px;text-align:right">
                        <div style="display:flex;align-items:center;justify-content:flex-end;gap:6px">
                            <div style="width:40px;height:4px;background:rgba(255,255,255,.1);border-radius:2px;overflow:hidden">
                                <div style="width:${barW}%;height:100%;background:${CAT_COLORS[i % CAT_COLORS.length]};border-radius:2px"></div>
                            </div>
                            <span style="font-size:.72rem;opacity:.5;min-width:28px;text-align:right">${pct.toFixed(1)}%</span>
                        </div>
                    </td>
                </tr>`;
            }
            html += `</tbody></table>`;

            // ── Category mix doughnut ────────────────────────────────────────────
            const byCat = {};
            for (const it of topItems) {
                if (it.category) byCat[it.category] = (byCat[it.category] || 0) + (it.totalRevenue || 0);
            }
            const catEntries = Object.entries(byCat).sort((a, b) => b[1] - a[1]);
            if (catEntries.length > 1) {
                html += `<div style="display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-top:16px;align-items:center">`;
                html += `<div>`;
                html += `<div style="font-size:0.7rem;text-transform:uppercase;letter-spacing:.08em;opacity:.45;margin-bottom:8px">Category Mix</div>`;
                html += `<div class="chart-container"><canvas id="${catId}" style="max-height:180px"></canvas></div>`;
                html += `</div>`;
                html += `<div>`;
                html += `<div style="font-size:0.7rem;text-transform:uppercase;letter-spacing:.08em;opacity:.45;margin-bottom:10px">Breakdown</div>`;
                for (let i = 0; i < catEntries.length; i++) {
                    const [cat, rev] = catEntries[i];
                    const catPct = totalRev > 0 ? Math.round(rev / totalRev * 100) : 0;
                    html += `<div style="display:flex;align-items:center;gap:8px;margin-bottom:7px">
                        <div style="width:10px;height:10px;border-radius:50%;background:${CAT_COLORS[i % CAT_COLORS.length]};flex-shrink:0"></div>
                        <div style="flex:1;font-size:.78rem;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${cat}</div>
                        <div style="font-size:.75rem;font-weight:600;opacity:.7">${catPct}%</div>
                    </div>`;
                }
                html += `</div></div>`;
                agentChartData['bakery-menu'][catId] = {
                    type: 'doughnut',
                    title: 'Category Revenue Mix',
                    labels: catEntries.map(([cat]) => cat),
                    datasets: [{ data: catEntries.map(([, rev]) => Math.round(rev)), backgroundColor: CAT_COLORS }],
                };
            }
        } else {
            html += `<div style="text-align:center;padding:32px 0;opacity:.45">
                <div style="font-size:2rem;margin-bottom:10px">&#127859;</div>
                <div style="font-weight:600;margin-bottom:6px">No item data yet</div>
                <div style="font-size:0.82rem">Ask me about item trends, slow movers, or category mix.</div>
            </div>`;
        }

        html += `<div style="margin-top:14px;padding-top:12px;border-top:1px solid rgba(255,255,255,0.07);font-size:0.75rem;opacity:.35">
            Ask about item trends, slow movers, pricing, or category mix
        </div>`;
        html += `</div></div>`;

        // Build briefing prompt for AI analysis
        const brief = topItems.length > 0 ? (() => {
            const totalRev2 = topItems.reduce((s, i) => s + (i.totalRevenue || 0), 0);
            const totalQty2 = topItems.reduce((s, i) => s + (i.totalQty || 0), 0);
            const top3RevPct = totalRev2 > 0 ? Math.round((topItems.slice(0, 3).reduce((s, i) => s + i.totalRevenue, 0) / totalRev2) * 100) : null;
            const top5 = topItems.slice(0, 5).map(i => `${i.item} (${i.totalQty} sold, ${fmt(i.totalRevenue)})`).join('; ');
            const todayStr = topItemsToday.length > 0 ? `Today so far: ${topItemsToday.slice(0,3).map(i=>`${i.item} (${i.totalQty} sold)`).join(', ')}. ` : '';
            const weekStr  = topItemsWeek.length > 0  ? `This week: ${topItemsWeek.slice(0,3).map(i=>`${i.item} (${i.totalQty} sold)`).join(', ')}. ` : '';
            return `${todayStr}${weekStr}28-day menu data: ${topItems.length} items tracked. Top 5: ${top5}. Total units: ${totalQty2.toLocaleString()}. ` +
                `Top 3 items = ${top3RevPct ?? '?'}% of tracked revenue. ` +
                `Give 3 specific insights: concentration risk, slow movers, and one actionable suggestion.`;
        })() : null;

        agentThreads['bakery-menu'] = html;
        agentBriefed['bakery-menu'] = true;
        agentRendering['bakery-menu'] = false;

        if (brief && !building) {
            setTimeout(() => requestBriefing('bakery-menu', brief), 200);
        }

        if (!isActive()) return;
        thread.innerHTML = html;
        setTimeout(() => reRenderCharts('bakery-menu'), 50);
        thread.scrollTop = thread.scrollHeight;

    } catch (err) {
        console.error('[menu dashboard]', err);
        agentRendering['bakery-menu'] = false;
        if (!isActive()) return;
        thread.innerHTML = `
            <div class="msg msg-agent">
                <div class="msg-avatar">&#127859;</div>
                <div class="msg-body">
                    <span class="msg-sender">Menu Agent</span>
                    <p>Could not load menu data. Try sending a message.</p>
                </div>
            </div>`;
    }
}

// ─── Background warmup — fires on login, no user interaction needed ──────────

async function backgroundWarmup() {
    // Bakery master is already rendering as the active default agent.
    // Pre-render the agents whose render functions are warmup-safe (they
    // either write to agentThreads only when active, or are already wired
    // to coexist with the visible bakery view). renderCEOBriefing is the
    // canonical pattern — others use setInterval that bails when inactive.
    try { renderCEOBriefing()?.catch?.(() => {}); }       catch { /* swallow */ }
    try { renderFinanceDashboard(); }                      catch (e) { console.warn('[warmup] finance:', e?.message); }
    try { renderOpsDashboard(); }                          catch (e) { console.warn('[warmup] ops:', e?.message); }

    // Prefetch data endpoints for the remaining agents (menu, labor,
    // reconciliation, winin, compliance). Their render functions clobber
    // thread.innerHTML synchronously, so we can't call them in warmup —
    // but warming Cloud Run's per-instance JSON caches makes the AJAX call
    // inside each render return on first-click in ~50ms instead of the
    // 300-800ms cold path through Mongo/Neo4j/Toast/Graph. Fire-and-forget.
    const prefetch = (url) => fetch(url, { credentials: 'same-origin' }).catch(() => {});
    // Menu
    prefetch('/api/menu/items');
    // Labor (uses /api/finance/dashboard which is already prefetched above)
    // Sportsbook finance
    prefetch('/api/winin/deposits/summary');
    prefetch('/api/winin/deposits?limit=200');
    // Sportsbook compliance — 4 parallel calls in renderComplianceTile
    prefetch('/api/compliance/digest');
    prefetch('/api/compliance/items?sinceDays=14&limit=60');
    prefetch('/api/compliance/deadlines?withinDays=90');
    prefetch('/api/compliance/sources');
    // Reconciliation queue (recon agent uses /api/ops/reconciliation)
    prefetch('/api/ops/reconciliation?days=7');
    // Finance insights (finance agent does this in addition to /api/finance/dashboard)
    prefetch('/api/finance/insights');
}

// ── Agent ID aliases — map new IDs to legacy render functions ────────────────
// renderOpsDashboard, renderFinanceDashboard, renderReportsDashboard use these IDs internally

// ─── Bakery Master Dashboard ──────────────────────────────────────────────────
// Three period cards (Today / This Week / This Month) — click to drill down.

// ─── Bakery Master — AJAX-style tile ─────────────────────────────────────────
// Three period cards (Today / Week / Month). Shell renders once; the period
// cards re-paint every 20s with fresh numbers from /api/finance/dashboard.
// No full re-render, no scroll jump, no triggering Toast sync from the click
// path (the bakery poller handles ingest on its own cadence).

let _bakeryRefreshTimer = null;

function stopBakeryRefresh() {
    if (_bakeryRefreshTimer) { clearInterval(_bakeryRefreshTimer); _bakeryRefreshTimer = null; }
}

function renderBakeryDashboard() {
    const agentId = 'bakery';
    const thread  = document.getElementById('chat-thread');
    if (!thread) return;

    const shellHtml = `
        <div class="msg msg-agent" id="bakery-tile">
            <div class="msg-avatar">🥐</div>
            <div class="msg-body msg-body-md">
                <span class="msg-sender">Bakery &amp; Cafe</span>
                <p style="opacity:0.4;font-size:0.78rem;margin:2px 0 12px">15 locations · tap a period to drill down</p>
                <div id="bakery-period-cards" class="bakery-period-cards">
                    ${bakeryPeriodSkeleton('Today')}${bakeryPeriodSkeleton('This Week')}${bakeryPeriodSkeleton('This Month')}
                </div>
                <p id="bakery-footer" style="opacity:0.3;font-size:0.75rem;margin-top:12px">Loading…</p>
            </div>
        </div>`;

    thread.innerHTML = shellHtml;
    agentThreads[agentId] = shellHtml;
    agentRendering[agentId] = false;

    loadBakeryData();
    stopBakeryRefresh();
    _bakeryRefreshTimer = setInterval(() => {
        if (currentAgent !== agentId) { stopBakeryRefresh(); return; }
        loadBakeryData();
    }, 20000);
}

function bakeryPeriodSkeleton(title) {
    return `<div class="bakery-period-card" style="opacity:0.5">
        <div class="bpc-header"><span class="bpc-title">${title}</span><span class="bpc-date">…</span></div>
        <div class="bpc-metrics"><div class="bpc-metric"><span class="bpc-value">…</span><span class="bpc-label">Revenue</span></div></div>
    </div>`;
}

async function loadBakeryData() {
    const agentId = 'bakery';
    if (currentAgent !== agentId) return;
    try {
        const resp = await fetch('/api/finance/dashboard');
        if (!resp.ok) throw new Error(`/api/finance/dashboard ${resp.status}`);
        const data = await resp.json();
        paintBakeryCards(data.windows || {});
        paintBakeryFooter(data);
        const tile = document.getElementById('bakery-tile');
        if (tile) agentThreads[agentId] = tile.outerHTML;
    } catch (err) {
        console.error('[bakery] load failed:', err);
        const footer = document.getElementById('bakery-footer');
        if (footer) footer.textContent = `Could not load: ${err.message || err}`;
    }
}

function _bkFmt(n)  { return n == null ? '—' : '$' + Number(n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 }); }
function _bkFmtN(n) { return n == null ? '—' : Number(n).toLocaleString('en-US'); }
function _bkFmtP(n) { return n == null ? '—' : Number(n).toFixed(1) + '%'; }
function _bkLaborColor(p) { return p == null ? 'rgba(255,255,255,0.3)' : p > 35 ? '#ff6b6b' : p > 30 ? '#f0a500' : '#00b894'; }
function _bkFmtBD(num) {
    if (!num) return '';
    const s = String(num);
    return new Date(+s.slice(0,4), +s.slice(4,6)-1, +s.slice(6,8))
        .toLocaleDateString('en-US', { month: 'short', day: 'numeric' });
}

function paintBakeryCards(w) {
    const el = document.getElementById('bakery-period-cards');
    if (!el) return;
    const todayStr   = new Date().toLocaleDateString('en-US', { weekday: 'short', month: 'short', day: 'numeric' });
    const weekLabel  = w.week?.weekStart ? `${_bkFmtBD(w.week.weekStart)} – today` : 'Mon – today';
    const monthLabel = new Date().toLocaleDateString('en-US', { month: 'long' });

    el.innerHTML =
        bakeryPeriodCard('today', 'Today',      todayStr,  w.today || {}, '#00b894') +
        bakeryPeriodCard('week',  'This Week',  weekLabel, w.week  || {}, '#4a90d9') +
        bakeryPeriodCard('month', 'This Month', monthLabel, w.month || {}, '#a78bfa');
}

function bakeryPeriodCard(period, title, dateLabel, d, accentColor) {
    const lc = _bkLaborColor(d.laborPct);
    return `<button class="bakery-period-card" onclick="drillIntoPeriod('${period}')" style="border-top-color:${accentColor}">
        <div class="bpc-header">
            <span class="bpc-title">${title}</span>
            <span class="bpc-date">${dateLabel}</span>
            <span class="bpc-arrow">→</span>
        </div>
        <div class="bpc-metrics">
            <div class="bpc-metric"><span class="bpc-value" style="color:${accentColor}">${_bkFmt(d.totalRevenue)}</span><span class="bpc-label">Revenue</span></div>
            <div class="bpc-metric"><span class="bpc-value">${_bkFmtN(d.totalOrders)}</span><span class="bpc-label">Orders</span></div>
            <div class="bpc-metric"><span class="bpc-value">${_bkFmt(d.avgCheck)}</span><span class="bpc-label">Avg Check</span></div>
            ${d.laborPct != null ? `<div class="bpc-metric"><span class="bpc-value" style="color:${lc}">${_bkFmtP(d.laborPct)}</span><span class="bpc-label">Labor</span></div>` : ''}
        </div>
    </button>`;
}

function paintBakeryFooter(data) {
    const el = document.getElementById('bakery-footer');
    if (!el) return;
    const fetchedAt = data.fetchedAt ? new Date(data.fetchedAt) : new Date();
    const live = data.todayIsLive ? '<span style="color:#00b894">● live</span> · ' : '';
    el.innerHTML = `${live}Updated ${formatRelativeTime(fetchedAt)} · Ask a question or tap a card to see items, locations &amp; trends.`;
}

// ─── Today Revenue — inline explodable breakdown ──────────────────────────────
// Shared by Finance and Sales agents. Fetches /api/bakery/drill?period=today
// and renders location + item tables inline below the KPI cards.

async function toggleTodayDrill(panelId, chevId) {
    const panel  = document.getElementById(panelId);
    const chev   = document.getElementById(chevId);
    if (!panel) return;

    const isOpen = panel.dataset.open === '1';
    if (isOpen) {
        panel.style.maxHeight = '0';
        panel.style.opacity   = '0';
        panel.style.marginTop = '0';
        panel.dataset.open    = '0';
        if (chev) chev.style.transform = 'rotate(0deg)';
        return;
    }

    panel.dataset.open    = '1';
    panel.style.maxHeight = '2000px';
    panel.style.opacity   = '1';
    panel.style.marginTop = '10px';
    if (chev) chev.style.transform = 'rotate(90deg)';

    // Use cached data already embedded in the panel, otherwise fetch
    if (!panel.dataset.loaded) {
        panel.innerHTML = `<div style="padding:14px 0;opacity:0.45;font-size:0.8rem;text-align:center">Loading breakdown…</div>`;
        try {
            const resp = await fetch('/api/bakery/drill?period=today');
            if (!resp.ok) throw new Error('Failed');
            const d = await resp.json();
            panel.innerHTML    = _buildTodayDrillHtml(d);
            panel.dataset.loaded = '1';
        } catch {
            panel.innerHTML = `<div style="padding:8px 0;color:#ff6b6b;font-size:0.8rem">Could not load breakdown.</div>`;
        }
    }
}

function _buildTodayDrillHtml(d) {
    const fmt  = n => n != null ? '$' + Number(n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 }) : '—';
    const fmtN = n => n != null ? Number(n).toLocaleString('en-US') : '—';

    const ranking = (d.ranking || []).sort((a, b) => (b.totalRevenue || 0) - (a.totalRevenue || 0));
    const items   = (d.topItems || []).slice(0, 25);
    const totalRevItems = items.reduce((s, i) => s + (i.totalRevenue || 0), 0);

    const tblStyle  = 'width:100%;border-collapse:collapse;font-size:0.78rem';
    const hdrStyle  = 'font-size:0.61rem;font-weight:800;text-transform:uppercase;letter-spacing:.07em;opacity:.35;margin:14px 0 5px';
    const thStyle   = 'padding:3px 8px;opacity:.4;font-weight:600;white-space:nowrap';
    const tdL       = 'padding:5px 8px;border-top:1px solid rgba(255,255,255,0.05)';
    const tdR       = tdL + ';text-align:right';

    let html = `<div style="background:rgba(255,255,255,0.03);border:1px solid rgba(255,255,255,0.07);border-radius:10px;padding:10px 14px 14px">`;

    // ── By Location ────────────────────────────────────────────────────
    if (ranking.length > 0) {
        html += `<div style="${hdrStyle}">By Location</div>`;
        html += `<table style="${tblStyle}"><thead><tr>`;
        html += `<th style="text-align:left;${thStyle}">Location</th>`;
        html += `<th style="text-align:right;${thStyle}">Revenue</th>`;
        html += `<th style="text-align:right;${thStyle}">Orders</th>`;
        html += `<th style="text-align:right;${thStyle}">Avg Check</th>`;
        html += `</tr></thead><tbody>`;
        const chainRev = ranking.reduce((s, r) => s + (r.totalRevenue || 0), 0);
        for (const r of ranking) {
            const bar = chainRev > 0 ? Math.round((r.totalRevenue / chainRev) * 100) : 0;
            html += `<tr>
                <td style="${tdL}">
                    <div style="font-weight:600;margin-bottom:2px">${r.location}</div>
                    <div style="height:3px;border-radius:2px;background:rgba(0,184,148,${(bar/100).toFixed(2)});width:${bar}%;min-width:4px"></div>
                </td>
                <td style="${tdR};color:#00b894;font-weight:700">${fmt(r.totalRevenue)}</td>
                <td style="${tdR};opacity:.6">${fmtN(r.totalOrders)}</td>
                <td style="${tdR};opacity:.5">${fmt(r.avgCheck)}</td>
            </tr>`;
        }
        html += `</tbody></table>`;
    }

    // ── By Item ────────────────────────────────────────────────────────
    if (items.length > 0) {
        html += `<div style="${hdrStyle};margin-top:18px">By Item</div>`;
        html += `<table style="${tblStyle}"><thead><tr>`;
        html += `<th style="text-align:left;${thStyle}">Item</th>`;
        html += `<th style="text-align:right;${thStyle}">Qty</th>`;
        html += `<th style="text-align:right;${thStyle}">Revenue</th>`;
        html += `<th style="text-align:right;${thStyle}">Price</th>`;
        html += `<th style="text-align:right;${thStyle}">Mix</th>`;
        html += `</tr></thead><tbody>`;
        for (const it of items) {
            const mix      = totalRevItems > 0 ? ((it.totalRevenue / totalRevItems) * 100).toFixed(1) + '%' : '—';
            const unitPrice = it.totalQty > 0  ? fmt(it.totalRevenue / it.totalQty) : '—';
            const stripe = 'border-top:1px solid rgba(255,255,255,0.05)';
            html += `<tr style="${stripe}">
                <td style="${tdL}">${it.item}</td>
                <td style="${tdR};opacity:.6">${fmtN(it.totalQty)}</td>
                <td style="${tdR};color:#4a90d9">${fmt(it.totalRevenue)}</td>
                <td style="${tdR};opacity:.45">${unitPrice}</td>
                <td style="${tdR};opacity:.4">${mix}</td>
            </tr>`;
        }
        html += `</tbody></table>`;
    }

    html += `</div>`;
    return html;
}

// ─── Bakery period drill-down ─────────────────────────────────────────────────

let _drillInFlight = false;

async function drillIntoPeriod(period) {
    if (_drillInFlight) return;
    _drillInFlight = true;

    const thread = document.getElementById('chat-thread');
    if (!thread) { _drillInFlight = false; return; }

    // Disable all period cards while loading
    thread.querySelectorAll('.bakery-period-card').forEach(b => b.disabled = true);

    const labels = { today: 'Today', week: 'This Week', month: 'This Month' };
    const colors = { today: '#00b894', week: '#4a90d9', month: '#a78bfa' };
    const accent = colors[period] || '#4a90d9';

    // Append loading indicator
    const loadId = `drill-load-${Date.now()}`;
    thread.insertAdjacentHTML('beforeend', `
        <div id="${loadId}" class="msg msg-agent">
            <div class="msg-avatar">\uD83E\uDD50</div>
            <div class="msg-body">
                <span class="msg-sender">${labels[period]} — Loading</span>
                <div class="typing-dots"><span></span><span></span><span></span></div>
            </div>
        </div>`);
    thread.scrollTop = thread.scrollHeight;

    try {
        const resp = await fetch(`/api/bakery/drill?period=${period}`);
        const data = await resp.json();

        document.getElementById(loadId)?.remove();
        thread.querySelectorAll('.bakery-period-card').forEach(b => b.disabled = false);

        const s   = data.summary || {};
        const fmt  = (n) => n == null ? '—' : '$' + Number(n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
        const fmtN = (n) => n == null ? '—' : Number(n).toLocaleString('en-US');
        const fmtP = (n) => n == null ? '—' : Number(n).toFixed(1) + '%';
        const lc   = (p) => p == null ? '#8b8b8b' : p > 35 ? '#ff6b6b' : p > 30 ? '#f0a500' : '#00b894';
        const dr   = data.dateRange || {};
        const fmtBD = (num) => { if (!num) return ''; const s2 = String(num); return new Date(+s2.slice(0,4),+s2.slice(4,6)-1,+s2.slice(6,8)).toLocaleDateString('en-US',{month:'short',day:'numeric'}); };
        const dateStr = dr.from === dr.to ? fmtBD(dr.to) : `${fmtBD(dr.from)} – ${fmtBD(dr.to)}`;

        let html = `<div class="msg msg-agent"><div class="msg-avatar">\uD83E\uDD50</div><div class="msg-body msg-body-md">`;
        html += `<span class="msg-sender">${labels[period]} · ${dateStr}</span>`;

        // Summary row
        html += `<div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(110px,1fr));gap:8px;margin:10px 0">`;
        const mkCard = (label, val, color) => `
            <div style="background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.07);border-top:2px solid ${color};border-radius:10px;padding:10px 12px">
                <div style="font-size:1.15rem;font-weight:800;color:${color}">${val}</div>
                <div style="font-size:0.68rem;opacity:0.4;margin-top:2px">${label}</div>
            </div>`;
        html += mkCard('Revenue',   fmt(s.totalRevenue), accent);
        html += mkCard('Orders',    fmtN(s.totalOrders), '#e2e8f0');
        html += mkCard('Avg Check', fmt(s.avgCheck),     '#a78bfa');
        if (s.laborPct != null) html += mkCard('Labor %', fmtP(s.laborPct), lc(s.laborPct));
        html += `</div>`;

        // Top items table
        const items = data.topItems || [];
        if (items.length > 0) {
            const totalRev = items.reduce((s, i) => s + (i.totalRevenue || 0), 0);
            html += `<div style="font-size:0.65rem;font-weight:800;text-transform:uppercase;letter-spacing:0.08em;opacity:0.35;margin:14px 0 6px">Top Items</div>`;
            html += `<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse;font-size:0.8rem">`;
            html += `<thead><tr style="border-bottom:1px solid rgba(255,255,255,0.08)">
                <th style="text-align:left;padding:5px 8px;opacity:0.4;font-weight:600">Item</th>
                <th style="text-align:right;padding:5px 8px;opacity:0.4;font-weight:600">Qty</th>
                <th style="text-align:right;padding:5px 8px;opacity:0.4;font-weight:600">Revenue</th>
                <th style="text-align:right;padding:5px 8px;opacity:0.4;font-weight:600">Mix</th>
            </tr></thead><tbody>`;
            for (let i = 0; i < Math.min(items.length, 20); i++) {
                const it = items[i];
                const mix = totalRev > 0 ? ((it.totalRevenue / totalRev) * 100).toFixed(1) + '%' : '—';
                const stripe = i % 2 === 0 ? 'rgba(255,255,255,0.015)' : 'transparent';
                html += `<tr style="background:${stripe}">
                    <td style="padding:5px 8px;font-weight:600">${it.item}</td>
                    <td style="padding:5px 8px;text-align:right;opacity:0.7">${fmtN(it.totalQty)}</td>
                    <td style="padding:5px 8px;text-align:right;color:${accent}">${fmt(it.totalRevenue)}</td>
                    <td style="padding:5px 8px;text-align:right;opacity:0.45">${mix}</td>
                </tr>`;
            }
            html += `</tbody></table></div>`;
        }

        // Location table
        const ranking = data.ranking || [];
        if (ranking.length > 0) {
            html += `<div style="font-size:0.65rem;font-weight:800;text-transform:uppercase;letter-spacing:0.08em;opacity:0.35;margin:14px 0 6px">By Location</div>`;
            html += `<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse;font-size:0.8rem">`;
            html += `<thead><tr style="border-bottom:1px solid rgba(255,255,255,0.08)">
                <th style="text-align:left;padding:5px 8px;opacity:0.4;font-weight:600">Location</th>
                <th style="text-align:right;padding:5px 8px;opacity:0.4;font-weight:600">Revenue</th>
                <th style="text-align:right;padding:5px 8px;opacity:0.4;font-weight:600">Orders</th>
                <th style="text-align:right;padding:5px 8px;opacity:0.4;font-weight:600">Avg</th>
                <th style="text-align:right;padding:5px 8px;opacity:0.4;font-weight:600">Labor</th>
            </tr></thead><tbody>`;
            ranking.forEach((r, i) => {
                const stripe = i % 2 === 0 ? 'rgba(255,255,255,0.015)' : 'transparent';
                html += `<tr style="background:${stripe}">
                    <td style="padding:5px 8px;font-weight:600">${r.location}</td>
                    <td style="padding:5px 8px;text-align:right;color:${accent}">${fmt(r.totalRevenue)}</td>
                    <td style="padding:5px 8px;text-align:right;opacity:0.7">${fmtN(r.totalOrders)}</td>
                    <td style="padding:5px 8px;text-align:right;opacity:0.7">${fmt(r.avgCheck)}</td>
                    <td style="padding:5px 8px;text-align:right;color:${lc(r.laborPct)};font-weight:600">${fmtP(r.laborPct)}</td>
                </tr>`;
            });
            html += `</tbody></table></div>`;
        }

        // Trend chart (week/month only)
        const trend = data.trend || [];
        if (trend.length > 1) {
            const chartId = `bk-drill-${Date.now()}`;
            html += `<div style="font-size:0.65rem;font-weight:800;text-transform:uppercase;letter-spacing:0.08em;opacity:0.35;margin:14px 0 6px">Revenue Trend</div>`;
            html += `<div class="chart-container"><canvas id="${chartId}" style="max-height:200px"></canvas></div>`;
            if (!agentChartData['bakery']) agentChartData['bakery'] = {};
            agentChartData['bakery'][chartId] = {
                type: 'line',
                title: 'Revenue',
                labels: trend.map(t => { const s2 = String(t.date); return `${s2.slice(4,6)}/${s2.slice(6,8)}`; }),
                datasets: [{ label: 'Revenue', data: trend.map(t => Number(t.revenue)), borderColor: accent, backgroundColor: accent + '22', fill: true, tension: 0.4, borderWidth: 2, pointRadius: 3, pointBackgroundColor: accent }],
            };
            setTimeout(() => reRenderCharts('bakery'), 80);
        }

        html += `</div></div>`;

        thread.insertAdjacentHTML('beforeend', html);
        agentThreads['bakery'] = (agentThreads['bakery'] || '') + html;
        thread.scrollTop = thread.scrollHeight;
        setTimeout(() => reRenderCharts('bakery'), 80);

    } catch (err) {
        console.error('[drillIntoPeriod]', err);
        document.getElementById(loadId)?.remove();
        thread.querySelectorAll('.bakery-period-card').forEach(b => b.disabled = false);
    }

    _drillInFlight = false;
}

// ─── Finance Dashboard ────────────────────────────────────────────────────────

// ─── Bakery Finance — AJAX-style tile ────────────────────────────────────────
// Same pattern as Sales: shell once, painters mutate by id, charts update in
// place via Chart.update(). Refresh interval = 20s (faster than the 15-min
// poller cadence — picks up freshly-ingested numbers within seconds).

let _finRefreshTimer = null;
let _finBriefSent    = false;

function stopFinRefresh() {
    if (_finRefreshTimer) { clearInterval(_finRefreshTimer); _finRefreshTimer = null; }
    _finBriefSent = false;
}

function renderFinanceDashboard() {
    const agentId = 'bakery-finance';
    const thread  = document.getElementById('chat-thread');
    if (!thread) return;

    const todayStr  = new Date().toLocaleDateString('en-US', { weekday: 'long', month: 'short', day: 'numeric' });
    const monthName = new Date().toLocaleDateString('en-US', { month: 'long', year: 'numeric' });

    const shellHtml = `
        <div class="msg msg-agent" id="fin-tile">
            <div class="msg-avatar">💰</div>
            <div class="msg-body msg-body-md">
                <span class="msg-sender">Finance Agent</span>
                <div class="md-h2">Financial Dashboard</div>
                <p style="opacity:0.45;font-size:0.8rem">Restaurant Bakery &amp; Cafe · 15 locations &nbsp;·&nbsp; <span id="fin-fetched-label">syncing…</span></p>

                <div id="fin-status-banner"></div>

                <div style="display:flex;align-items:center;gap:10px;margin:20px 0 10px;cursor:pointer;user-select:none" onclick="toggleTodayDrill('fin-today-drill','fin-today-chev')">
                    <div style="font-size:0.65rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.35;white-space:nowrap">Today</div>
                    <div style="flex:1;height:1px;background:rgba(255,255,255,0.07)"></div>
                    <div style="display:flex;align-items:center;gap:6px;background:rgba(0,184,148,0.1);border:1px solid rgba(0,184,148,0.2);border-radius:20px;padding:3px 10px">
                        <div style="font-size:0.68rem;color:rgba(255,255,255,0.6);white-space:nowrap">${todayStr}</div>
                        <svg id="fin-today-chev" width="16" height="16" viewBox="0 0 18 18" fill="none" style="flex-shrink:0;transition:transform .2s;transform:rotate(0deg)"><polyline points="5,7 9,11 13,7" stroke="#00b894" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"/></svg>
                    </div>
                </div>
                <div id="fin-today-kpis" style="display:grid;grid-template-columns:repeat(3,1fr);gap:10px"></div>
                <div id="fin-today-drill" data-open="0" style="max-height:0;opacity:0;overflow:hidden;transition:max-height .3s ease,opacity .3s ease,margin .3s ease"></div>

                ${finSectionHeader('This Week', '<span id="fin-week-label">…</span>')}
                <div id="fin-week-kpis" style="display:grid;grid-template-columns:repeat(4,1fr);gap:10px"></div>

                ${finSectionHeader('This Month', monthName)}
                <div id="fin-month-kpis" style="display:grid;grid-template-columns:repeat(4,1fr);gap:10px"></div>

                <div id="fin-trend-section" style="display:none">
                    ${finSectionHeader('Revenue Trend', 'This week · daily')}
                    <div class="chart-container"><canvas id="fin-trend-chart" style="max-height:220px"></canvas></div>
                </div>

                <div id="fin-ranking-section">
                    ${finSectionHeader('By Location', 'Month-to-date revenue')}
                    <div class="chart-container"><canvas id="fin-ranking-chart" style="max-height:280px"></canvas></div>
                </div>

                <div id="fin-labor-section" style="display:none">
                    ${finSectionHeader('Labor %', 'By location · month-to-date · target &lt; 35%')}
                    <div class="chart-container"><canvas id="fin-labor-chart" style="max-height:240px"></canvas></div>
                </div>

                ${finSectionHeader('Location Performance', 'Month-to-date')}
                <div style="overflow-x:auto;margin:4px 0 8px"><table style="width:100%;border-collapse:collapse;font-size:0.82rem">
                    <thead><tr style="border-bottom:1px solid rgba(255,255,255,0.1)">
                        <th style="text-align:left;padding:8px 10px;opacity:0.5;font-weight:600">Location</th>
                        <th style="text-align:right;padding:8px 10px;opacity:0.5;font-weight:600">Revenue</th>
                        <th style="text-align:right;padding:8px 10px;opacity:0.5;font-weight:600">Orders</th>
                        <th style="text-align:right;padding:8px 10px;opacity:0.5;font-weight:600">Avg Check</th>
                        <th style="text-align:right;padding:8px 10px;opacity:0.5;font-weight:600">Labor %</th>
                    </tr></thead>
                    <tbody id="fin-table-body"><tr><td colspan="5" style="padding:18px;text-align:center;opacity:0.5">Loading…</td></tr></tbody>
                </table></div>

                <div id="fin-insights-wrap" style="display:none">
                    ${finSectionHeader('Prescriptive Insights', 'Rule-based detection · LLM-written recommendations · refreshed every 30 min')}
                    <div id="fin-insights-grid" style="display:grid;grid-template-columns:1fr 1fr;gap:12px;margin:4px 0 12px"></div>
                </div>

                <hr class="md-hr">
                <p id="fin-brief-prompt" style="opacity:0.45;font-size:0.8rem">Ask me about cash reconciliation, deposit discrepancies, paidout anomalies, or P&amp;L for any period.</p>
            </div>
        </div>`;

    thread.innerHTML = shellHtml;
    agentThreads[agentId] = shellHtml;
    agentRendering[agentId] = false;
    agentChartData['bakery-finance'] = {};

    loadFinData();
    stopFinRefresh();
    _finRefreshTimer = setInterval(() => {
        if (currentAgent !== agentId) { stopFinRefresh(); return; }
        loadFinData();
    }, 20000);
}

function finSectionHeader(title, subtitle) {
    return `<div style="display:flex;align-items:baseline;gap:10px;margin:20px 0 10px">
        <div style="font-size:0.65rem;font-weight:800;text-transform:uppercase;letter-spacing:0.08em;opacity:0.35;white-space:nowrap">${title}</div>
        <div style="flex:1;height:1px;background:rgba(255,255,255,0.07)"></div>
        <div style="font-size:0.7rem;opacity:0.35;white-space:nowrap">${subtitle}</div>
    </div>`;
}

function _finFmt(n)    { return n == null ? '—' : '$' + Number(n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 }); }
function _finFmtN(n)   { return n == null ? '—' : Number(n).toLocaleString('en-US'); }
function _finFmtPct(n) { return n == null ? '—' : Number(n).toFixed(1) + '%'; }
function _finLaborColor(p) { return p == null ? '#8b8b8b' : p > 35 ? '#ff6b6b' : p > 30 ? '#f0a500' : '#00b894'; }
function _finFmtBD(num) {
    if (!num) return '';
    const s = String(num);
    return new Date(+s.slice(0,4), +s.slice(4,6)-1, +s.slice(6,8))
        .toLocaleDateString('en-US', { month: 'short', day: 'numeric' });
}
function _finKpiCard(label, value, color, sublabel) {
    return `<div style="background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.08);border-top:3px solid ${color};border-radius:12px;padding:12px 14px;min-width:0">
        <div style="font-size:1.3rem;font-weight:800;color:${color};letter-spacing:-0.5px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">${value}</div>
        <div style="font-size:0.7rem;opacity:0.45;margin-top:3px">${label}</div>
        ${sublabel ? `<div style="font-size:0.68rem;opacity:0.3;margin-top:1px">${sublabel}</div>` : ''}
    </div>`;
}

async function loadFinData() {
    const agentId = 'bakery-finance';
    if (currentAgent !== agentId) return;
    try {
        const [resp, insightsResp] = await Promise.all([
            fetch('/api/finance/dashboard'),
            fetch('/api/finance/insights').catch(() => null),
        ]);
        if (!resp.ok) throw new Error(`/api/finance/dashboard ${resp.status}`);
        const data = await resp.json();
        const insights = insightsResp?.ok ? await insightsResp.json() : null;

        paintFinFetchedLabel(data);
        paintFinStatusBanner(data);
        paintFinTodayKpis(data.windows?.today || {});
        paintFinWeekSection(data.windows?.week || {});
        paintFinMonthSection(data.windows?.month || {});
        paintFinTrend(data.trend || []);
        paintFinRanking(data.ranking || []);
        paintFinLabor(data.ranking || []);
        paintFinTable(data.ranking || []);
        paintFinInsights(insights);
        maybeFireFinBrief(data);

        const tile = document.getElementById('fin-tile');
        if (tile) agentThreads[agentId] = tile.outerHTML;
    } catch (err) {
        console.error('[finance] load failed:', err);
    }
}

function paintFinFetchedLabel(data) {
    const el = document.getElementById('fin-fetched-label');
    if (!el) return;
    const fetchedAt = data.fetchedAt ? new Date(data.fetchedAt) : new Date();
    el.textContent = `updated ${formatRelativeTime(fetchedAt)}`;
}

function paintFinStatusBanner(data) {
    const el = document.getElementById('fin-status-banner');
    if (!el) return;
    const isR365Only  = data.dataSource === 'r365';
    const isLiveToast = data.dataSource === 'live-toast';
    if (isR365Only) {
        el.innerHTML = `<div style="background:rgba(240,165,0,0.1);border:1px solid rgba(240,165,0,0.3);border-radius:10px;padding:8px 14px;margin-bottom:12px;font-size:0.8rem;color:#f0a500">⏳ <strong>R365 data</strong> — Toast POS syncing in background. Order counts and tips will appear shortly.</div>`;
    } else if (isLiveToast) {
        el.innerHTML = `<div style="background:rgba(74,144,217,0.1);border:1px solid rgba(74,144,217,0.3);border-radius:10px;padding:8px 14px;margin-bottom:12px;font-size:0.8rem;color:#4a90d9">⚡ <strong>Live data</strong> — Pulled directly from Toast POS. Background sync in progress — labor % and trends will populate shortly.</div>`;
    } else {
        el.innerHTML = '';
    }
}

function paintFinTodayKpis(td) {
    const el = document.getElementById('fin-today-kpis');
    if (!el) return;
    el.innerHTML = _finKpiCard('Revenue', _finFmt(td.totalRevenue), '#00b894')
                 + _finKpiCard('Orders',  _finFmtN(td.totalOrders), '#4a90d9')
                 + _finKpiCard('Avg Check', _finFmt(td.avgCheck),   '#a78bfa');
}

function paintFinWeekSection(wk) {
    const lbl = document.getElementById('fin-week-label');
    if (lbl) lbl.textContent = wk.weekStart ? `${_finFmtBD(wk.weekStart)} – today` : 'This Week';
    const el = document.getElementById('fin-week-kpis');
    if (!el) return;
    const c = _finLaborColor(wk.laborPct);
    el.innerHTML = _finKpiCard('Revenue',   _finFmt(wk.totalRevenue), '#00b894')
                 + _finKpiCard('Orders',    _finFmtN(wk.totalOrders),  '#4a90d9')
                 + _finKpiCard('Avg Check', _finFmt(wk.avgCheck),      '#a78bfa')
                 + _finKpiCard('Labor %',   _finFmtPct(wk.laborPct),   c, wk.laborPct == null ? 'R365 syncing' : null);
}

function paintFinMonthSection(mo) {
    const el = document.getElementById('fin-month-kpis');
    if (!el) return;
    const c = _finLaborColor(mo.laborPct);
    el.innerHTML = _finKpiCard('Revenue',   _finFmt(mo.totalRevenue), '#00b894')
                 + _finKpiCard('Orders',    _finFmtN(mo.totalOrders),  '#4a90d9')
                 + _finKpiCard('Avg Check', _finFmt(mo.avgCheck),      '#a78bfa')
                 + _finKpiCard('Labor %',   _finFmtPct(mo.laborPct),   c, mo.laborPct == null ? 'R365 syncing' : null);
}

function paintFinTrend(trend) {
    const section = document.getElementById('fin-trend-section');
    if (!section) return;
    if (!trend || trend.length <= 1) { section.style.display = 'none'; return; }
    section.style.display = '';
    const config = {
        type: 'line',
        title: 'Daily Revenue',
        labels: trend.map(t => { const s = String(t.date); return `${s.slice(4,6)}/${s.slice(6,8)}`; }),
        datasets: [{
            label: 'Revenue',
            data: trend.map(t => Number(t.revenue)),
            borderColor: '#00b894',
            backgroundColor: 'rgba(0,184,148,0.1)',
            fill: true, tension: 0.4, borderWidth: 2, pointRadius: 4,
            pointBackgroundColor: '#00b894',
        }],
    };
    agentChartData['bakery-finance']['fin-trend-chart'] = config;
    const canvas = document.getElementById('fin-trend-chart');
    if (canvas) renderChartFromConfig(canvas, config);
}

function paintFinRanking(ranking) {
    const r = (ranking || []).slice(0, 15);
    const config = {
        type: 'bar',
        title: 'Revenue by Location (MTD)',
        labels: r.map(x => x.location),
        datasets: [{
            label: 'Revenue',
            data: r.map(x => x.totalRevenue || 0),
            backgroundColor: r.map((_, i) => `hsl(${(i * 23) % 360}, 65%, 55%)`),
            borderRadius: 6,
        }],
    };
    agentChartData['bakery-finance']['fin-ranking-chart'] = config;
    const canvas = document.getElementById('fin-ranking-chart');
    if (canvas) renderChartFromConfig(canvas, config);
}

function paintFinLabor(ranking) {
    const section = document.getElementById('fin-labor-section');
    if (!section) return;
    const data = (ranking || []).filter(r => r.laborPct !== null && r.laborPct > 0);
    if (data.length === 0) { section.style.display = 'none'; return; }
    section.style.display = '';
    const config = {
        type: 'bar',
        title: 'Labor % by Location',
        labels: data.map(r => r.location),
        datasets: [{
            label: 'Labor %',
            data: data.map(r => r.laborPct),
            backgroundColor: data.map(r => _finLaborColor(r.laborPct)),
            borderRadius: 6,
        }],
        yOptions: { suggestedMin: 0, suggestedMax: 50, ticks: { callback: v => v + '%' } },
    };
    agentChartData['bakery-finance']['fin-labor-chart'] = config;
    const canvas = document.getElementById('fin-labor-chart');
    if (canvas) renderChartFromConfig(canvas, config);
}

function paintFinTable(ranking) {
    const tbody = document.getElementById('fin-table-body');
    if (!tbody) return;
    if (!ranking || ranking.length === 0) {
        tbody.innerHTML = `<tr><td colspan="5" style="padding:18px;text-align:center;opacity:0.5">No location data yet — Toast ingest is running.</td></tr>`;
        return;
    }
    let html = '';
    for (let i = 0; i < ranking.length; i++) {
        const r = ranking[i];
        const lc = _finLaborColor(r.laborPct);
        const stripe = i % 2 === 0 ? 'rgba(255,255,255,0.02)' : 'transparent';
        html += `<tr style="background:${stripe};border-bottom:1px solid rgba(255,255,255,0.04)">
            <td style="padding:7px 10px;font-weight:600">${i + 1}. ${r.location}</td>
            <td style="padding:7px 10px;text-align:right;color:#00b894">${_finFmt(r.totalRevenue)}</td>
            <td style="padding:7px 10px;text-align:right;opacity:0.7">${_finFmtN(r.totalOrders)}</td>
            <td style="padding:7px 10px;text-align:right;opacity:0.7">${_finFmt(r.avgCheck)}</td>
            <td style="padding:7px 10px;text-align:right;color:${lc};font-weight:700">${_finFmtPct(r.laborPct)}</td>
        </tr>`;
    }
    tbody.innerHTML = html;
}

// Prescriptive insights — rule-based detection + LLM-generated recommendation.
// New shape from /api/finance/insights: { cards: InsightCard[], generatedAt }.
// Old card shapes (laborAlerts/revenuePatterns/bestDays) are gone.
function paintFinInsights(insights) {
    const wrap = document.getElementById('fin-insights-wrap');
    const grid = document.getElementById('fin-insights-grid');
    if (!wrap || !grid) return;

    const cards = insights?.cards;
    if (!Array.isArray(cards) || cards.length === 0) {
        // Show an explicit "all clear" state so the section doesn't look broken.
        wrap.style.display = '';
        grid.innerHTML = `
            <div style="grid-column:1 / -1;background:rgba(0,184,148,0.06);border:1px solid rgba(0,184,148,0.2);border-radius:12px;padding:18px 20px;text-align:center">
                <div style="font-weight:700;color:#00b894;font-size:0.95rem">✓ No prescriptive alerts</div>
                <div style="font-size:0.8rem;opacity:0.6;margin-top:4px">Labor, cash control, OT risk, SPLH and revenue baselines all within tolerance.</div>
            </div>`;
        return;
    }

    const KIND_META = {
        labor_alert:      { icon: '⚠️', label: 'Labor Alert' },
        cash_flag:        { icon: '💵', label: 'Cash Control' },
        revenue_anomaly:  { icon: '📉', label: 'Revenue Dip' },
        ot_risk:          { icon: '⏰', label: 'OT Risk' },
        splh_opportunity: { icon: '📊', label: 'SPLH Opportunity' },
    };
    const SEV_COLOR = {
        critical: { border: '#ff6b6b', tint: 'rgba(255,107,107,0.08)', text: '#ff6b6b' },
        warning:  { border: '#f0a500', tint: 'rgba(240,165,0,0.08)',   text: '#f0a500' },
        info:     { border: '#4a90d9', tint: 'rgba(74,144,217,0.08)',  text: '#4a90d9' },
    };

    let html = '';
    for (const c of cards) {
        const meta  = KIND_META[c.kind] || { icon: '•', label: c.kind };
        const color = SEV_COLOR[c.severity] || SEV_COLOR.info;
        const supportEntries = Object.entries(c.supportingData || {})
            .filter(([k, v]) => k !== 'worst_3' && k !== 'same_dow_history' && typeof v !== 'object')
            .slice(0, 4)
            .map(([k, v]) => `<span style="display:inline-block;font-size:0.65rem;padding:2px 7px;background:rgba(255,255,255,0.05);border-radius:4px;margin-right:4px;opacity:.75">${escapeHtml(k)}: ${escapeHtml(String(v))}</span>`)
            .join('');

        html += `
            <div style="background:${color.tint};border:1px solid ${color.border}40;border-left:3px solid ${color.border};border-radius:12px;padding:14px 16px">
                <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:10px;margin-bottom:6px">
                    <div style="font-weight:700;font-size:0.88rem;color:${color.text};line-height:1.35">${meta.icon} ${escapeHtml(c.title)}</div>
                    <span style="font-size:0.62rem;padding:2px 7px;background:${color.border}25;color:${color.text};border-radius:4px;font-weight:700;text-transform:uppercase;letter-spacing:.06em;white-space:nowrap">${c.severity}</span>
                </div>
                <div style="font-size:0.85rem;line-height:1.5;margin-bottom:8px">${escapeHtml(c.recommendation)}</div>
                ${supportEntries ? `<div style="display:flex;flex-wrap:wrap;gap:0">${supportEntries}</div>` : ''}
            </div>`;
    }

    wrap.style.display = '';
    grid.innerHTML = html;
}

function maybeFireFinBrief(_data) {
    if (_finBriefSent) return;
    if ((!_data.ranking || _data.ranking.length === 0) && !_data.windows?.today?.totalRevenue) return;
    _finBriefSent = true;
    const prompt = document.getElementById('fin-brief-prompt');
    if (prompt) prompt.style.opacity = '0.65';
    // Brief intentionally short for finance — KPIs are self-explanatory; user
    // engages with chat for analysis. The original code fired a brief but the
    // shell already shows all the numbers; double-rendering is noise.
}


// ─── Sportsbook Finance — Winin Deposit Ledger ───────────────────────────────
// Live reconciliation ledger. Automation agent (VM) POSTs proposals; this tile
// shows them to Carlos with Approve/Reject buttons. Approvals queue the worker
// executor to complete the deposit in IWCS via Citrix and record the result.

let _wininRefreshTimer = null;   // setInterval handle for auto-refresh
let _wininInFlight     = {};     // { proposalId: true } while a button action is pending
let _wininLastLoadedAt = null;   // timestamp of last successful fetch
// Latest /api/winin/reconcile/status payload. Drives the BACKLOG tile's
// subtitle ("last reconcile X min ago · Y matched") so the operator can
// see whether the displayed backlog is IWCS-reconciled or local-only.
let _wininReconcileStatus = null;

/** Build the BACKLOG tile subtitle from the latest reconcile status.
 *  Three states:
 *    • reconcile never ran (boot, refresh failed) → "pending + approved"
 *      (matches legacy semantics — local pending+approved, IWCS unknown)
 *    • reconcile ran but sidecar endpoint not implemented → mark explicitly
 *    • reconcile ran successfully → "X min ago · Y matched (Z reconciled $)"
 */
function _reconcileSubtitle() {
    const s = _wininReconcileStatus;
    if (!s || !s.result) return 'pending + approved';
    const r = s.result;
    const startedAt = s.startedAt ? new Date(s.startedAt) : null;
    const ageMin = startedAt ? Math.floor((Date.now() - startedAt.getTime()) / 60_000) : null;
    const ageLabel = ageMin == null ? '' :
        ageMin < 1 ? 'just now' :
        ageMin === 1 ? '1 min ago' :
        `${ageMin} min ago`;
    // Latch-tripped — sidecar is refusing every credentialed endpoint
    // with HTTP 503 until restart. Highest-priority signal; outranks
    // endpointImplemented because both will be false in this state.
    if (r.sidecarError && r.sidecarError.includes('[AUTH_LATCH_TRIPPED]')) {
        return `⚠ sidecar auth latch tripped · needs restart (${ageLabel})`;
    }
    if (!r.endpointImplemented) {
        // Reconcile ran but the sidecar /list-recent-deposits stub isn't
        // wired against real IWCS yet. The backlog count is local-only —
        // an upper bound. Surface that explicitly.
        return `local upper bound · IWCS query not wired (${ageLabel})`;
    }
    const matched = (r.matches || []).length;
    if (matched === 0) {
        return `IWCS-reconciled · ${ageLabel} · 0 matched`;
    }
    return `IWCS-reconciled · ${ageLabel} · ${matched} matched in window`;
}

function stopWininRefresh() {
    if (_wininRefreshTimer) {
        clearInterval(_wininRefreshTimer);
        _wininRefreshTimer = null;
    }
}

function renderWininLedger() {
    const agentId = 'sportsbook-finance';
    const thread  = document.getElementById('chat-thread');
    if (!thread) return;

    const shellHtml = `
        <div class="msg msg-agent" id="winin-ledger">
            <div class="msg-avatar">💰</div>
            <div class="msg-body">
                <span class="msg-sender">Sportsbook Finance Agent</span>
                <div style="margin-top:12px">
                    <div style="font-size:0.78rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.35;margin-bottom:6px">Winin Deposit Ledger</div>
                    <p style="font-size:0.9rem;opacity:0.7;margin-bottom:16px">
                        Deposit emails are verified against IWCS by the automation agent on the Winin VM.
                        Approve to queue the IWCS deposit; the worker completes it via Citrix and records
                        the transaction. Mismatches (phone not found, name doesn't match) cannot be approved.
                    </p>
                    <div id="winin-summary" style="margin-bottom:14px"></div>
                    <div id="winin-table-wrap" style="background:rgba(0,0,0,0.25);border:1px solid rgba(255,255,255,0.07);border-radius:12px;padding:0;overflow:hidden">
                        <div id="winin-table-inner" style="min-height:120px;display:flex;align-items:center;justify-content:center;padding:28px;color:rgba(255,255,255,0.4);font-size:0.85rem">
                            Loading ledger…
                        </div>
                    </div>
                    <div id="winin-footer" style="margin-top:10px;font-size:0.72rem;opacity:0.35;display:flex;justify-content:space-between;align-items:center"></div>
                </div>
            </div>
        </div>`;

    thread.innerHTML = shellHtml;
    agentThreads[agentId] = shellHtml;
    agentRendering[agentId] = false;

    // Immediate first load, then schedule refresh
    loadWininLedger();
    stopWininRefresh();
    _wininRefreshTimer = setInterval(() => {
        if (currentAgent !== 'sportsbook-finance') {
            stopWininRefresh();
            return;
        }
        loadWininLedger();
    }, 4000);
}

async function loadWininLedger() {
    const agentId = 'sportsbook-finance';
    if (currentAgent !== agentId) return;

    try {
        // Before loading the ledger we check whether a deposit inbox is
        // configured. If not, show the connect flow — no point fetching an
        // empty ledger and leaving the user wondering why.
        const cfgResp = await fetch('/api/winin/emails/config');
        if (cfgResp.status === 401) {
            renderWininError('Session expired. Refresh the page to sign in again.');
            return;
        }
        if (!cfgResp.ok) throw new Error(`emails/config ${cfgResp.status}`);
        const cfg = await cfgResp.json();
        if (!cfg.configured || !cfg.tokenPresent) {
            renderWininInboxSetup(cfg);
            return;
        }

        const [summaryResp, listResp] = await Promise.all([
            fetch('/api/winin/deposits/summary'),
            fetch('/api/winin/deposits?limit=200'),
        ]);

        if (summaryResp.status === 401 || listResp.status === 401) {
            renderWininError('Session expired. Refresh the page to sign in again.');
            return;
        }
        if (!summaryResp.ok) throw new Error(`summary ${summaryResp.status}`);
        if (!listResp.ok)    throw new Error(`list ${listResp.status}`);

        const summary = await summaryResp.json();
        const { deposits } = await listResp.json();

        _wininLastLoadedAt = new Date();
        renderWininConnectedBanner(cfg);
        // CFO-grade tile strip replaces the legacy raw-status counts.
        // Pulls a richer aggregation (volume, source mix, SLA, trend, queue).
        // Tier 2/3 (IWCS balances + P&L) render as "—" placeholders until
        // the Citrix worker writes the underlying Mongo collections.
        try {
            // Fetch CFO dashboard + reconcile status in parallel so the
            // BACKLOG tile's subtitle ("last reconcile X min ago · Y matched")
            // is consistent with the count it sits under.
            const [cfoResp, recResp] = await Promise.all([
                fetch('/api/winin/cfo/dashboard?days=30'),
                fetch('/api/winin/reconcile/status').catch(() => null),
            ]);
            if (recResp && recResp.ok) {
                try { _wininReconcileStatus = await recResp.json(); } catch { _wininReconcileStatus = null; }
            }
            if (cfoResp.ok) {
                renderWininCfoDashboard(await cfoResp.json());
            } else {
                // Fall back to legacy tile strip if the new endpoint fails.
                renderWininSummary(summary);
            }
        } catch {
            renderWininSummary(summary);
        }
        renderWininTable(deposits);
        updateWininFooter(summary.total);
        // Refresh cached HTML so switching away/back shows the latest snapshot
        const ledgerEl = document.getElementById('winin-ledger');
        if (ledgerEl) agentThreads[agentId] = ledgerEl.outerHTML;
    } catch (err) {
        console.error('[winin] ledger load failed:', err);
        renderWininError(`Failed to load ledger: ${err.message || err}`);
    }
}

// ─── CFO-grade Sportsbook Finance dashboard ───────────────────────────────
// Replaces the legacy 7-tile strip (pending/approved/executed/rejected/failed/
// total/match-rate) with a CFO-readable layout: today's volume + posted +
// backlog + SLA on top, source mix + 7-day trend below, reconciliation queue
// already exists in the table further down. Tier 2/3 (IWCS trading balances,
// hold %, net win) render as "—" with a tooltip until the Citrix worker fills
// those collections. Single read → single paint, no flicker.
function renderWininCfoDashboard(d) {
    const host = document.getElementById('winin-summary');
    if (!host) return;

    const fmt$  = (cents) => cents == null ? '—' : `$${(cents / 100).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
    const fmtN  = (n)     => n == null ? '—' : n.toLocaleString();
    const fmtPct = (p)    => p == null ? '—' : `${p.toFixed(1)}%`;
    const fmtSla = (ms)   => {
        if (ms == null) return '—';
        const mins = Math.round(ms / 60_000);
        if (mins < 60) return `${mins} min`;
        const hr = (mins / 60).toFixed(1);
        return `${hr} hr`;
    };

    const tile = (label, value, sub, tip) => `
        <div title="${tip || ''}" style="flex:1;min-width:140px;background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.06);border-radius:10px;padding:10px 14px">
            <div style="font-size:0.66rem;text-transform:uppercase;letter-spacing:0.06em;opacity:0.45;margin-bottom:4px">${label}</div>
            <div style="font-size:1.1rem;font-weight:800;font-variant-numeric:tabular-nums">${value}</div>
            ${sub ? `<div style="font-size:0.7rem;opacity:0.55;margin-top:2px">${sub}</div>` : ''}
        </div>`;

    // Source-mix as a horizontal stacked bar (visual donut would be heavy; bar
    // is cleaner for ≤4 sources). Width-proportional to total cents per source.
    const totalMixCents = d.sourceMix.reduce((s, r) => s + r.totalCents, 0) || 1;
    const colors = { 'ATH Movil': '#00b894', 'Cash App': '#7fa9ff', 'unknown': '#f0a500', 'quarantine': '#ff6b6b' };
    const mixBar = d.sourceMix.length > 0 ? `
        <div style="display:flex;height:6px;border-radius:3px;overflow:hidden;background:rgba(255,255,255,0.04);margin-top:6px">
            ${d.sourceMix.map(r => `<div title="${escapeHtml(r.source)}: ${fmt$(r.totalCents)} (${r.count})" style="width:${(r.totalCents / totalMixCents * 100).toFixed(1)}%;background:${colors[r.source] || '#888'}"></div>`).join('')}
        </div>
        <div style="display:flex;flex-wrap:wrap;gap:8px;margin-top:6px;font-size:0.7rem">
            ${d.sourceMix.map(r => `<span><span style="display:inline-block;width:8px;height:8px;border-radius:2px;background:${colors[r.source] || '#888'};margin-right:4px"></span>${escapeHtml(r.source)} <b>${fmt$(r.totalCents)}</b> · ${r.count}</span>`).join('')}
        </div>` : '<div style="opacity:0.4;font-size:0.74rem;margin-top:4px">No deposit data in window yet.</div>';

    // 7-day sparkline of the most-recent 7 days of the trend buckets.
    // SVG; height 28 px; auto-scale Y to max.
    const last7 = d.trend.slice(-7);
    const maxCents = Math.max(1, ...last7.map(b => b.totalCents));
    const sparkPoints = last7.map((b, i) => {
        const x = i * (100 / Math.max(1, last7.length - 1));
        const y = 28 - (b.totalCents / maxCents) * 26;
        return `${x.toFixed(1)},${y.toFixed(1)}`;
    }).join(' ');
    const spark = `
        <svg viewBox="0 0 100 28" preserveAspectRatio="none" style="width:100%;height:32px;display:block">
            <polyline points="${sparkPoints}" fill="none" stroke="#7fa9ff" stroke-width="1.5" />
        </svg>
        <div style="display:flex;justify-content:space-between;font-size:0.66rem;opacity:0.45;margin-top:2px">
            <span>${escapeHtml(last7[0]?.date ?? '')}</span><span>${escapeHtml(last7[last7.length - 1]?.date ?? '')}</span>
        </div>`;

    host.innerHTML = `
        <!-- Row 1: today's tiles -->
        <div style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:10px">
            ${tile('RECEIVED TODAY',     `${fmt$(d.today.received.totalCents)} <span style="font-size:0.74rem;opacity:0.55">· ${fmtN(d.today.received.count)}</span>`, null, 'Deposits proposed (any status) today, Puerto Rico local time.')}
            ${tile('POSTED TODAY',       `${fmt$(d.today.posted.totalCents)} <span style="font-size:0.74rem;opacity:0.55">· ${fmtN(d.today.posted.count)}</span>`, null, 'Deposits executed in IWCS today.')}
            ${tile('BACKLOG',            `${fmt$(d.today.backlog.totalCents)} <span style="font-size:0.74rem;opacity:0.55">· ${fmtN(d.today.backlog.count)}</span>`, _reconcileSubtitle(), 'TRUE backlog after reconciliation = emails received − deposits actually in IWCS. The reconcile poller runs every 10 min; matches (idempotencyKey hard-match OR phone+amount+±2hr soft-match) flip rows to executed. If the sidecar /list-recent-deposits endpoint is not reachable, this falls back to local pending+approved count and the subtitle marks that explicitly.')}
            ${tile('SLA (p50 → p95)',    `${fmtSla(d.today.sla.p50Ms)} <span style="font-size:0.74rem;opacity:0.55">→ ${fmtSla(d.today.sla.p95Ms)}</span>`, `n=${d.today.sla.n}`, 'receivedAt → executedAt for today\'s posted deposits.')}
        </div>

        <!-- Row 2: source mix + sparkline side by side -->
        <div style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:10px">
            <div style="flex:2;min-width:280px;background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.06);border-radius:10px;padding:10px 14px">
                <div style="font-size:0.66rem;text-transform:uppercase;letter-spacing:0.06em;opacity:0.45;margin-bottom:4px">SOURCE MIX (${d.windowDays}d)</div>
                ${mixBar}
            </div>
            <div style="flex:1;min-width:200px;background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.06);border-radius:10px;padding:10px 14px">
                <div style="font-size:0.66rem;text-transform:uppercase;letter-spacing:0.06em;opacity:0.45;margin-bottom:4px">7-DAY VOLUME</div>
                ${spark}
            </div>
        </div>

        <!-- Row 3: Tier 2/3 placeholders (IWCS balances + P&L) — render with
             "—" + tooltip until the Citrix worker writes the source collections.
             Showing them with the right label communicates "this is coming"
             and tells a CFO what they're going to see when it's live. -->
        <div style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:4px;opacity:${d.iwcs.tradingBalanceCents == null ? '0.55' : '1'}">
            ${tile('TRADING BALANCE',  fmt$(d.iwcs.tradingBalanceCents),   d.iwcs.tradingBalanceCents == null ? 'awaiting IWCS read' : null, 'Sum of trading balances across all open customer accounts. From the IWCS Customer Services list.')}
            ${tile('PROMO BALANCE',    fmt$(d.iwcs.promoBalanceCents),     d.iwcs.promoBalanceCents == null ? 'awaiting IWCS read' : null,  'Outstanding promotional credits, system-wide.')}
            ${tile('OPEN ACCOUNTS',    fmtN(d.iwcs.openAccounts),          d.iwcs.openAccounts == null ? 'awaiting IWCS read' : null,       'Customer accounts with status=Open.')}
            ${tile('HANDLE / NET WIN', `${fmt$(d.pnl.handleCents)} → ${fmt$(d.pnl.netWinCents)}`, d.pnl.handleCents == null ? 'awaiting IWCS ad-hoc P&L' : `hold ${fmtPct(d.pnl.holdPercent)}`, 'Total handle (bets placed) → net win after payouts. Hold % = net_win / handle. From the IWCS Ad-Hoc Profit and Loss report.')}
        </div>
        <div style="font-size:0.66rem;opacity:0.4;margin-top:4px">Auto-refreshes every 4s · CFO view (Tier 1 live, Tier 2/3 awaiting Citrix worker)</div>
    `;
}

// Show the "connect your deposit inbox" setup screen when no Gmail account
// is yet linked + designated as the Winin source. Clicking the button opens
// Google's OAuth consent page; on success the backend stores the refresh
// token and the user returns here to see the ledger.
function renderWininInboxSetup(cfg) {
    const host = document.getElementById('winin-table-wrap');
    const summary = document.getElementById('winin-summary');
    if (!host) return;
    if (summary) summary.innerHTML = '';
    const reason = cfg.configured && !cfg.tokenPresent
        ? `The previously-connected inbox <b>${escapeHtml(cfg.address || '')}</b> lost its authorization token and needs to be reconnected.`
        : 'No deposit inbox has been connected yet. The Winin automation agent needs Gmail access to the accounting mailbox (typically <code>accounting@winpr.*</code>) so it can read incoming deposit emails and drive the IWCS lookup.';
    host.innerHTML = `
        <div style="padding:32px 36px;max-width:640px;margin:0 auto">
          <div style="font-size:0.78rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.35;margin-bottom:10px">Setup required</div>
          <h3 style="font-size:1.15rem;font-weight:700;margin:0 0 10px">Connect the Winin deposit inbox</h3>
          <p style="font-size:0.9rem;opacity:0.75;line-height:1.5;margin-bottom:18px">${reason}</p>
          <ul style="font-size:0.85rem;opacity:0.7;line-height:1.7;margin-bottom:22px;padding-left:22px">
            <li>Sign in with the Google account that owns the deposit inbox (not your personal account).</li>
            <li>Grant read + modify permissions — the worker marks processed emails as read so they don't reappear.</li>
            <li>Tokens are stored securely and auto-refresh. You won't need to re-consent.</li>
          </ul>
          <button onclick="connectWininInbox()"
             style="background:#00b894;color:#0c0f14;border:none;border-radius:10px;padding:10px 22px;font-size:0.88rem;font-weight:800;cursor:pointer;letter-spacing:0.02em">
            Connect deposit inbox &rarr;
          </button>
          <div style="margin-top:16px;font-size:0.72rem;opacity:0.45">Uses Google OAuth 2.0 · refresh token stored server-side · revoke any time at myaccount.google.com/permissions</div>
        </div>`;
    // Clear the ledger footer so "auto-refreshes every 4s" doesn't linger
    const footer = document.getElementById('winin-footer');
    if (footer) footer.innerHTML = '';
}

async function connectWininInbox() {
    try {
        const r = await fetch('/api/winin/emails/connect-url');
        if (!r.ok) {
            const err = await r.json().catch(() => ({}));
            alert(`Failed to start OAuth: ${err.error || r.status}`);
            return;
        }
        const { url } = await r.json();
        // Navigate the top-level window to the OAuth consent page. After
        // Google bounces back to /auth/google/callback, the user lands on
        // the connected-success page and can return to the dashboard.
        window.location.href = url;
    } catch (err) {
        alert(`Failed to start OAuth: ${err.message || err}`);
    }
}

// Small banner above the summary strip showing which inbox is feeding the
// ledger AND the autonomous poller's live status. Per Travis 2026-05-13: the
// agent should fire off when you open the panel, not when you click a button.
// So the prominent "Process" button is gone — the server-side poller runs
// every 180s on its own (see src/winin/poller.ts). This banner reads
// /api/winin/poller/status every 4s and surfaces last-sweep outcome inline.
function renderWininConnectedBanner(cfg) {
    const summary = document.getElementById('winin-summary');
    if (!summary || !cfg || !cfg.configured) return;
    const existing = document.getElementById('winin-source-banner');
    if (existing) existing.remove();
    const banner = document.createElement('div');
    banner.id = 'winin-source-banner';
    banner.style.cssText = 'display:flex;align-items:center;gap:10px;margin-bottom:10px;font-size:0.78rem;opacity:0.85;flex-wrap:wrap';
    banner.innerHTML = `
        <span style="padding:3px 10px;border-radius:10px;background:rgba(0,184,148,0.12);color:#00b894;font-weight:600">● connected</span>
        <span style="opacity:0.7">Reading deposit emails from <b>${escapeHtml(cfg.address)}</b></span>
        <span id="winin-poller-status"
              title="The deposit-ingest LangGraph runs autonomously every 180s. No button-clicking needed — open the agent and watch the tiles fill in."
              style="display:inline-flex;align-items:center;gap:6px;padding:3px 10px;border-radius:10px;background:rgba(120,160,255,0.10);color:#7fa9ff;font-weight:600;font-variant-numeric:tabular-nums">
            <span class="winin-poller-dot" style="display:inline-block;width:7px;height:7px;border-radius:50%;background:#7fa9ff;opacity:0.5"></span>
            <span class="winin-poller-text">Loading status…</span>
        </span>
        <a href="#" id="winin-force-link" onclick="forceWininSweep();return false;"
           title="Force an immediate sweep right now instead of waiting for the next scheduled tick. Rarely needed — the autonomous poller already runs every 180s."
           style="font-size:0.70rem;color:#7fa9ff;text-decoration:none;opacity:0.7">force sweep now</a>
        <a href="#" id="winin-preview-link" onclick="previewWininInbox();return false;"
           title="Read-only: pull the most recent unread emails and show the source-router verdict. No proposals created."
           style="font-size:0.70rem;color:#7fa9ff;text-decoration:none;opacity:0.7">👁 preview</a>
        <span style="opacity:0.5">· <a href="#" onclick="disconnectWininInbox();return false;" style="color:#ff6b6b;text-decoration:none">disconnect</a></span>
    `;
    summary.parentNode.insertBefore(banner, summary);
    // Kick off the live-status updater. refreshWininPollerStatus is idempotent
    // and self-terminating once the banner is removed (e.g. switching agents).
    refreshWininPollerStatus();
}

let _wininPollerStatusTimer = null;

/** Read /api/winin/poller/status and update the banner's status chip. Auto-
 *  reschedules itself every 4s while the chip is on the page. Polling stops
 *  naturally when the user navigates away (the chip vanishes → next tick
 *  finds nothing to update and clears its own timer). */
async function refreshWininPollerStatus() {
    if (_wininPollerStatusTimer) { clearTimeout(_wininPollerStatusTimer); _wininPollerStatusTimer = null; }
    const chip = document.getElementById('winin-poller-status');
    if (!chip) return;   // banner gone — stop polling
    try {
        const r = await fetch('/api/winin/poller/status');
        if (r.ok) {
            const s = await r.json();
            paintWininPollerStatus(s);
        }
    } catch (err) {
        // Network blip — keep the last paint up; try again on the next tick.
        console.warn('[winin-poller-status]', err);
    }
    // Self-reschedule only if the chip is still on the page.
    if (document.getElementById('winin-poller-status')) {
        _wininPollerStatusTimer = setTimeout(refreshWininPollerStatus, 4000);
    }
}

/** Paint one tick of poller status into the banner chip. Status shape comes
 *  straight from getWininPollerStatus() in src/winin/poller.ts:
 *    { running, intervalMs, batchLimit, inFlight, lastResult } */
function paintWininPollerStatus(s) {
    const dot  = document.querySelector('#winin-poller-status .winin-poller-dot');
    const text = document.querySelector('#winin-poller-status .winin-poller-text');
    if (!dot || !text) return;

    if (!s.running) {
        dot.style.background = '#666';
        dot.style.opacity    = '0.5';
        text.textContent = 'poller idle';
        return;
    }
    if (s.inFlight) {
        dot.style.background = '#7fa9ff';
        dot.style.opacity    = '1';
        dot.style.animation  = 'wininPollerPulse 1.2s ease-in-out infinite';
        text.textContent = 'sweeping now…';
        return;
    }
    dot.style.animation  = '';

    const intervalSec = Math.round(s.intervalMs / 1000);
    if (!s.lastResult) {
        dot.style.background = '#7fa9ff';
        dot.style.opacity    = '0.6';
        text.textContent = `● live · every ${intervalSec}s · first sweep starting…`;
        return;
    }

    const r = s.lastResult;
    const ageSec = Math.max(0, Math.round((Date.now() - new Date(r.finishedAt).getTime()) / 1000));
    const ageStr = ageSec < 60 ? `${ageSec}s ago` : `${Math.round(ageSec / 60)}m ago`;

    // Color + label by outcome class.
    if (r.errorMessage) {
        dot.style.background = '#ff6b6b';
        dot.style.opacity    = '1';
        text.textContent = `● live · last sweep ${ageStr} · error: ${r.errorMessage.slice(0, 60)}`;
        return;
    }
    if (r.skipped) {
        dot.style.background = '#f0a500';
        dot.style.opacity    = '0.9';
        const reason = r.skipped === 'no_source'         ? 'no inbox connected'
                     : r.skipped === 'no_token'          ? 'token expired'
                     : r.skipped === 'previous_in_flight' ? 'overlap'
                     : r.skipped;
        text.textContent = `● live · last sweep ${ageStr} · skipped (${reason})`;
        return;
    }
    const oc = r.byOutcome || {};
    const created     = oc.created || 0;
    const updated     = oc.updated || 0;
    const quarantined = oc.quarantined || 0;
    const parts = [];
    if (created)     parts.push(`${created} created`);
    if (updated)     parts.push(`${updated} updated`);
    if (quarantined) parts.push(`${quarantined} quarantined`);
    const detail = parts.length ? parts.join(' · ') : `${r.fetched || 0} fetched`;
    dot.style.background = '#00b894';
    dot.style.opacity    = '1';
    text.textContent = `● live · last sweep ${ageStr} · ${detail}`;
}

/** Force-sweep link handler. Same code path as a scheduled tick — single-
 *  flight protection in the poller guarantees no overlap with a tick already
 *  in progress. Used only when an operator wants to see immediate results. */
async function forceWininSweep() {
    const link = document.getElementById('winin-force-link');
    if (link) { link.textContent = 'sweeping…'; link.style.opacity = '0.4'; }
    try {
        const r = await fetch('/api/winin/emails/process-now?limit=25', { method: 'POST' });
        // Don't render a per-message table any more — the live status chip
        // already conveys the outcome. Just refresh the dashboard so the
        // operator sees the new tiles immediately.
        if (r.ok && typeof loadWininLedger === 'function') loadWininLedger();
    } catch (err) {
        console.error('[forceWininSweep]', err);
    } finally {
        if (link) { link.textContent = 'force sweep now'; link.style.opacity = '0.7'; }
        refreshWininPollerStatus();
    }
}

// Note: the operator-initiated `processWininInbox` was removed on 2026-05-13
// when the agent went autonomous. Manual sweeps still work via the "force
// sweep now" link in the banner → forceWininSweep() above → same
// /api/winin/emails/process-now endpoint, but the per-message result table
// is gone (the live status chip + dashboard tiles communicate the outcome).

/** Render the Processed cell for one inbox-preview row.
 *
 *  `processed` is either null (no proposal yet — the deposit-ingest-graph
 *  hasn't ingested this email; usually means quarantined or never received)
 *  or a struct whose `status` reflects the proposal lifecycle and whose
 *  optional `ledger` block reflects the durable winin_deposit_events WAL
 *  written by the deposit LangGraph. Showing both layers here is what
 *  closes the loop on "I can see the email but not if it was processed." */
function _renderProcessedCell(p) {
    if (!p) {
        return `<span style="color:rgba(255,255,255,0.35)">—</span>
                <div style="font-size:0.62rem;opacity:0.35;margin-top:2px">no proposal</div>`;
    }
    const palette = {
        pending:  { bg: 'rgba(240,165,0,0.15)',  fg: '#f0a500' },
        approved: { bg: 'rgba(74,144,217,0.18)', fg: '#4a90d9' },
        executed: { bg: 'rgba(0,184,148,0.18)',  fg: '#00b894' },
        rejected: { bg: 'rgba(255,255,255,0.10)',fg: 'rgba(255,255,255,0.55)' },
        failed:   { bg: 'rgba(255,107,107,0.18)',fg: '#ff6b6b' },
    };
    const c = palette[p.status] || palette.pending;
    const icon = {
        pending:  '⏳',
        approved: '◷',
        executed: '✓',
        rejected: '↩',
        failed:   '✗',
    }[p.status] || '•';
    const chip = `<span style="background:${c.bg};color:${c.fg};border-radius:5px;padding:2px 8px;font-size:0.66rem;font-weight:700;text-transform:uppercase;letter-spacing:0.05em">${icon} ${escapeHtml(p.status)}</span>`;

    // Sub-line: most-useful detail given the status.
    let detail = '';
    if (p.status === 'executed') {
        const before = (p.balanceBefore != null) ? formatMoney(p.balanceBefore) : '—';
        const after  = (p.balanceAfter  != null) ? formatMoney(p.balanceAfter)  : '—';
        const tx     = p.txId ? `tx ${String(p.txId).slice(0, 10)}` : 'ledger ✓';
        detail = `<div style="font-size:0.62rem;color:#00b894;margin-top:3px;font-variant-numeric:tabular-nums">${before} → ${after}</div>
                  <div style="font-size:0.58rem;opacity:0.55;margin-top:1px;font-family:ui-monospace,monospace">${escapeHtml(tx)}</div>`;
    } else if (p.status === 'failed') {
        const err = p.executionError || (p.ledger && p.ledger.reasonCode) || 'failed';
        detail = `<div style="font-size:0.62rem;color:#ff6b6b;margin-top:3px;max-width:180px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="${escapeHtml(err)}">${escapeHtml(err)}</div>`;
    } else if (p.status === 'rejected') {
        const reason = p.rejectionReason || 'no action';
        detail = `<div style="font-size:0.62rem;opacity:0.55;margin-top:3px;max-width:180px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="${escapeHtml(reason)}">${escapeHtml(reason)}</div>`;
    } else if (p.status === 'pending' || p.status === 'approved') {
        const amt = p.depositAmount != null ? formatMoney(p.depositAmount) : '';
        detail = amt ? `<div style="font-size:0.62rem;opacity:0.6;margin-top:3px;font-variant-numeric:tabular-nums">${amt}</div>` : '';
    }

    // Idempotency key (WAL anchor) — small, monospace, last 12 hex of the
    // sha that the deposit-graph writes to winin_deposit_events. Lets the
    // operator grep the WAL by eye if they're cross-checking durability.
    const key = p.idempotencyKey
        ? `<div style="font-size:0.55rem;opacity:0.35;margin-top:2px;font-family:ui-monospace,monospace" title="ledger idempotency key">${escapeHtml(p.idempotencyKey)}</div>`
        : '';
    return `${chip}${detail}${key}`;
}

/** Pull the latest unread emails from the connected Winin inbox and show
 *  the source-router classification in a table. Read-only (no proposals,
 *  no Gmail label changes). Proves the OAuth connection is live and surfaces
 *  routing accuracy on real production data — the precondition before we
 *  wire up email→proposal extraction. */
async function previewWininInbox() {
    // The Preview affordance is now an unobtrusive link in the banner (id=winin-preview-link).
    const btn = document.getElementById('winin-preview-link');
    if (btn) { btn.textContent = 'pulling…'; btn.style.opacity = '0.4'; }
    // Render result into the existing "no proposals yet" zone so it's visually anchored.
    const host = document.getElementById('winin-proposals') || document.getElementById('winin-summary')?.parentNode;
    try {
        const r = await fetch('/api/winin/emails/preview?limit=25');
        const data = await r.json();
        if (!r.ok) {
            if (host) host.insertAdjacentHTML('afterbegin', `<div id="winin-preview-result" style="margin:10px 0;padding:10px 12px;border-radius:8px;background:rgba(255,107,107,0.08);border:1px solid rgba(255,107,107,0.25);color:#ff8a8a;font-size:0.8rem">Preview failed: ${escapeHtml(data.error || String(r.status))}</div>`);
            return;
        }
        const old = document.getElementById('winin-preview-result');
        if (old) old.remove();

        const rows = (data.routed || []).map(x => {
            const sourceBadge = x.source
                ? `<span style="background:rgba(0,184,148,0.15);color:#00b894;border:1px solid rgba(0,184,148,0.3);border-radius:5px;padding:1px 8px;font-size:0.66rem;font-weight:700">${escapeHtml(x.source)}</span>`
                : `<span style="background:rgba(240,165,0,0.12);color:#f0a500;border:1px solid rgba(240,165,0,0.3);border-radius:5px;padding:1px 8px;font-size:0.66rem;font-weight:700">${escapeHtml(x.quarantine || 'quarantine')}</span>`;
            const when = x.receivedAt ? new Date(x.receivedAt).toLocaleString() : '';
            const processedCell = _renderProcessedCell(x.processed);
            return `<tr style="border-top:1px solid rgba(255,255,255,0.04)">
                <td style="padding:6px 10px">${sourceBadge}</td>
                <td style="padding:6px 10px;font-size:0.78rem;color:rgba(255,255,255,0.85);max-width:300px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="${escapeHtml(x.from)}">${escapeHtml(x.from)}</td>
                <td style="padding:6px 10px;font-size:0.78rem;color:rgba(255,255,255,0.7);max-width:420px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="${escapeHtml(x.subject)}">${escapeHtml(x.subject)}</td>
                <td style="padding:6px 10px;font-size:0.72rem;white-space:nowrap;vertical-align:top">${processedCell}</td>
                <td style="padding:6px 10px;font-size:0.72rem;color:rgba(255,255,255,0.5);white-space:nowrap">${escapeHtml(when)}</td>
            </tr>`;
        }).join('');

        // Breakdown of source-router verdicts for the summary line.
        const counts = (data.routed || []).reduce((acc, x) => {
            const k = x.source || x.quarantine || 'unknown';
            acc[k] = (acc[k] || 0) + 1;
            return acc;
        }, {});
        const summaryParts = Object.entries(counts)
            .sort((a, b) => b[1] - a[1])
            .map(([k, v]) => `${escapeHtml(k)} <b>${v}</b>`)
            .join(' · ');

        const html = `
            <div id="winin-preview-result" style="margin:10px 0;background:rgba(255,255,255,0.02);border:1px solid rgba(255,255,255,0.08);border-radius:10px;padding:12px">
                <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:8px">
                    <div style="font-size:0.84rem;font-weight:700">Inbox preview — ${data.fetched} unread</div>
                    <div style="font-size:0.74rem;opacity:0.65">${summaryParts || '(empty inbox)'}</div>
                </div>
                ${data.fetched > 0 ? `
                    <table style="width:100%;border-collapse:collapse">
                        <thead>
                            <tr style="font-size:0.62rem;text-transform:uppercase;letter-spacing:.06em;opacity:0.4;text-align:left">
                                <th style="padding:4px 10px;font-weight:700">Source</th>
                                <th style="padding:4px 10px;font-weight:700">From</th>
                                <th style="padding:4px 10px;font-weight:700">Subject</th>
                                <th style="padding:4px 10px;font-weight:700">Processed</th>
                                <th style="padding:4px 10px;font-weight:700">Received</th>
                            </tr>
                        </thead>
                        <tbody>${rows}</tbody>
                    </table>
                ` : `<div style="opacity:0.55;font-size:0.78rem;padding:4px 2px">No unread messages in ${escapeHtml(data.address || 'the inbox')}.</div>`}
                <div style="margin-top:8px;font-size:0.7rem;opacity:0.4">Read-only — these messages are still unread in Gmail; no proposals were created.</div>
            </div>`;
        if (host) host.insertAdjacentHTML('afterbegin', html);
    } catch (err) {
        console.error('[previewWininInbox]', err);
        if (host) host.insertAdjacentHTML('afterbegin', `<div id="winin-preview-result" style="margin:10px 0;padding:10px 12px;border-radius:8px;background:rgba(255,107,107,0.08);border:1px solid rgba(255,107,107,0.25);color:#ff8a8a;font-size:0.8rem">Network error: ${escapeHtml(err.message || String(err))}</div>`);
    } finally {
        if (btn) { btn.textContent = '👁 preview'; btn.style.opacity = '0.7'; }
    }
}

async function disconnectWininInbox() {
    if (!confirm('Disconnect the Winin deposit inbox? The OAuth token stays on disk so you can reconnect without re-consenting.')) return;
    try {
        const r = await fetch('/api/winin/emails/config', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ accountId: null }),
        });
        if (!r.ok) {
            const err = await r.json().catch(() => ({}));
            alert(`Disconnect failed: ${err.error || r.status}`);
            return;
        }
        await loadWininLedger();
    } catch (err) {
        alert(`Disconnect failed: ${err.message || err}`);
    }
}

function renderWininSummary(s) {
    const host = document.getElementById('winin-summary');
    if (!host) return;
    const stat = (label, value, color) => `
        <div style="flex:1;min-width:110px;background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.06);border-radius:10px;padding:10px 14px">
            <div style="font-size:0.68rem;text-transform:uppercase;letter-spacing:0.06em;opacity:0.45;margin-bottom:4px">${label}</div>
            <div style="font-size:1.1rem;font-weight:800;color:${color || '#f1f5f9'};font-variant-numeric:tabular-nums">${value}</div>
        </div>`;

    const pendingCount  = s.byStatus.pending;
    const approvedCount = s.byStatus.approved;
    const executedCount = s.byStatus.executed;
    const failedCount   = s.byStatus.failed;
    const rejectedCount = s.byStatus.rejected;

    const matchRateColor =
        s.mismatchRate > 10 ? '#ff6b6b'
      : s.mismatchRate > 5  ? '#f0a500'
      : '#00b894';

    const highValueCount = (s.highValuePending || []).length;

    host.innerHTML = `
        <div style="display:flex;gap:10px;flex-wrap:wrap;margin-bottom:10px">
            ${stat('Pending',   pendingCount,  pendingCount  > 0 ? '#f0a500' : null)}
            ${stat('Approved',  approvedCount, approvedCount > 0 ? '#4a90d9' : null)}
            ${stat('Executed',  executedCount, executedCount > 0 ? '#00b894' : null)}
            ${stat('Rejected',  rejectedCount)}
            ${stat('Failed',    failedCount,   failedCount   > 0 ? '#ff6b6b' : null)}
            ${stat('Total $',   formatMoney(s.totalAmount || 0))}
            ${stat('Match rate', (s.matchRate ?? 0) + '%', matchRateColor)}
        </div>
        ${highValueCount > 0 ? `
            <div style="background:rgba(240,165,0,0.08);border:1px solid rgba(240,165,0,0.3);border-radius:8px;padding:8px 12px;margin-bottom:4px;font-size:0.78rem;color:#f0a500">
                ⚠ ${highValueCount} pending high-value (&gt; $500) — verify before approving
            </div>` : ''}
    `;
}

function renderWininTable(deposits) {
    const host = document.getElementById('winin-table-inner');
    if (!host) return;

    if (!deposits || deposits.length === 0) {
        host.innerHTML = `
            <div style="text-align:center;padding:36px;color:rgba(255,255,255,0.45);font-size:0.88rem">
                No deposit proposals yet today.<br>
                <span style="font-size:0.76rem;opacity:0.6">The Winin worker will post here as accounting emails arrive.</span>
            </div>`;
        return;
    }

    const rows = deposits.map(d => renderWininRow(d)).join('');
    const th = (label) => `<th style="padding:10px 14px;font-size:0.68rem;text-transform:uppercase;letter-spacing:0.06em;opacity:0.5;font-weight:700">${label}</th>`;
    host.innerHTML = `
        <table style="width:100%;border-collapse:collapse;font-size:0.82rem">
            <thead>
                <tr style="background:rgba(255,255,255,0.04);text-align:left">
                    ${th('Email')}${th('Name')}${th('Value (email)')}${th('Deposit ($)')}${th('Note')}${th('Status')}${th('Action / Audit')}
                </tr>
            </thead>
            <tbody>${rows}</tbody>
        </table>`;
}

function renderWininRow(d) {
    // d is a WininDepositDoc from GET /api/winin/deposits — nested shape.
    const id          = d._id;
    const email       = d.extracted || {};
    const wallet      = d.wallet    || {};
    const execution   = d.execution;
    const pending     = _wininInFlight[id];

    const statusColors  = {
        pending:  { bg: 'rgba(240,165,0,0.08)',  badge: '#f0a500', text: '#422006' },
        approved: { bg: 'rgba(74,144,217,0.10)', badge: '#4a90d9', text: '#0b1220' },
        executed: { bg: 'rgba(0,184,148,0.10)',  badge: '#00b894', text: '#042f2e' },
        rejected: { bg: 'transparent',           badge: 'rgba(255,255,255,0.25)', text: '#0f172a' },
        failed:   { bg: 'rgba(255,107,107,0.10)',badge: '#ff6b6b', text: '#fff' },
    };
    const sc = statusColors[d.status] || statusColors.pending;

    // Trust the backend's verdict (match.overall + match.notes) rather than
    // re-running the name comparison here. Server uses token-subset matching
    // to tolerate middle names / suffixes; front-end must agree.
    const matchOverall = (d.match && d.match.overall) || (wallet.customer ? 'match' : 'mismatch');

    // Balance delta line — answers "current IWCS balance → balance after this
    // deposit posts." Pre-deposit balance comes from wallet.balance (read at
    // ingest by the LangGraph's verifyCustomer node). Post-deposit balance is
    // derived live: pending uses the editable input, approved/executed uses
    // the captured execution.balanceAfter (truth-from-IWCS).
    //
    // Three states for the line:
    //   • IWCS lookup failed (wallet.balance === null)        → "—" (muted)
    //   • Pending / approved (no execution yet)               → "$X → $Y after"
    //   • Executed (have execution.balanceAfter from IWCS)    → "$X → $Y ✓"
    //
    // Pending row also gets a stable id (`winin-bal-<id>`) so onWininAmountChange
    // can recompute the projection live when Carlos types in the input.
    const balLineFor = (() => {
        if (wallet.balance == null || !isFinite(Number(wallet.balance))) {
            return `<div style="font-size:0.7rem;opacity:0.4;margin-top:3px" id="winin-bal-${id}">—</div>`;
        }
        const before = Number(wallet.balance);

        // Executed: compare projected (preBalance + approvedAmount) against
        // the actual balanceAfter returned by IWCS. The LangGraph's
        // balance_drift_check node already aborts on mismatch — so if
        // status==='executed' we know they tied, but we surface the
        // verification explicitly so Carlos doesn't have to trust the
        // status pill alone.
        if (d.status === 'executed' && execution && execution.balanceAfter != null) {
            const after = Number(execution.balanceAfter);
            const credited = d.approvedAmount != null ? Number(d.approvedAmount) : Number((email && email.amount) || 0);
            const projected = before + credited;
            // Strict-zero: half-cent epsilon for floating-point safety.
            const tied = Math.abs(projected - after) < 0.005;
            const trailing = tied
                ? ' <span style="color:#00b894;font-weight:700" title="Projected matches IWCS-confirmed actual">≡ tied</span>'
                : ` <span style="color:#ff6b6b;font-weight:700" title="Drift: projected ${formatMoney(projected)}">≠ DRIFT</span>`;
            return `<div style="font-size:0.7rem;color:#cbd5e1;margin-top:3px;font-variant-numeric:tabular-nums" id="winin-bal-${id}" data-balance-before="${before}">${formatMoney(before)} → <span style="font-weight:700;color:${tied ? '#00b894' : '#ff6b6b'}">${formatMoney(after)}</span>${trailing}</div>`;
        }

        // Failed: surface the after-balance if IWCS reported one even
        // though the graph aborted (e.g. balance_drift). Helps Carlos
        // diagnose without leaving the row.
        if (d.status === 'failed' && execution && execution.balanceAfter != null) {
            const after = Number(execution.balanceAfter);
            return `<div style="font-size:0.7rem;color:#cbd5e1;margin-top:3px;font-variant-numeric:tabular-nums" id="winin-bal-${id}" data-balance-before="${before}">${formatMoney(before)} → <span style="font-weight:700;color:#ff6b6b">${formatMoney(after)}</span> <span style="color:#ff6b6b;font-weight:700">✗ failed</span></div>`;
        }

        // Pending / approved / rejected: show the live projection. For
        // pending rows this updates on input edit via onWininAmountChange.
        const emailAmt = Number((email && email.amount) || 0);
        const projectedAmt = (d.status === 'pending') ? emailAmt : (d.approvedAmount != null ? Number(d.approvedAmount) : emailAmt);
        const after = before + projectedAmt;
        return `<div style="font-size:0.7rem;color:#cbd5e1;margin-top:3px;font-variant-numeric:tabular-nums" id="winin-bal-${id}" data-balance-before="${before}">${formatMoney(before)} → <span style="font-weight:700;color:#00b894">${formatMoney(after)}</span> <span style="opacity:0.45">projected</span></div>`;
    })();

    const nameCell =
        !wallet.customer
            ? `<div style="font-weight:600">${escapeHtml(email.customerName)}</div>
               <div style="font-size:0.7rem;color:#ff6b6b;margin-top:2px">⚠ phone not in IWCS</div>
               <div style="font-size:0.7rem;opacity:0.5;font-family:ui-monospace,monospace;margin-top:2px">${escapeHtml(email.phone)}</div>
               ${balLineFor}`
        : matchOverall === 'match'
            ? `<div style="font-weight:600">${escapeHtml(email.customerName)}</div>
               <div style="font-size:0.7rem;color:#00b894;margin-top:2px">✓ matches IWCS${
                   email.customerName.toLowerCase() !== wallet.customer.toLowerCase()
                       ? ` (${escapeHtml(wallet.customer)})` : ''}</div>
               <div style="font-size:0.7rem;opacity:0.5;font-family:ui-monospace,monospace;margin-top:2px">${escapeHtml(email.phone)}</div>
               ${balLineFor}`
        /* mismatch with a found customer */
            : `<div style="font-weight:600">${escapeHtml(email.customerName)}</div>
               <div style="font-size:0.7rem;color:#ff6b6b;margin-top:2px">⚠ IWCS: ${escapeHtml(wallet.customer)}</div>
               <div style="font-size:0.7rem;opacity:0.5;font-family:ui-monospace,monospace;margin-top:2px">${escapeHtml(email.phone)}</div>
               ${balLineFor}`;

    const valueCell = `
        <div style="font-weight:700;font-variant-numeric:tabular-nums">${formatMoney(email.amount)}</div>
        ${email.isFirstDeposit ? `<div style="font-size:0.68rem;color:#4a90d9;margin-top:2px">FIRST_DEP</div>` : ''}
        ${email.promoCode ? `<div style="font-size:0.68rem;opacity:0.6;margin-top:2px">promo ${escapeHtml(email.promoCode)}</div>` : ''}
    `;

    // Deposit ($): the amount that will be CREDITED to the player's IWCS
    // wallet on Approve — NOT the current balance (current balance is shown
    // in the Name cell's balance-delta line above). Editable while pending;
    // pre-filled from the email amount. Carlos confirms (or overrides)
    // before clicking Approve. On submit the current input value is sent
    // to /approve as `amount`. Once the row is approved/executed the input
    // is frozen and shows the captured amount.
    const emailAmount    = Number(email.amount) || 0;
    const approvedAmount = d.approvedAmount ?? null;
    const sportsbookCell = (() => {
        if (d.status === 'pending') {
            const canApprove = !!wallet.customer;
            const amountId   = 'winin-amt-' + id;
            return `
                <input type="number" step="0.01" min="0.01"
                       id="${amountId}"
                       value="${emailAmount.toFixed(2)}"
                       data-email-amount="${emailAmount}"
                       ${canApprove ? '' : 'disabled'}
                       oninput="onWininAmountChange('${encodeURIComponent(id)}')"
                       style="width:110px;padding:5px 8px;background:rgba(255,255,255,0.06);border:1px solid rgba(255,255,255,0.12);border-radius:6px;color:#f1f5f9;font-weight:600;font-family:ui-monospace,monospace;font-variant-numeric:tabular-nums;font-size:13px${canApprove ? '' : ';opacity:0.4'}">
                <div id="${amountId}-hint" class="name-sub" style="margin-top:4px;opacity:0.55">deposit amount</div>`;
        }
        const shown = approvedAmount !== null ? approvedAmount : emailAmount;
        const override = approvedAmount !== null && Math.abs(approvedAmount - emailAmount) > 0.001;
        return `
            <div style="font-weight:600;font-variant-numeric:tabular-nums">${formatMoney(shown)}</div>
            <div class="name-sub" style="margin-top:2px;opacity:0.55">
              ${override ? `<span style="color:#f0a500">overrode email ($${emailAmount.toFixed(2)})</span>` : 'deposit amount'}
            </div>`;
    })();

    const statusBadge = `<span style="display:inline-block;padding:3px 10px;border-radius:10px;font-size:0.7rem;font-weight:700;background:${sc.badge};color:${sc.text};text-transform:uppercase;letter-spacing:0.05em">${d.status}</span>`;

    let actionCell = '';
    if (d.status === 'pending') {
        const canApprove = !!wallet.customer;
        const btnStyle = 'padding:5px 12px;border-radius:6px;border:none;cursor:pointer;font-weight:700;font-size:0.74rem;font-family:inherit;margin-right:4px';
        actionCell = `
            <button
                style="${btnStyle};background:#00b894;color:#052e16;${canApprove ? '' : 'opacity:0.3;cursor:not-allowed'}"
                ${canApprove ? `onclick="approveWininDeposit('${encodeURIComponent(id)}')"` : 'disabled title="Cannot approve: IWCS did not verify this customer"'}
                ${pending ? 'disabled' : ''}>${pending ? '…' : 'Approve'}</button>
            <button
                style="${btnStyle};background:#ef4444;color:#fff"
                onclick="rejectWininDeposit('${encodeURIComponent(id)}')"
                ${pending ? 'disabled' : ''}>${pending ? '…' : 'Reject'}</button>
        `;
    } else if (d.status === 'approved') {
        actionCell = `<div style="font-size:0.72rem;opacity:0.55">queued for Citrix execution…</div>`;
    } else if (d.status === 'executed') {
        const before = execution?.balanceBefore ?? 0;
        const after  = execution?.balanceAfter  ?? 0;
        actionCell = `
            <div style="font-size:0.72rem;color:#00b894;font-weight:600">✓ tx ${escapeHtml(execution?.txId || '')}</div>
            <div style="font-size:0.72rem;opacity:0.6;margin-top:2px;font-variant-numeric:tabular-nums">
                ${formatMoney(before)} → <span style="color:#00b894;font-weight:700">${formatMoney(after)}</span>
            </div>`;
    } else if (d.status === 'rejected') {
        actionCell = `<div style="font-size:0.72rem;opacity:0.45">${d.rejectionReason ? escapeHtml(d.rejectionReason) : 'no action taken'}</div>`;
    } else if (d.status === 'failed') {
        const errMsg = execution?.error || 'execution failed—see logs';
        actionCell = `<div style="font-size:0.72rem;color:#ff6b6b">${escapeHtml(errMsg)}</div>`;
    }

    // Note cell — free-text comment Carlos types into IWCS's deposit-note
    // field. Pre-populated with "Customer Name M/D/YYYY h:MM AM" from the
    // email (the format Carlos uses by hand today, per the original transcript).
    // Editable while pending; frozen once approved/executed.
    const defaultNote = _defaultWininNoteFor(d);
    const storedNote  = d.approvedNote || null;
    const noteCell = (() => {
        if (d.status === 'pending') {
            const canApprove = !!wallet.customer;
            const noteId = 'winin-note-' + id;
            return `
                <input type="text" maxlength="500"
                       id="${noteId}"
                       value="${escapeHtml(defaultNote)}"
                       data-default-note="${escapeHtml(defaultNote)}"
                       ${canApprove ? '' : 'disabled'}
                       style="width:210px;padding:5px 8px;background:rgba(255,255,255,0.06);border:1px solid rgba(255,255,255,0.12);border-radius:6px;color:#f1f5f9;font-family:ui-monospace,monospace;font-size:11.5px${canApprove ? '' : ';opacity:0.4'}">
                <div class="name-sub" style="margin-top:4px;opacity:0.55">IWCS deposit note</div>`;
        }
        const shown = storedNote || defaultNote;
        return `
            <div class="name-sub" style="font-family:ui-monospace,monospace;color:#cbd5e1;font-size:11px;max-width:210px;white-space:normal;word-break:break-word">${escapeHtml(shown)}</div>
            <div class="name-sub" style="margin-top:2px;opacity:0.55">${storedNote ? 'captured' : 'default'}</div>`;
    })();

    // Email column: show the sender's address as the primary identifier,
    // with the email ID + timestamp below it as secondary audit metadata.
    const senderFrom = d.emailFrom || '(unknown sender)';
    return `
        <tr style="background:${sc.bg};border-top:1px solid rgba(255,255,255,0.05)">
            <td style="padding:12px 14px;vertical-align:top">
                <div style="font-weight:600;color:#f1f5f9;word-break:break-word;max-width:200px">${escapeHtml(senderFrom)}</div>
                <div style="font-size:0.7rem;opacity:0.5;margin-top:3px;font-family:ui-monospace,monospace">${escapeHtml(d.emailId || id)}</div>
                <div style="font-size:0.7rem;opacity:0.5;margin-top:1px">${formatWininTimestamp(d.receivedAt)}</div>
            </td>
            <td style="padding:12px 14px;vertical-align:top">${nameCell}</td>
            <td style="padding:12px 14px;vertical-align:top">${valueCell}</td>
            <td style="padding:12px 14px;vertical-align:top">${sportsbookCell}</td>
            <td style="padding:12px 14px;vertical-align:top">${noteCell}</td>
            <td style="padding:12px 14px;vertical-align:top">${statusBadge}</td>
            <td style="padding:12px 14px;vertical-align:top">${actionCell}</td>
        </tr>`;
}

// Build the default IWCS deposit-note string for a proposal in the
// canonical format Carlos demonstrated on the 2026-04-22 walkthrough:
//   "<source> M/D/YYYY h<MM><am|pm> <nickname>"
//   e.g. "ATH Movil 4/22/2026 821am Dev"
//
// Source of truth: `memory/project_winin_workflow_canonical.md`.
//
// Preference order:
//   1. `extracted.defaultReason` — pre-rendered server-side by the
//      worker's reason_format helper. The single source of truth.
//   2. Legacy reconstruction — for ledger rows whose ingest predates
//      D-005 (no defaultReason on the doc). Reconstructed here in the
//      same canonical format so old and new rows render consistently.
//   3. Customer name fallback — last resort if receivedAt is unparseable;
//      better than blank.
function _defaultWininNoteFor(d) {
    const fromWorker = d.extracted && d.extracted.defaultReason;
    if (typeof fromWorker === 'string' && fromWorker.trim()) {
        return fromWorker;
    }
    const recv = d.receivedAt ? new Date(d.receivedAt) : null;
    if (!recv || isNaN(recv.getTime())) {
        return (d.extracted && d.extracted.customerName) || '';
    }
    // Legacy reconstruction. Render in PR time so the audit trail matches
    // Carlos's local clock regardless of where the browser runs.
    const tz = 'America/Puerto_Rico';
    const dateParts = new Intl.DateTimeFormat('en-US', {
        timeZone: tz, month: 'numeric', day: 'numeric', year: 'numeric',
    }).formatToParts(recv);
    const month = dateParts.find(p => p.type === 'month').value;
    const day   = dateParts.find(p => p.type === 'day').value;
    const year  = dateParts.find(p => p.type === 'year').value;
    const timeParts = new Intl.DateTimeFormat('en-US', {
        timeZone: tz, hour: 'numeric', minute: '2-digit', hour12: true,
    }).formatToParts(recv);
    const hour    = timeParts.find(p => p.type === 'hour').value;
    const minute  = timeParts.find(p => p.type === 'minute').value;
    const dayPeriod = timeParts.find(p => p.type === 'dayPeriod').value.toLowerCase();
    const time = `${hour}${minute}${dayPeriod}`;
    const source   = (d.extracted && d.extracted.source) || 'ATH Movil';
    const nickname = 'Dev';  // matches the worker's WININ_OPERATOR_NICKNAME default
    return `${source} ${month}/${day}/${year} ${time} ${nickname}`;
}

function renderWininError(msg) {
    const host = document.getElementById('winin-table-inner');
    if (!host) return;
    host.innerHTML = `
        <div style="text-align:center;padding:28px;color:#ff6b6b;font-size:0.85rem">
            ${escapeHtml(msg)}
        </div>`;
}

function updateWininFooter(count) {
    const host = document.getElementById('winin-footer');
    if (!host) return;
    const lastLoaded = _wininLastLoadedAt
        ? _wininLastLoadedAt.toLocaleTimeString()
        : '—';
    host.innerHTML = `
        <span>Auto-refreshes every 4s · ${count} proposal${count === 1 ? '' : 's'} today</span>
        <span>Last refresh: ${lastLoaded}</span>
    `;
}

// LangGraph node → human-readable label + ordering for the progress chip.
// Order matches the graph topology in src/winin/deposit-graph.ts; nodes
// that don't run (e.g. recover_open_attempts short-circuits to
// complete_audit on a recovered-saved hit) are simply skipped in the UI.
const _WININ_GRAPH_NODE_LABELS = {
    run_gate:              { label: 'Gate check',           hint: 'WININ_LIVE flag + activation gates' },
    recover_open_attempts: { label: 'Recovery probe',       hint: 'WAL idempotency lookup' },
    record_audit_pending:  { label: 'Pending audit row',    hint: 'WAL: pre-write before IWCS' },
    acquire_lock:          { label: 'Customer lock',        hint: 'per-phone Mongo mutex' },
    citrix_connect:        { label: 'Citrix sidecar',       hint: '/healthz on the VPN VM' },
    verify_customer:       { label: 'IWCS customer lookup', hint: 'pull current balance + compliance' },
    execute_deposit:       { label: 'POST deposit to IWCS', hint: 'vision agent types the form' },
    balance_drift_check:   { label: 'Balances tie out',     hint: 'strict-zero: before + amount == after' },
    write_customer_audit:  { label: 'Customer audit',       hint: 'embedded transaction transition' },
    verify_customer_audit: { label: 'Verify customer audit',hint: 're-read coherence check' },
    complete_audit:        { label: 'WAL: terminal flip',   hint: 'pending → saved | failed' },
};

/** Render the LangGraph progress chip for one node event coming over SSE. */
function _renderGraphNodeChip(ev) {
    const meta = _WININ_GRAPH_NODE_LABELS[ev.node] || { label: ev.node, hint: '' };
    // Color: failed (red) on any node that produced outcome='failed';
    // tie-out highlight (deeper green) specifically on balance_drift_check
    // when it passes — that's the user-visible "balances match" moment.
    let color = '#4a90d9';
    let icon  = '✓';
    if (ev.outcome === 'failed') { color = '#ff6b6b'; icon = '✗'; }
    else if (ev.node === 'balance_drift_check' && ev.outcome !== 'failed') {
        color = '#00b894'; icon = '≡';  // ≡ = "is equivalent to" — pre + amt == post
    }
    return `
        <div style="display:flex;align-items:center;gap:8px;padding:3px 0;font-size:0.74rem">
            <span style="color:${color};font-weight:700">${icon}</span>
            <span style="color:#e2e8f0">${escapeHtml(meta.label)}</span>
            <span style="color:rgba(255,255,255,0.4);font-size:0.66rem">${escapeHtml(meta.hint)}</span>
        </div>`;
}

/** Parse a chunk of SSE text into discrete events. Returns the list of
 *  fully-parsed events found in (carryover + newText) and the remaining
 *  unterminated tail (caller passes it as carryover next call). */
function _parseSseFrames(carryover, newText) {
    const buffer = carryover + newText;
    const frames = buffer.split('\n\n');
    const tail = frames.pop() || '';  // last fragment may be incomplete
    const events = [];
    for (const frame of frames) {
        if (!frame.trim()) continue;
        let event = 'message';
        const dataLines = [];
        for (const line of frame.split('\n')) {
            if (line.startsWith(':')) continue;  // comment / keep-alive
            if (line.startsWith('event:')) event = line.slice(6).trim();
            else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
        }
        if (dataLines.length === 0) continue;
        try {
            const data = JSON.parse(dataLines.join('\n'));
            events.push({ event, data });
        } catch (err) {
            console.warn('[winin SSE] dropped malformed frame', dataLines, err);
        }
    }
    return { events, tail };
}

async function approveWininDeposit(encodedId) {
    const id = decodeURIComponent(encodedId);
    if (_wininInFlight[id]) return;

    // Read the deposit amount and IWCS note from the two editable fields.
    // Both get sent so the server captures what Carlos actually confirmed.
    const amountInput = document.getElementById('winin-amt-' + id);
    const noteInput   = document.getElementById('winin-note-' + id);
    const parsed = amountInput ? parseFloat(amountInput.value) : NaN;
    if (amountInput && (isNaN(parsed) || parsed <= 0)) {
        alert('Deposit amount must be a positive number before approving.');
        amountInput.focus();
        return;
    }
    const body = {};
    if (amountInput && !isNaN(parsed)) body.amount = parsed;
    if (noteInput) {
        const noteVal = (noteInput.value || '').trim();
        if (noteVal.length > 500) {
            alert('IWCS note is over 500 characters — trim it before approving.');
            noteInput.focus();
            return;
        }
        body.note = noteVal;
    }

    // Find the action cell so we can render the LangGraph progress feed
    // in place. The row's id is the proposal _id and the cell is the last
    // <td> inside <tr id="winin-row-<id>"> — but the existing renderer
    // doesn't tag rows with IDs, so we render into a floating progress
    // overlay docked to the bottom-right and tied to this row by id.
    _ensureWininGraphOverlay();
    _showWininGraphRun(id, body.amount, body.note);

    _wininInFlight[id] = true;
    let sseEvents = [];
    let lastNodeEvent = null;
    let completeEvent = null;
    let errorEvent = null;
    try {
        const resp = await fetch(`/api/winin/deposits/${encodeURIComponent(id)}/approve-stream`, {
            method:  'POST',
            headers: { 'Content-Type': 'application/json', 'Accept': 'text/event-stream' },
            body:    JSON.stringify(body),
        });
        if (!resp.ok || !resp.body) {
            // The server may have responded with a JSON error before
            // headers were flushed (4xx pre-flight). Surface that path.
            const err = await resp.json().catch(() => ({}));
            errorEvent = { error: err.error || `HTTP ${resp.status}` };
            _appendWininGraphError(id, errorEvent.error);
        } else {
            const reader = resp.body.getReader();
            const decoder = new TextDecoder();
            let carryover = '';
            while (true) {
                const { value, done } = await reader.read();
                if (done) break;
                const text = decoder.decode(value, { stream: true });
                const { events, tail } = _parseSseFrames(carryover, text);
                carryover = tail;
                for (const ev of events) {
                    sseEvents.push(ev);
                    if (ev.event === 'node') {
                        lastNodeEvent = ev.data;
                        _appendWininGraphNode(id, ev.data);
                    } else if (ev.event === 'approved') {
                        _appendWininGraphMarker(id, 'Approved in Mongo', '#4a90d9');
                    } else if (ev.event === 'complete') {
                        completeEvent = ev.data;
                    } else if (ev.event === 'error') {
                        errorEvent = ev.data;
                        _appendWininGraphError(id, ev.data.error || 'unknown error');
                    }
                }
            }
        }

        if (completeEvent) {
            _finalizeWininGraphRun(id, completeEvent);
        } else if (errorEvent) {
            // Already appended; nothing more to do.
        } else {
            _appendWininGraphError(id, 'connection closed before completion');
        }
    } catch (err) {
        _appendWininGraphError(id, err.message || String(err));
    } finally {
        _wininInFlight[id] = false;
        // Refresh the ledger table so the new status + balance lands.
        await loadWininLedger();
    }
}

// ─── LangGraph progress overlay ──────────────────────────────────────────
//
// A docked, dismissible panel that surfaces the per-node deposit-graph
// progress while the operator's Approve click is in flight. Lives outside
// the table because the row's row-height shouldn't jump every time a
// node ticks. Tied to the row by id so re-approving a different proposal
// while one is still running keeps both visible.

function _ensureWininGraphOverlay() {
    if (document.getElementById('winin-graph-overlay')) return;
    const el = document.createElement('div');
    el.id = 'winin-graph-overlay';
    el.style.cssText = 'position:fixed;bottom:20px;right:20px;width:420px;max-height:60vh;overflow-y:auto;background:rgba(15,23,42,0.97);border:1px solid rgba(255,255,255,0.12);border-radius:12px;padding:14px;box-shadow:0 12px 32px rgba(0,0,0,0.6);z-index:9999;font-family:inherit';
    el.innerHTML = '<div id="winin-graph-overlay-inner"></div>';
    document.body.appendChild(el);
}

function _wininGraphCardId(id)  { return 'winin-graph-card-' + id; }
function _wininGraphFeedId(id)  { return 'winin-graph-feed-' + id; }

function _showWininGraphRun(id, amount, note) {
    const host = document.getElementById('winin-graph-overlay-inner');
    if (!host) return;
    const cardId = _wininGraphCardId(id);
    if (document.getElementById(cardId)) return;  // already running
    const amtLine = amount != null
        ? `<div style="font-size:0.74rem;color:#cbd5e1;font-variant-numeric:tabular-nums">crediting <b>${formatMoney(amount)}</b></div>`
        : '';
    const noteLine = note
        ? `<div style="font-size:0.66rem;color:rgba(255,255,255,0.5);font-family:ui-monospace,monospace;margin-top:2px;word-break:break-all">note: ${escapeHtml(note)}</div>`
        : '';
    const card = document.createElement('div');
    card.id = cardId;
    card.style.cssText = 'background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.08);border-radius:10px;padding:10px 12px;margin-bottom:10px';
    card.innerHTML = `
        <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:6px">
            <div>
                <div style="font-size:0.78rem;font-weight:700;color:#f1f5f9">LangGraph run · <span style="opacity:0.55;font-family:ui-monospace,monospace;font-weight:400">${escapeHtml(id)}</span></div>
                ${amtLine}
                ${noteLine}
            </div>
            <button onclick="_dismissWininGraphRun('${encodeURIComponent(id)}')" style="background:transparent;border:none;color:rgba(255,255,255,0.4);cursor:pointer;font-size:1rem;padding:0 4px" title="Dismiss">×</button>
        </div>
        <div id="${_wininGraphFeedId(id)}"></div>
    `;
    host.insertBefore(card, host.firstChild);
}

function _appendWininGraphNode(id, ev) {
    const feed = document.getElementById(_wininGraphFeedId(id));
    if (!feed) return;
    feed.insertAdjacentHTML('beforeend', _renderGraphNodeChip(ev));
    // Auto-scroll into view if the overlay overflows.
    feed.parentElement.scrollTop = feed.parentElement.scrollHeight;
}

function _appendWininGraphMarker(id, label, color) {
    const feed = document.getElementById(_wininGraphFeedId(id));
    if (!feed) return;
    feed.insertAdjacentHTML('beforeend', `
        <div style="display:flex;align-items:center;gap:8px;padding:3px 0;font-size:0.74rem">
            <span style="color:${color || '#4a90d9'};font-weight:700">●</span>
            <span style="color:#e2e8f0">${escapeHtml(label)}</span>
        </div>`);
}

function _appendWininGraphError(id, msg) {
    const feed = document.getElementById(_wininGraphFeedId(id));
    if (!feed) return;
    feed.insertAdjacentHTML('beforeend', `
        <div style="margin-top:8px;padding:8px 10px;border-radius:8px;background:rgba(255,107,107,0.10);border:1px solid rgba(255,107,107,0.30);color:#ff8a8a;font-size:0.72rem">
            <b>Error:</b> ${escapeHtml(msg)}
        </div>`);
}

function _finalizeWininGraphRun(id, complete) {
    const feed = document.getElementById(_wininGraphFeedId(id));
    if (!feed) return;
    const gr = complete.graphResult || {};
    const doc = complete.doc || {};
    const ok = gr.outcome === 'saved';
    const before = gr.balanceBefore;
    const after  = gr.balanceAfter;
    const tied = (typeof before === 'number' && typeof after === 'number');
    const banner = ok
        ? `<div style="margin-top:10px;padding:10px 12px;border-radius:8px;background:rgba(0,184,148,0.10);border:1px solid rgba(0,184,148,0.35);color:#34d399;font-size:0.78rem;font-weight:700">
              ✓ Deposit ledgered — balances match
              ${tied ? `<div style="font-weight:400;font-size:0.72rem;color:#a7f3d0;margin-top:4px;font-variant-numeric:tabular-nums">${formatMoney(before)} → <b>${formatMoney(after)}</b> (IWCS confirmed)</div>` : ''}
              ${gr.ledgerRef ? `<div style="font-weight:400;font-size:0.66rem;color:rgba(167,243,208,0.7);margin-top:2px;font-family:ui-monospace,monospace">ledger ${escapeHtml(gr.ledgerRef)}</div>` : ''}
              ${gr.auditEventId ? `<div style="font-weight:400;font-size:0.66rem;color:rgba(167,243,208,0.5);margin-top:2px;font-family:ui-monospace,monospace">WAL ${escapeHtml(gr.auditEventId)}</div>` : ''}
           </div>`
        : `<div style="margin-top:10px;padding:10px 12px;border-radius:8px;background:rgba(255,107,107,0.10);border:1px solid rgba(255,107,107,0.30);color:#ff8a8a;font-size:0.78rem;font-weight:700">
              ✗ Deposit failed — ${escapeHtml(gr.reasonCode || 'unknown')}
              <div style="font-weight:400;font-size:0.72rem;color:#fca5a5;margin-top:4px">${escapeHtml(gr.reason || '')}</div>
           </div>`;
    feed.insertAdjacentHTML('beforeend', banner);
}

function _dismissWininGraphRun(encodedId) {
    const id = decodeURIComponent(encodedId);
    const card = document.getElementById(_wininGraphCardId(id));
    if (card) card.remove();
}

// Visual hint when the deposit-amount input diverges from the email's amount
// so Carlos sees at a glance that the approval will override the email value.
function onWininAmountChange(encodedId) {
    const id    = decodeURIComponent(encodedId);
    const input = document.getElementById('winin-amt-' + id);
    const hint  = document.getElementById('winin-amt-' + id + '-hint');
    if (!input || !hint) return;
    const email   = parseFloat(input.dataset.emailAmount || '0');
    const current = parseFloat(input.value);
    if (isNaN(current)) {
        hint.innerHTML = '<span style="color:#ff6b6b">invalid number</span>';
        return;
    }
    if (Math.abs(current - email) < 0.001) {
        hint.innerHTML = 'deposit amount';
        hint.style.color = '';
    } else {
        hint.innerHTML = `<span style="color:#f0a500">⚠ overrides email ($${email.toFixed(2)})</span>`;
    }

    // Recompute the balance delta line in the Name cell. The pre-balance
    // (data-balance-before) was captured at render time from wallet.balance;
    // the post-balance is just before + current input. Updates live so Carlos
    // can preview the wallet impact while typing.
    const balLine = document.getElementById('winin-bal-' + id);
    if (balLine && balLine.dataset.balanceBefore !== undefined) {
        const before = parseFloat(balLine.dataset.balanceBefore);
        if (!isNaN(before)) {
            const after = before + current;
            balLine.innerHTML = `${formatMoney(before)} → <span style="font-weight:700;color:#00b894">${formatMoney(after)}</span> <span style="opacity:0.45">after</span>`;
        }
    }
}

async function rejectWininDeposit(encodedId) {
    const id = decodeURIComponent(encodedId);
    if (_wininInFlight[id]) return;

    const reason = prompt('Reject this proposal? (optional: reason)');
    if (reason === null) return;  // user hit cancel

    _wininInFlight[id] = true;
    try {
        const resp = await fetch(`/api/winin/deposits/${encodeURIComponent(id)}/reject`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ reason: reason || null }),
        });
        if (!resp.ok) {
            const err = await resp.json().catch(() => ({}));
            alert(`Reject failed: ${err.error || resp.status}`);
        }
    } catch (err) {
        alert(`Reject failed: ${err.message || err}`);
    } finally {
        _wininInFlight[id] = false;
        await loadWininLedger();
    }
}

function formatMoney(n) {
    if (n === null || n === undefined || Number.isNaN(n)) return '$0.00';
    return '$' + Number(n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
}

function formatWininTimestamp(ts) {
    if (!ts) return '';
    const d = new Date(ts);
    if (Number.isNaN(d.getTime())) return escapeHtml(String(ts));
    return d.toLocaleString('en-US', { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
}

// (escapeHtml is defined earlier at line 500 — reuse it)


// ─── Reconciliation Dashboard ─────────────────────────────────────────────────
// Manual workflow — user clicks "Run Reconciliation", results stream in via SSE.

let _reconEventSource = null;  // active SSE connection
let _reconDate        = null;  // date of the last/active run
let _reconEntries     = [];    // entries from the last completed run

function renderReconciliationDashboard() {
    const agentId = 'bakery-reconciliation';
    const thread  = document.getElementById('chat-thread');
    if (!thread) return;

    const yesterday = (() => {
        const d = new Date(Date.now() - 86400000);
        return d.toISOString().slice(0, 10);
    })();

    const html = `
        <div class="msg msg-agent" id="recon-dashboard">
            <div class="msg-avatar">\u2705</div>
            <div class="msg-body">
                <span class="msg-sender">Reconciliation Agent</span>
                <div style="margin-top:12px">
                    <div style="font-size:0.78rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.35;margin-bottom:10px">Daily DSS Close</div>
                    <p style="font-size:0.9rem;opacity:0.7;margin-bottom:14px">
                        Compares R365 In Progress entries against Toast POS for the target date.
                        Checks Net Sales match, cash accountability, and Journal Entry balance.
                        Clean entries can be approved &amp; saved directly from this dashboard.
                    </p>

                    <!-- Streaming queue summary — refreshes every 30s while tile is open -->
                    <div style="background:rgba(0,0,0,0.2);border:1px solid rgba(255,255,255,0.05);border-radius:12px;padding:14px 16px;margin-bottom:18px">
                        <div style="display:flex;justify-content:space-between;align-items:baseline;margin-bottom:10px">
                            <div style="font-size:0.7rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.5">Reconciliation Queue · Last 7 Days</div>
                            <div style="font-size:0.7rem;opacity:0.4" id="recon-queue-fetched">syncing…</div>
                        </div>
                        <div id="recon-queue-summary"><div style="opacity:0.5;font-size:0.85rem">Loading…</div></div>
                    </div>

                    <div style="display:flex;align-items:center;gap:10px;margin-bottom:16px">
                        <label style="font-size:0.82rem;opacity:0.6">Date:</label>
                        <input type="date" id="recon-date-input" value="${yesterday}"
                            style="background:rgba(255,255,255,0.06);border:1px solid rgba(255,255,255,0.12);border-radius:8px;color:white;padding:6px 10px;font-size:0.82rem;font-family:inherit">
                        <button onclick="startReconciliation()"
                            style="background:#00b894;color:#0c0f14;border:none;border-radius:10px;padding:8px 18px;font-size:0.82rem;font-weight:800;cursor:pointer;letter-spacing:0.04em">
                            Run Reconciliation
                        </button>
                    </div>
                    <div id="recon-progress" style="display:none;margin-bottom:16px">
                        <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:6px">
                            <div style="font-size:0.78rem;opacity:0.5" id="recon-progress-msg">Starting...</div>
                        </div>
                        <div style="height:3px;background:rgba(255,255,255,0.08);border-radius:2px;overflow:hidden">
                            <div id="recon-progress-bar" style="height:100%;background:#00b894;width:0%;transition:width 0.4s"></div>
                        </div>
                    </div>
                    <!-- Live comparison feed -->
                    <div id="recon-feed" style="display:none;margin-bottom:20px;background:rgba(0,0,0,0.25);border:1px solid rgba(255,255,255,0.07);border-radius:12px;padding:14px 16px;font-family:'SF Mono','Fira Code','Consolas',monospace;font-size:0.78rem;max-height:420px;overflow-y:auto;scroll-behavior:smooth"></div>
                    <div id="recon-results" style="display:none"></div>
                </div>
            </div>
        </div>`;

    thread.innerHTML = html;
    agentThreads[agentId] = html;
    agentRendering[agentId] = false;

    // Stream queue summary — independent of the click-driven SSE workflow.
    loadReconQueue();
    stopReconQueueRefresh();
    _reconQueueRefreshTimer = setInterval(() => {
        if (currentAgent !== agentId) { stopReconQueueRefresh(); return; }
        loadReconQueue();
    }, 30000);
}

function startReconciliation() {
    const dateInput = document.getElementById('recon-date-input');
    const date = dateInput ? dateInput.value : '';

    // Close any existing SSE connection
    if (_reconEventSource) {
        _reconEventSource.close();
        _reconEventSource = null;
    }

    _reconDate    = date;
    _reconEntries = [];

    const progress    = document.getElementById('recon-progress');
    const progressMsg = document.getElementById('recon-progress-msg');
    const progressBar = document.getElementById('recon-progress-bar');
    const results     = document.getElementById('recon-results');

    const feed = document.getElementById('recon-feed');
    if (progress) { progress.style.display = 'block'; }
    if (progressBar) { progressBar.style.width = '5%'; }
    if (progressMsg) { progressMsg.textContent = 'Connecting...'; }
    if (results) { results.style.display = 'none'; results.innerHTML = ''; }
    if (feed) { feed.style.display = 'none'; feed.innerHTML = ''; }

    const url = `/api/reconciliation/workflow/stream${date ? `?date=${encodeURIComponent(date)}` : ''}`;
    const evtSource = new EventSource(url);
    _reconEventSource = evtSource;

    // EventSource fires `onerror` on ANY connection close — including the clean
    // close the server initiates right after sending a 'complete' or 'error'
    // frame. Without this flag, the generic "Connection error" message would
    // overwrite the real final status. Set inside the terminal-event handlers.
    let streamTerminatedCleanly = false;

    const stepProgress = { 1: 25, 2: 50, 3: 75, 4: 95 };

    evtSource.onmessage = (e) => {
        try {
            const event = JSON.parse(e.data);
            handleReconEvent(event, progressMsg, progressBar, results);
        } catch { /* ignore parse errors */ }
    };

    evtSource.onerror = () => {
        evtSource.close();
        _reconEventSource = null;
        // Server-initiated close after a clean terminal frame ('complete' /
        // 'error') is not a connection error — leave the real status message
        // in place.
        if (streamTerminatedCleanly) return;
        if (progressMsg) progressMsg.textContent = 'Connection error — check server logs.';
        if (progressBar) progressBar.style.background = '#ff6b6b';
    };

    function handleReconEvent(event, progressMsg, progressBar, results) {
        const feed = document.getElementById('recon-feed');

        switch (event.type) {
            case 'start':
                if (progressMsg) progressMsg.textContent = event.message || 'Starting...';
                if (progressBar) progressBar.style.width = '10%';
                break;

            case 'progress': {
                const pct = event.step && event.total
                    ? Math.round((event.step / event.total) * 90) + '%'
                    : progressBar?.style.width || '20%';
                if (progressMsg) progressMsg.textContent = event.message || '';
                if (progressBar) progressBar.style.width = pct;
                break;
            }

            case 'check_line': {
                if (!feed) break;
                feed.style.display = 'block';
                const { location, label, value, flag } = event;
                const color = flag === 'ok' ? '#00b894' : flag === 'warn' ? '#ff6b6b' : 'rgba(255,255,255,0.5)';

                if (label === 'start') {
                    // Location header — add spacer between locations
                    if (feed.innerHTML !== '') {
                        feed.insertAdjacentHTML('beforeend', '<div style="height:10px"></div>');
                    }
                    feed.insertAdjacentHTML('beforeend',
                        `<div style="color:rgba(255,255,255,0.9);font-weight:700;font-size:0.82rem;margin-bottom:4px;letter-spacing:0.02em">${value}</div>`
                    );
                } else if (label === 'status') {
                    const statusLabels = {
                        clean: 'CLEAN',
                        net_sales_mismatch: 'NET SALES MISMATCH',
                        journal_unbalanced: 'JOURNAL UNBALANCED',
                        cash_shortage: 'CASH SHORTAGE',
                        needs_review: 'NEEDS REVIEW',
                    };
                    const icon = flag === 'ok' ? '✓' : '⚠';
                    const label2 = statusLabels[value] || value.toUpperCase();
                    feed.insertAdjacentHTML('beforeend',
                        `<div style="margin-top:5px;padding-top:5px;border-top:1px solid rgba(255,255,255,0.07);color:${color};font-weight:700;font-size:0.76rem;letter-spacing:0.06em">${icon} ${label2}</div>`
                    );
                } else {
                    // Comparison row
                    const deltaNote = (() => {
                        if (label === 'Delta' && flag === 'ok') return ' <span style="color:#00b894;font-size:0.7rem">✓ match</span>';
                        if (label === 'Delta' && flag === 'warn') return ' <span style="color:#ff6b6b;font-size:0.7rem">⚠ mismatch</span>';
                        if (label === 'Over / Short' && flag === 'warn') return ' <span style="color:#ff6b6b;font-size:0.7rem">⚠ cash short</span>';
                        if (label === 'Over / Short' && flag === 'info' && value.startsWith('−')) return ' <span style="color:#f0a500;font-size:0.7rem">minor short</span>';
                        if (label === 'Journal Entry' && flag === 'ok') return ' <span style="color:#00b894;font-size:0.7rem">✓</span>';
                        if (label === 'Journal Entry' && flag === 'warn') return ' <span style="color:#ff6b6b;font-size:0.7rem">⚠</span>';
                        return '';
                    })();
                    feed.insertAdjacentHTML('beforeend',
                        `<div style="display:flex;gap:8px;padding:1px 0 1px 12px;line-height:1.6">
                            <span style="color:rgba(255,255,255,0.35);min-width:110px;flex-shrink:0">${label}</span>
                            <span style="color:${color}">${value}${deltaNote}</span>
                        </div>`
                    );
                }
                // Auto-scroll feed
                feed.scrollTop = feed.scrollHeight;
                break;
            }

            case 'entry':
                if (event.entry) _reconEntries.push(event.entry);
                if (progressMsg) progressMsg.textContent = `Checked ${_reconEntries.length} location(s)...`;
                break;

            case 'complete':
                streamTerminatedCleanly = true;
                evtSource.close();
                _reconEventSource = null;
                if (progressBar) progressBar.style.width = '100%';
                if (progressMsg) progressMsg.textContent = 'Complete';
                if (results) {
                    results.style.display = 'block';
                    results.innerHTML = buildReconResultsHtml(event.summary);
                }
                // Update the saved thread
                agentThreads['bakery-reconciliation'] = document.getElementById('recon-dashboard')?.outerHTML || '';
                break;

            case 'error':
                streamTerminatedCleanly = true;
                evtSource.close();
                _reconEventSource = null;
                if (progressMsg) progressMsg.textContent = `Error: ${event.message}`;
                if (progressBar) {
                    progressBar.style.width = '100%';
                    progressBar.style.background = '#ff6b6b';
                }
                break;
        }
    }
}

function buildReconResultsHtml(summary) {
    if (!summary) return '';
    const { date, entries, clean, needsReview, aiSummary } = summary;

    // Status color helpers
    const statusColor = (s) => ({
        clean:              '#00b894',
        net_sales_mismatch: '#f0a500',
        journal_unbalanced: '#ff6b6b',
        cash_shortage:      '#ff6b6b',
        needs_review:       '#f0a500',
    }[s] || '#aaa');

    const statusLabel = (s) => ({
        clean:              'Clean',
        net_sales_mismatch: 'Net Sales Mismatch',
        journal_unbalanced: 'Journal Unbalanced',
        cash_shortage:      'Cash Shortage',
        needs_review:       'Needs Review',
    }[s] || s);

    const fmtCur = (n) => n == null ? '—' : `$${Math.abs(n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
    const fmtDelta = (n) => {
        if (n == null) return '—';
        const abs = Math.abs(n);
        const sign = n >= 0 ? '+' : '−';
        return `${sign}$${abs.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
    };

    // Summary header
    let html = `
        <div style="margin-bottom:14px">
            <div style="display:flex;gap:12px;margin-bottom:10px">
                <div style="background:rgba(0,184,148,0.1);border:1px solid rgba(0,184,148,0.25);border-radius:10px;padding:8px 14px;text-align:center">
                    <div style="font-size:1.4rem;font-weight:900;color:#00b894">${clean}</div>
                    <div style="font-size:0.68rem;opacity:0.5;text-transform:uppercase;letter-spacing:.06em">Clean</div>
                </div>
                <div style="background:rgba(255,107,107,0.08);border:1px solid rgba(255,107,107,0.2);border-radius:10px;padding:8px 14px;text-align:center">
                    <div style="font-size:1.4rem;font-weight:900;color:#ff6b6b">${needsReview}</div>
                    <div style="font-size:0.68rem;opacity:0.5;text-transform:uppercase;letter-spacing:.06em">Needs Review</div>
                </div>
                <div style="background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.08);border-radius:10px;padding:8px 14px;text-align:center">
                    <div style="font-size:1.4rem;font-weight:900;opacity:0.8">${entries.length}</div>
                    <div style="font-size:0.68rem;opacity:0.5;text-transform:uppercase;letter-spacing:.06em">Total</div>
                </div>
            </div>`;

    if (aiSummary) {
        html += `<p style="font-size:0.85rem;opacity:0.7;margin:0 0 14px;line-height:1.5">${aiSummary}</p>`;
    }

    if (entries.length === 0) {
        html += `<p style="opacity:0.5;font-size:0.85rem">No In Progress entries found for ${date}.</p></div>`;
        return html;
    }

    // Per-location bookkeeping variance report — one card per location.
    // Standard 4-column accounting layout: Toast | R365 | Variance | Status.
    // Status uses bookkeeping convention:
    //   ● Tied      (green)  — both sides agree to the cent (or n/a side is irrelevant)
    //   ● Pending   (amber)  — data not yet entered (typically R365 totalDeposit blank)
    //   ● Flagged   (red)    — real variance requiring action
    // Final disposition is POST (all 4 lines Tied) or HOLD (any not Tied).
    html += `<div style="display:flex;flex-direction:column;gap:10px;margin-bottom:16px">`;

    // Helper: render one variance line. Returns a row of the variance table.
    // Uses standard accounting status language (Tied / Pending / Flagged).
    //   amounts: { toast: number|null, r365: number|null }
    //   variance: signed difference (R365 − Toast), or null when Toast n/a
    //   status: 'tied' | 'pending' | 'flagged'
    //   detail: optional string shown after the variance amount
    const renderVarianceLine = (label, toast, r365, variance, status, detail) => {
        const dot = status === 'tied'    ? '<span style="color:#00b894">●</span>'
                  : status === 'pending' ? '<span style="color:#f0a500">●</span>'
                  : status === 'flagged' ? '<span style="color:#ff6b6b">●</span>'
                  : '<span style="opacity:0.3">●</span>';
        const statusWord = status === 'tied' ? 'Tied'
                         : status === 'pending' ? 'Pending'
                         : status === 'flagged' ? 'Flagged'
                         : '—';
        const statusColor = status === 'tied' ? '#00b894'
                          : status === 'pending' ? '#f0a500'
                          : status === 'flagged' ? '#ff6b6b' : 'rgba(255,255,255,0.4)';
        const fmtCell = (v) => v == null ? `<span style="opacity:0.4">—</span>` : fmtCur(v);
        const fmtVarCell = (v) => {
            if (v == null) return `<span style="opacity:0.4">—</span>`;
            if (Math.abs(v) < 0.01) return `<span style="opacity:0.7">$0.00</span>`;
            const sign = v < 0 ? '−' : '+';
            const colour = status === 'tied' ? 'rgba(255,255,255,0.7)' : statusColor;
            return `<span style="color:${colour}">(${sign}${fmtCur(Math.abs(v))})</span>`;
        };
        return `
            <tr style="font-size:0.78rem">
                <td style="padding:4px 8px;opacity:0.85">${label}</td>
                <td style="padding:4px 8px;text-align:right;font-variant-numeric:tabular-nums">${fmtCell(toast)}</td>
                <td style="padding:4px 8px;text-align:right;font-variant-numeric:tabular-nums">${fmtCell(r365)}</td>
                <td style="padding:4px 8px;text-align:right;font-variant-numeric:tabular-nums">${fmtVarCell(variance)}</td>
                <td style="padding:4px 8px;color:${statusColor};white-space:nowrap">${dot} ${statusWord}${detail ? `<span style="opacity:0.6;font-size:0.72rem;margin-left:4px">${detail}</span>` : ''}</td>
            </tr>`;
    };

    // Canonical reason-code → display string map. Codes come from the
    // LangGraph (src/reconciliation/dss-commit-graph.ts) + isApprovable
    // (src/reconciliation/approval-gates.ts). The UI never invents its own
    // refuse classification — it asks "what would the graph say" and shows
    // exactly that. Status taxonomy: 'tied' (●green), 'pending' (●amber),
    // 'flagged' (●red).
    const GATE_CODE_DISPLAY = {
        pass:                          { severity: 'ok',      label: 'Approvable',           tooltip: 'All four lines tied — graph would type the deposit and approve.' },
        net_mismatch:                  { severity: 'flagged', label: 'Net Sales mismatch',   tooltip: 'Toast and R365 disagree on net sales — strict-zero refuses until the source disagreement is resolved.' },
        journal_unbalanced:            { severity: 'flagged', label: 'Journal D ≠ C',         tooltip: 'R365 journal entry is internally unbalanced — fix in R365 before approving.' },
        coherence_variance:            { severity: 'flagged', label: 'Coherence variance',   tooltip: 'Toast net ≠ cash deposit + non-cash. Books do not reconcile across tenders.' },
        broken_form:                   { severity: 'flagged', label: 'Broken — recover',     tooltip: 'R365 form is in a broken state (likely after a failed prior approval). Delete the row in R365 → wait ~30 min for Connect Tool repoll.' },
        no_dss_row:                    { severity: 'pending', label: 'No DSS row',           tooltip: 'No DSS row found for this date in R365.' },
        no_toast_data:                 { severity: 'pending', label: 'No Toast data',        tooltip: 'No Toast orders found for this date.' },
        unmapped_location:             { severity: 'flagged', label: 'Unmapped location',    tooltip: 'Location is not in the Toast RESTAURANTS map.' },
        deposit_write_failed:          { severity: 'flagged', label: 'Deposit write failed', tooltip: 'R365 rejected the deposit value — see audit log for details.' },
        expected_cash_disagreement:    { severity: 'flagged', label: 'Toast/R365 expected cash differ', tooltip: 'Toast and R365 disagree on what the day\'s expected cash should be. Typing the Toast value would leave a non-zero overShort residual that the platform would auto-unapprove. Refused pre-typing to avoid the round-trip — investigate why the two sources disagree.' },
        snapshot_drift:                { severity: 'flagged', label: 'Preview drifted',      tooltip: 'Accounting snapshot changed between preview and commit. Re-preview before approving.' },
        audit_pending_failed:          { severity: 'flagged', label: 'Audit failed',         tooltip: 'Could not write audit event — refusing to proceed.' },
        navigation_failed:             { severity: 'flagged', label: 'Navigation failed',    tooltip: 'R365 form did not load.' },
        type_deposit_failed:           { severity: 'flagged', label: 'Typing failed',        tooltip: 'Vision agent could not type the deposit value into R365.' },
        vision_approve_failed:         { severity: 'flagged', label: 'Approve click failed', tooltip: 'Vision agent could not click the Approve button.' },
        grid_verify_mismatch:          { severity: 'flagged', label: 'Verify mismatch',      tooltip: 'R365 grid did not show the row as Approved after the click — verification failed.' },
        phantom_shortage_unapproved:   { severity: 'flagged', label: 'Strict-zero refused',  tooltip: 'Post-approve grid showed totalDeposit drift or non-zero overShort. Auto-unapproved to restore pre-commit state; books unchanged.' },
        phantom_shortage_unapprove_failed: { severity: 'flagged', label: 'CRITICAL — manual fix needed', tooltip: 'Strict-zero violation occurred AND auto-unapprove failed. Manual unapprove required in R365.' },
        already_approved:              { severity: 'flagged', label: 'Already Approved',     tooltip: 'R365 grid showed the row Approved at snapshot_pre — likely a double-click race or a parallel operator. No mutation performed; safe to refresh the dashboard.' },
        dss_grid_unavailable:          { severity: 'flagged', label: 'DSS grid unavailable', tooltip: 'R365 grid did not load within 45s — infrastructure flake. Safe to retry.' },
        saved:                         { severity: 'ok',      label: 'Approved',             tooltip: 'Posted to R365.' },
    };
    // Expose for approveLocation() (which runs outside this closure) so the
    // refusal banner can render the canonical label/tooltip per reasonCode.
    window.__GATE_CODE_DISPLAY = GATE_CODE_DISPLAY;

    for (const e of entries) {
        const locSafe = e.location.replace(/'/g, "\\'");

        // ── Build the four variance lines ─────────────────────────────────
        // 1) Net Sales — Toast vs R365
        const netVariance = (e.toastNetSales != null && e.r365NetSales != null)
            ? Math.round((e.r365NetSales - e.toastNetSales) * 100) / 100
            : null;
        const netStatus = e.netSalesMatch === true ? 'tied'
                        : e.netSalesMatch === false ? 'flagged'
                        : 'pending';

        // 2) Cash Deposit — Toast expected (cash + adjustments) vs R365 totalDeposit
        //
        // Pending = the platform will fill this in (deposit unentered).
        // Flagged = the platform can't fix it (no Toast data, or values disagree).
        const toastExpected = e.depositEntered;        // Toast-derived expected
        const r365Deposit   = e.totalDeposit ?? 0;     // R365's actual entered value
        let depStatus, depVariance, depDetail;
        if (toastExpected == null) {
            depStatus = 'flagged';   depVariance = null;
            depDetail = 'no Toast data';
        } else if (r365Deposit === 0) {
            depStatus = 'pending';   depVariance = null;
            depDetail = 'unentered — platform will type';
        } else {
            depVariance = Math.round((r365Deposit - toastExpected) * 100) / 100;
            depStatus = Math.abs(depVariance) < 0.01 ? 'tied' : 'flagged';
        }

        // 3) Cash Drawer — R365 over/short only (Toast doesn't track drawer count).
        //
        // R365 auto-computes overShort = totalDeposit − expectedCash, where
        // expectedCash is R365's own internal view (synced from Toast Connect
        // Tool). When totalDeposit is unentered (= 0), the current overShort
        // is just −expectedCash. We can recover R365's expectedCash from the
        // current state:
        //
        //     E_R = D_R − O_R     (rearranging the formula above)
        //
        // and predict what overShort will be AFTER the platform types the
        // Toast-derived deposit D_T:
        //
        //     predicted O_R_after = D_T − E_R
        //                         = D_T − D_R + O_R
        //
        // If that residual is non-zero, the LangGraph's verifyGrid will catch
        // it and autoUnapprove will walk the row back. So the UI must classify
        // the post-typing reality, not the pre-typing artifact.
        //
        // Three states:
        //   · deposit unentered AND predicted residual is zero → Pending
        //     (platform will type, R365 will recompute to 0, row will post)
        //   · deposit unentered AND predicted residual ≠ 0 → Flagged
        //     (Toast and R365 disagree on expected cash; post will refuse)
        //   · deposit entered AND |overShort| < $0.01 → Tied
        //   · deposit entered AND |overShort| ≥ $0.01 → Flagged (real drawer issue)
        let drawerStatus, drawerDetail;
        if (depStatus === 'pending' && r365Deposit === 0) {
            // Predict post-typing residual from R365's currently-implied expectedCash
            const predictedResidual = (toastExpected ?? 0) - 0 + (e.overShort || 0);
            if (Math.abs(predictedResidual) < 0.01) {
                drawerStatus = 'pending';
                drawerDetail = 'recomputes to 0 when deposit is typed';
            } else {
                drawerStatus = 'flagged';
                const sign = predictedResidual < 0 ? '−' : '+';
                drawerDetail = `predicted post-type overShort = ${sign}${fmtCur(Math.abs(predictedResidual))} (Toast vs R365 disagree on expected cash by ${fmtCur(Math.abs(predictedResidual))})`;
            }
        } else if (Math.abs(e.overShort || 0) < 0.01) {
            drawerStatus = 'tied';
            drawerDetail = null;
        } else {
            drawerStatus = 'flagged';
            drawerDetail = 'review with store';
        }

        // 4) Journal D = C — R365 internal balance only.
        // "Not loadable" is broken_form territory (R365 invalidated the
        // transaction); flagged not pending — platform can't resolve.
        let jStatus, jVariance, jDetail;
        if (e.debitTotal == null || e.creditTotal == null) {
            jStatus = 'flagged';   jVariance = null;
            jDetail = 'totals not loadable — recover row in R365';
        } else {
            jVariance = Math.round((e.debitTotal - e.creditTotal) * 100) / 100;
            jStatus   = Math.abs(jVariance) < 0.01 ? 'tied' : 'flagged';
            jDetail   = jStatus === 'flagged' ? 'R365 accounting error' : null;
        }

        // 5) Toast Self-Balance — the gate's strict `coherence_variance` check.
        //
        // Σ(payment.amount net of refunds + tipAmount)  ===  Σ(check.totalAmount)
        //
        // This is INTERNAL to Toast — completely separate from the cross-tender
        // "Coherence" computation (which is more lenient with $20/8% tolerance).
        // Strict zero rule applies here because if Toast itself doesn't balance,
        // no downstream R365 math can be trusted. The runtime gate refuses with
        // reasonCode='coherence_variance' on any non-zero variance — so we must
        // surface this BEFORE the operator clicks Post. Added 2026-05-13 after
        // the Islamorada 5/5 UX bug (card looked clean, gate refused with $35.08
        // self-balance variance the dashboard wasn't showing).
        let sbStatus, sbDetail;
        if (e.toastSelfBalanceVariance == null) {
            sbStatus = 'pending';       // Toast data not yet computed
            sbDetail = 'pending';
        } else if (Math.abs(e.toastSelfBalanceVariance) < 0.005) {
            sbStatus = 'tied';
            sbDetail = null;
        } else {
            sbStatus = 'flagged';
            sbDetail = `payments don't tie to bills by ${fmtCur(e.toastSelfBalanceVariance)} — open tab, overtip, or refund timing`;
        }

        // ── Disposition: POST iff the graph would accept this row ─────────
        //
        // The graph's runGate (isApprovable) refuses on net mismatch, journal
        // unbalanced, coherence variance, broken form. Those are the FLAGGED
        // statuses below — they require upstream action.
        //
        // PENDING statuses (deposit unentered, drawer pending pending-deposit)
        // are the platform's primary job: type the deposit, R365 recomputes,
        // graph approves. So a row that's all (Tied | Pending) with no
        // Flagged is POST-able; the graph will resolve the pending values
        // by typing the deposit.
        const lines      = [netStatus, depStatus, drawerStatus, jStatus, sbStatus];
        const tied       = lines.filter(s => s === 'tied').length;
        const flagged    = lines.filter(s => s === 'flagged').length;
        const pending    = lines.filter(s => s === 'pending').length;
        const canPost    = flagged === 0;

        // Build a precise HOLD reason from the line statuses.
        const holdReasons = [];
        if (netStatus === 'flagged')    holdReasons.push(`Net Sales variance ${fmtCur(netVariance)}`);
        if (depStatus === 'flagged')    holdReasons.push(depDetail === 'no Toast data' ? 'No Toast data for this date' : `Cash Deposit variance ${fmtCur(depVariance)}`);
        if (drawerStatus === 'flagged') holdReasons.push(`Cash Drawer Over/Short ${fmtCur(e.overShort)} — review with store`);
        if (jStatus === 'flagged')      holdReasons.push(jDetail === 'totals not loadable — recover row in R365' ? 'Journal not loadable — recover row in R365' : `Journal unbalanced by ${fmtCur(jVariance)}`);
        if (sbStatus === 'flagged')     holdReasons.push(`Toast Self-Balance variance ${fmtCur(e.toastSelfBalanceVariance)} (collected vs billed) — gate will refuse with coherence_variance`);

        const dispositionBadge = canPost
            ? `<span style="background:rgba(0,184,148,0.15);color:#00b894;border:1px solid rgba(0,184,148,0.3);border-radius:6px;padding:3px 10px;font-size:0.72rem;font-weight:800;letter-spacing:.04em">POST</span>`
            : `<span style="background:rgba(240,165,0,0.12);color:#f0a500;border:1px solid rgba(240,165,0,0.3);border-radius:6px;padding:3px 10px;font-size:0.72rem;font-weight:800;letter-spacing:.04em">HOLD</span>`;

        const actionButton = canPost
            ? `<button onclick="approveLocation('${locSafe}', '${date}', ${toastExpected ?? 0}, this)"
                title="All four lines tied. Approving will vision-type the deposit, click Approve in R365, and verify the post-state."
                style="background:#00b894;color:#0c0f14;border:none;border-radius:8px;padding:6px 18px;font-size:0.78rem;font-weight:800;cursor:pointer;white-space:nowrap">
                Post to R365
              </button>`
            : `<button disabled
                title="${holdReasons.join(' · ')}"
                style="background:rgba(255,255,255,0.04);color:rgba(255,255,255,0.4);border:1px solid rgba(255,255,255,0.08);border-radius:8px;padding:6px 18px;font-size:0.78rem;font-weight:800;cursor:not-allowed;white-space:nowrap">
                Hold
              </button>`;

        let dispositionText;
        if (canPost && tied === 5) {
            dispositionText = 'All 5 lines tied — ready to post.';
        } else if (canPost) {
            // Mix of tied + pending, no flagged. Platform will type the deposit
            // and let R365 recompute the drawer; will refuse if residual ≠ 0.
            dispositionText = `${tied} tied · ${pending} pending — platform will type the deposit; verifyGrid checks the post-typing residual.`;
        } else {
            const tail = holdReasons.length > 0
                ? holdReasons[0] + (holdReasons.length > 1 ? ` <span style="opacity:0.5">(+${holdReasons.length - 1} more)</span>` : '')
                : '';
            dispositionText = `${tied} tied · ${pending} pending · ${flagged} flagged. ${tail}`;
        }
        const dispositionLine = `<div style="font-size:0.78rem;color:rgba(255,255,255,${canPost ? '0.7' : '0.7'})">${dispositionText}</div>`;

        // Refusal banner — empty until approveLocation fires. Populated post-click
        // with the structured reasonCode + human reason so operators don't have
        // to hover the button to see why an approve refused. id is per-location
        // so multiple cards can refuse independently.
        const refusalBanner = `<div id="recon-refusal-${e.location.replace(/\s+/g,'-')}" style="display:none;margin-top:6px;font-size:0.74rem;padding:6px 8px;border-radius:6px;background:rgba(255,107,107,0.08);border:1px solid rgba(255,107,107,0.25);color:#ff8a8a"></div>`;

        html += `
            <div style="background:rgba(255,255,255,0.02);border:1px solid rgba(255,255,255,0.08);border-radius:10px;padding:12px 14px" id="recon-row-${e.location.replace(/\s+/g,'-')}">
                <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:8px">
                    <div style="display:flex;align-items:center;gap:10px">
                        <span style="font-weight:700;font-size:0.95rem">${e.location}</span>
                        <span style="opacity:0.5;font-size:0.78rem">· ${date}</span>
                        ${dispositionBadge}
                    </div>
                    ${actionButton}
                </div>
                <table style="width:100%;border-collapse:collapse;margin-bottom:6px">
                    <thead>
                        <tr style="font-size:0.66rem;text-transform:uppercase;letter-spacing:.06em;opacity:0.4">
                            <th style="text-align:left;padding:2px 8px;font-weight:700"></th>
                            <th style="text-align:right;padding:2px 8px;font-weight:700">Toast</th>
                            <th style="text-align:right;padding:2px 8px;font-weight:700">R365</th>
                            <th style="text-align:right;padding:2px 8px;font-weight:700">Variance</th>
                            <th style="text-align:left;padding:2px 8px;font-weight:700">Status</th>
                        </tr>
                    </thead>
                    <tbody>
                        ${renderVarianceLine('Net Sales',         e.toastNetSales, e.r365NetSales, netVariance, netStatus, null)}
                        ${renderVarianceLine('Cash Deposit',      toastExpected,   r365Deposit === 0 ? null : r365Deposit, depVariance, depStatus, depDetail)}
                        ${renderVarianceLine('Cash Drawer',       null,            e.overShort,    e.overShort, drawerStatus, drawerDetail)}
                        ${renderVarianceLine('Journal D=C',       null,            e.debitTotal,   jVariance, jStatus, jDetail)}
                        ${renderVarianceLine('Toast Self-Balance', e.toastCollected, e.toastBilled, e.toastSelfBalanceVariance, sbStatus, sbDetail)}
                    </tbody>
                </table>
                ${dispositionLine}
                ${refusalBanner}
            </div>`;
    }

    html += `</div></div>`;
    return html;
}

async function approveLocation(location, date, depositAmount, btn) {
    // Note: depositAmount is no longer sent — the server uses the gate-computed
    // production-formula deposit (Toast cashSales + signed entry adjustments).
    // We only pass {date, locations} now. Passing depositAmounts is ignored.
    if (btn) { btn.disabled = true; btn.textContent = 'Approving...'; btn.style.opacity = '0.6'; }
    const banner = document.getElementById(`recon-refusal-${location.replace(/\s+/g,'-')}`);
    if (banner) { banner.style.display = 'none'; banner.innerHTML = ''; }
    try {
        const resp = await fetch('/api/reconciliation/workflow/approve', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ date, locations: [location] }),
        });
        const data = await resp.json();
        const reason     = data.reasons?.[location]     || '';
        const reasonCode = data.reasonCodes?.[location] || '';
        if (resp.ok && data.saved && data.saved.includes(location)) {
            if (btn) {
                btn.textContent = '✓ Approved';
                btn.title = reason || 'Row approved in R365 (status flipped, deposit posted).';
                btn.style.background = 'rgba(0,184,148,0.15)';
                btn.style.color = '#00b894';
                btn.style.border = '1px solid rgba(0,184,148,0.3)';
                btn.style.opacity = '1';
            }
        } else {
            if (btn) {
                btn.textContent = 'Refused';
                btn.title = reason || 'Approval refused. See audit log for details.';
                btn.style.background = 'rgba(255,107,107,0.15)';
                btn.style.color = '#ff6b6b';
                btn.disabled = false;
                btn.style.opacity = '1';
            }
            // Visible refusal banner — show the structured reasonCode (via the
            // canonical GATE_CODE_DISPLAY map) + the full human reason. Operators
            // shouldn't have to hover the button to find out why an approve
            // refused. Origin: 2026-05-13 Islamorada 5/5 — gate refused with
            // coherence_variance but the UI gave no surfaced explanation.
            if (banner) {
                const info = (typeof window !== 'undefined' && window.__GATE_CODE_DISPLAY?.[reasonCode]) || null;
                const codeLabel = info?.label || reasonCode || 'Refused';
                const tooltip   = info?.tooltip || '';
                banner.innerHTML = `<div style="font-weight:700;letter-spacing:.02em">⚠ Refused — ${codeLabel}${reasonCode ? ` <span style="opacity:0.6;font-weight:400">[${reasonCode}]</span>` : ''}</div><div style="opacity:0.85;margin-top:2px;line-height:1.4">${reason || tooltip || 'No reason returned by the server.'}</div>`;
                banner.style.display = 'block';
            }
        }
    } catch (err) {
        console.error('[approveLocation]', err);
        if (btn) { btn.textContent = 'Error'; btn.disabled = false; btn.style.opacity = '1'; }
        if (banner) {
            banner.innerHTML = `<div style="font-weight:700">⚠ Network error</div><div style="opacity:0.85;margin-top:2px">${(err && err.message) || String(err)}</div>`;
            banner.style.display = 'block';
        }
    }
}

async function approveAndSave() {
    const btn = document.getElementById('recon-approve-btn');
    if (btn) {
        btn.textContent = 'Approving...';
        btn.disabled = true;
    }

    const cleanEntries  = _reconEntries.filter(e => e.status === 'clean');
    const cleanLocations = cleanEntries.map(e => e.location);
    if (cleanLocations.length === 0) return;

    // depositAmounts is no longer sent — server applies the production cash
    // formula (Toast cashSales + signed entry adjustments) per location and
    // refuses anything that doesn't tie to the cent. Strict-zero gate runs
    // server-side regardless of what the UI thinks is "clean".
    try {
        const resp = await fetch('/api/reconciliation/workflow/approve', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ date: _reconDate, locations: cleanLocations }),
        });
        const data = await resp.json();

        if (resp.ok) {
            const saved  = data.saved?.length  || 0;
            const failed = data.failed?.length || 0;
            if (btn) {
                btn.textContent = `${saved} approved${failed > 0 ? `, ${failed} refused` : ''}`;
                btn.style.background = failed > 0 ? '#f0a500' : '#00b894';
                btn.disabled = false;
            }
        } else {
            if (btn) {
                btn.textContent = 'Error — check logs';
                btn.style.background = '#ff6b6b';
                btn.disabled = false;
            }
        }
    } catch (err) {
        console.error('[recon approve]', err);
        if (btn) {
            btn.textContent = 'Network error';
            btn.style.background = '#ff6b6b';
            btn.disabled = false;
        }
    }
}

// ─── Sportsbook Compliance — hourly digest tile ──────────────────────────────
// The compliance poller runs hourly server-side; this tile reads what's there
// and re-polls the API every 60s while the tile is open so a manual /refresh
// or a freshly-completed hourly poll is reflected without a page reload.

let _complianceRefreshTimer = null;
let _complianceLastLoadedAt = null;

function stopComplianceRefresh() {
    if (_complianceRefreshTimer) {
        clearInterval(_complianceRefreshTimer);
        _complianceRefreshTimer = null;
    }
}

function renderComplianceTile() {
    const agentId = 'sportsbook-compliance';
    const thread  = document.getElementById('chat-thread');
    if (!thread) return;

    const shellHtml = `
        <div class="msg msg-agent" id="compliance-tile">
            <div class="msg-avatar">⚖</div>
            <div class="msg-body">
                <span class="msg-sender">Sportsbook Compliance Agent</span>
                <div style="margin-top:14px">
                    <div style="display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:14px;gap:14px;flex-wrap:wrap">
                        <div>
                            <div style="font-size:0.78rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.35">Regulatory Digest</div>
                            <div style="font-size:1.4rem;font-weight:700;margin-top:4px">Today's Briefing</div>
                            <div id="compliance-briefing" style="font-size:0.92rem;opacity:0.78;margin-top:8px;max-width:640px;line-height:1.55">Loading…</div>
                        </div>
                        <div style="display:flex;align-items:center;gap:10px">
                            <button id="compliance-refresh-btn" onclick="manualComplianceRefresh()"
                                    style="background:rgba(255,255,255,0.07);border:1px solid rgba(255,255,255,0.14);color:#fff;padding:7px 13px;border-radius:8px;font-size:0.78rem;cursor:pointer;display:flex;align-items:center;gap:6px;transition:background 0.15s">
                                <span style="font-size:0.95rem">↻</span> Refresh
                            </button>
                        </div>
                    </div>

                    <div id="compliance-counts" style="display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:10px;margin-bottom:18px"></div>

                    <div style="display:grid;grid-template-columns:1fr;gap:18px">
                        <div>
                            <div style="font-size:0.78rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.5;margin-bottom:8px">📅 Upcoming Deadlines</div>
                            <div id="compliance-deadlines" style="background:rgba(0,0,0,0.25);border:1px solid rgba(255,255,255,0.07);border-radius:12px;padding:0;overflow:hidden">
                                <div style="padding:24px;color:rgba(255,255,255,0.4);font-size:0.85rem;text-align:center">Loading deadlines…</div>
                            </div>
                        </div>
                        <div>
                            <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px">
                                <div style="font-size:0.78rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.5">📰 What's New</div>
                                <div id="compliance-jurisdiction-filter" style="display:flex;gap:5px"></div>
                            </div>
                            <div id="compliance-news" style="display:grid;grid-template-columns:1fr;gap:10px"></div>
                        </div>
                    </div>

                    <div id="compliance-footer" style="margin-top:14px;font-size:0.72rem;opacity:0.35;display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap"></div>
                </div>
            </div>
        </div>`;

    thread.innerHTML = shellHtml;
    agentThreads[agentId] = shellHtml;
    agentRendering[agentId] = false;

    loadComplianceTile();
    stopComplianceRefresh();
    _complianceRefreshTimer = setInterval(() => {
        if (currentAgent !== agentId) {
            stopComplianceRefresh();
            return;
        }
        loadComplianceTile();
    }, 60_000);
}

let _complianceJurisdictionFilter = null;  // null = all

async function loadComplianceTile() {
    const agentId = 'sportsbook-compliance';
    if (currentAgent !== agentId) return;

    try {
        const [digestResp, itemsResp, deadlinesResp, sourcesResp] = await Promise.all([
            fetch('/api/compliance/digest'),
            fetch('/api/compliance/items?sinceDays=14&limit=60'),
            fetch('/api/compliance/deadlines?withinDays=90'),
            fetch('/api/compliance/sources'),
        ]);
        if (digestResp.status === 401) {
            renderComplianceError('Session expired. Refresh the page to sign in again.');
            return;
        }
        for (const r of [digestResp, itemsResp, deadlinesResp, sourcesResp]) {
            if (!r.ok) throw new Error(`${r.url} → ${r.status}`);
        }
        const { digest, pollerStatus } = await digestResp.json();
        const { items }     = await itemsResp.json();
        const { deadlines } = await deadlinesResp.json();
        const { sources }   = await sourcesResp.json();
        _complianceLastLoadedAt = new Date();

        renderComplianceBriefing(digest);
        renderComplianceCounts(digest, sources);
        renderComplianceDeadlines(deadlines);
        renderComplianceJurisdictionFilter(items);
        renderComplianceNews(items);
        renderComplianceFooter(pollerStatus, sources);

        const tile = document.getElementById('compliance-tile');
        if (tile) agentThreads[agentId] = tile.outerHTML;
    } catch (err) {
        console.error('[compliance] load failed:', err);
        renderComplianceError(`Failed to load: ${err.message || err}`);
    }
}

function renderComplianceError(msg) {
    const briefing = document.getElementById('compliance-briefing');
    if (briefing) briefing.innerHTML = `<span style="color:#ff8989">${escapeHtml(msg)}</span>`;
}

function renderComplianceBriefing(digest) {
    const el = document.getElementById('compliance-briefing');
    if (!el) return;
    if (!digest) {
        el.innerHTML = '<span style="opacity:0.6">No digest yet — the hourly poll runs after server boot. Hit refresh to trigger one now.</span>';
        return;
    }
    el.innerHTML = digest.briefing
        ? markdownInline(digest.briefing)
        : '<span style="opacity:0.6">Quiet day — nothing new to report.</span>';
}

function renderComplianceCounts(digest, sources) {
    const el = document.getElementById('compliance-counts');
    if (!el) return;
    const c = digest?.counts ?? { totalItems: 0, newItems: 0, deadlinesThisWeek: 0, deadlinesThisMonth: 0, overdue: 0 };
    const ok = sources.filter(s => s.lastFetch && s.lastFetch.ok).length;

    const pill = (label, value, color, sub) => `
        <div style="background:rgba(0,0,0,0.25);border:1px solid ${color};border-radius:10px;padding:11px 13px">
            <div style="font-size:0.65rem;font-weight:700;text-transform:uppercase;letter-spacing:.08em;opacity:.55">${label}</div>
            <div style="font-size:1.45rem;font-weight:700;color:${color};margin-top:2px">${value}</div>
            ${sub ? `<div style="font-size:0.7rem;opacity:.5;margin-top:2px">${sub}</div>` : ''}
        </div>`;

    el.innerHTML = [
        pill('Overdue',          c.overdue,           c.overdue           > 0 ? '#ff6b6b' : 'rgba(255,255,255,0.12)', c.overdue > 0 ? 'needs attention' : 'all clear'),
        pill('This Week',        c.deadlinesThisWeek, c.deadlinesThisWeek > 0 ? '#f0a500' : 'rgba(255,255,255,0.12)', 'next 7 days'),
        pill('This Month',       c.deadlinesThisMonth, 'rgba(255,255,255,0.7)',                                      'next 30 days'),
        pill('New Items (24h)',  c.newItems,           c.newItems          > 0 ? '#4a90d9' : 'rgba(255,255,255,0.12)', 'across all sources'),
        pill('Sources OK',       `${ok}/${sources.length}`, ok === sources.length ? '#00b894' : '#f0a500',           'last fetch'),
    ].join('');
}

function severityColor(sev) {
    return ({
        critical: '#ff6b6b',
        high:     '#f0a500',
        medium:   '#f5c542',
        low:      '#4a90d9',
        info:     'rgba(255,255,255,0.4)',
    })[sev] || 'rgba(255,255,255,0.4)';
}
function severityEmoji(sev) {
    return ({ critical: '🔴', high: '🟠', medium: '🟡', low: '🔵', info: '⚪' })[sev] || '⚪';
}

function renderComplianceDeadlines(deadlines) {
    const el = document.getElementById('compliance-deadlines');
    if (!el) return;
    if (!deadlines || deadlines.length === 0) {
        el.innerHTML = `<div style="padding:24px;color:rgba(255,255,255,0.4);font-size:0.85rem;text-align:center">No deadlines in the next 90 days. ✅</div>`;
        return;
    }
    const now = Date.now();
    const rows = deadlines.slice(0, 10).map(d => {
        const due = new Date(d.dueDate);
        const days = Math.floor((due.getTime() - now) / 86_400_000);
        const overdue = days < 0;
        const daysLabel = overdue ? `${Math.abs(days)}d ago` : days === 0 ? 'today' : `in ${days}d`;
        const color = severityColor(d.severity);
        return `
            <div style="display:grid;grid-template-columns:90px 90px 1fr 110px;gap:12px;align-items:center;padding:12px 14px;border-bottom:1px solid rgba(255,255,255,0.05)">
                <div style="font-weight:700;color:${color}">${formatShortDate(due)}</div>
                <div style="font-size:0.75rem;font-weight:600;color:${overdue ? '#ff6b6b' : 'rgba(255,255,255,0.7)'}">${overdue ? '⚠ ' : ''}${daysLabel}</div>
                <div style="font-size:0.88rem;line-height:1.45">
                    <div style="font-weight:600">${severityEmoji(d.severity)} ${escapeHtml(d.label || d.itemTitle || 'Deadline')}</div>
                    <div style="font-size:0.72rem;opacity:0.55;margin-top:2px">${escapeHtml(d.sourceName || '')} · ${escapeHtml(d.type)}</div>
                </div>
                <div style="text-align:right">
                    <a href="${escapeAttr(d.itemUrl)}" target="_blank" rel="noopener noreferrer"
                       style="font-size:0.74rem;color:#88c0ff;text-decoration:none;border:1px solid rgba(136,192,255,0.3);padding:4px 10px;border-radius:6px;display:inline-block">Source ↗</a>
                </div>
            </div>`;
    }).join('');
    el.innerHTML = rows;
}

function renderComplianceJurisdictionFilter(items) {
    const el = document.getElementById('compliance-jurisdiction-filter');
    if (!el) return;
    const counts = items.reduce((acc, i) => {
        if (!i.isRegulatory) return acc;
        acc[i.jurisdiction] = (acc[i.jurisdiction] || 0) + 1;
        return acc;
    }, {});
    const tags = [
        { key: null,         label: `All (${items.filter(i => i.isRegulatory).length})` },
        { key: 'PR',         label: `🇵🇷 PR (${counts.PR || 0})` },
        { key: 'US',         label: `🇺🇸 US (${counts.US || 0})` },
        { key: 'INDUSTRY',   label: `🏛 Industry (${counts.INDUSTRY || 0})` },
    ];
    el.innerHTML = tags.map(t => {
        const active = t.key === _complianceJurisdictionFilter;
        return `<button onclick="setComplianceJurisdiction(${t.key === null ? 'null' : `'${t.key}'`})"
                style="font-size:0.7rem;padding:4px 9px;border-radius:6px;border:1px solid ${active ? '#4a90d9' : 'rgba(255,255,255,0.12)'};background:${active ? 'rgba(74,144,217,0.15)' : 'transparent'};color:#fff;cursor:pointer;transition:all 0.15s">${t.label}</button>`;
    }).join('');
}

function setComplianceJurisdiction(j) {
    _complianceJurisdictionFilter = j;
    loadComplianceTile();
}

function renderComplianceNews(items) {
    const el = document.getElementById('compliance-news');
    if (!el) return;
    let filtered = items.filter(i => i.isRegulatory);
    if (_complianceJurisdictionFilter) {
        filtered = filtered.filter(i => i.jurisdiction === _complianceJurisdictionFilter);
    }
    if (filtered.length === 0) {
        el.innerHTML = `<div style="padding:24px;color:rgba(255,255,255,0.4);font-size:0.85rem;text-align:center;background:rgba(0,0,0,0.25);border:1px solid rgba(255,255,255,0.07);border-radius:12px">No items match this filter.</div>`;
        return;
    }
    el.innerHTML = filtered.slice(0, 25).map(i => {
        const sevColor = severityColor(i.severity);
        const published = new Date(i.publishedAt);
        const isNew = i.firstSeenAt && (Date.now() - new Date(i.firstSeenAt).getTime()) < 24 * 3600 * 1000;
        const topics = (i.topics || []).slice(0, 4).map(t =>
            `<span style="font-size:0.66rem;padding:2px 7px;background:rgba(255,255,255,0.06);border-radius:4px;opacity:.75">${escapeHtml(t)}</span>`,
        ).join(' ');
        return `
            <div style="background:rgba(0,0,0,0.25);border:1px solid rgba(255,255,255,0.07);border-left:3px solid ${sevColor};border-radius:10px;padding:13px 15px">
                <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:12px;margin-bottom:6px">
                    <div style="font-weight:600;font-size:0.95rem;line-height:1.35">
                        ${severityEmoji(i.severity)} ${escapeHtml(i.title)}
                        ${isNew ? '<span style="font-size:0.6rem;background:#4a90d9;color:#fff;padding:1px 6px;border-radius:4px;margin-left:6px;vertical-align:middle">NEW</span>' : ''}
                    </div>
                    <div style="font-size:0.7rem;opacity:0.55;white-space:nowrap">${formatShortDate(published)}</div>
                </div>
                <div style="font-size:0.85rem;opacity:0.78;line-height:1.5;margin-bottom:8px">${escapeHtml(i.summary || '(no summary)')}</div>
                <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap">
                    <div style="display:flex;gap:6px;align-items:center;flex-wrap:wrap">
                        <span style="font-size:0.7rem;padding:2px 8px;background:rgba(255,255,255,0.08);border-radius:4px;font-weight:600">${escapeHtml(i.source)}</span>
                        ${topics}
                        ${i.actionableForWinin ? '<span style="font-size:0.65rem;padding:2px 7px;background:rgba(240,165,0,0.2);color:#ffb84a;border-radius:4px;font-weight:700">ACTION</span>' : ''}
                    </div>
                    <a href="${escapeAttr(i.url)}" target="_blank" rel="noopener noreferrer"
                       style="font-size:0.74rem;color:#88c0ff;text-decoration:none">Read source ↗</a>
                </div>
            </div>`;
    }).join('');
}

function renderComplianceFooter(pollerStatus, sources) {
    const el = document.getElementById('compliance-footer');
    if (!el) return;
    const last = pollerStatus && pollerStatus.lastResult && pollerStatus.lastResult.finishedAt
        ? new Date(pollerStatus.lastResult.finishedAt)
        : null;
    const failing = sources.filter(s => s.lastFetch && !s.lastFetch.ok);
    el.innerHTML = `
        <div>${last ? `Last hourly poll: ${formatRelativeTime(last)}` : 'No poll completed yet'}${pollerStatus?.running ? ' · <span style="color:#4a90d9">running now</span>' : ''}</div>
        <div>${failing.length > 0 ? `<span style="color:#f0a500">⚠ ${failing.length} source${failing.length === 1 ? '' : 's'} failing</span>` : `${sources.length} sources tracked`} · <a href="https://github.com/" style="color:rgba(255,255,255,0.4);text-decoration:none">view ${sources.length} sources</a></div>`;
}

async function manualComplianceRefresh() {
    const btn = document.getElementById('compliance-refresh-btn');
    if (btn) { btn.disabled = true; btn.textContent = 'Refreshing…'; }
    try {
        await fetch('/api/compliance/refresh', { method: 'POST' });
    } catch (err) {
        console.error('[compliance] refresh failed:', err);
    }
    setTimeout(() => {
        if (btn) { btn.disabled = false; btn.innerHTML = '<span style="font-size:0.95rem">↻</span> Refresh'; }
        loadComplianceTile();
    }, 4000);
}

function formatShortDate(d) {
    const opts = { month: 'short', day: 'numeric' };
    if (d.getFullYear() !== new Date().getFullYear()) opts.year = 'numeric';
    return d.toLocaleDateString('en-US', opts);
}

function formatRelativeTime(d) {
    const diff = Date.now() - d.getTime();
    const min = Math.floor(diff / 60000);
    if (min < 1) return 'just now';
    if (min < 60) return `${min}m ago`;
    const h = Math.floor(min / 60);
    if (h < 24) return `${h}h ago`;
    return `${Math.floor(h / 24)}d ago`;
}

// escapeHtml() is defined earlier in the file (DOM-based). escapeAttr is just an alias for our needs.
function escapeAttr(s) { return escapeHtml(String(s ?? '')); }

function markdownInline(text) {
    // Tiny inline markdown — bold/italic/links/code only. Used for the briefing.
    return escapeHtml(text)
        .replace(/\[([^\]]+)\]\(([^)]+)\)/g, '<a href="$2" target="_blank" rel="noopener" style="color:#88c0ff">$1</a>')
        .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
        .replace(/\*([^*]+)\*/g, '<em>$1</em>')
        .replace(/`([^`]+)`/g, '<code style="background:rgba(255,255,255,0.08);padding:1px 4px;border-radius:3px;font-size:0.85em">$1</code>');
}

// Default agent + badge poll are triggered inside loadSession() after auth is confirmed
// ─── Bakery Menu — AJAX-style tile ───────────────────────────────────────────
// Center of responsibility: item performance — top sellers, category mix,
// today vs week vs month movers. Reads /api/menu/items every 60s (the data
// updates only after Toast ingest, which is on a 15-min cadence).

let _menuRefreshTimer = null;

function stopMenuRefresh() {
    if (_menuRefreshTimer) { clearInterval(_menuRefreshTimer); _menuRefreshTimer = null; }
}

function renderMenuDashboard() {
    const agentId = 'bakery-menu';
    const thread  = document.getElementById('chat-thread');
    if (!thread) return;

    const shellHtml = `
        <div class="msg msg-agent" id="menu-tile">
            <div class="msg-avatar">🍳</div>
            <div class="msg-body msg-body-md">
                <span class="msg-sender">Menu Agent</span>
                <div class="md-h2">Menu Performance</div>
                <p style="opacity:0.45;font-size:0.8rem">Restaurant Bakery &amp; Cafe — top sellers, category mix &nbsp;·&nbsp; <span id="menu-fetched-label">syncing…</span></p>

                <div id="menu-status-banner"></div>

                <div id="menu-kpis" style="display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin:12px 0">
                    ${_kpiSkeleton('Top Today')}${_kpiSkeleton('Top This Week')}${_kpiSkeleton('Top 28 Days')}
                </div>

                <div id="menu-bar-section">
                    ${finSectionHeader('Top Items by Revenue', 'Last 28 days')}
                    <div class="chart-container"><canvas id="menu-bar-chart" style="max-height:340px"></canvas></div>
                </div>

                <div id="menu-category-section" style="display:none">
                    ${finSectionHeader('Category Mix', 'Last 28 days · share of revenue')}
                    <div class="chart-container"><canvas id="menu-category-chart" style="max-height:240px"></canvas></div>
                </div>

                ${finSectionHeader("Today's Movers", 'Top 10 items today')}
                <div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse;font-size:0.82rem">
                    <thead><tr style="border-bottom:1px solid rgba(255,255,255,0.1)">
                        <th style="text-align:left;padding:8px 10px;opacity:0.5;font-weight:600">Item</th>
                        <th style="text-align:left;padding:8px 10px;opacity:0.5;font-weight:600">Category</th>
                        <th style="text-align:right;padding:8px 10px;opacity:0.5;font-weight:600">Qty</th>
                        <th style="text-align:right;padding:8px 10px;opacity:0.5;font-weight:600">Revenue</th>
                    </tr></thead>
                    <tbody id="menu-today-body"><tr><td colspan="4" style="padding:18px;text-align:center;opacity:0.5">Loading…</td></tr></tbody>
                </table></div>

                <hr class="md-hr">
                <p style="opacity:0.45;font-size:0.8rem">Ask me about category mix, slow movers, price-per-item trends, or anything else menu-related.</p>
            </div>
        </div>`;

    thread.innerHTML = shellHtml;
    agentThreads[agentId] = shellHtml;
    agentRendering[agentId] = false;
    agentChartData['bakery-menu'] = {};

    loadMenuData();
    stopMenuRefresh();
    _menuRefreshTimer = setInterval(() => {
        if (currentAgent !== agentId) { stopMenuRefresh(); return; }
        loadMenuData();
    }, 60000);
}

function _kpiSkeleton(label) {
    return `<div style="background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.08);border-top:3px solid rgba(255,255,255,0.1);border-radius:12px;padding:12px 14px">
        <div style="font-size:1.0rem;font-weight:700;opacity:0.5;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">…</div>
        <div style="font-size:0.7rem;opacity:0.45;margin-top:3px">${label}</div>
    </div>`;
}

async function loadMenuData() {
    const agentId = 'bakery-menu';
    if (currentAgent !== agentId) return;
    try {
        const resp = await fetch('/api/menu/items');
        if (!resp.ok) throw new Error(`/api/menu/items ${resp.status}`);
        const data = await resp.json();
        paintMenuFetchedLabel(data);
        paintMenuStatusBanner(data);
        paintMenuKpis(data);
        paintMenuBar(data.topItems || []);
        paintMenuCategory(data.topItems || []);
        paintMenuTodayTable(data.topItemsToday || []);
        const tile = document.getElementById('menu-tile');
        if (tile) agentThreads[agentId] = tile.outerHTML;
    } catch (err) {
        console.error('[menu] load failed:', err);
    }
}

function paintMenuFetchedLabel(data) {
    const el = document.getElementById('menu-fetched-label');
    if (!el) return;
    const t = data.fetchedAt ? new Date(data.fetchedAt) : new Date();
    el.textContent = `updated ${formatRelativeTime(t)}`;
}

function paintMenuStatusBanner(data) {
    const el = document.getElementById('menu-status-banner');
    if (!el) return;
    if (data.building) {
        el.innerHTML = `<div style="background:rgba(240,165,0,0.1);border:1px solid rgba(240,165,0,0.3);border-radius:10px;padding:8px 14px;margin-bottom:12px;font-size:0.8rem;color:#f0a500">⏳ <strong>Building menu data</strong> — Toast backfill in progress. Items will populate as ingest completes.</div>`;
    } else {
        el.innerHTML = '';
    }
}

function paintMenuKpis(data) {
    const el = document.getElementById('menu-kpis');
    if (!el) return;
    const top = (arr) => arr && arr.length > 0 ? arr[0] : null;
    const cell = (item, accent) => {
        if (!item) return `<div style="background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.08);border-top:3px solid rgba(255,255,255,0.1);border-radius:12px;padding:12px 14px">
            <div style="font-size:1.0rem;font-weight:700;opacity:0.4">No data yet</div>
            <div style="font-size:0.7rem;opacity:0.45;margin-top:3px">&nbsp;</div></div>`;
        return `<div style="background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.08);border-top:3px solid ${accent};border-radius:12px;padding:12px 14px">
            <div style="font-size:1.0rem;font-weight:700;color:${accent};white-space:nowrap;overflow:hidden;text-overflow:ellipsis" title="${escapeHtml(item.item)}">${escapeHtml(item.item)}</div>
            <div style="font-size:0.7rem;opacity:0.45;margin-top:3px">${item.totalQty.toLocaleString()} sold · $${item.totalRevenue.toLocaleString('en-US', { maximumFractionDigits: 0 })}</div>
        </div>`;
    };
    el.innerHTML = `<div>${(() => {
        const t = top(data.topItemsToday);
        return cell(t, '#00b894').replace(/^<div /, '<div data-kpi="today" ');
    })()}</div>` +
    `<div>${cell(top(data.topItemsWeek), '#4a90d9')}</div>` +
    `<div>${cell(top(data.topItems), '#a78bfa')}</div>`;
    // The above wraps each cell so the grid layout still has 3 children. Simpler: write three back-to-back.
    el.innerHTML = `${cell(top(data.topItemsToday), '#00b894')}${cell(top(data.topItemsWeek), '#4a90d9')}${cell(top(data.topItems), '#a78bfa')}`;
}

function paintMenuBar(items) {
    const top = items.slice(0, 15);
    const config = {
        type: 'bar',
        title: 'Top Items by Revenue (28d)',
        labels: top.map(i => i.item),
        datasets: [{
            label: 'Revenue',
            data: top.map(i => i.totalRevenue),
            backgroundColor: top.map((_, i) => `hsl(${(i * 31) % 360}, 60%, 55%)`),
            borderRadius: 5,
        }],
    };
    agentChartData['bakery-menu']['menu-bar-chart'] = config;
    const canvas = document.getElementById('menu-bar-chart');
    if (canvas) renderChartFromConfig(canvas, config);
}

function paintMenuCategory(items) {
    const section = document.getElementById('menu-category-section');
    if (!section) return;
    const byCat = {};
    for (const i of items) {
        const c = i.category || 'Uncategorized';
        byCat[c] = (byCat[c] || 0) + (i.totalRevenue || 0);
    }
    const entries = Object.entries(byCat).sort((a, b) => b[1] - a[1]).slice(0, 8);
    if (entries.length < 2) { section.style.display = 'none'; return; }
    section.style.display = '';
    const config = {
        type: 'doughnut',
        title: 'Revenue by Category',
        labels: entries.map(([k]) => k),
        datasets: [{
            data: entries.map(([, v]) => v),
            backgroundColor: ['#4f8ff7','#00b894','#f0a500','#ff6b6b','#a855f7','#4a90d9','#8b8b8b','#22c55e'],
        }],
    };
    agentChartData['bakery-menu']['menu-category-chart'] = config;
    const canvas = document.getElementById('menu-category-chart');
    if (canvas) renderChartFromConfig(canvas, config);
}

function paintMenuTodayTable(items) {
    const tbody = document.getElementById('menu-today-body');
    if (!tbody) return;
    if (!items || items.length === 0) {
        tbody.innerHTML = `<tr><td colspan="4" style="padding:18px;text-align:center;opacity:0.5">No items sold yet today.</td></tr>`;
        return;
    }
    let html = '';
    for (let i = 0; i < items.length; i++) {
        const it = items[i];
        const stripe = i % 2 === 0 ? 'rgba(255,255,255,0.02)' : 'transparent';
        html += `<tr style="background:${stripe};border-bottom:1px solid rgba(255,255,255,0.04)">
            <td style="padding:7px 10px;font-weight:600">${escapeHtml(it.item)}</td>
            <td style="padding:7px 10px;opacity:0.7">${escapeHtml(it.category)}</td>
            <td style="padding:7px 10px;text-align:right">${it.totalQty.toLocaleString()}</td>
            <td style="padding:7px 10px;text-align:right;color:#00b894">$${Number(it.totalRevenue).toLocaleString('en-US', { maximumFractionDigits: 0 })}</td>
        </tr>`;
    }
    tbody.innerHTML = html;
}

// ─── Bakery Labor — AJAX-style tile ──────────────────────────────────────────
// Center of responsibility: labor % per location, hours, scheduling concerns.
// Reads /api/finance/dashboard (which already returns labor% per location)
// every 30s. Threshold colors match the agent's autoBrief: > 35% warning,
// > 40% critical.

let _laborRefreshTimer = null;

function stopLaborRefresh() {
    if (_laborRefreshTimer) { clearInterval(_laborRefreshTimer); _laborRefreshTimer = null; }
}

function renderLaborDashboard() {
    const agentId = 'bakery-labor';
    const thread  = document.getElementById('chat-thread');
    if (!thread) return;

    const shellHtml = `
        <div class="msg msg-agent" id="labor-tile">
            <div class="msg-avatar">👥</div>
            <div class="msg-body msg-body-md">
                <span class="msg-sender">Labor Agent</span>
                <div class="md-h2">Labor Performance</div>
                <p style="opacity:0.45;font-size:0.8rem">Restaurant Bakery &amp; Cafe — labor % by location · target &lt; 35% &nbsp;·&nbsp; <span id="labor-fetched-label">syncing…</span></p>

                <div id="labor-kpis" style="display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin:12px 0">
                    ${_kpiSkeleton('Chain Labor %')}${_kpiSkeleton('Critical')}${_kpiSkeleton('Best')}${_kpiSkeleton('Worst')}
                </div>

                <div id="labor-chart-section">
                    ${finSectionHeader('Labor % by Location', 'Month-to-date · target &lt; 35%')}
                    <div class="chart-container"><canvas id="labor-chart" style="max-height:340px"></canvas></div>
                </div>

                ${finSectionHeader('Labor Concerns', 'Locations exceeding 35%')}
                <div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse;font-size:0.82rem">
                    <thead><tr style="border-bottom:1px solid rgba(255,255,255,0.1)">
                        <th style="text-align:left;padding:8px 10px;opacity:0.5;font-weight:600">Location</th>
                        <th style="text-align:right;padding:8px 10px;opacity:0.5;font-weight:600">Revenue (MTD)</th>
                        <th style="text-align:right;padding:8px 10px;opacity:0.5;font-weight:600">Labor %</th>
                        <th style="text-align:left;padding:8px 10px;opacity:0.5;font-weight:600">Status</th>
                    </tr></thead>
                    <tbody id="labor-table-body"><tr><td colspan="4" style="padding:18px;text-align:center;opacity:0.5">Loading…</td></tr></tbody>
                </table></div>

                <hr class="md-hr">
                <p style="opacity:0.45;font-size:0.8rem">Ask me about labor cost per guest, week-over-week labor trends, or scheduling efficiency.</p>
            </div>
        </div>`;

    thread.innerHTML = shellHtml;
    agentThreads[agentId] = shellHtml;
    agentRendering[agentId] = false;
    agentChartData['bakery-labor'] = {};

    loadLaborData();
    stopLaborRefresh();
    _laborRefreshTimer = setInterval(() => {
        if (currentAgent !== agentId) { stopLaborRefresh(); return; }
        loadLaborData();
    }, 30000);
}

async function loadLaborData() {
    const agentId = 'bakery-labor';
    if (currentAgent !== agentId) return;
    try {
        const resp = await fetch('/api/finance/dashboard');
        if (!resp.ok) throw new Error(`/api/finance/dashboard ${resp.status}`);
        const data = await resp.json();
        paintLaborFetchedLabel(data);
        paintLaborKpis(data);
        paintLaborChart(data.ranking || []);
        paintLaborTable(data.ranking || []);
        const tile = document.getElementById('labor-tile');
        if (tile) agentThreads[agentId] = tile.outerHTML;
    } catch (err) {
        console.error('[labor] load failed:', err);
    }
}

function paintLaborFetchedLabel(data) {
    const el = document.getElementById('labor-fetched-label');
    if (!el) return;
    const t = data.fetchedAt ? new Date(data.fetchedAt) : new Date();
    el.textContent = `updated ${formatRelativeTime(t)}`;
}

function paintLaborKpis(data) {
    const el = document.getElementById('labor-kpis');
    if (!el) return;
    const ranking = (data.ranking || []).filter(r => r.laborPct != null && r.laborPct > 0);
    if (ranking.length === 0) {
        el.innerHTML = `${_kpiSkeleton('Chain Labor %')}${_kpiSkeleton('Critical')}${_kpiSkeleton('Best')}${_kpiSkeleton('Worst')}`;
        return;
    }
    const sorted = [...ranking].sort((a, b) => a.laborPct - b.laborPct);
    const best = sorted[0];
    const worst = sorted[sorted.length - 1];
    const chainAvg = data.windows?.month?.laborPct;
    const critical = ranking.filter(r => r.laborPct > 40).length;
    const warning  = ranking.filter(r => r.laborPct > 35).length;

    const kpi = (label, value, accent, sub) => `<div style="background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.08);border-top:3px solid ${accent};border-radius:12px;padding:12px 14px">
        <div style="font-size:1.3rem;font-weight:800;color:${accent};letter-spacing:-0.5px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">${value}</div>
        <div style="font-size:0.7rem;opacity:0.45;margin-top:3px">${label}</div>
        ${sub ? `<div style="font-size:0.68rem;opacity:0.3;margin-top:1px">${sub}</div>` : ''}
    </div>`;
    el.innerHTML = kpi('Chain Labor %', _finFmtPct(chainAvg), _finLaborColor(chainAvg))
                 + kpi('Critical (>40%)', String(critical), critical > 0 ? '#ff6b6b' : '#00b894', warning > critical ? `${warning - critical} warning` : null)
                 + kpi('Best', `${best.location.split(' ')[0]} · ${_finFmtPct(best.laborPct)}`, '#00b894')
                 + kpi('Worst', `${worst.location.split(' ')[0]} · ${_finFmtPct(worst.laborPct)}`, _finLaborColor(worst.laborPct));
}

function paintLaborChart(ranking) {
    const data = (ranking || []).filter(r => r.laborPct != null && r.laborPct > 0).sort((a, b) => b.laborPct - a.laborPct);
    if (data.length === 0) {
        const section = document.getElementById('labor-chart-section');
        if (section) section.style.display = 'none';
        return;
    }
    const section = document.getElementById('labor-chart-section');
    if (section) section.style.display = '';
    const config = {
        type: 'bar',
        title: 'Labor % by Location (MTD)',
        labels: data.map(r => r.location),
        datasets: [{
            label: 'Labor %',
            data: data.map(r => r.laborPct),
            backgroundColor: data.map(r => _finLaborColor(r.laborPct)),
            borderRadius: 5,
        }],
        yOptions: { suggestedMin: 0, suggestedMax: 50, ticks: { callback: v => v + '%' } },
    };
    agentChartData['bakery-labor']['labor-chart'] = config;
    const canvas = document.getElementById('labor-chart');
    if (canvas) renderChartFromConfig(canvas, config);
}

function paintLaborTable(ranking) {
    const tbody = document.getElementById('labor-table-body');
    if (!tbody) return;
    const concerns = (ranking || []).filter(r => r.laborPct != null && r.laborPct > 35).sort((a, b) => b.laborPct - a.laborPct);
    if (concerns.length === 0) {
        tbody.innerHTML = `<tr><td colspan="4" style="padding:18px;text-align:center;opacity:0.5;color:#00b894">✓ All locations under 35% labor — no concerns.</td></tr>`;
        return;
    }
    let html = '';
    for (let i = 0; i < concerns.length; i++) {
        const r = concerns[i];
        const stripe = i % 2 === 0 ? 'rgba(255,255,255,0.02)' : 'transparent';
        const status = r.laborPct > 40 ? '<span style="color:#ff6b6b;font-weight:700">CRITICAL</span>' : '<span style="color:#f0a500;font-weight:700">WARNING</span>';
        html += `<tr style="background:${stripe};border-bottom:1px solid rgba(255,255,255,0.04)">
            <td style="padding:7px 10px;font-weight:600">${escapeHtml(r.location)}</td>
            <td style="padding:7px 10px;text-align:right;opacity:0.7">${_finFmt(r.totalRevenue)}</td>
            <td style="padding:7px 10px;text-align:right;color:${_finLaborColor(r.laborPct)};font-weight:700">${_finFmtPct(r.laborPct)}</td>
            <td style="padding:7px 10px">${status}</td>
        </tr>`;
    }
    tbody.innerHTML = html;
}

// ─── Bakery Reconciliation — streaming queue summary ─────────────────────────
// The active "Run Reconciliation" flow already streams via SSE. This adds a
// passive queue summary that streams the recent reconciliation state every
// 30s so Carlos sees today's match rate and any unresolved discrepancies
// without having to click Run.

let _reconQueueRefreshTimer = null;

function stopReconQueueRefresh() {
    if (_reconQueueRefreshTimer) { clearInterval(_reconQueueRefreshTimer); _reconQueueRefreshTimer = null; }
}

async function loadReconQueue() {
    const agentId = 'bakery-reconciliation';
    if (currentAgent !== agentId) return;
    try {
        const resp = await fetch('/api/ops/reconciliation?days=7');
        if (!resp.ok) throw new Error(`/api/ops/reconciliation ${resp.status}`);
        const data = await resp.json();
        paintReconQueue(data);
        paintReconFetched(data);
    } catch (err) {
        console.error('[recon-queue] load failed:', err);
    }
}

function paintReconFetched(data) {
    const el = document.getElementById('recon-queue-fetched');
    if (!el) return;
    const t = data.fetchedAt ? new Date(data.fetchedAt) : new Date();
    el.textContent = `updated ${formatRelativeTime(t)}`;
}

function paintReconQueue(data) {
    const el = document.getElementById('recon-queue-summary');
    if (!el) return;
    const stats = data.byStatus || {};
    const total = Object.values(stats).reduce((s, v) => s + Number(v), 0);
    const matched = stats.matched || 0;
    const discrepancy = stats.discrepancy || 0;
    const r365Pending = stats.r365_pending || 0;
    const matchRate = total > 0 ? Math.round(matched / total * 100) : 0;

    const pillColor = discrepancy > 0 ? '#ff6b6b' : r365Pending > 0 ? '#f0a500' : '#00b894';
    const pillText  = discrepancy > 0 ? 'discrepancies' : r365Pending > 0 ? 'pending' : 'all clear';

    const kpi = (label, value, accent) => `<div style="background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.08);border-top:3px solid ${accent};border-radius:12px;padding:12px 14px;flex:1;min-width:120px">
        <div style="font-size:1.4rem;font-weight:800;color:${accent}">${value}</div>
        <div style="font-size:0.7rem;opacity:0.45;margin-top:3px">${label}</div>
    </div>`;

    el.innerHTML = `
        <div style="display:flex;gap:10px;flex-wrap:wrap;margin-bottom:10px">
            ${kpi('Match Rate (7d)', matchRate + '%', matchRate >= 95 ? '#00b894' : matchRate >= 85 ? '#f0a500' : '#ff6b6b')}
            ${kpi('Matched', matched, '#00b894')}
            ${kpi('Discrepancies', discrepancy, discrepancy > 0 ? '#ff6b6b' : 'rgba(255,255,255,0.1)')}
            ${kpi('R365 Pending', r365Pending, r365Pending > 0 ? '#f0a500' : 'rgba(255,255,255,0.1)')}
        </div>
        <div style="font-size:0.78rem;opacity:0.6">
            <span style="display:inline-block;width:8px;height:8px;border-radius:50%;background:${pillColor};margin-right:6px;vertical-align:middle"></span>
            Status: <strong style="color:${pillColor}">${pillText}</strong> across last 7 days · ${total} location-days compared
        </div>`;
}
// ═══════════════════════════════════════════════════════════════════════════
// Bakery → Uber agent — single-surface inline ledger.
//
// Mirrors the sportsbook-finance / renderWininLedger pattern:
//   1. Shell paints into the chat thread (no separate page).
//   2. First fetch checks the storage-state status. If UEM is not connected
//      we paint a setup screen with a file-upload CTA. Once the operator
//      uploads scripts/login-uem.ts's JSON output, the server persists it
//      to Mongo, kicks off populateUberLedger(), and we transition into the
//      ledger view.
//   3. Ledger view = a table grouped by state with per-row Approve / Reject
//      buttons (Winin parity). Approve runs the graph for that row;
//      Reject moves the row to `failed` with an operator note.
//   4. Polls every 4s while the agent is active. Stops when switching away.
// ═══════════════════════════════════════════════════════════════════════════

let _uberRefreshTimer = null;
let _uberR365ScanKickedOff = false;          // throttle the first-load BD scan kick-off
let _uberLastLoadedAt = null;
let _uberPendingActions = new Set();          // locationCode:payPeriodStart while a button is mid-call
let _uberPreviewAllRunning = false;           // set true while the post-login preview fan-out is in flight

function stopUberRefresh() {
    if (_uberRefreshTimer) {
        clearInterval(_uberRefreshTimer);
        _uberRefreshTimer = null;
    }
}

function renderUberLedger() {
    const agentId = 'bakery-uber';
    const thread  = document.getElementById('chat-thread');
    if (!thread) return;

    const shellHtml = `
        <div class="msg msg-agent" id="uber-ledger">
            <div class="msg-avatar">🥡</div>
            <div class="msg-body">
                <span class="msg-sender">Uber Eats Agent</span>
                <div style="margin-top:12px">
                    <div style="font-size:0.78rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.35;margin-bottom:6px">Uber Eats Weekly Reconciliations</div>
                    <p style="font-size:0.9rem;opacity:0.7;margin-bottom:16px">
                        Each card below is one proposed Bank Deposit (location × Mon→Sun pay period).
                        Click <strong>Compute preview</strong> to fetch UEM + R365 read-only and see the 5-line
                        breakdown that would be posted; click <strong>Approve &amp; post</strong> to commit it to R365.
                        Reject marks it as do-not-process. UEM session expires every 30–90 days —
                        re-connect from the banner when previews start refusing on UEM auth.
                    </p>
                    <div id="uber-banner" style="margin-bottom:10px"></div>
                    <div id="uber-summary" style="margin-bottom:14px"></div>
                    <div id="uber-table-wrap" style="background:rgba(0,0,0,0.25);border:1px solid rgba(255,255,255,0.07);border-radius:12px;padding:0;overflow:hidden">
                        <div id="uber-table-inner" style="min-height:120px;display:flex;align-items:center;justify-content:center;padding:28px;color:rgba(255,255,255,0.4);font-size:0.85rem">
                            Loading ledger…
                        </div>
                    </div>
                    <div id="uber-footer" style="margin-top:10px;font-size:0.72rem;opacity:0.35;display:flex;justify-content:space-between;align-items:center"></div>
                </div>
            </div>
        </div>`;

    thread.innerHTML = shellHtml;
    agentThreads[agentId] = shellHtml;
    agentRendering[agentId] = false;

    loadUberLedger();
    stopUberRefresh();
    _uberRefreshTimer = setInterval(() => {
        if (currentAgent !== 'bakery-uber') {
            stopUberRefresh();
            return;
        }
        loadUberLedger();
    }, 4000);
}

async function loadUberLedger() {
    const agentId = 'bakery-uber';
    if (currentAgent !== agentId) return;

    try {
        // Ledger is ALWAYS the primary view. Storage-state status is just a
        // banner hint (when configured we show "Connected · N days ago"; when
        // not, the slim drop-zone at the top is the only way to land data).
        // The setup screen is no longer surfaced as a separate view —
        // dropping a CSV is the configuration step.
        const [stResp, r365Resp, ledgerResp] = await Promise.all([
            fetch('/api/uber-reconciliation/storage-state/status'),
            fetch('/api/uber-reconciliation/r365-storage-state/status'),
            fetch('/api/uber-reconciliation/ledger'),
        ]);
        if (stResp.status === 401 || ledgerResp.status === 401) {
            renderUberError('Session expired. Refresh the page to sign in again.');
            return;
        }
        if (!ledgerResp.ok) throw new Error(`ledger ${ledgerResp.status}`);
        const status     = stResp.ok   ? await stResp.json()   : { configured: false };
        const r365Status = r365Resp.ok ? await r365Resp.json() : { configured: false };
        // Attach R365 status onto the UEM status object — renderers downstream
        // read both for the connection-banner display.
        status.r365 = r365Status;
        // Server returns `{ board: {...by state}, counts: {...} }`. The
        // renderers below treat their argument AS the by-state map, so
        // we unwrap here. Pre-2026-05-15 the server returned the flat map
        // — the wrap was added when counts were introduced, but this
        // client-side unwrap got missed. That left the dashboard rendering
        // "Ledger is empty" even when the collection had 20 rows.
        const json   = await ledgerResp.json();
        const board  = (json && typeof json === 'object' && json.board && typeof json.board === 'object')
            ? json.board
            : json;

        _uberLastLoadedAt = new Date();
        renderUberLedgerHeader(status, board);
        await refreshUberPreviewAllBanner();
        renderUberSummary(board);
        renderUberTable(board);
        // First-load: kick off a non-forced R365 BD scan. The server's
        // 10-minute cache TTL prevents thrashing — repeated loads in the
        // same coffee-break window are no-ops.
        if (!_uberR365ScanKickedOff) {
            _uberR365ScanKickedOff = true;
            fetch('/api/uber-reconciliation/admin/scan-r365-bds', {
                method:      'POST',
                headers:     { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body:        JSON.stringify({}),
            }).then(r => r.json()).then(j => {
                console.log('[r365-bd-scan]', j);
                // If the scan actually ran (not cached), refresh once to
                // pull the newly-cached existing-BD info into the ledger.
                if (j && j.outcome === 'scanned') setTimeout(() => loadUberLedger(), 400);
            }).catch(err => console.warn('[r365-bd-scan] failed:', err));
        }
        updateUberFooter();
        const el = document.getElementById('uber-ledger');
        if (el) agentThreads[agentId] = el.outerHTML;
    } catch (err) {
        console.error('[uber] ledger load failed:', err);
        renderUberError(`Failed to load ledger: ${err.message || err}`);
    }
}

// ─── Top header: drop zone + connection status ─────────────────────────────
//
// Always-present banner above the kanban. Two states:
//   1. Empty ledger (no rows yet)  → big drop zone, "drag UEM export to start"
//   2. Non-empty ledger            → slim "+ Drop another CSV" row + connection pill

function renderUberLedgerHeader(status, board) {
    const host = document.getElementById('uber-banner');
    if (!host) return;
    const totalRows = ['expected','ready','running','approved','escalated','failed']
        .reduce((s, k) => s + ((board[k] && board[k].length) || 0), 0);

    if (totalRows === 0) {
        host.innerHTML = `
            <div id="uber-dropzone-big"
                 ondragover="onUberDragOver(event)"
                 ondragleave="onUberDragLeave(event)"
                 ondrop="onUberDrop(event)"
                 onclick="document.getElementById('uber-csv-file').click()"
                 style="border:2px dashed rgba(255,255,255,0.18);border-radius:12px;padding:34px 24px;text-align:center;cursor:pointer;margin-bottom:12px;transition:background 0.15s, border-color 0.15s">
              <div style="font-size:1.8rem;margin-bottom:8px">📂</div>
              <div style="font-size:0.94rem;font-weight:700;margin-bottom:4px">Drop a UEM payout export to populate the ledger</div>
              <div style="font-size:0.76rem;opacity:0.55">Payments → Payouts → Statements → Download in Uber Eats Manager. CSV up to 15 MB.</div>
              <input type="file" id="uber-csv-file" accept=".csv,text/csv" style="display:none" onchange="onUberFilePicked(event)" />
            </div>
            <div id="uber-csv-status" style="font-size:0.82rem;min-height:18px;margin-bottom:6px"></div>`;
        return;
    }

    // Non-empty: slim drop bar + UEM + R365 connection pills side by side.
    const ageLabel = status.ageDays === null ? 'never' : status.ageDays === 0 ? 'today' : `${status.ageDays}d ago`;
    const r365     = status.r365 || { configured: false };
    const r365Age  = r365.ageDays === null ? 'never' : r365.ageDays === 0 ? 'today' : `${r365.ageDays}d ago`;
    host.innerHTML = `
        <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:10px">
          <div id="uber-dropzone-slim"
               ondragover="onUberDragOver(event)"
               ondragleave="onUberDragLeave(event)"
               ondrop="onUberDrop(event)"
               onclick="document.getElementById('uber-csv-file').click()"
               style="flex:1;min-width:240px;border:1.5px dashed rgba(255,255,255,0.15);border-radius:10px;padding:10px 14px;cursor:pointer;display:flex;align-items:center;gap:10px;transition:background 0.15s, border-color 0.15s">
            <span style="font-size:1.05rem">📂</span>
            <span style="font-size:0.82rem;font-weight:600">Drop another UEM export</span>
            <span style="font-size:0.72rem;opacity:0.5">— or click to choose a file</span>
            <input type="file" id="uber-csv-file" accept=".csv,text/csv" style="display:none" onchange="onUberFilePicked(event)" />
          </div>
          ${status.configured ? `
            <span title="UEM session captured ${ageLabel}" style="padding:6px 12px;border-radius:10px;background:rgba(0,184,148,0.12);color:#00b894;font-size:0.74rem;font-weight:600">● UEM · ${ageLabel}</span>
          ` : ''}
          <span title="Server logs into R365 via R365_USERNAME / R365_PASSWORD env vars (same path the DSS pipeline uses). No operator cookie upload needed."
                style="padding:6px 12px;border-radius:10px;background:rgba(127,169,255,0.14);color:#7fa9ff;font-size:0.74rem;font-weight:600">● R365 · server creds</span>
          <button onclick="rescanR365Bds()"
                  title="Force a fresh scan of R365 for existing Bank Deposits. Used to refresh the cache that disables the Approve button when a BD already exists (R-UBER-7)."
                  style="padding:6px 12px;border-radius:10px;background:rgba(255,255,255,0.06);color:rgba(255,255,255,0.85);font-size:0.74rem;font-weight:600;border:1px solid rgba(255,255,255,0.12);cursor:pointer;font-family:inherit">↻ Re-scan R365</button>
        </div>
        <div id="uber-csv-status" style="font-size:0.82rem;min-height:18px;margin-bottom:6px"></div>`;
}

// ─── R365 storage-state upload ──────────────────────────────────────────
//
// Operator runs scripts/login-r365.ts locally → drops the resulting
// JSON onto the "⚠ R365 not connected" button in the dashboard header.
// The server validates + persists; subsequent commit-graph runs use the
// cookies via merged Playwright storage state.

async function onUberR365Picked(ev) {
    const file = ev.target?.files?.[0];
    if (!file) return;
    showUberUploadStatus('info', `Reading <b>${escapeHtml(file.name)}</b> (${(file.size / 1024).toFixed(1)} KB)…`);
    let text;
    try {
        text = await file.text();
    } catch (err) {
        showUberUploadStatus('error', `Could not read file: ${escapeHtml(err.message || String(err))}`);
        return;
    }
    let body;
    try {
        body = JSON.parse(text);
    } catch (err) {
        showUberUploadStatus('error', `Not valid JSON: ${escapeHtml(err.message || String(err))}`);
        return;
    }
    showUberUploadStatus('info', `Uploading R365 storage state to the server…`);
    let resp, json;
    try {
        resp = await fetch('/api/uber-reconciliation/r365-storage-state/upload', {
            method:      'POST',
            headers:     { 'Content-Type': 'application/json' },
            credentials: 'same-origin',
            body:        JSON.stringify({ json: body }),
        });
        json = await resp.json().catch(() => ({}));
    } catch (err) {
        showUberUploadStatus('error', `Upload failed: ${escapeHtml(err.message || String(err))}`);
        return;
    }
    if (!resp.ok) {
        const code = json?.reasonCode ? ` <span style="opacity:.7">[${escapeHtml(json.reasonCode)}]</span>` : '';
        showUberUploadStatus('error', `Server rejected the R365 cookies:${code}<br>${escapeHtml(json.error || `HTTP ${resp.status}`)}`);
        return;
    }
    const s = json.status || {};
    showUberUploadStatus('success', `
        <b>✓ R365 connected.</b>
        ${s.cookieCount} cookies captured.
        ${s.earliestExpiry ? ` · Earliest expiry: ${new Date(s.earliestExpiry).toLocaleDateString()}` : ''}
        <br><span style="opacity:0.7">You can now approve from the ledger; runs will vision-type into R365.</span>`);
    setTimeout(() => loadUberLedger(), 800);
}

function renderUberError(msg) {
    const host = document.getElementById('uber-table-wrap');
    if (!host) return;
    host.innerHTML = `<div style="padding:24px;color:#ff6b6b;font-size:0.85rem">${escapeHtml(msg)}</div>`;
}

// ─── Setup screen — UEM "login" via storage-state upload ─────────────────
//
// UEM has CAPTCHA + 2FA on the username/password form; we can't OAuth or
// inject creds. The only viable flow is: operator runs scripts/login-uem.ts
// on their laptop ONCE, logs in interactively in the real browser the script
// pops open, and uploads the resulting JSON here. Server validates +
// persists to Mongo, then auto-populates the ledger.

// ─── Setup screen — interactive credentials login ─────────────────────────
//
// Three steps, gated on what UEM responds with:
//   1. Email + password form     (renderUberSetupCredentials)
//   2. 2FA code prompt           (renderUberSetupTwoFactor)
//   3. CAPTCHA prompt with image (renderUberSetupCaptcha)
//
// All three render into the same #uber-table-wrap container. State lives in
// _uberLoginSession on the client (sessionId returned by the server).

let _uberLoginSession = null;        // current login session ID (server-side)

function renderUberSetup(status) {
    // Pause the auto-poller while the operator is mid-setup; restart in
    // loadUberLedger() once the status flips to configured.
    stopUberRefresh();
    const summary = document.getElementById('uber-summary');
    const banner  = document.getElementById('uber-banner');
    if (summary) summary.innerHTML = '';
    if (banner)  banner.innerHTML  = '';
    // CSV upload is the default setup flow as of 2026-05-15. Extension is
    // available as a power-user link from inside renderUberSetupCsv.
    renderUberSetupCsv({ envFallbackNote: status.source === 'env' });
    const footer = document.getElementById('uber-footer');
    if (footer) footer.innerHTML = '';
}

// ─── CSV upload setup screen (the default) ───────────────────────────────
//
// Operator exports a payout CSV from UEM (Payments → Payouts → Statements
// → Download) and drops it onto this screen. Server parses, aggregates
// per (location, pay period), populates the ledger, transaction cards
// fill in. No auth dance with Uber at all.

function renderUberSetupCsv(opts = {}) {
    const host = document.getElementById('uber-table-wrap');
    if (!host) return;
    host.innerHTML = `
        <div style="padding:28px 32px;max-width:680px;margin:0 auto">
          <div style="font-size:0.78rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.35;margin-bottom:10px">Connect Uber Eats Manager</div>
          <h3 style="font-size:1.15rem;font-weight:700;margin:0 0 14px">Drop the UEM payout export here</h3>
          <p style="font-size:0.88rem;opacity:0.72;line-height:1.55;margin-bottom:22px">
            In Uber Eats Manager, go to <b>Payments → Payouts → Statements</b> and click <b>Download</b>.
            Drop the resulting CSV onto the area below. Restaurant parses every location in one shot, no
            per-store steps, no passwords, no extension.
          </p>

          <div id="uber-dropzone"
               ondragover="onUberDragOver(event)"
               ondragleave="onUberDragLeave(event)"
               ondrop="onUberDrop(event)"
               style="border:2px dashed rgba(255,255,255,0.18);border-radius:12px;padding:36px 24px;text-align:center;transition:background 0.15s, border-color 0.15s;cursor:pointer"
               onclick="document.getElementById('uber-csv-file').click()">
            <div style="font-size:2rem;margin-bottom:8px">📂</div>
            <div style="font-size:0.92rem;font-weight:600;margin-bottom:4px">Drop CSV here or click to choose</div>
            <div style="font-size:0.74rem;opacity:0.5">Typical file: <code style="background:rgba(255,255,255,0.06);padding:1px 5px;border-radius:3px">[UUID]-united_states.csv</code>, up to ~10 MB</div>
            <input type="file" id="uber-csv-file" accept=".csv,text/csv" style="display:none"
                   onchange="onUberFilePicked(event)" />
          </div>

          <div id="uber-csv-status" style="margin-top:18px;font-size:0.84rem;min-height:22px"></div>

          <div style="margin-top:24px;padding-top:14px;border-top:1px solid rgba(255,255,255,0.06);font-size:0.72rem;opacity:0.45;line-height:1.55">
            ${opts.envFallbackNote ? 'Note: an environment-variable storage state is configured but the dashboard could not read it. A CSV upload will populate the ledger directly.<br><br>' : ''}
            Power users: an <a href="#" onclick="renderUberSetupExtension();return false;" style="color:#7fa9ff">extension-based cookie capture</a> + a <a href="#" onclick="renderUberSetupCredentials();return false;" style="color:#7fa9ff">password fallback</a> still exist.
          </div>
        </div>`;
}

function onUberDragOver(ev) {
    ev.preventDefault();
    ev.dataTransfer.dropEffect = 'copy';
    const zone = document.getElementById('uber-dropzone');
    if (zone) { zone.style.background = 'rgba(0,184,148,0.06)'; zone.style.borderColor = 'rgba(0,184,148,0.45)'; }
}
function onUberDragLeave(ev) {
    ev.preventDefault();
    const zone = document.getElementById('uber-dropzone');
    if (zone) { zone.style.background = ''; zone.style.borderColor = 'rgba(255,255,255,0.18)'; }
}
function onUberDrop(ev) {
    ev.preventDefault();
    onUberDragLeave(ev);
    const file = ev.dataTransfer?.files?.[0];
    if (!file) {
        showUberUploadStatus('error', 'Drop detected, but no file was attached. Try the file picker instead.');
        return;
    }
    uploadUberCsv(file);
}
function onUberFilePicked(ev) {
    const file = ev.target?.files?.[0];
    if (!file) {
        showUberUploadStatus('error', 'No file selected.');
        return;
    }
    uploadUberCsv(file);
}

// Single feedback surface. The drop zone re-renders sometimes (after
// loadUberLedger), so #uber-csv-status may not always exist — fall back
// to a floating toast pinned to the top of the page so the operator
// never sees "nothing happens" again. `kind` ∈ info | success | warn | error.
function showUberUploadStatus(kind, html) {
    const palette = {
        info:    { color: 'rgba(255,255,255,0.85)', bg: 'rgba(255,255,255,0.06)', border: 'rgba(255,255,255,0.18)' },
        success: { color: '#00b894',                bg: 'rgba(0,184,148,0.10)',   border: 'rgba(0,184,148,0.50)' },
        warn:    { color: '#f0a500',                bg: 'rgba(240,165,0,0.10)',   border: 'rgba(240,165,0,0.50)' },
        error:   { color: '#ff6b6b',                bg: 'rgba(255,107,107,0.10)', border: 'rgba(255,107,107,0.50)' },
    }[kind] || { color: 'inherit', bg: 'transparent', border: 'transparent' };
    const inner = `<span style="color:${palette.color}">${html}</span>`;

    const statusEl = document.getElementById('uber-csv-status');
    if (statusEl) statusEl.innerHTML = inner;

    // Always also render a transient toast so the message is visible even
    // if the status element scrolled off-screen or got re-rendered.
    let toast = document.getElementById('uber-csv-toast');
    if (!toast) {
        toast = document.createElement('div');
        toast.id = 'uber-csv-toast';
        toast.style.cssText = 'position:fixed;top:16px;right:16px;max-width:520px;padding:12px 16px;border-radius:8px;font-size:0.85rem;line-height:1.45;z-index:10000;box-shadow:0 6px 28px rgba(0,0,0,0.35);';
        document.body.appendChild(toast);
    }
    toast.style.background    = palette.bg;
    toast.style.borderLeft    = `4px solid ${palette.border}`;
    toast.style.color         = palette.color;
    toast.innerHTML           = inner;
    toast.style.display       = 'block';
    clearTimeout(toast._hideTimer);
    if (kind !== 'info') {
        toast._hideTimer = setTimeout(() => { toast.style.display = 'none'; }, kind === 'error' ? 12000 : 6000);
    }
}

async function uploadUberCsv(file) {
    try {
        await _uploadUberCsvInner(file);
    } catch (err) {
        // Last-resort catch — never let a thrown exception produce silent
        // "nothing happens". Surface to console + toast.
        console.error('[uber-csv-upload] uncaught:', err);
        showUberUploadStatus('error', `Upload crashed: ${escapeHtml(err?.message || String(err))}. See browser console.`);
    }
}

async function _uploadUberCsvInner(file) {
    console.log('[uber-csv-upload] file selected:', file.name, file.size, 'bytes');
    showUberUploadStatus('info', `Reading <b>${escapeHtml(file.name)}</b> (${(file.size / 1024).toFixed(1)} KB)…`);

    let text;
    try {
        text = await file.text();
    } catch (err) {
        showUberUploadStatus('error', `Could not read file: ${escapeHtml(err.message || String(err))}`);
        return;
    }

    showUberUploadStatus('info', `Uploading + parsing on the server…`);

    let resp, body;
    try {
        resp = await fetch('/api/uber-reconciliation/payouts/upload-csv', {
            method:      'POST',
            headers:     { 'Content-Type': 'application/json' },
            credentials: 'same-origin',
            body:        JSON.stringify({ csv: text }),
        });
        body = await resp.json().catch(() => ({}));
    } catch (err) {
        console.error('[uber-csv-upload] fetch failed:', err);
        showUberUploadStatus('error', `Upload failed: ${escapeHtml(err.message || String(err))}`);
        return;
    }
    console.log('[uber-csv-upload] server response:', resp.status, body);

    if (resp.status === 401 || resp.status === 403) {
        showUberUploadStatus('error', `You must be signed in to upload. Sign in and try again. (HTTP ${resp.status})`);
        return;
    }

    if (!resp.ok) {
        const code = body?.reasonCode ? ` <span style="opacity:.7">[${escapeHtml(body.reasonCode)}]</span>` : '';
        showUberUploadStatus('error', `Server rejected the file:${code}<br>${escapeHtml(body.error || `HTTP ${resp.status}`)}`);
        return;
    }

    // Duplicate-content short-circuit. The platform's idempotency layer
    // detected this exact CSV has been ingested before — surface the
    // original ingest's date + attempt count and stop. No ledger refresh
    // needed (no rows changed).
    if (body.outcome === 'duplicate') {
        const dup = body.duplicateOf || {};
        const firstSeen = dup.firstSeenAt ? new Date(dup.firstSeenAt).toLocaleString() : 'an earlier upload';
        showUberUploadStatus('warn', `
            <b>⊘ Already ingested.</b>
            This exact file was first uploaded at <b>${escapeHtml(firstSeen)}</b>${dup.attemptCount ? ` · attempt #${dup.attemptCount}` : ''}.
            <br><span style="opacity:0.7">No new records were created. The ledger is unchanged.</span>`);
        return;
    }

    const newlyMappedNote = body.shopNamesNewlyMapped && body.shopNamesNewlyMapped.length > 0
        ? ` · <span style="color:#f0a500">${body.shopNamesNewlyMapped.length} new location${body.shopNamesNewlyMapped.length === 1 ? '' : 's'} auto-mapped</span>`
        : '';
    const reconNote = body.reconciliationFired
        ? ` · <span style="color:#7fa9ff">reconciliation workflow fired</span>`
        : '';
    const preservedNote = body.previewsPreservedApproved && body.previewsPreservedApproved > 0
        ? ` · <span style="color:#9b8cff">${body.previewsPreservedApproved} already-approved row${body.previewsPreservedApproved === 1 ? '' : 's'} preserved</span>`
        : '';

    showUberUploadStatus('success', `
        <b>✓ Ingested via CSV graph.</b>
        ${body.previewsSaved} (location × pay period) preview${body.previewsSaved === 1 ? '' : 's'} saved
        ${body.ordersInFile ? ` · ${body.ordersInFile} orders parsed` : ''}
        ${reconNote}${newlyMappedNote}${preservedNote}
        <br><span style="opacity:0.65">Loading the ledger…</span>`);

    // Brief pause so the operator can read the confirmation, then refresh.
    // The reconciliation workflow runs server-side; the ledger's 4s polling
    // will surface each row's preview as the R365-side data lands.
    setTimeout(() => loadUberLedger(), 1100);
    // Also enable the preview-all-ready progress pill so the operator sees
    // the post-ingest reconciliation finishing in the connected banner.
    _uberPreviewAllRunning = true;
}

// ─── Extension-first setup screen ─────────────────────────────────────────
//
// The Restaurant Uber Bridge Chrome extension is the cookie-capture path. This
// screen walks the operator through (1) install, (2) configure with the
// bearer token shown below, (3) sign into UEM, (4) click the extension.
// The credentials-form fallback stays in the codebase under
// renderUberSetupCredentials but is no longer surfaced by default.

async function renderUberSetupExtension(opts = {}) {
    const host = document.getElementById('uber-table-wrap');
    if (!host) return;

    host.innerHTML = `
        <div style="padding:28px 32px;max-width:620px;margin:0 auto">
          <div style="font-size:0.78rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.35;margin-bottom:10px">Connect Uber Eats Manager</div>
          <h3 style="font-size:1.15rem;font-weight:700;margin:0 0 14px">Install the Restaurant Uber Bridge extension</h3>
          <p style="font-size:0.88rem;opacity:0.72;line-height:1.55;margin-bottom:22px">
            Uber blocks automated sign-ins from data centers. The Chrome extension solves this by reading
            your Uber session from your own browser after you sign in normally — no password ever touches
            our servers, nothing is stored on disk.
          </p>

          <!-- Step 1: install (one time) -->
          <div style="margin-bottom:20px">
            <div style="font-size:0.76rem;font-weight:700;opacity:0.5;margin-bottom:6px">STEP 1 · INSTALL (one time)</div>
            <ol style="font-size:0.88rem;line-height:1.7;margin:0;padding-left:22px;opacity:0.88">
              <li>Open <code style="background:rgba(255,255,255,0.07);padding:1px 6px;border-radius:4px">chrome://extensions</code> in Chrome, toggle <b>Developer mode</b> on (top-right).</li>
              <li>Click <b>Load unpacked</b>, pick the <code style="background:rgba(255,255,255,0.07);padding:1px 6px;border-radius:4px">extension/cao-uber-bridge/</code> folder.</li>
              <li>The 🥡 icon will appear in your Chrome toolbar.</li>
            </ol>
          </div>

          <!-- Step 2: sign in + sync (each session) -->
          <div style="margin-bottom:8px">
            <div style="font-size:0.76rem;font-weight:700;opacity:0.5;margin-bottom:6px">STEP 2 · SYNC (each time the Uber session expires)</div>
            <ol style="font-size:0.88rem;line-height:1.7;margin:0;padding-left:22px;opacity:0.88">
              <li>In the same Chrome, open <a href="https://merchants.ubereats.com/manager/" target="_blank" rel="noopener" style="color:#7fa9ff">merchants.ubereats.com</a> and sign in. Use <b>Continue with Google</b> to skip Uber's puzzle.</li>
              <li>Click the 🥡 icon in Chrome's toolbar, then <b>Sync to Restaurant</b>.</li>
              <li>This page will refresh and show the proposed Bank Deposit per location.</li>
            </ol>
          </div>

          <div style="margin-top:24px;padding:12px 14px;background:rgba(0,184,148,0.06);border:1px solid rgba(0,184,148,0.15);border-radius:8px;font-size:0.78rem;line-height:1.5;color:rgba(255,255,255,0.78)">
            <strong style="color:#00b894">Zero config.</strong> The extension reads your current Restaurant sign-in
            from this browser automatically. No URLs to paste, no tokens to manage.
          </div>

          <div style="margin-top:18px;font-size:0.72rem;opacity:0.45;line-height:1.55">
            ${opts.envFallbackNote ? 'Note: an environment-variable storage state is configured but the dashboard could not read it. An extension upload will take precedence.<br><br>' : ''}
            Advanced operator: <a href="#" onclick="renderUberSetupCredentials();return false;" style="color:#7fa9ff">password-based fallback</a> (currently blocked by Uber's puzzle from datacenter IPs).
          </div>
        </div>`;
}

function renderUberSetupCredentials({ envFallbackNote = false, errorMessage = null } = {}) {
    const host = document.getElementById('uber-table-wrap');
    if (!host) return;
    host.innerHTML = `
        <div style="padding:32px 36px;max-width:480px;margin:0 auto">
          <div style="font-size:0.78rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.35;margin-bottom:10px">Sign in</div>
          <h3 style="font-size:1.15rem;font-weight:700;margin:0 0 16px">Connect Uber Eats Manager</h3>

          <form id="uber-login-form" onsubmit="submitUberCredentials(event);return false;">
            <label style="display:block;font-size:0.78rem;opacity:0.65;margin-bottom:4px">Email</label>
            <input type="email" id="uber-login-email" autocomplete="username" required
                   style="width:100%;padding:10px 12px;background:rgba(255,255,255,0.06);border:1px solid rgba(255,255,255,0.12);border-radius:8px;color:#f1f5f9;font-size:0.9rem;margin-bottom:14px" />

            <label style="display:block;font-size:0.78rem;opacity:0.65;margin-bottom:4px">Password</label>
            <input type="password" id="uber-login-password" autocomplete="current-password" required
                   style="width:100%;padding:10px 12px;background:rgba(255,255,255,0.06);border:1px solid rgba(255,255,255,0.12);border-radius:8px;color:#f1f5f9;font-size:0.9rem;margin-bottom:18px" />

            ${errorMessage ? `<div style="margin-bottom:14px;padding:10px 14px;background:rgba(255,107,107,0.10);border:1px solid rgba(255,107,107,0.25);border-radius:8px;color:#ff6b6b;font-size:0.82rem">${escapeHtml(errorMessage)}</div>` : ''}

            <button type="submit" id="uber-login-submit"
                    style="width:100%;background:#00b894;color:#0c0f14;border:none;border-radius:10px;padding:11px 22px;font-size:0.9rem;font-weight:800;cursor:pointer;letter-spacing:0.02em">
              Sign in
            </button>
          </form>

          <div id="uber-login-status" style="margin-top:16px;font-size:0.82rem;min-height:18px;opacity:0.75"></div>

          <div style="margin-top:22px;padding-top:18px;border-top:1px solid rgba(255,255,255,0.06);font-size:0.72rem;opacity:0.55">
            Uber may ask for a verification code or a CAPTCHA — we'll show it here when it does.
            Credentials are sent to the server over the existing Restaurant session; the server logs in to UEM
            on your behalf and stores the resulting session cookies in Mongo.
            ${envFallbackNote ? '<br><br>An environment-variable session is already configured but the dashboard could not read it — signing in here will take precedence.' : ''}
          </div>
        </div>`;
}

function renderUberSetupTwoFactor(snap) {
    const host = document.getElementById('uber-table-wrap');
    if (!host) return;
    host.innerHTML = `
        <div style="padding:32px 36px;max-width:480px;margin:0 auto">
          <div style="font-size:0.78rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.35;margin-bottom:10px">Verify it's you</div>
          <h3 style="font-size:1.15rem;font-weight:700;margin:0 0 12px">Enter the verification code</h3>
          <p style="font-size:0.86rem;opacity:0.7;margin-bottom:18px">${escapeHtml(snap.message || 'Uber sent a code to your phone or authenticator.')}</p>

          <form onsubmit="submitUberLoginCode(event);return false;">
            <input type="text" id="uber-login-code" inputmode="numeric" pattern="[0-9]*" autocomplete="one-time-code"
                   placeholder="123456" required
                   style="width:100%;padding:14px 16px;background:rgba(255,255,255,0.06);border:1px solid rgba(255,255,255,0.12);border-radius:8px;color:#f1f5f9;font-size:1.4rem;font-variant-numeric:tabular-nums;text-align:center;letter-spacing:0.5em;margin-bottom:18px" />

            <button type="submit"
                    style="width:100%;background:#00b894;color:#0c0f14;border:none;border-radius:10px;padding:11px 22px;font-size:0.9rem;font-weight:800;cursor:pointer">
              Verify
            </button>
          </form>

          <div id="uber-login-status" style="margin-top:16px;font-size:0.82rem;min-height:18px;opacity:0.75"></div>

          <div style="margin-top:16px;text-align:center;font-size:0.75rem">
            <a href="#" onclick="cancelUberLogin();return false;" style="color:#7fa9ff;text-decoration:none">Cancel sign-in</a>
          </div>
        </div>`;
    setTimeout(() => document.getElementById('uber-login-code')?.focus(), 50);
}

function renderUberSetupCaptcha(snap) {
    const host = document.getElementById('uber-table-wrap');
    if (!host) return;
    host.innerHTML = `
        <div style="padding:32px 36px;max-width:600px;margin:0 auto">
          <div style="font-size:0.78rem;font-weight:800;text-transform:uppercase;letter-spacing:.08em;opacity:.35;margin-bottom:10px">Solve the CAPTCHA</div>
          <h3 style="font-size:1.15rem;font-weight:700;margin:0 0 12px">Prove you're human</h3>
          <p style="font-size:0.86rem;opacity:0.7;margin-bottom:14px">${escapeHtml(snap.message || 'Uber wants a CAPTCHA. Solve the image below.')}</p>

          ${snap.captchaImage
            ? `<div style="background:#fff;border-radius:8px;padding:8px;text-align:center;margin-bottom:18px">
                 <img src="${snap.captchaImage}" alt="CAPTCHA" style="max-width:100%;max-height:280px" />
               </div>`
            : '<div style="opacity:0.5;font-size:0.8rem;margin-bottom:18px">(Could not capture the CAPTCHA image — fall back to a fresh sign-in.)</div>'}

          <form onsubmit="submitUberLoginCode(event);return false;">
            <input type="text" id="uber-login-code" placeholder="Type what you see" autocomplete="off" required
                   style="width:100%;padding:12px 14px;background:rgba(255,255,255,0.06);border:1px solid rgba(255,255,255,0.12);border-radius:8px;color:#f1f5f9;font-size:1rem;margin-bottom:18px" />

            <button type="submit"
                    style="width:100%;background:#00b894;color:#0c0f14;border:none;border-radius:10px;padding:11px 22px;font-size:0.9rem;font-weight:800;cursor:pointer">
              Submit
            </button>
          </form>

          <div id="uber-login-status" style="margin-top:16px;font-size:0.82rem;min-height:18px;opacity:0.75"></div>

          <div style="margin-top:16px;text-align:center;font-size:0.75rem">
            <a href="#" onclick="cancelUberLogin();return false;" style="color:#7fa9ff;text-decoration:none">Cancel sign-in</a>
          </div>
        </div>`;
    setTimeout(() => document.getElementById('uber-login-code')?.focus(), 50);
}

// ─── Login flow controllers ───────────────────────────────────────────────

async function submitUberCredentials(ev) {
    if (ev && ev.preventDefault) ev.preventDefault();
    const email    = document.getElementById('uber-login-email')?.value?.trim();
    const password = document.getElementById('uber-login-password')?.value;
    if (!email || !password) return;

    const submit = document.getElementById('uber-login-submit');
    const status = document.getElementById('uber-login-status');
    if (submit) { submit.disabled = true; submit.textContent = 'Signing in…'; }
    if (status) status.textContent = 'Driving the Uber Eats Manager login…';

    try {
        const resp = await fetch('/api/uber-reconciliation/storage-state/login-start', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ email, password }),
        });
        const snap = await resp.json().catch(() => ({}));
        if (!resp.ok) {
            renderUberSetupCredentials({ errorMessage: snap.error || `Sign-in failed (HTTP ${resp.status})` });
            return;
        }
        _uberLoginSession = snap.sessionId || null;
        handleUberLoginSnapshot(snap);
    } catch (err) {
        renderUberSetupCredentials({ errorMessage: `Network error: ${err.message || err}` });
    }
}

async function submitUberLoginCode(ev) {
    if (ev && ev.preventDefault) ev.preventDefault();
    const code = document.getElementById('uber-login-code')?.value?.trim();
    if (!code || !_uberLoginSession) return;
    const status = document.getElementById('uber-login-status');
    if (status) status.textContent = 'Submitting…';
    try {
        const resp = await fetch('/api/uber-reconciliation/storage-state/login-continue', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ sessionId: _uberLoginSession, code }),
        });
        const snap = await resp.json().catch(() => ({}));
        if (!resp.ok) {
            if (status) status.innerHTML = `<span style="color:#ff6b6b">${escapeHtml(snap.error || 'Failed')}</span>`;
            return;
        }
        handleUberLoginSnapshot(snap);
    } catch (err) {
        if (status) status.innerHTML = `<span style="color:#ff6b6b">Network error: ${escapeHtml(err.message || String(err))}</span>`;
    }
}

async function cancelUberLogin() {
    if (_uberLoginSession) {
        try {
            await fetch('/api/uber-reconciliation/storage-state/login-cancel', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ sessionId: _uberLoginSession }),
            });
        } catch {}
        _uberLoginSession = null;
    }
    renderUberSetupCredentials({});
}

function handleUberLoginSnapshot(snap) {
    switch (snap.status) {
        case 'success':
            _uberLoginSession = null;
            // Post-login bootstrap, in strict order:
            //   1. Auto-seed cao_store_mapping if empty (idempotent after).
            //   2. Populate the ledger from mapping × pay periods.
            //   3. Kick off background previews for every ready row so the
            //      cards show the proposed transaction line-items instead
            //      of an empty "Compute preview" CTA.
            //   4. Render the ledger surface; 4s polling surfaces previews
            //      as they complete.
            (async () => {
                try { await fetch('/api/uber-reconciliation/admin/auto-seed-if-empty', { method: 'POST' }); } catch {}
                try { await fetch('/api/uber-reconciliation/admin/populate-ledger',     { method: 'POST' }); } catch {}
                try { await fetch('/api/uber-reconciliation/ledger/preview-all-ready',  { method: 'POST' }); } catch {}
                _uberPreviewAllRunning = true;
                loadUberLedger();
            })();
            break;
        case 'awaiting_2fa':
            renderUberSetupTwoFactor(snap);
            break;
        case 'awaiting_captcha':
            renderUberSetupCaptcha(snap);
            break;
        case 'invalid_credentials':
            renderUberSetupCredentials({ errorMessage: snap.message || 'Email or password rejected by Uber.' });
            _uberLoginSession = null;
            break;
        case 'blocked_by_bot_detection':
            renderUberSetupCredentials({ errorMessage: snap.message || 'Uber blocked this sign-in attempt as suspicious. Wait a few minutes and try again.' });
            _uberLoginSession = null;
            break;
        case 'failed':
        default:
            renderUberSetupCredentials({ errorMessage: snap.message || `Sign-in failed (${snap.reasonCode || 'unknown'}).` });
            _uberLoginSession = null;
            break;
    }
}

async function uploadUberStorageState() {
    const fileInput = document.getElementById('uber-storage-file');
    const statusEl  = document.getElementById('uber-upload-status');
    if (!fileInput || !fileInput.files || fileInput.files.length === 0) {
        if (statusEl) statusEl.innerHTML = '<span style="color:#f0a500">Pick the uem-storage.json file first.</span>';
        return;
    }
    const file = fileInput.files[0];
    if (statusEl) statusEl.innerHTML = '<span style="opacity:0.7">Reading file…</span>';

    let parsed;
    try {
        const text = await file.text();
        parsed = JSON.parse(text);
    } catch (err) {
        if (statusEl) statusEl.innerHTML = `<span style="color:#ff6b6b">Not valid JSON: ${escapeHtml(err.message || String(err))}</span>`;
        return;
    }
    if (!parsed || typeof parsed !== 'object' || !Array.isArray(parsed.cookies)) {
        if (statusEl) statusEl.innerHTML = '<span style="color:#ff6b6b">File is not a Playwright storage-state (missing cookies array).</span>';
        return;
    }

    if (statusEl) statusEl.innerHTML = '<span style="opacity:0.7">Uploading…</span>';
    try {
        const resp = await fetch('/api/uber-reconciliation/storage-state/upload', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ json: parsed }),
        });
        const body = await resp.json().catch(() => ({}));
        if (!resp.ok) {
            const msg = body.error || `HTTP ${resp.status}`;
            const code = body.reasonCode ? ` <code style="opacity:0.6">[${escapeHtml(body.reasonCode)}]</code>` : '';
            if (statusEl) statusEl.innerHTML = `<span style="color:#ff6b6b">Upload rejected: ${escapeHtml(msg)}${code}</span>`;
            return;
        }
        if (statusEl) {
            const populated = body.populate
                ? ` · ledger populated (${body.populate.rowsEnsured} ensured, ${body.populate.rowsPromoted} promoted)`
                : (body.populateError ? ` · populate failed (${escapeHtml(body.populateError)})` : '');
            statusEl.innerHTML = `<span style="color:#00b894">Connected · ${body.status.cookieCount} cookies${populated}. Loading ledger…</span>`;
        }
        // Reload the ledger surface — bypass the 4s timer.
        setTimeout(loadUberLedger, 600);
    } catch (err) {
        if (statusEl) statusEl.innerHTML = `<span style="color:#ff6b6b">Network error: ${escapeHtml(err.message || String(err))}</span>`;
    }
}

// ─── Connected banner — visible on every ledger view ─────────────────────

function renderUberConnectedBanner(status) {
    const host = document.getElementById('uber-banner');
    if (!host) return;
    const ageLabel = status.ageDays === null ? '—'
                   : status.ageDays === 0 ? 'today'
                   : `${status.ageDays}d ago`;
    const expiresLabel = status.earliestExpiry
        ? new Date(status.earliestExpiry).toISOString().slice(0, 10)
        : 'session-only';
    host.innerHTML = `
        <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap;font-size:0.78rem">
          <span style="padding:3px 10px;border-radius:10px;background:rgba(0,184,148,0.12);color:#00b894;font-weight:600">● connected</span>
          <span style="opacity:0.7">UEM session · uploaded <b>${ageLabel}</b> · earliest cookie expiry <b>${expiresLabel}</b></span>
          <a href="#" onclick="disconnectUberStorageState();return false;"
             style="font-size:0.72rem;color:#ff6b6b;text-decoration:none;margin-left:6px">disconnect</a>
          <span style="opacity:0.5">·</span>
          <a href="#" onclick="runAllReadyUber();return false;"
             style="font-size:0.78rem;font-weight:700;color:#7fa9ff;text-decoration:none">Run All Ready &rarr;</a>
        </div>`;
}

// Polls /ledger/preview-all-ready/status. Renders a "Computing transaction
// details X of Y…" pill into the connected banner area while the background
// preview fan-out is in flight. Self-clears when the job finishes; the
// 4s ledger refresh naturally surfaces the now-populated cards.
async function refreshUberPreviewAllBanner() {
    const bannerHost = document.getElementById('uber-banner');
    if (!bannerHost) return;
    // Remove any prior preview-all pill before deciding whether to repaint.
    const existing = bannerHost.querySelector('[data-uber-pill="preview-all"]');
    if (existing) existing.remove();
    if (!_uberPreviewAllRunning) return;

    try {
        const r = await fetch('/api/uber-reconciliation/ledger/preview-all-ready/status');
        if (!r.ok) return;
        const s = await r.json();
        if (!s.running && s.completed === 0 && s.failed === 0) {
            _uberPreviewAllRunning = false;
            return;
        }
        if (!s.running) {
            // Job finished. Show a one-shot summary toast that fades on next refresh.
            const pill = document.createElement('span');
            pill.dataset.uberPill = 'preview-all';
            pill.style.cssText = 'margin-left:8px;font-size:0.72rem;padding:3px 10px;border-radius:10px;background:rgba(0,184,148,0.12);color:#00b894;font-weight:600';
            pill.textContent = `Previews complete · ${s.completed}/${s.totalRows} ok${s.failed ? ` · ${s.failed} failed` : ''}`;
            bannerHost.appendChild(pill);
            _uberPreviewAllRunning = false;
            return;
        }
        // Still running.
        const pill = document.createElement('span');
        pill.dataset.uberPill = 'preview-all';
        pill.style.cssText = 'margin-left:8px;font-size:0.72rem;padding:3px 10px;border-radius:10px;background:rgba(127,169,255,0.12);color:#7fa9ff;font-weight:600;display:inline-flex;align-items:center;gap:6px';
        pill.innerHTML = `
          <span style="display:inline-block;width:7px;height:7px;border-radius:50%;background:#7fa9ff;animation:wininPollerPulse 1.4s infinite"></span>
          Computing transaction details · ${s.completed}/${s.totalRows}${s.failed ? ` · ${s.failed} failed` : ''}
        `;
        bannerHost.appendChild(pill);
    } catch (err) {
        // Network blip — silently skip; next refresh will retry.
    }
}

async function disconnectUberStorageState() {
    if (!confirm('Disconnect UEM? You will need to re-upload a storage-state file to run reconciliations again.')) return;
    try {
        await fetch('/api/uber-reconciliation/storage-state/disconnect', { method: 'POST' });
        loadUberLedger();
    } catch (err) {
        alert(`Failed to disconnect: ${err.message || err}`);
    }
}

// ─── KPI strip ────────────────────────────────────────────────────────────

function renderUberSummary(board) {
    const host = document.getElementById('uber-summary');
    if (!host) return;
    const counts = {
        ready:     (board.ready     || []).length,
        running:   (board.running   || []).length,
        escalated: (board.escalated || []).length,
        failed:    (board.failed    || []).length,
        approved:  (board.approved  || []).length,
        expected:  (board.expected  || []).length,
    };
    const tile = (label, value, color) => `
        <div style="flex:1;min-width:110px;background:rgba(255,255,255,0.04);border:1px solid rgba(255,255,255,0.06);border-radius:10px;padding:10px 14px">
            <div style="font-size:0.66rem;text-transform:uppercase;letter-spacing:0.06em;opacity:0.45;margin-bottom:4px">${label}</div>
            <div style="font-size:1.1rem;font-weight:800;font-variant-numeric:tabular-nums;color:${color}">${value}</div>
        </div>`;
    host.innerHTML = `
        <div style="display:flex;gap:8px;flex-wrap:wrap">
            ${tile('Ready',     counts.ready,     counts.ready     > 0 ? '#7fa9ff' : 'rgba(255,255,255,0.4)')}
            ${tile('Running',   counts.running,   counts.running   > 0 ? '#f0a500' : 'rgba(255,255,255,0.4)')}
            ${tile('Escalated', counts.escalated, counts.escalated > 0 ? '#ff6b6b' : 'rgba(255,255,255,0.4)')}
            ${tile('Failed',    counts.failed,    counts.failed    > 0 ? '#ff6b6b' : 'rgba(255,255,255,0.4)')}
            ${tile('Approved',  counts.approved,  '#00b894')}
            ${tile('Expected',  counts.expected,  'rgba(255,255,255,0.5)')}
        </div>`;
}

// ─── The table — one row per ledger entry, with Approve / Reject ─────────

// ─── Transaction-card renderer ─────────────────────────────────────────────
//
// Each ledger row renders as a CARD showing the proposed Bank Deposit's
// line-items (Toast subtotal + 5 adjustment lines + computed Deposit Total
// vs Uber's Total Payout target). The operator approves the TRANSACTION,
// not a ledger work-unit.
//
// If no preview exists yet, the card shows a "Compute preview" CTA that
// fires off the read-only graph. Approve runs the full graph (which
// re-fetches and re-verifies — preview is just for the human's eyes).

function renderUberTable(board) {
    const host = document.getElementById('uber-table-wrap');
    if (!host) return;

    const order = ['escalated', 'failed', 'running', 'ready', 'expected', 'approved'];
    const all = [];
    for (const state of order) {
        for (const row of (board[state] || [])) all.push(row);
    }

    if (all.length === 0) {
        host.innerHTML = `
            <div style="padding:28px;color:rgba(255,255,255,0.5);font-size:0.85rem;text-align:center">
                No reconciliation rows yet. Drop a UEM payout export above to populate the ledger.
            </div>`;
        return;
    }

    host.innerHTML = `<div style="padding:14px;display:flex;flex-direction:column;gap:14px">${all.map(renderUberTransactionCard).join('')}</div>`;
}

function renderUberTransactionCard(row) {
    const key = `${row.locationCode}:${row.payPeriodStart}`;
    const pending = _uberPendingActions.has(key);
    const stateBadge = uberStateBadge(row.state);

    // ─── Header — location + period + state ───
    const header = `
        <div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:12px">
          <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap">
            <span style="font-size:0.95rem;font-weight:700">${escapeHtml(row.locationCode)}</span>
            <span style="font-size:0.78rem;opacity:0.65;font-variant-numeric:tabular-nums">${escapeHtml(row.payPeriodStart)} → ${escapeHtml(row.payPeriodEnd)}</span>
            ${stateBadge}
            ${row.bdNumber ? `<span style="font-size:0.74rem;opacity:0.55">BD ${escapeHtml(row.bdNumber)}</span>` : ''}
          </div>
          <div style="display:flex;gap:6px;align-items:center">
            ${uberCardActions(row, pending, key)}
          </div>
        </div>`;

    // ─── Notes (escalation reason, operator note) — always visible if present ───
    const notes = uberCardNotes(row);

    // ─── Transaction body — the 5-line breakdown or a "Compute preview" CTA ───
    const body = uberCardBody(row, pending);

    return `
        <div data-uber-row-key="${escapeHtml(key)}"
             style="background:rgba(255,255,255,0.03);border:1px solid rgba(255,255,255,0.07);border-radius:12px;padding:14px 18px">
            ${header}
            ${notes ? `<div style="margin-bottom:12px">${notes}</div>` : ''}
            ${body}
        </div>`;
}

function uberStateBadge(state) {
    const colorMap = {
        ready:     ['rgba(127,169,255,0.18)', '#7fa9ff'],
        running:   ['rgba(240,165,0,0.18)',   '#f0a500'],
        approved:  ['rgba(0,184,148,0.18)',   '#00b894'],
        escalated: ['rgba(255,107,107,0.20)', '#ff6b6b'],
        failed:    ['rgba(255,107,107,0.20)', '#ff6b6b'],
        expected:  ['rgba(255,255,255,0.06)', 'rgba(255,255,255,0.55)'],
    };
    const [bg, fg] = colorMap[state] || ['rgba(255,255,255,0.06)', 'rgba(255,255,255,0.6)'];
    return `<span style="display:inline-block;padding:3px 10px;border-radius:10px;font-size:0.7rem;font-weight:700;background:${bg};color:${fg};text-transform:uppercase;letter-spacing:0.05em">${state}</span>`;
}

function uberCardNotes(row) {
    const parts = [];
    if (row.lastReasonCode) parts.push(`<code style="background:rgba(255,255,255,0.06);padding:1px 6px;border-radius:4px;font-size:0.72rem">${escapeHtml(row.lastReasonCode)}</code>`);
    if (row.lastReason)     parts.push(`<span style="font-size:0.78rem;opacity:0.65">${escapeHtml(String(row.lastReason).slice(0, 240))}</span>`);
    if (row.operatorNote)   parts.push(`<span style="font-size:0.78rem;opacity:0.6;font-style:italic">operator note: "${escapeHtml(row.operatorNote.slice(0, 240))}"</span>`);
    return parts.length > 0
        ? `<div style="display:flex;flex-direction:column;gap:4px">${parts.map(p => `<div>${p}</div>`).join('')}</div>`
        : '';
}

function uberCardActions(row, pending, key) {
    const btn = (label, onclick, bg, fg, opts = {}) => `
        <button onclick="${onclick}"
                ${opts.disabled ? 'disabled' : ''}
                title="${opts.title || ''}"
                style="padding:6px 14px;border-radius:6px;border:none;cursor:${opts.disabled ? 'not-allowed' : 'pointer'};font-weight:700;font-size:0.78rem;font-family:inherit;background:${bg};color:${fg};${opts.disabled ? 'opacity:0.3;cursor:not-allowed' : ''}">${pending ? '…' : label}</button>`;

    if (row.state === 'running') {
        return `<span style="font-size:0.74rem;opacity:0.7">graph in flight…</span>`;
    }
    if (row.state === 'approved') {
        return `<span style="font-size:0.78rem;color:#00b894;font-weight:600">✓ Approved</span>`;
    }

    // For ready / expected / escalated / failed: show preview-driven actions.
    const hasPreview = !!row.previewedAt && row.previewOutcome === 'planned';
    // R-UBER-7 — if R365 already has an Approved BD for this period, the
    // Approve button must be disabled. Surfaces from the existing-BD cache
    // populated by uber-r365-bd-scan-graph.
    const existingApproved = row.existingBdInR365 && row.existingBdInR365.status === 'Approved';
    const previewBtn = btn(hasPreview ? '↻ Refresh' : '🔍 Compute preview',
        `previewUberRow('${encodeURIComponent(row.locationCode)}','${row.payPeriodStart}')`,
        'rgba(255,255,255,0.08)', 'rgba(255,255,255,0.85)',
        { disabled: pending, title: hasPreview ? 'Re-run the preview against current UEM/R365 data' : 'Fetch UEM + R365 and compute the proposed line-items' });

    const approveBtn = btn('Approve & post', `approveUberRow('${encodeURIComponent(row.locationCode)}','${row.payPeriodStart}')`,
        '#00b894', '#052e16',
        {
            disabled: pending || !hasPreview || existingApproved,
            title: existingApproved
                ? `R365 already has Approved BD ${row.existingBdInR365.bdNumber} for this period. Re-running would create a duplicate (R-UBER-7).`
                : hasPreview
                    ? 'Post this Bank Deposit to R365'
                    : 'Compute preview first so you can see what would be posted',
        });

    const rejectBtn = btn('Reject', `rejectUberRow('${encodeURIComponent(row.locationCode)}','${row.payPeriodStart}')`,
        '#ef4444', '#fff', { disabled: pending });

    if (row.state === 'escalated' || row.state === 'failed') {
        const requeue = btn('Re-queue', `requeueUberRow('${encodeURIComponent(row.locationCode)}','${row.payPeriodStart}')`, '#7fa9ff', '#0c0f14', { disabled: pending });
        const markApproved = btn('Mark posted', `markApprovedUberRow('${encodeURIComponent(row.locationCode)}','${row.payPeriodStart}')`, '#00b894', '#052e16', { disabled: pending, title: 'Use if you posted the BD manually in R365' });
        return `${previewBtn} ${requeue} ${approveBtn} ${markApproved} ${rejectBtn}`;
    }
    // ready / expected
    return `${previewBtn} ${approveBtn} ${rejectBtn}`;
}

function renderExistingBdBanner(existing) {
    const approved = existing.status === 'Approved';
    const palette = approved
        ? { bg: 'rgba(255,107,107,0.10)', border: 'rgba(255,107,107,0.45)', color: '#ff6b6b', icon: '⊘', title: 'Already reconciled in R365' }
        : { bg: 'rgba(240,165,0,0.10)',   border: 'rgba(240,165,0,0.45)',   color: '#f0a500', icon: '⚠', title: 'Draft Bank Deposit exists in R365 (Unapproved)' };
    return `
        <div style="margin-bottom:12px;padding:10px 14px;background:${palette.bg};border:1px solid ${palette.border};border-radius:8px;display:flex;align-items:center;gap:10px;flex-wrap:wrap">
          <span style="font-size:1.05rem;color:${palette.color}">${palette.icon}</span>
          <span style="font-size:0.82rem;font-weight:700;color:${palette.color}">${palette.title}</span>
          <span style="font-size:0.78rem;opacity:0.8">·</span>
          <span style="font-size:0.78rem"><b>${escapeHtml(existing.bdNumber)}</b></span>
          <span style="font-size:0.74rem;opacity:0.65">${escapeHtml(existing.settlementDate)} · $${(existing.depositTotal || 0).toFixed(2)} · ${escapeHtml(existing.checkingAccount || '')}</span>
          ${approved ? `<span style="font-size:0.72rem;opacity:0.55;margin-left:auto">Approve button disabled — R-UBER-7 prevents duplicate BDs</span>` : ''}
        </div>`;
}

async function rescanR365Bds() {
    showUberUploadStatus('info', 'Re-scanning R365 for existing Bank Deposits…');
    try {
        const resp = await fetch('/api/uber-reconciliation/admin/scan-r365-bds', {
            method:      'POST',
            headers:     { 'Content-Type': 'application/json' },
            credentials: 'same-origin',
            body:        JSON.stringify({ force: true }),
        });
        const body = await resp.json().catch(() => ({}));
        if (!resp.ok) {
            showUberUploadStatus('error', `Scan failed: ${escapeHtml(body.error || `HTTP ${resp.status}`)}`);
            return;
        }
        showUberUploadStatus('success', `✓ R365 scan complete · ${body.bdsFound} BDs found · ${body.durationMs}ms · refreshing ledger…`);
        setTimeout(() => loadUberLedger(), 700);
    } catch (err) {
        showUberUploadStatus('error', `Scan crashed: ${escapeHtml(err.message || String(err))}`);
    }
}

function uberCardBody(row, pending) {
    // R-UBER-7 banner — if R365 already has a BD for this period, surface
    // it prominently. Banner appears above the preview details so the
    // operator can't miss it.
    const r365Banner = row.existingBdInR365 ? renderExistingBdBanner(row.existingBdInR365) : '';

    // No preview yet → CTA.
    if (!row.previewedAt) {
        return `
            ${r365Banner}
            <div style="padding:18px;background:rgba(0,0,0,0.18);border:1px dashed rgba(255,255,255,0.08);border-radius:8px;text-align:center">
                <div style="font-size:0.82rem;opacity:0.55;margin-bottom:4px">No preview yet</div>
                <div style="font-size:0.74rem;opacity:0.45">Click <strong>Compute preview</strong> to fetch the proposed Bank Deposit from UEM + R365. Read-only — no R365 mutation.</div>
            </div>`;
    }

    // Preview was attempted but refused/escalated.
    if (row.previewOutcome !== 'planned' || !row.previewAdjustments || row.previewAdjustments.length === 0) {
        return `
            ${r365Banner}
            <div style="padding:14px 18px;background:rgba(255,107,107,0.08);border:1px solid rgba(255,107,107,0.18);border-radius:8px">
                <div style="font-size:0.78rem;font-weight:700;color:#ff6b6b;margin-bottom:6px">Preview ${escapeHtml(row.previewOutcome || 'refused')}</div>
                ${row.previewReasonCode ? `<div style="font-size:0.74rem;margin-bottom:4px"><code style="background:rgba(0,0,0,0.2);padding:1px 6px;border-radius:4px">${escapeHtml(row.previewReasonCode)}</code></div>` : ''}
                ${row.previewReason ? `<div style="font-size:0.78rem;opacity:0.7">${escapeHtml(row.previewReason)}</div>` : ''}
                <div style="font-size:0.72rem;opacity:0.45;margin-top:8px">Previewed ${formatRelativeTime(row.previewedAt)}.</div>
            </div>`;
    }

    // The transaction breakdown — the thing the operator actually approves.
    const fmt$ = (n) => {
        if (n === null || n === undefined) return '—';
        const sign = n < 0 ? '−' : '';
        return `${sign}$${Math.abs(n).toFixed(2)}`;
    };
    const toastTotal   = row.previewToastInPeriodTotal;
    const uberTarget   = row.previewUberTotalPayout;
    const depositTotal = row.previewDepositTotal;
    const settlement   = row.previewSettlementDate;
    const delta        = (depositTotal != null && uberTarget != null) ? (depositTotal - uberTarget) : null;
    const tiesToCent   = delta != null && Math.abs(delta) <= 0.005;

    const lineRow = (label, amount, glStrong = false) => `
        <tr>
            <td style="padding:4px 14px 4px 0;font-size:0.82rem;${glStrong ? 'font-weight:600' : 'opacity:0.78'}">${escapeHtml(label)}</td>
            <td style="padding:4px 0;text-align:right;font-variant-numeric:tabular-nums;font-size:0.85rem;${amount < 0 ? 'color:#ff9999' : ''}">${fmt$(amount)}</td>
        </tr>`;

    const adjustmentRows = (row.previewAdjustments || []).map(adj => lineRow(adj.glAccount, adj.amount, true)).join('');

    return `
        ${r365Banner}
        <div style="display:grid;grid-template-columns:minmax(0,1fr) minmax(180px,auto);gap:18px">
          <!-- LEFT: the proposed Bank Deposit's line items -->
          <div style="background:rgba(0,0,0,0.18);border:1px solid rgba(255,255,255,0.05);border-radius:8px;padding:14px 18px">
            <div style="font-size:0.72rem;font-weight:700;text-transform:uppercase;letter-spacing:0.08em;opacity:0.5;margin-bottom:8px">Proposed Bank Deposit</div>
            <table style="width:100%;border-collapse:collapse">
              <tbody>
                ${lineRow('Toast undeposited (gross-of-tax)', toastTotal)}
                ${adjustmentRows}
              </tbody>
              <tfoot>
                <tr style="border-top:1px solid rgba(255,255,255,0.10)">
                  <td style="padding:8px 14px 0 0;font-size:0.85rem;font-weight:700">Deposit Total</td>
                  <td style="padding:8px 0 0 0;text-align:right;font-variant-numeric:tabular-nums;font-weight:800;font-size:0.92rem;color:${tiesToCent ? '#00b894' : '#f0a500'}">${fmt$(depositTotal)}</td>
                </tr>
              </tfoot>
            </table>
          </div>

          <!-- RIGHT: the Uber target + tie-check + metadata -->
          <div style="display:flex;flex-direction:column;gap:8px;min-width:180px">
            <div style="background:rgba(0,0,0,0.18);border:1px solid rgba(255,255,255,0.05);border-radius:8px;padding:10px 14px">
              <div style="font-size:0.66rem;text-transform:uppercase;letter-spacing:0.08em;opacity:0.5;margin-bottom:4px">Uber Total Payout</div>
              <div style="font-size:1.05rem;font-weight:800;font-variant-numeric:tabular-nums">${fmt$(uberTarget)}</div>
              <div style="font-size:0.7rem;opacity:0.55;margin-top:2px">target · settle ${escapeHtml(settlement || '?')}</div>
            </div>
            <div style="background:${tiesToCent ? 'rgba(0,184,148,0.10)' : 'rgba(240,165,0,0.10)'};border:1px solid ${tiesToCent ? 'rgba(0,184,148,0.25)' : 'rgba(240,165,0,0.25)'};border-radius:8px;padding:10px 14px">
              <div style="font-size:0.66rem;text-transform:uppercase;letter-spacing:0.08em;opacity:0.6;margin-bottom:4px;color:${tiesToCent ? '#00b894' : '#f0a500'}">Strict-zero</div>
              <div style="font-size:0.88rem;font-weight:700;color:${tiesToCent ? '#00b894' : '#f0a500'}">
                ${tiesToCent ? '✓ ties to the cent' : `⚠ off by ${fmt$(Math.abs(delta))}`}
              </div>
            </div>
            <div style="font-size:0.66rem;opacity:0.4">Previewed ${formatRelativeTime(row.previewedAt)}</div>
          </div>
        </div>`;
}

function formatRelativeTime(iso) {
    if (!iso) return 'never';
    const t = new Date(iso).getTime();
    if (!Number.isFinite(t)) return iso;
    const seconds = Math.max(0, Math.floor((Date.now() - t) / 1000));
    if (seconds < 60)      return `${seconds}s ago`;
    if (seconds < 3600)    return `${Math.floor(seconds / 60)}m ago`;
    if (seconds < 86400)   return `${Math.floor(seconds / 3600)}h ago`;
    return `${Math.floor(seconds / 86400)}d ago`;
}

function updateUberFooter() {
    const host = document.getElementById('uber-footer');
    if (!host) return;
    const when = _uberLastLoadedAt ? _uberLastLoadedAt.toLocaleTimeString() : '—';
    host.innerHTML = `
        <span>auto-refreshes every 4s · last load ${when}</span>
        <span style="opacity:0.5">All times Eastern (Restaurant local)</span>`;
}

// ─── Per-row actions ─────────────────────────────────────────────────────

// Compute the read-only plan for one row. Server runs the LangGraph in
// preview mode (real UEM + real R365 reads, no mutation) and persists the
// 5-line breakdown to the ledger row's preview* fields. UI re-renders the
// row's transaction body on completion.
async function previewUberRow(encodedLoc, payPeriodStart) {
    const locationCode = decodeURIComponent(encodedLoc);
    const key = `${locationCode}:${payPeriodStart}`;
    if (_uberPendingActions.has(key)) return;
    _uberPendingActions.add(key);
    // Visual feedback during the (potentially slow) UEM + R365 fetch.
    const card = document.querySelector(`[data-uber-row-key="${key}"]`);
    if (card) card.style.opacity = '0.6';
    try {
        const resp = await fetch('/api/uber-reconciliation/ledger/preview', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ locationCode, payPeriodStart }),
        });
        const body = await resp.json().catch(() => ({}));
        if (!resp.ok) {
            alert(`Preview failed: ${body.error || resp.status}`);
        }
    } catch (err) {
        alert(`Preview failed: ${err.message || err}`);
    } finally {
        _uberPendingActions.delete(key);
        if (card) card.style.opacity = '1';
        loadUberLedger();
    }
}

async function approveUberRow(encodedLoc, payPeriodStart) {
    const locationCode = decodeURIComponent(encodedLoc);
    const key = `${locationCode}:${payPeriodStart}`;
    if (_uberPendingActions.has(key)) return;
    _uberPendingActions.add(key);
    showUberUploadStatus('info', `Submitting reconciliation for <b>${escapeHtml(locationCode)}</b> · ${escapeHtml(payPeriodStart)}…`);
    try {
        // Trigger the run for just this row. Server resolves the rest of the
        // period boundaries from the ledger entry.
        const resp = await fetch('/api/uber-reconciliation/run', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            credentials: 'same-origin',
            body: JSON.stringify({ locationCodes: [locationCode], payPeriodStart }),
        });
        const body = await resp.json().catch(() => ({}));
        console.log('[uber-approve]', resp.status, body);
        if (!resp.ok) {
            showUberUploadStatus('error', `Approve failed: ${escapeHtml(body.error || `HTTP ${resp.status}`)}`);
            return;
        }
        const runId = body.runs?.[0]?.runId || '?';
        showUberUploadStatus('success', `✓ Reconciliation queued · runId <code>${escapeHtml(runId.slice(0, 8))}…</code> · the row will transition to <b>running</b> on the next 4-second poll. If drivers aren't live, expect <code>driver_not_configured</code>.`);
    } catch (err) {
        showUberUploadStatus('error', `Approve crashed: ${escapeHtml(err.message || String(err))}`);
    } finally {
        _uberPendingActions.delete(key);
        loadUberLedger();
    }
}

async function rejectUberRow(encodedLoc, payPeriodStart) {
    const locationCode = decodeURIComponent(encodedLoc);
    const note = prompt(`Reject reconciliation for ${locationCode} · ${payPeriodStart}?\n\nEnter a note (required) explaining why this row should not be processed:`);
    if (!note || !note.trim()) return;
    const key = `${locationCode}:${payPeriodStart}`;
    _uberPendingActions.add(key);
    try {
        const resp = await fetch('/api/uber-reconciliation/ledger/reject', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ locationCode, payPeriodStart, operatorNote: note.trim() }),
        });
        const body = await resp.json().catch(() => ({}));
        if (!resp.ok) {
            alert(`Reject failed: ${body.error || resp.status}`);
        }
    } catch (err) {
        alert(`Reject failed: ${err.message || err}`);
    } finally {
        _uberPendingActions.delete(key);
        loadUberLedger();
    }
}

async function requeueUberRow(encodedLoc, payPeriodStart) {
    const locationCode = decodeURIComponent(encodedLoc);
    const note = prompt(`Re-queue ${locationCode} · ${payPeriodStart} for another auto-run? Optional note:`) || '';
    const key = `${locationCode}:${payPeriodStart}`;
    _uberPendingActions.add(key);
    try {
        const resp = await fetch('/api/uber-reconciliation/ledger/requeue', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ locationCode, payPeriodStart, operatorNote: note }),
        });
        const body = await resp.json().catch(() => ({}));
        if (!resp.ok) alert(`Re-queue failed: ${body.error || resp.status}`);
    } catch (err) {
        alert(`Re-queue failed: ${err.message || err}`);
    } finally {
        _uberPendingActions.delete(key);
        loadUberLedger();
    }
}

async function markApprovedUberRow(encodedLoc, payPeriodStart) {
    const locationCode = decodeURIComponent(encodedLoc);
    const bdNumber = prompt(`R365 BD number for the manual reconciliation of ${locationCode} · ${payPeriodStart}?`);
    if (!bdNumber || !bdNumber.trim()) return;
    const note = prompt('Operator note for the audit trail (required):');
    if (!note || !note.trim()) return;
    const key = `${locationCode}:${payPeriodStart}`;
    _uberPendingActions.add(key);
    try {
        const resp = await fetch('/api/uber-reconciliation/ledger/mark-approved', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ locationCode, payPeriodStart, bdNumber: bdNumber.trim(), operatorNote: note.trim() }),
        });
        const body = await resp.json().catch(() => ({}));
        if (!resp.ok) alert(`Mark approved failed: ${body.error || resp.status}`);
    } catch (err) {
        alert(`Mark approved failed: ${err.message || err}`);
    } finally {
        _uberPendingActions.delete(key);
        loadUberLedger();
    }
}

async function runAllReadyUber() {
    try {
        const resp = await fetch('/api/uber-reconciliation/ledger/run-ready', { method: 'POST' });
        const body = await resp.json().catch(() => ({}));
        if (!resp.ok) {
            alert(`Run all ready failed: ${body.error || resp.status}`);
            return;
        }
        loadUberLedger();
    } catch (err) {
        alert(`Run all ready failed: ${err.message || err}`);
    }
}

document.getElementById('chat-input')?.focus();
