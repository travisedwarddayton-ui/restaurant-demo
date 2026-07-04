// Agent Platform Server
// Express server: serves Teams-style UI + /api/chat backed by open-multi-agent

import express from 'express';
import session from 'express-session';
import MongoStore from 'connect-mongo';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';
import { randomUUID } from 'crypto';
import dotenv from 'dotenv';

dotenv.config({ override: true }); // override shell env — .env values take precedence

import { handleChat, handleTeamTask } from './orchestrator.js';
import type { ChatRequest } from './orchestrator.js';
import { runAgentWithTools, runAgentWithToolsStream, type StreamEvent } from './agents/loop.js';
import { ALL_AGENTS } from './agents/index.js';
import { AGENT_TOOLS } from './agents/tools.js';
import { handleEmailQuery } from './email/agent.js';
import { getInbox, getUserAccounts, searchInbox, invalidateCache } from './email/inbox.js';
import { emailToAccountId } from './email/accounts.js';
import { getAuthUrl, handleCallback, hasToken, deleteToken } from './email/oauth.js';
import { getMicrosoftAuthUrl, handleOutlookCallback, hasOutlookToken, deleteOutlookToken } from './email/outlook-oauth.js';
import { fetchFullMessage, sendReply } from './email/send.js';
import { initAllSchemas, AGENT_LOB_MAP } from './graph/index.js';
import { write, query } from './graph/driver.js';
import { EMAIL_QUERIES } from './graph/schemas/email.js';
import { getLoginUrl, handleLoginCallback, getMicrosoftLoginUrl, handleMicrosoftLoginCallback } from './auth.js';
import type { UserSession } from './auth.js';
import { ingestAllLocations, backfillHistory, todayBusinessDate, dateToBusinessDate } from './toast/ingest.js';
import { getLocationRanking, getTopItems, getRevenueTrend, getOrderSourceBreakdown, getDiningOptionBreakdown, getCategoryBreakdown, getItemTrend, getItemByLocation } from './toast/schema.js';
import { searchOrders, backfillAllOrderEmbeddings } from './toast/embeddings.js';
import { searchR365 } from './r365/embeddings.js';
import { getLatestSales, runScrapeAndStore, runLevel0Sync, toastDateToIso } from './r365/scraper.js';
import { getRecentR365Rows, getR365RowsInRange } from './r365/store.js';
import { runReconciliation } from './reconciliation/engine.js';
import { runDSSWorkflow, r365Login, getDSSFormUrls, DssGridUnavailable } from './reconciliation/dss-workflow.js';
import { withR365Lock } from './r365/lock.js';
import { runDSSCommitGraph } from './reconciliation/dss-commit-graph.js';
import { makeScreenshotSink } from './reconciliation/screenshot-sink.js';
import { registerUberRoutes } from './reconciliation/uber-routes.js';
import { chromium } from 'playwright';
import {
  submitProposal as submitWininProposal,
  approveProposal as approveWininProposal,
  rejectProposal as rejectWininProposal,
  recordExecution as recordWininExecution,
  listProposals as listWininProposals,
  getProposal as getWininProposal,
  getProposalsByEmailIds as getWininProposalsByEmailIds,
  summarizeDay as summarizeWininDay,
  type WininDepositStatus,
  type WininProposalInput,
  type WininExecutionResult,
} from './winin/store.js';
import {
  getWininDepositSource,
  setWininDepositSource,
  clearWininDepositSource,
} from './winin/user_config.js';
import {
  fetchWorkerDepositEmails,
  markGmailMessageRead,
} from './winin/emails.js';
import { routeDepositEmail } from './winin/source-router.js';
import { runDepositIngestGraph } from './winin/deposit-ingest-graph.js';
import { runDepositGraphForProposal, streamDepositGraphForProposal, DepositMappingError, preflightCheck } from './winin/approve-and-execute.js';

// Extend express-session with our user data
declare module 'express-session' {
  interface SessionData {
    user?: UserSession;
  }
}

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);
const app = express();
const PORT = parseInt(process.env.PORT || '3100', 10);

// Prevent MongoDB / other infrastructure errors from crashing the process in Cloud Run
process.on('unhandledRejection', (reason: any) => {
  console.error('[unhandledRejection] Non-fatal:', reason?.message ?? reason);
});

// Middleware. 15 MB limit (default is 100 KB). Needs to accommodate:
//   - UEM storage-state upload (small, < 100 KB but past the default)
//   - Some compliance evidence uploads (a few MB)
//   - UEM payout CSV uploads (~1-3 MB per pay period × multiple weeks)
app.use(express.json({ limit: '15mb' }));
const MONGO_URI = process.env.MONGO_URI || 'mongodb://cao:REDACTED_NEO4J_PASSWORD@localhost:27018/cao_platform?authSource=admin';

const _mongoStore = MongoStore.create({
  mongoUrl: MONGO_URI,
  dbName: 'cao_platform',
  collectionName: 'sessions',
  ttl: 7 * 24 * 60 * 60, // 7 days in seconds
  autoRemove: 'native',
});
// Prevent MongoDB connection failures from crashing the process (e.g. Cloud Run without local Mongo)
(_mongoStore as any).on?.('error', (err: Error) => {
  console.error('[session-store] MongoDB error (non-fatal):', err.message);
});

app.use(session({
  secret: process.env.SESSION_SECRET || 'cao-platform-secret-change-me',
  resave: false,
  saveUninitialized: false,
  store: _mongoStore,
  cookie: {
    secure: false,
    httpOnly: true,
    maxAge: 7 * 24 * 60 * 60 * 1000, // 7 days
  },
}));
// Build hash changes on every deploy — forces browsers to reload JS/CSS
const BUILD_HASH = Date.now().toString(36);
import { readFileSync } from 'fs';

// dashboard.html route MUST come before express.static so the route handler wins
app.get('/dashboard.html', (_req, res) => {
  const htmlPath = join(__dirname, '..', 'public', 'dashboard.html');
  const html = readFileSync(htmlPath, 'utf-8')
    .replace(/\/app\.js"/g,    `/app.js?v=${BUILD_HASH}"`)
    .replace(/\/style\.css"/g, `/style.css?v=${BUILD_HASH}"`);
  res.setHeader('Content-Type', 'text/html');
  res.setHeader('Cache-Control', 'no-store');
  res.send(html);
});

app.use(express.static(join(__dirname, '..', 'public'), {
  setHeaders(res, filePath) {
    // app.js and style.css change every deploy — never let the browser cache them long-term
    if (filePath.endsWith('/app.js') || filePath.endsWith('/style.css')) {
      res.setHeader('Cache-Control', 'no-store');
    } else if (filePath.endsWith('.js') || filePath.endsWith('.css')) {
      res.setHeader('Cache-Control', 'public, max-age=31536000, immutable');
    }
  },
}));

// Initialize databases on startup
import { getDb, ensureIndexes, snapshotSet, snapshotWarmAll, getUserAccountsMongo } from './db/mongo.js';
import { startPoller as startCompliancePoller, runOnce as runCompliancePollOnce, getPollerStatus as getCompliancePollerStatus } from './compliance/poller.js';
import { startBakeryPoller, runToastDeltaOnce, runToastBackfillOnce, runR365SyncOnce, getBakeryPollerStatus } from './bakery/poller.js';
import { startWininPoller, runDepositIngestSweepOnce, getWininPollerStatus } from './winin/poller.js';
import { startReconcilePoller, getLatestReconcileResult, forceReconcileNow } from './winin/reconcile-poller.js';
import { startTokenRefresher, getTokenRefresherStatus, runTokenRefresherOnce } from './email/refresher.js';
import { listItems as listComplianceItems, getItem as getComplianceItem, listUpcomingDeadlines as listComplianceDeadlines, getLatestDigest as getLatestComplianceDigest, lastFetchPerSource as complianceLastFetches } from './compliance/store.js';
import { COMPLIANCE_SOURCES } from './compliance/sources.js';

Promise.all([
  initAllSchemas().catch(err => {
    console.error('[startup] Neo4j schema init failed (will retry on first query):', err.message);
  }),
  getDb().then(async () => {
    await ensureIndexes();
    // Pre-warm in-memory cache from persisted snapshots so the first user
    // after a cold start / Cloud Run restart gets cached responses.
    const snaps = await snapshotWarmAll();
    for (const s of snaps) {
      const remainingMs = s.ttlMs - (Date.now() - s.computedAt.getTime());
      if (remainingMs > 0) cachePrime(s.key, s.data, remainingMs);  // layer-1 only — value already in Mongo
    }
    if (snaps.length > 0) console.log(`[startup] Pre-warmed ${snaps.length} snapshot(s) from MongoDB`);
  }).catch(err => {
    console.error('[startup] MongoDB init failed:', err.message);
  }),
]).then(() => {
  // Pollers depend on schemas + indexes being in place.
  startCompliancePoller();
  startBakeryPoller();
  // Winin deposit-ingest poller — autonomously drives the LangGraph in
  // src/winin/deposit-ingest-graph.ts every WININ_POLL_INTERVAL_MS (default
  // 180s). The Sportsbook Finance dashboard is just a live view of the
  // resulting state; no operator button-clicks needed.
  startWininPoller();
  // Winin reconcile poller — every 10 min, compares IWCS-side posted
  // deposits to local pending+approved proposals and flips matches to
  // status='executed'. Closes the loop on the "$198K · 4,368 backlog"
  // pre-fix problem where the local ledger had no way to know Carlos
  // had been manually posting these deposits in IWCS.
  startReconcilePoller();
  startTokenRefresher();
});

// Dual-layer TTL cache lives in src/cache.ts (shared with agent tool executor).
import { cacheGet, cacheSet, cachePrime, cacheInvalidate } from './cache.js';

// Health check (public)
app.get('/api/health', (_req, res) => {
  res.json({
    status: 'ok',
    platform: 'cao-agent-platform',
    agents: ['bakery', 'bakery-sales', 'bakery-menu', 'bakery-labor', 'bakery-finance', 'bakery-reconciliation', 'email', 'sportsbook', 'sportsbook-finance', 'sportsbook-compliance', 'sportsbook-marketing', 'executive', 'property', 'property-finance', 'property-ops', 'property-leasing', 'fitness', 'fitness-finance', 'fitness-ops', 'fitness-marketing'],
    emailSystem: 'dynamic',
    agentLOBMap: Object.fromEntries(
      Object.entries(AGENT_LOB_MAP).map(([agent, client]) => [agent, 'lobs' in client ? client.lobs : ['GLOBAL']]),
    ),
  });
});

// ─── Winin deposit pipeline health ──────────────────────────────────────────
//
// Proves the surface is alive: graph compiles, audit collection reachable,
// driver resolution behaves per the WININ_LIVE contract. Returns a verdict
// the operator dashboard can show as a single status pill.
app.get('/api/winin/health', async (_req, res) => {
  try {
    const { wininDepositsCol } = await import('./winin/audit_store.js');
    const { resolveIwcsDriver, NotImplementedDriver } = await import('./winin/iwcs-driver.js');

    // 1. Audit collection reachable — count is a cheap read-only probe.
    const col = await wininDepositsCol();
    const auditRowCount = await col.countDocuments();

    // 2. Driver resolution. With WININ_LIVE unset, must return
    //    NotImplementedDriver (NOT throw, NOT return a half-baked
    //    implementation). With WININ_LIVE=true and no real driver
    //    wired, must throw — caught here.
    let driverMode: 'not-implemented' | 'live' | 'misconfigured';
    let driverError: string | null = null;
    try {
      const d = resolveIwcsDriver();
      driverMode = d instanceof NotImplementedDriver ? 'not-implemented' : 'live';
    } catch (err: any) {
      driverMode  = 'misconfigured';
      driverError = err?.message ?? String(err);
    }

    // 3. Sidecar handshake (live mode only). Calls GET /healthz on the
    //    Python sidecar so the operator console can distinguish
    //    "TS service thinks the driver is wired" from "TS service can
    //    actually reach the sidecar over the VPC connector." Failures
    //    are NOT propagated to the response status — they appear in
    //    `sidecarHealth.error` so the rest of the report is still useful.
    let sidecarHealth: { ok: boolean; sessionState?: string; executeEnabled?: boolean; operatorNickname?: string; error?: string } | null = null;
    if (driverMode === 'live') {
      try {
        const { healthz } = await import('./winin/iwcs-driver.js');
        const h = await healthz();
        sidecarHealth = {
          ok:                h.ok,
          sessionState:      h.sessionState,
          executeEnabled:    h.executeEnabled,
          operatorNickname:  h.operatorNickname,
        };
      } catch (err: any) {
        sidecarHealth = { ok: false, error: err?.message ?? String(err) };
      }
    }

    res.json({
      status: 'ok',
      auditCollection:    'winin_deposit_events',
      auditRowCount,
      driverMode,
      driverError,
      sidecarHealth,
      operatorMemoSet:    Boolean(process.env.WININ_OPERATOR_MEMO),
      wininLive:          process.env.WININ_LIVE === 'true',
      activationBlockers: [
        process.env.WININ_OPERATOR_MEMO  ? null : 'WININ_OPERATOR_MEMO env not set (Carlos must assign bot nickname)',
        driverMode === 'not-implemented' ? 'IWCS driver not yet implemented (Citrix sandbox + creds required)' : null,
        sidecarHealth && !sidecarHealth.ok ? `Sidecar unreachable: ${sidecarHealth.error ?? 'sidecar reported ok=false'}` : null,
        sidecarHealth && sidecarHealth.ok && !sidecarHealth.executeEnabled ? 'Sidecar reachable but WININ_EXECUTE_ENABLED=false (kill switch on)' : null,
      ].filter(Boolean),
    });
  } catch (err: any) {
    res.status(500).json({ status: 'error', error: err?.message ?? String(err) });
  }
});

// ─── Google Login ────────────────────────────────────────────────────────────

app.get('/auth/login', (_req, res) => {
  try {
    const url = getLoginUrl();
    res.redirect(url);
  } catch (err: any) {
    res.status(500).send(`
      <body style="font-family:sans-serif;background:#1e1e2e;color:white;padding:2rem">
        <h2>Login unavailable</h2>
        <p>${err.message}</p>
      </body>`);
  }
});

app.get('/auth/login/callback', async (req, res) => {
  const code = String(req.query.code || '');
  if (!code) { res.status(400).send('Missing authorization code'); return; }

  try {
    const user = await handleLoginCallback(code);
    req.session.user = user;
    res.redirect('/dashboard.html');

    // Background warmup — fire and forget all data ingestion on login
    Promise.all([
      // R365: level-0 backfill on first login, incremental otherwise
      getRecentR365Rows(1)
        .then(rows => { return rows.length > 0 ? runScrapeAndStore().then(() => {}) : runLevel0Sync().then(() => {}); })
        .catch(e => console.warn('[warmup] R365:', e.message)),

      // Toast: backfill last 7 days if Neo4j is empty OR if MenuItem nodes are missing
      // (MenuItem pipeline added post-initial-deploy — re-ingest is idempotent for orders)
      getLocationRanking(todayBusinessDate(), todayBusinessDate())
        .then(async rows => {
          if (rows.length === 0) return backfillHistory(7);
          const miCheck = await query<{ n: number }>('MATCH (m:MenuItem) RETURN count(m) AS n LIMIT 1', {}).catch(() => [{ n: 0 }]);
          const menuItemCount = Number(miCheck[0]?.n ?? 0);
          if (menuItemCount === 0) {
            console.log('[warmup] No MenuItem nodes — triggering 7-day backfill to populate menu data');
            return backfillHistory(7);
          }
          return ingestAllLocations(todayBusinessDate(), true).then(() => {});
        })
        .catch(e => console.warn('[warmup] Toast:', e.message)),
    ]).then(() => console.log('[warmup] Login background sync complete')).catch(() => {});
  } catch (err: any) {
    res.status(500).send(`
      <body style="font-family:Nunito,sans-serif;background:#1e1e2e;color:white;display:flex;align-items:center;justify-content:center;min-height:100vh;flex-direction:column;gap:1rem">
        <div style="background:rgba(255,255,255,0.06);border:1px solid rgba(255,255,255,0.1);border-radius:16px;padding:2rem 2.5rem;text-align:center;max-width:440px">
          <div style="font-size:2.5rem;margin-bottom:1rem">&#10060;</div>
          <h2 style="font-size:1.3rem;margin-bottom:0.5rem">Sign-in failed</h2>
          <p style="color:rgba(255,255,255,0.5);font-size:0.9rem">${err.message}</p>
          <a href="/" style="display:inline-block;margin-top:1.5rem;background:#dd3333;color:white;padding:8px 20px;border-radius:8px;text-decoration:none;font-weight:600">Try again</a>
        </div>
      </body>`);
  }
});

// ─── Microsoft / Outlook Login ────────────────────────────────────────────────

app.get('/auth/microsoft', (_req, res) => {
  try {
    const url = getMicrosoftLoginUrl();
    res.redirect(url);
  } catch (err: any) {
    res.status(500).send(`
      <body style="font-family:sans-serif;background:#1e1e2e;color:white;padding:2rem">
        <h2>Microsoft login unavailable</h2>
        <p>${err.message}</p>
      </body>`);
  }
});

app.get('/auth/microsoft/callback', async (req, res) => {
  const code = String(req.query.code || '');
  const error = String(req.query.error || '');

  if (error) {
    const desc = String(req.query.error_description || error);
    res.status(400).send(`
      <body style="font-family:Nunito,sans-serif;background:#1e1e2e;color:white;display:flex;align-items:center;justify-content:center;min-height:100vh;flex-direction:column;gap:1rem">
        <div style="background:rgba(255,255,255,0.06);border:1px solid rgba(255,255,255,0.1);border-radius:16px;padding:2rem 2.5rem;text-align:center;max-width:440px">
          <div style="font-size:2.5rem;margin-bottom:1rem">&#10060;</div>
          <h2>Microsoft sign-in cancelled</h2>
          <p style="color:rgba(255,255,255,0.5);font-size:0.9rem">${desc}</p>
          <a href="/" style="display:inline-block;margin-top:1.5rem;background:#0078d4;color:white;padding:8px 20px;border-radius:8px;text-decoration:none;font-weight:600">Try again</a>
        </div>
      </body>`);
    return;
  }

  if (!code) { res.status(400).send('Missing authorization code'); return; }

  try {
    const user = await handleMicrosoftLoginCallback(code);
    req.session.user = user;
    res.redirect('/dashboard.html');

    Promise.all([
      getRecentR365Rows(1)
        .then(rows => { return rows.length > 0 ? runScrapeAndStore().then(() => {}) : runLevel0Sync().then(() => {}); })
        .catch(e => console.warn('[warmup] R365:', e.message)),
      getLocationRanking(todayBusinessDate(), todayBusinessDate())
        .then(async rows => {
          if (rows.length === 0) return backfillHistory(7);
          const miCheck = await query<{ n: number }>('MATCH (m:MenuItem) RETURN count(m) AS n LIMIT 1', {}).catch(() => [{ n: 0 }]);
          const menuItemCount = Number(miCheck[0]?.n ?? 0);
          if (menuItemCount === 0) {
            console.log('[warmup] No MenuItem nodes — triggering 7-day backfill to populate menu data');
            return backfillHistory(7);
          }
          return ingestAllLocations(todayBusinessDate(), true).then(() => {});
        })
        .catch(e => console.warn('[warmup] Toast:', e.message)),
      // Pre-fetch Outlook inbox so it's ready when they land on dashboard
      getInbox(user.userId, user.name, { force: true })
        .catch(e => console.warn('[warmup] Outlook inbox:', e.message)),
    ]).then(() => console.log('[warmup] Microsoft login background sync complete')).catch(() => {});
  } catch (err: any) {
    res.status(500).send(`
      <body style="font-family:Nunito,sans-serif;background:#1e1e2e;color:white;display:flex;align-items:center;justify-content:center;min-height:100vh;flex-direction:column;gap:1rem">
        <div style="background:rgba(255,255,255,0.06);border:1px solid rgba(255,255,255,0.1);border-radius:16px;padding:2rem 2.5rem;text-align:center;max-width:440px">
          <div style="font-size:2.5rem;margin-bottom:1rem">&#10060;</div>
          <h2 style="font-size:1.3rem;margin-bottom:0.5rem">Sign-in failed</h2>
          <p style="color:rgba(255,255,255,0.5);font-size:0.9rem">${err.message}</p>
          <a href="/" style="display:inline-block;margin-top:1.5rem;background:#0078d4;color:white;padding:8px 20px;border-radius:8px;text-decoration:none;font-weight:600">Try again</a>
        </div>
      </body>`);
  }
});

app.get('/auth/logout', (req, res) => {
  req.session.destroy(() => { res.redirect('/'); });
});

app.get('/api/me', (req, res) => {
  if (req.session.user) {
    res.json({ authenticated: true, user: req.session.user });
  } else {
    res.status(401).json({ authenticated: false });
  }
});

// ─── Auth guard ──────────────────────────────────────────────────────────────

function requireAuth(req: express.Request, res: express.Response, next: express.NextFunction) {
  if (req.session.user) return next();
  // Always return 401 JSON for API routes (req.originalUrl has the full path)
  if (req.originalUrl.startsWith('/api/')) {
    res.status(401).json({ detail: 'Not authenticated. Sign in at /' });
    return;
  }
  res.redirect('/');
}

app.use('/api/chat', requireAuth);
app.use('/api/email', requireAuth);
app.use('/api/ops', requireAuth);
app.use('/api/team', requireAuth);

app.get('/dashboard.html', (req, res, next) => {
  if (!req.session.user) { res.redirect('/'); return; }
  next();
});

// ─── Conversation history for tool-use loop ──────────────────────────────────
//
// Replaces the previous in-memory map. Conversation turns now live in Neo4j
// as :ConversationTurn nodes hung off a :Conversation root, so history
// survives container restarts and is shared across Cloud Run instances.
// Server-side responsibility: write the *clean* user turn (no orientation-
// context noise) before invoking the loop. The loop writes the assistant
// turn — with its thinking + tool trail — itself.
import {
  ensureConversation,
  appendTurn as appendConversationTurn,
  loadSlidingWindow,
  loadLatestConversation,
  loadFullConversation,
  listConversations,
  getConversationOwner,
} from './conversations/store.js';

/** Build the LLM-history seed from a Neo4j-stored conversation. */
async function loadHistoryWindow(conversationId: string): Promise<Array<{ role: string; content: string }>> {
  const turns = await loadSlidingWindow(conversationId, 20);
  // For the LLM we only need role + text; thinking and tool-call trails
  // are render-only metadata for the UI.
  return turns.map(t => ({ role: t.role, content: t.text }));
}

/**
 * Build the per-agent orientation context that's prepended to every user
 * message. Tells the LLM today's date, what data is available, and what
 * tool-call shape to lead with. Shared between /api/chat and
 * /api/chat/stream so both paths produce identical agent behaviour.
 */
function buildOrientationContext(agent: string): string {
  const today    = todayBusinessDate();
  const d1       = dateToBusinessDate(new Date(Date.now() - 1  * 24 * 60 * 60 * 1000));
  const d7       = dateToBusinessDate(new Date(Date.now() - 7  * 24 * 60 * 60 * 1000));
  const d28      = dateToBusinessDate(new Date(Date.now() - 28 * 24 * 60 * 60 * 1000));
  const todayIso = toastDateToIso(today);
  const d7iso    = toastDateToIso(d7);
  const dataAvailability =
    `R365 data spans May 2020 to today (26,000+ daily records across all 15 locations — labor, net sales, paidout, over/short). ` +
    `Toast POS data in Neo4j covers approximately 1 year of history (up to 365 days back). ` +
    `get_r365_window and get_reconciliation accept any YYYY-MM-DD date range with no cap. ` +
    `get_location_ranking, get_revenue_trend, and get_top_items accept any YYYYMMDD range within Toast history. ` +
    `Always use explicit date ranges in tool calls — never assume a short window is the limit.`;

  switch (agent) {
    case 'bakery-sales':
      return `Today: ${today} (YYYYMMDD). Last 7 days for reference: ${d7}–${today}. ${dataAvailability} ` +
        `Start by calling get_location_ranking (last 7 days) and get_revenue_trend in parallel. ` +
        `Lead with total chain revenue, then location ranking. Flag any location > 15% below peers or prior period. ` +
        `Include a location ranking bar chart and a revenue trend line chart.`;
    case 'bakery-menu':
      return `Today: ${today} (YYYYMMDD). Yesterday: ${d1}. Last 7 days: ${d7}–${today}. Last 28 days: ${d28}–${today}. ${dataAvailability} ` +
        `Your FIRST message must be a full menu analytics briefing covering three periods in parallel. ` +
        `Call get_top_items THREE times simultaneously: (1) today: startDate=${today} endDate=${today} limit=15, ` +
        `(2) this week: startDate=${d7} endDate=${today} limit=15, ` +
        `(3) this month: startDate=${d28} endDate=${today} limit=20. ` +
        `Structure your response as: ` +
        `**Today** — top items sold, any standout or missing items. ` +
        `**This Week** — top 10 table (item / qty / revenue / mix%). Include a bar chart of top 10 items by revenue. ` +
        `**This Month** — full top 20, category mix doughnut chart, concentration risk (what % of revenue comes from top 5). ` +
        `**Key Insights** — 2-3 bullets on what the data reveals (bestsellers, slow movers, daypart patterns, category imbalance). ` +
        `**One Suggestion** — one specific, actionable menu recommendation based on the data (e.g. push an underperforming item, retire a slow mover, add a high-margin variant). ` +
        `Use only data from the tool calls — no invented numbers.`;
    case 'bakery-labor':
      return `Today: ${todayIso} (YYYY-MM-DD). Last 7 days for R365: ${d7iso}–${todayIso}. ${dataAvailability} ` +
        `Start by calling get_r365_window with startDate="${d7iso}" endDate="${todayIso}". ` +
        `Lead with labor % ranked by location. Flag any > 35% as WARNING, > 40% as CRITICAL. ` +
        `Include a bar chart of labor % by location with a reference line at 35%.`;
    case 'bakery-finance':
      return `Today: ${todayIso} (YYYY-MM-DD for R365 tools; Toast tools use YYYYMMDD e.g. ${today}). ` +
        `Last 7 days — R365: ${d7iso}–${todayIso} | Toast: ${d7}–${today}. ${dataAvailability} ` +
        `Start by calling get_r365_window (startDate="${d7iso}" endDate="${todayIso}") and get_reconciliation in parallel. ` +
        `Lead with reconciliation match rate and any cash anomalies. Generate charts where helpful.`;
    case 'bakery-uber':
      return `Today: ${todayIso}. Uber pays out every Tuesday for the prior Mon→Sun. ` +
        `${dataAvailability} ` +
        `On the user's FIRST message of a conversation, call get_uber_ledger (no filters — returns the board view) AND get_uber_location_mapping in parallel. ` +
        `Lead with the headline from the ledger.interpretation field: how many rows in each state, what needs operator review, what's ready to run. ` +
        `If anything is in 'escalated' or 'failed' state, name the rows and their lastReasonCode verbatim. Apply the reasonCode interpretation table from your system prompt. ` +
        `If the user asks WHY a specific run failed (not just IF), drill into search_uber_reconciliations for the events history at that (location, payPeriodStart). ` +
        `If the user asks about /Diff drift or category mapping, call get_uber_diff_distribution (default 90-day window) and render a bar chart of per-location mean residual. ` +
        `You never trigger reconciliations directly — point the user to the Uber Reconciliation Ledger page (/uber-reconciliation.html) which has the one-click Run All Ready button. The operator's button is the source of truth for triggering work; you are the source of truth for explaining what happened.`;
    case 'bakery':
      return `Today: ${todayIso} (YYYY-MM-DD for R365; Toast uses YYYYMMDD e.g. ${today}). ` +
        `Last 7 days — R365: ${d7iso}–${todayIso} | Toast: ${d7}–${today}. Last 28 days Toast: ${d28}–${today}. ${dataAvailability} ` +
        `You are the Bakery LOB master. Pull from all departments in parallel: call get_location_ranking (${d7}–${today}), ` +
        `get_r365_window (startDate="${d7iso}" endDate="${todayIso}"), ` +
        `get_reconciliation (days=7), and search_emails for any urgent operational issues simultaneously. ` +
        `Lead with the single most critical finding, then synthesize across Finance + Operations + Email. ` +
        `Always include 2–3 charts.`;
    case 'executive':
      return `Today: ${todayIso} (YYYY-MM-DD for R365; Toast uses YYYYMMDD e.g. ${today}). ` +
        `Last 28 days — R365: use ISO dates | Toast: ${d28}–${today}. ${dataAvailability} ` +
        `You are the Executive Operations agent — cross-LOB, strategic view. ` +
        `Pull the broadest data available: use get_r365_window (startDate/endDate as YYYY-MM-DD) for full chain overview, ` +
        `get_location_ranking for ranking, search_emails for any cross-LOB issues. Synthesize at the ownership level.`;
    case 'sportsbook-finance':
      return `Today: ${todayIso}. You own the Winin deposit reconciliation ledger. ` +
        `On the user's FIRST message of a conversation, call summarize_winin_deposits_today (no arguments) and list_winin_deposits (status="pending", limit=20) in parallel. ` +
        `Lead with the ledger headline: X pending, Y approved today, Z executed, total $ matched vs mismatched, any HIGH-VALUE pending (> $500), any name mismatches needing attention. ` +
        `If the user asks about a specific customer, call list_winin_deposits with phone=<digits>. ` +
        `If they ask about a specific proposal ID (format "winin-<emailId>"), call get_winin_deposit. ` +
        `Never claim you approved or executed a deposit — those actions require a button click in the ledger UI. ` +
        `Apply the anomaly thresholds in your system prompt (mismatch rate > 10%, deposits > $500, etc.) and call them out explicitly.`;
    case 'sportsbook':
      return `Today: ${todayIso}. Sportsbook LOB master. For any deposit / cashier / reconciliation question, delegate to the Sportsbook Finance agent's tools: ` +
        `summarize_winin_deposits_today and list_winin_deposits are available. Other Sportsbook data sources (compliance, marketing) are Phase 2.`;
    default:
      return `Today: ${todayIso}. ${dataAvailability}`;
  }
}

// ─── Chat endpoint ───────────────────────────────────────────────────────────

app.post('/api/chat', async (req, res) => {
  try {
    const { message, agent, conversation_id } = req.body as ChatRequest;
    if (!message || !agent) {
      res.status(400).json({ detail: 'message and agent are required' });
      return;
    }

    const user = req.session.user!;
    const agentConfig = ALL_AGENTS[agent];
    const agentTools  = AGENT_TOOLS[agent] || [];

    // ── Agents with real tools: use Anthropic tool-use loop ──────────────────
    if (agentConfig && agentTools.length > 0) {
      const convId = conversation_id || crypto.randomUUID();

      // Parallelise the Neo4j setup. ensureConversation must finish before
      // appendConversationTurn (the latter MATCHes the root), so we sequence
      // the create then race the history load against the user-turn write.
      let history: Array<{ role: string; content: string }> = [];
      try {
        await ensureConversation(convId, user.userId, agent);
        const [hist] = await Promise.all([
          loadHistoryWindow(convId),
          appendConversationTurn({
            conversationId: convId,
            userId:         user.userId,
            agent,
            role:           'user',
            text:           message,
          }).catch(err => console.warn(`[chat] persist user turn failed: ${err.message}`)),
        ]);
        history = hist;
      } catch (err: any) {
        // Same fallback as the streaming path — if Neo4j is sluggish, run
        // the chat without conversation persistence rather than fail.
        console.warn(`[chat] conversation setup failed (continuing without persistence): ${err.message}`);
      }

      // Inject a brief orientation context so the LLM knows today's date & data availability
      const enriched = `${buildOrientationContext(agent)}\n\nUser: ${message}`;

      try {
        // The loop persists the assistant turn (with thinking + tool trail
        // and CITES_* edges) itself when given a conversationId.
        const response = await runAgentWithTools(
          agentConfig,
          enriched,
          history,
          user.userId,
          user.name,
          convId,
        );
        res.json({ response, conversation_id: convId, agent });
      } catch (err: any) {
        console.error(`[chat:tools] ${agent} error:`, err.message);
        res.status(500).json({ detail: err.message });
      }
      return;
    }

    // ── Agents without tools: fall back to orchestrator ──────────────────────
    const result = await handleChat({
      message,
      agent,
      conversation_id: conversation_id || null,
      user: user.name,
    });
    res.json(result);

  } catch (err: any) {
    console.error('[/api/chat] Error:', err.message);
    res.status(500).json({ detail: err.message });
  }
});

// ─── Streaming chat endpoint (SSE) ──────────────────────────────────────────
//
// Same agent + tools as /api/chat, but emits text deltas, tool_start, and
// tool_end events as the LLM produces them. The browser progressively
// renders text as it arrives instead of waiting for the full multi-turn
// answer. Same conversation history map, same orientation context, same
// integrity rules — only the delivery mechanism changes.

app.post('/api/chat/stream', async (req, res) => {
  const { message, agent, conversation_id } = req.body as ChatRequest;
  if (!message || !agent) {
    res.status(400).json({ detail: 'message and agent are required' });
    return;
  }

  const user        = req.session.user!;
  const agentConfig = ALL_AGENTS[agent];
  const agentTools  = AGENT_TOOLS[agent] || [];

  // Stream is only meaningful for the tool-use path. Pure-chat agents (no
  // tools) don't have a multi-step loop to stream — fall back to /api/chat.
  if (!agentConfig || agentTools.length === 0) {
    res.status(400).json({ detail: `agent ${agent} does not support streaming — use /api/chat` });
    return;
  }

  res.setHeader('Content-Type',     'text/event-stream');
  res.setHeader('Cache-Control',    'no-cache');
  res.setHeader('Connection',       'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders();

  const send = (event: object) => {
    res.write(`data: ${JSON.stringify(event)}\n\n`);
    (res as any).flush?.();
  };

  const convId = conversation_id || crypto.randomUUID();

  // Open the SSE channel IMMEDIATELY so the browser can render a bubble
  // before any Neo4j round-trip lands. Under ingest load (toast poller
  // holding Forseti locks) the conversation writes below can stretch to
  // multiple seconds — the user must not stare at blinking typing dots
  // while that runs. The `model` hint lets the bubble paint a status
  // pill right away; the loop will refine it on its own turn_start.
  send({ type: 'meta', conversation_id: convId, agent, model: agentConfig.model });

  // Run the three Neo4j calls in parallel — ensure the conversation root
  // exists, load the sliding window, and persist the clean user turn —
  // instead of three serial awaits. ensureConversation must finish before
  // appendConversationTurn (the latter MATCHes the root), so we sequence
  // those two and race the history load alongside.
  let history: Array<{ role: string; content: string }> = [];
  try {
    await ensureConversation(convId, user.userId, agent);
    const [hist] = await Promise.all([
      loadHistoryWindow(convId),
      appendConversationTurn({
        conversationId: convId,
        userId:         user.userId,
        agent,
        role:           'user',
        text:           message,
      }).catch(err => console.warn(`[chat:stream] persist user turn failed: ${err.message}`)),
    ]);
    history = hist;
  } catch (err: any) {
    // Don't block the chat on Neo4j hiccups — fall back to an empty history
    // window. The conversation just won't be persisted this turn; chat
    // works fine without history continuity for a single round.
    console.warn(`[chat:stream] conversation setup failed (continuing without persistence): ${err.message}`);
  }

  const enriched = `${buildOrientationContext(agent)}\n\nUser: ${message}`;

  try {
    // The loop persists the assistant turn (with thinking + tool trail
    // and CITES_* edges) itself when given a conversationId.
    await runAgentWithToolsStream(
      agentConfig,
      enriched,
      history,
      user.userId,
      (event: StreamEvent) => send(event),
      user.name,
      convId,
    );

    send({ type: 'done' });
  } catch (err: any) {
    console.error(`[/api/chat/stream] ${agent} error:`, err.message);
    send({ type: 'error', message: err.message });
  } finally {
    res.end();
  }
});

// ─── Conversation history (restore on agent switch) ─────────────────────────
//
// Three endpoints, all user-scoped:
//   GET /api/conversations/:agent/latest      — most recent thread for that agent
//   GET /api/conversations/:agent/list        — recent conversations (history pane)
//   GET /api/conversations/by-id/:convId      — full thread by id
//
// All return turns oldest-first with full metadata (role, text, thinking,
// toolCalls) so the frontend can rebuild the same UI it would render live.

// Express's default ETag/Last-Modified handling makes Express re-serve a
// 304 Not Modified when the client revisits with `If-None-Match` and the
// computed ETag matches. For a chat-history API that mutates with every
// turn, that's exactly wrong — the browser keeps reading its stale empty
// cache and never sees new turns. Force fresh reads on every call.
function noCache(res: import('express').Response): void {
  res.setHeader('Cache-Control', 'no-store, max-age=0, must-revalidate');
  res.setHeader('Pragma',        'no-cache');
  res.setHeader('Expires',       '0');
}

app.get('/api/conversations/:agent/latest', async (req, res) => {
  try {
    noCache(res);
    const user  = req.session.user!;
    const agent = req.params.agent;
    const result = await loadLatestConversation(user.userId, agent);
    if (!result) {
      res.json({ conversation: null, turns: [] });
      return;
    }
    res.json({ conversation: result.header, turns: result.turns });
  } catch (err: any) {
    console.error('[/api/conversations/:agent/latest]', err.message);
    res.status(500).json({ detail: err.message });
  }
});

app.get('/api/conversations/:agent/list', async (req, res) => {
  try {
    noCache(res);
    const user  = req.session.user!;
    const agent = req.params.agent;
    const limit = Math.min(50, Math.max(1, Number(req.query.limit) || 20));
    const conversations = await listConversations(user.userId, agent, limit);
    res.json({ conversations });
  } catch (err: any) {
    console.error('[/api/conversations/:agent/list]', err.message);
    res.status(500).json({ detail: err.message });
  }
});

app.get('/api/conversations/by-id/:convId', async (req, res) => {
  try {
    noCache(res);
    const user   = req.session.user!;
    const convId = req.params.convId;

    // Ownership check — never leak another user's conversation, even with a
    // valid session. Treat unknown convId the same as not-yours (404).
    const owner = await getConversationOwner(convId);
    if (!owner || owner !== user.userId) {
      res.status(404).json({ detail: 'conversation not found' });
      return;
    }

    const turns = await loadFullConversation(convId);
    res.json({ conversationId: convId, turns });
  } catch (err: any) {
    console.error('[/api/conversations/by-id]', err.message);
    res.status(500).json({ detail: err.message });
  }
});

// ─── Operations data endpoint ────────────────────────────────────────────────

app.get('/api/ops/stats', async (req, res) => {
  try {
    const user = req.session.user!;
    const inbox = await getInbox(user.userId, user.name);

    // Build stats from triaged emails
    const allEmails = [
      ...inbox.urgent,
      ...inbox.high,
      ...inbox.normal,
      ...inbox.low,
      ...inbox.junk,
    ];

    // Priority breakdown
    const priorityBreakdown = {
      urgent: inbox.urgent.length,
      high: inbox.high.length,
      normal: inbox.normal.length,
      low: inbox.low.length,
      junk: inbox.junk.length,
    };

    // Category breakdown
    const categoryMap: Record<string, number> = {};
    for (const e of allEmails) {
      categoryMap[e.category] = (categoryMap[e.category] || 0) + 1;
    }

    // By account
    const accountBreakdown: Record<string, number> = {};
    for (const e of allEmails) {
      accountBreakdown[e.accountLabel] = (accountBreakdown[e.accountLabel] || 0) + 1;
    }

    // By business line
    const businessLineMap: Record<string, number> = {};
    for (const e of allEmails) {
      businessLineMap[e.businessLine] = (businessLineMap[e.businessLine] || 0) + 1;
    }

    // Emails by hour (for activity timeline)
    const hourMap: Record<number, number> = {};
    for (const e of allEmails) {
      const hour = new Date(e.receivedAt).getHours();
      hourMap[hour] = (hourMap[hour] || 0) + 1;
    }

    // Action required count
    const actionRequired = allEmails.filter(e =>
      e.actionNeeded && e.actionNeeded !== 'None' && e.actionNeeded !== 'none',
    ).length;

    res.json({
      totalEmails: allEmails.length,
      totalUnread: inbox.totalUnread,
      actionRequired,
      priorityBreakdown,
      categoryBreakdown: categoryMap,
      accountBreakdown,
      businessLineBreakdown: businessLineMap,
      activityByHour: hourMap,
      fetchedAt: inbox.fetchedAt,
    });
  } catch (err: any) {
    console.error('[/api/ops/stats] Error:', err.message);
    res.status(500).json({ detail: err.message });
  }
});

app.use('/api/bakery', requireAuth);

// Bakery period drill-down: today | week | month
// Returns top items (per-item sales), location ranking, trend, and summary for the period
app.get('/api/bakery/drill', async (req, res) => {
  const period = String(req.query.period || 'today');
  const cacheKey = `bakery:drill:${period}`;
  const cached = cacheGet(cacheKey);
  if (cached) { res.json(cached); return; }

  try {
    const todayNum  = todayBusinessDate();
    const todayDate = new Date();
    const todayIso  = toastDateToIso(todayNum);
    let startNum: number;
    let startIso: string;

    if (period === 'week') {
      const dow = todayDate.getDay();
      const d   = new Date(todayDate);
      d.setDate(d.getDate() - (dow === 0 ? 6 : dow - 1));
      startNum = dateToBusinessDate(d);
      startIso = toastDateToIso(startNum);
    } else if (period === 'month') {
      const d = new Date(todayDate.getFullYear(), todayDate.getMonth(), 1);
      startNum = dateToBusinessDate(d);
      startIso = toastDateToIso(startNum);
    } else {
      startNum = todayNum;
      startIso = todayIso;
    }

    let [ranking, topItems, trend, r365Rows] = await Promise.all([
      getLocationRanking(startNum, todayNum).catch(() => []),
      getTopItems(startNum, todayNum, 25).catch(() => []),
      period !== 'today' ? getRevenueTrend(startNum, todayNum).catch(() => []) : Promise.resolve([]),
      getR365RowsInRange(startIso, todayIso).catch(() => []),
    ]);

    // ── Today-period live fallback when Neo4j is empty for today ──────────────
    let drillTodayIsLive = false;
    if (period === 'today' && (ranking as any[]).length === 0) {
      const { fetchOrders, RESTAURANTS } = await import('./toast/client.js');
      const liveRows: any[] = [];
      await Promise.all(
        Object.entries(RESTAURANTS).map(async ([name, guid]) => {
          try {
            const orders = await fetchOrders(guid, String(todayNum));
            let rev = 0, tips = 0, count = 0;
            for (const o of orders) {
              if (o.voided || o.deleted) continue;
              count++;
              for (const c of o.checks) {
                const ct = (c.payments || []).reduce((s: number, p: any) => s + (p.tipAmount || 0), 0);
                rev  += (c.totalAmount || 0) - (c.taxAmount || 0) - ct;
                tips += ct;
              }
            }
            if (count > 0) liveRows.push({
              location:     name,
              totalRevenue: Math.round(rev    * 100) / 100,
              totalOrders:  count,
              avgCheck:     Math.round(rev / count * 100) / 100,
              totalTips:    Math.round(tips   * 100) / 100,
            });
          } catch { /* skip */ }
        })
      );
      ranking = liveRows;
      drillTodayIsLive = true;
      ingestAllLocations(todayNum, true).catch(() => {});
    }

    // Aggregate R365 per location for labor enrichment
    const r365ByLoc: Record<string, { laborCost: number; netSales: number; guestCount: number }> = {};
    let totalLaborCost = 0, totalNetSales = 0;
    for (const r of r365Rows) {
      if (!r365ByLoc[r.location]) r365ByLoc[r.location] = { laborCost: 0, netSales: 0, guestCount: 0 };
      r365ByLoc[r.location].laborCost  += r.laborCost  || 0;
      r365ByLoc[r.location].netSales   += r.netSales   || 0;
      r365ByLoc[r.location].guestCount += r.guestCount || 0;
      totalLaborCost += r.laborCost || 0;
      totalNetSales  += r.netSales  || 0;
    }

    const enrichedRanking = ranking.map((r: any) => {
      const agg = r365ByLoc[r.location];
      return {
        location:     r.location,
        totalRevenue: r.totalRevenue != null ? Number(r.totalRevenue) : null,
        totalOrders:  r.totalOrders  != null ? Number(r.totalOrders)  : null,
        avgCheck:     r.avgCheck     != null ? Number(r.avgCheck)     : null,
        laborPct:     agg && agg.netSales > 0
          ? Math.round((agg.laborCost / agg.netSales) * 10000) / 100 : null,
        guestCount: agg?.guestCount ?? null,
      };
    });

    const totalRevenue = enrichedRanking.reduce((s, r) => s + Number(r.totalRevenue || 0), 0);
    const totalOrders  = enrichedRanking.reduce((s, r) => s + Number(r.totalOrders  || 0), 0);

    const payload = {
      period,
      dateRange: { from: startNum, to: todayNum },
      summary: {
        totalRevenue: Math.round(totalRevenue * 100) / 100,
        totalOrders:  totalOrders || null,
        avgCheck:     totalOrders > 0 ? Math.round(totalRevenue / totalOrders * 100) / 100 : null,
        laborPct:     totalNetSales > 0
          ? Math.round((totalLaborCost / totalNetSales) * 10000) / 100 : null,
      },
      ranking: enrichedRanking,
      topItems: topItems.map((i: any) => ({
        item:         i.item,
        category:     i.category,
        totalQty:     Number(i.totalQty),
        totalRevenue: Number(i.totalRevenue),
      })),
      trend,
      fetchedAt: new Date().toISOString(),
    };

    const drillTtl = drillTodayIsLive ? 30_000 : 60_000;
    if (!drillTodayIsLive) {
      cacheSet(cacheKey, payload, drillTtl);
    } else {
      // Layer-1 only — "live" drill shouldn't persist to Mongo snapshot store.
      cachePrime(cacheKey, payload, drillTtl);
    }
    res.json(payload);
  } catch (err: any) {
    console.error('[/api/bakery/drill] Error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Combined ops dashboard: email + Toast 7-day snapshot + R365 labor
app.get('/api/ops/dashboard', async (req, res) => {
  const cached = cacheGet('ops:dashboard');
  if (cached) { res.json(cached); return; }

  const tStart = Date.now();
  try {
    const user = req.session.user!;
    const today = todayBusinessDate();
    const yesterday = dateToBusinessDate(new Date(Date.now() - 1 * 24 * 60 * 60 * 1000));
    const d7 = dateToBusinessDate(new Date(Date.now() - 7 * 24 * 60 * 60 * 1000));

    const d7Iso = toastDateToIso(d7);
    const todayIso = toastDateToIso(today);
    const [inbox, ranking7, trend7, r365Rows, topItems7, sourceSplit, diningOpt] = await Promise.all([
      getInbox(user.userId, user.name).catch(() => null),
      getLocationRanking(d7, today).catch(() => []),
      getRevenueTrend(d7, today).catch(() => []),
      getR365RowsInRange(d7Iso, todayIso).catch(() => []),
      getTopItems(d7, today, 8).catch(() => []),
      getOrderSourceBreakdown(d7, today).catch(() => []),
      getDiningOptionBreakdown(d7, today).catch(() => []),
    ]);

    // Email stats
    const emailStats = inbox ? (() => {
      const all = [...inbox.urgent, ...inbox.high, ...inbox.normal, ...inbox.low, ...inbox.junk];
      const actionItems = all.filter(e => e.actionNeeded && e.actionNeeded !== 'None' && e.actionNeeded !== 'none');
      return {
        total: all.length,
        urgent: inbox.urgent.length,
        actionRequired: actionItems.length,
        actionItems: actionItems.slice(0, 5).map(e => ({
          subject: e.subject || '',
          category: e.category || '',
          priority: e.priority || 'normal',
          from: e.fromName || e.from || '',
        })),
        priorityBreakdown: { urgent: inbox.urgent.length, high: inbox.high.length, normal: inbox.normal.length, low: inbox.low.length },
        categoryBreakdown: all.reduce((m: Record<string, number>, e) => { m[e.category] = (m[e.category] || 0) + 1; return m; }, {}),
      };
    })() : null;

    // Toast revenue totals (convert BigInt → number)
    const toRevenue = (v: any) => v != null ? Number(v) : null;
    const enrichedRanking = ranking7.map((r: any) => ({
      location:     r.location,
      totalRevenue: toRevenue(r.totalRevenue),
      totalOrders:  toRevenue(r.totalOrders),
      avgCheck:     toRevenue(r.avgCheck),
    }));

    const trendPoints = trend7.map((t: any) => ({
      date:    t.date,
      revenue: toRevenue(t.revenue),
      orders:  toRevenue(t.orders),
    }));

    // Today's revenue is read from Neo4j only. The bakery poller
    // (src/bakery/poller.ts) ingests Toast every 15 min — until the next
    // tick, "Today Revenue" surfaces null and the tile shows "—". We never
    // hit Toast API synchronously in the request path; that path was
    // measured at 60–90s for 15 stores × paginated /ordersBulk and was
    // breaking the AJAX-tile UX (slow first paint, repeated cache misses
    // because the live-API path could only cache for 30s).
    const todayRevenue: number | null = trendPoints.find((t: any) => t.date === today)?.revenue ?? null;
    const opsTodayIsLive = false;
    const yesterdayRevenue = trendPoints.find((t: any) => t.date === yesterday)?.revenue ?? null;

    // If today came from live API and isn't already in the trend, inject it so
    // the 7-day chart shows today's bar rather than ending at yesterday.
    if (opsTodayIsLive && todayRevenue !== null) {
      const alreadyInTrend = trendPoints.some((t: any) => t.date === today);
      if (!alreadyInTrend) {
        trendPoints.push({ date: today, revenue: todayRevenue, orders: null });
        trendPoints.sort((a: any, b: any) => a.date - b.date);
      }
    }

    // R365 labor by location
    const windowStart = toastDateToIso(d7);
    const windowEnd   = toastDateToIso(today);
    const r365ByLocation: Record<string, { laborCost: number; netSales: number; guestCount: number }> = {};
    for (const row of r365Rows) {
      if (row.date < windowStart || row.date > windowEnd) continue;
      if (!r365ByLocation[row.location]) r365ByLocation[row.location] = { laborCost: 0, netSales: 0, guestCount: 0 };
      r365ByLocation[row.location].laborCost  += row.laborCost  || 0;
      r365ByLocation[row.location].netSales   += row.netSales   || 0;
      r365ByLocation[row.location].guestCount += row.guestCount || 0;
    }
    const laborByLocation = Object.entries(r365ByLocation).map(([location, d]) => ({
      location,
      laborPct: d.netSales > 0 ? Math.round((d.laborCost / d.netSales) * 10000) / 100 : null,
      netSales: Math.round(d.netSales * 100) / 100,
      guestCount: d.guestCount,
    })).sort((a, b) => (b.laborPct ?? 0) - (a.laborPct ?? 0));

    // Order source + dining option (convert BigInt counts)
    const toN = (v: any) => v != null ? Number(v) : 0;
    const sourceBreakdown = (sourceSplit as any[]).map(r => ({
      source:  r.source  || 'Unknown',
      orders:  toN(r.orders),
      revenue: toN(r.revenue),
    }));
    const diningBreakdown = (diningOpt as any[]).map(r => ({
      diningOption: r.diningOption || 'Unknown',
      orders:  toN(r.orders),
      revenue: toN(r.revenue),
    }));
    const topItemsList = (topItems7 as any[]).map(r => ({
      item:     r.item,
      category: r.category || '',
      totalQty: toN(r.totalQty),
      totalRevenue: toN(r.totalRevenue),
    }));

    const result = {
      email: emailStats,
      toast: {
        ranking: enrichedRanking,
        trend: trendPoints,
        todayRevenue,
        todayIsLive: opsTodayIsLive,
        yesterdayRevenue,
        totalRevenue7d: enrichedRanking.reduce((s: number, r: any) => s + (r.totalRevenue || 0), 0),
        sourceBreakdown,
        diningBreakdown,
        topItems: topItemsList,
      },
      r365: {
        available: laborByLocation.length > 0,
        laborByLocation,
      },
      fetchedAt: new Date().toISOString(),
    };

    // 30s cache — balances DB load (one ranking aggregation per 30s) against
    // the AJAX tile feeling live (numbers update within ~45s of new orders
    // landing in the per-bakery collections via the 3-min Toast delta poller).
    // Was 5 min; that made tiles look static for up to 5 min between updates.
    cacheSet('ops:dashboard', result, 30 * 1000);
    const took = Date.now() - tStart;
    if (took > 2000) console.warn(`[/api/ops/dashboard] slow build: ${took}ms`);
    res.json(result);
  } catch (err: any) {
    console.error('[/api/ops/dashboard] Error:', err.message);
    res.status(500).json({ detail: err.message });
  }
});


// Toast ↔ R365 reconciliation — matches daily revenue per location per day
app.get('/api/ops/reconciliation', async (req, res) => {
  const days = Math.min(Number(req.query.days) || 7, 30);
  const cacheKey = `ops:recon:${days}`;
  const cached = cacheGet(cacheKey);
  if (cached) { res.json(cached); return; }

  try {
    const result = await runReconciliation(days);
    cacheSet(cacheKey, result, 2 * 60 * 1000); // 2-min cache
    res.json(result);
  } catch (err: any) {
    console.error('[/api/ops/reconciliation] Error:', err.message);
    res.status(500).json({ detail: err.message });
  }
});

// ─── DSS Reconciliation Workflow ─────────────────────────────────────────────

app.use('/api/reconciliation', requireAuth);

// SSE stream — runs the full DSS workflow and streams events in real time.
//
// Heartbeat (`: keep-alive\n\n` every 15 s) is critical: Cloud Run's
// load balancer drops idle TCP connections after ~60 s, and the vision
// agent can be silent for minutes during a slow Anthropic call or a
// Playwright wait. Without a heartbeat, a healthy in-progress run looks
// indistinguishable from a hung one on the client side. The line starts
// with `:` so it's a comment per the SSE spec — never delivered to
// `onmessage`, never confused with a real event.
app.get('/api/reconciliation/workflow/stream', async (req, res) => {
  const date = String(req.query.date || '');

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no'); // disable nginx buffering on Cloud Run
  res.flushHeaders();

  const send = (event: object) => {
    res.write(`data: ${JSON.stringify(event)}\n\n`);
    (res as any).flush?.(); // flush if available (compression middleware)
  };

  const heartbeat = setInterval(() => {
    // Best-effort: if the client has already disconnected, the write will
    // throw EPIPE — swallow it; the finally{} will clear this interval.
    try {
      res.write(': keep-alive\n\n');
      (res as any).flush?.();
    } catch { /* client gone */ }
  }, 15_000);

  // If the client closes the SSE connection (browser tab closed, navigation
  // away), Node fires `close` on the response — clear the interval so we
  // don't leak a timer per abandoned request.
  res.on('close', () => clearInterval(heartbeat));

  try {
    for await (const event of runDSSWorkflow(date || undefined)) {
      send(event);
    }
  } catch (err: any) {
    send({ type: 'error', message: err.message });
  } finally {
    clearInterval(heartbeat);
    res.end();
  }
});

// Approve & reconcile — thin wrapper around the LangGraph commit path.
//
// The graph (src/reconciliation/dss-commit-graph.ts) is the single source
// of truth for what "approvable" means and what happens at each step.
// This endpoint just sets up the Playwright session and dispatches each
// location to runDSSCommitGraph. Every gate decision, every state
// transition, every reason code comes from the graph — there is no
// parallel JS-side logic.
//
// Per-location flow inside the graph:
//   runGate (isApprovable)          — net match, journal D=C, coherence,
//                                     form healthy. Canonical reason codes
//                                     enumerated in GateReasonCode.
//   ↓
//   diffAgainstPreview              — skipped when previewedAccounting=null
//                                     (single-click flow)
//   ↓
//   recordAuditPending              — opens a 'pending' audit event
//   ↓
//   navigateToForm → typeDeposit    — vision-types Toast-derived expected
//     (vision)                        deposit into R365's Deposit1 field;
//                                     R365 fires its Kendo dirty-check
//                                     and creates the journal Deposit 1
//                                     line item.
//   ↓
//   visionApprove                   — vision-clicks the Approve button
//     (vision)
//   ↓
//   verifyGrid                      — strict-zero post-state check:
//                                     status=Approved AND totalDeposit
//                                     ≈expected AND overShort==0.
//                                     Any violation routes to autoUnapprove.
//   ↓ (violation)
//   autoUnapprove                   — walks the row back via probeUnapprove,
//                                     reports the specific violation code
//                                     (phantom_shortage_unapproved or
//                                     phantom_shortage_unapprove_failed).
//   ↓
//   completeAudit                   — writes 'saved' or 'failed' to the
//                                     audit event with the canonical
//                                     reason code.
app.post('/api/reconciliation/workflow/approve', requireSessionUser, async (req, res) => {
  const { date, locations } = req.body as { date?: string; locations?: string[] };
  if (!locations || !Array.isArray(locations) || locations.length === 0) {
    res.status(400).json({ error: 'locations array required' });
    return;
  }
  const user        = req.session.user!;
  const targetDate  = date || new Date(Date.now() - 86400000).toISOString().slice(0, 10);
  const source      = locations.length === 1 ? 'per-row' as const : 'bulk' as const;
  const bulkBatchId = source === 'bulk' ? randomUUID() : null;

  const sink = makeScreenshotSink();

  const saved:   string[] = [];
  const failed:  string[] = [];
  const reasons: Record<string, string> = {};
  const reasonCodes: Record<string, string> = {};

  // Serialize against every other R365 Playwright session in this process
  // (poller CSV export, preview, probes, other approves). Removes the race
  // that produced the 2026-05-13 Islamorada flake. See src/r365/lock.ts.
  await withR365Lock(`approve ${targetDate} [${locations.join(',')}]`, async () => {
  const browser = await chromium.launch({
    headless: true,
    args: ['--no-sandbox', '--disable-setuid-sandbox', '--disable-dev-shm-usage', '--disable-blink-features=AutomationControlled'],
  });
  const context = await browser.newContext({
    viewport:  { width: 1440, height: 900 },
    userAgent: 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
  });
  const page = await context.newPage();

  try {
    await r365Login(page);
    console.log(`[approve] logged in for date=${targetDate}`);

    // getDSSFormUrls now distinguishes "grid never loaded" (throws
    // DssGridUnavailable — infra flake, safe to retry) from "grid loaded
    // but target date had no row for this location" (returns Map with the
    // location missing — data condition). The old code coalesced both into
    // reasonCode='no_dss_row', which hid the 2026-05-13 Islamorada flake
    // behind a data-shaped message.
    let formUrls: Map<string, string>;
    try {
      formUrls = await getDSSFormUrls(page, targetDate);
    } catch (gridErr: any) {
      if (gridErr instanceof DssGridUnavailable) {
        console.error(`[approve] DSS grid unavailable for date=${targetDate}: ${gridErr.message}`);
        for (const location of locations) {
          failed.push(location);
          reasons[location]     = `DSS grid did not load (infrastructure flake, safe to retry): ${gridErr.message}`;
          reasonCodes[location] = 'dss_grid_unavailable';
        }
        res.status(503).json({ saved, failed, reasons, reasonCodes, bulkBatchId });
        return;
      }
      throw gridErr;     // unknown error — fall through to the outer handler
    }

    for (const location of locations) {
      const formUrl = formUrls.get(location);
      if (!formUrl) {
        // Grid loaded successfully but this location's row is genuinely
        // absent from the target date. That's a data condition, not a
        // flake — operator should re-check date or whether R365 has the row.
        failed.push(location);
        reasons[location]     = `no DSS row found for ${targetDate} in R365 grid (grid loaded; row not present)`;
        reasonCodes[location] = 'no_dss_row';
        continue;
      }

      try {
        const graphResult = await runDSSCommitGraph({
          date:                targetDate,
          location,
          formUrl,
          user:                { userId: user.userId, name: user.name || '', email: user.email || '' },
          page,
          sink,
          previewedAccounting: null,
          source,
          bulkBatchId,
          bulkBatchSize:       locations.length,
        });

        reasonCodes[location] = graphResult.reasonCode;
        if (graphResult.outcome === 'saved') {
          saved.push(location);
          reasons[location] = graphResult.reason;
          console.log(`[approve] ${location}: ✓ ${graphResult.reason}`);
        } else {
          failed.push(location);
          reasons[location] = graphResult.reason;
          console.log(`[approve] ${location}: ✗ ${graphResult.reasonCode} — ${graphResult.reason.slice(0, 200)}`);
        }
      } catch (locErr: any) {
        failed.push(location);
        reasons[location] = `graph threw: ${locErr?.message ?? locErr}`;
        reasonCodes[location] = 'broken_form';
        console.error(`[approve] ${location}: threw — ${locErr?.message ?? locErr}`);
      }
    }

    res.json({ saved, failed, reasons, reasonCodes, bulkBatchId });
  } catch (err: any) {
    console.error('[/api/reconciliation/workflow/approve] Error:', err.message);
    for (const location of locations) {
      if (!saved.includes(location) && !failed.includes(location)) {
        failed.push(location);
        reasons[location] = `playwright session crashed: ${err.message}`;
        reasonCodes[location] = 'broken_form';
      }
    }
    res.status(500).json({ error: err.message, saved, failed, reasons, reasonCodes, bulkBatchId });
  } finally {
    await browser.close().catch(() => {});
  }
  }); // withR365Lock
});

// ─── Vision-driven approval — preview + commit (two-phase) ──────────────────
//
// Travis's design: NEVER let an automated process click Approve in R365
// without explicit human review of what the agent intends to do. Two-phase:
//
//   1. POST /api/reconciliation/workflow/preview
//      Runs the vision agent in dryRun (click() is a no-op). Captures
//      screenshots + per-step reasoning. Persists a PreviewBundle.
//      Returns previewId + a viewUrl pointing at the small review page.
//
//   2. POST /api/reconciliation/workflow/commit
//      Requires an unconsumed, unexpired previewId. Runs the agent live
//      (real clicks). After the agent's done(), independent grid
//      verification confirms — only then is the audit log marked 'saved'.
//
// Canary today: only locations listed in RECONCILIATION_VISION_CANARY_LOCATIONS
// (comma-separated) are eligible for commit. Everything else can preview but
// commit is rejected. Phase D removes that gate.

app.post('/api/reconciliation/workflow/preview', requireSessionUser, async (req, res) => {
  const { date, locations } = req.body as { date?: string; locations?: string[] };
  if (!locations || !Array.isArray(locations) || locations.length === 0) {
    res.status(400).json({ error: 'locations array required' });
    return;
  }
  const user       = req.session.user!;
  const targetDate = date || new Date(Date.now() - 86400000).toISOString().slice(0, 10);

  try {
    const { approveViaVision } = await import('./reconciliation/approve-via-vision.js');
    const result = await approveViaVision({
      mode:      'preview',
      date:      targetDate,
      locations,
      user:      { userId: user.userId, name: user.name || '', email: user.email || '' },
    });

    const viewUrl = `/reconciliation/preview/${result.previewId}`;
    res.json({
      previewId:  result.previewId,
      viewUrl,
      saved:      result.saved,
      failed:     result.failed,
      reasons:    result.reasons,
      summary: {
        total:    locations.length,
        previewedSuccessfully: result.saved.length,
        failedDuringPreview:   result.failed.length,
      },
    });
  } catch (err: any) {
    console.error('[/api/reconciliation/workflow/preview] Error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.post('/api/reconciliation/workflow/commit', requireSessionUser, async (req, res) => {
  const { previewId, date, locations } = req.body as { previewId?: string; date?: string; locations?: string[] };
  if (!previewId) { res.status(400).json({ error: 'previewId required' }); return; }
  if (!locations || !Array.isArray(locations) || locations.length === 0) {
    res.status(400).json({ error: 'locations array required' });
    return;
  }
  const user       = req.session.user!;
  const targetDate = date || new Date(Date.now() - 86400000).toISOString().slice(0, 10);

  // Canary gate: env var defines locations eligible for live commit.
  const canaryEnv = (process.env.RECONCILIATION_VISION_CANARY_LOCATIONS || '').trim();
  if (canaryEnv) {
    const allowed = new Set(canaryEnv.split(',').map(s => s.trim()).filter(Boolean));
    const blocked = locations.filter(l => !allowed.has(l));
    if (blocked.length > 0) {
      res.status(403).json({
        error: `Locations not in the canary allowlist: ${blocked.join(', ')}. ` +
               `Set RECONCILIATION_VISION_CANARY_LOCATIONS to include them, or remove them from this request.`,
      });
      return;
    }
  }

  const { recordApprovalAttempt, completeApprovalAttempt } = await import('./reconciliation/audit_store.js');
  const { randomUUID } = await import('crypto');

  // Pre-write 'pending' audit events (one per location) BEFORE we touch R365.
  // If the commit crashes mid-flight, the pending rows are the audit trail.
  const source: 'bulk' | 'per-row' = locations.length === 1 ? 'per-row' : 'bulk';
  const bulkBatchId = source === 'bulk' ? randomUUID() : null;
  const eventByLocation: Record<string, string> = {};
  for (const location of locations) {
    try {
      const eventId = await recordApprovalAttempt({
        date:             targetDate,
        location,
        approvedBy:       user.userId,
        approvedByName:   user.name  || '',
        approvedByEmail:  user.email || '',
        source,
        bulkBatchId,
        bulkBatchSize:    locations.length,
        depositAmount:    null,
      });
      eventByLocation[location] = eventId;
    } catch (auditErr: any) {
      console.error(`[vision-commit audit] pre-write failed for ${location}: ${auditErr.message}`);
    }
  }

  try {
    const { approveViaVision } = await import('./reconciliation/approve-via-vision.js');
    const result = await approveViaVision({
      mode:      'commit',
      date:      targetDate,
      locations,
      user:      { userId: user.userId, name: user.name || '', email: user.email || '' },
      previewId,
    });

    for (const location of locations) {
      const eventId = eventByLocation[location];
      if (!eventId) continue;
      const status = result.saved.includes(location) ? 'saved' as const : 'failed' as const;
      const reason = result.reasons?.[location] ?? (status === 'failed' ? 'commit failed (no reason captured)' : null);
      // Legacy approveViaVision result shape doesn't carry a structured
      // reasonCode for this endpoint; persist null so the audit row at
      // least records status + errorMessage truthfully.
      await completeApprovalAttempt(eventId, status, status === 'saved' ? 'saved' : null, reason)
        .catch(e => console.error(`[vision-commit audit] failed to mark ${eventId} ${status}: ${e.message}`));
    }

    res.json({ ...result, bulkBatchId, eventIds: eventByLocation });
  } catch (err: any) {
    console.error('[/api/reconciliation/workflow/commit] Error:', err.message);
    for (const eventId of Object.values(eventByLocation)) {
      await completeApprovalAttempt(eventId, 'failed', 'vision_commit_crashed', `vision commit crashed: ${err.message}`).catch(() => {});
    }
    res.status(500).json({ error: err.message, bulkBatchId, eventIds: eventByLocation });
  }
});

app.get('/api/reconciliation/preview/:id', requireSessionUser, async (req, res) => {
  try {
    const { getPreview } = await import('./reconciliation/preview_store.js');
    const preview = await getPreview(req.params.id as string);
    if (!preview) { res.status(404).json({ error: 'preview not found or expired' }); return; }
    // Replace raw screenshotUri with a fetchable proxy URL the browser can render.
    const projected = {
      ...preview,
      locations: preview.locations.map((loc, locIdx) => ({
        ...loc,
        steps: loc.steps.map(s => ({
          ...s,
          screenshotUri: `/api/reconciliation/preview/${preview._id}/screenshot/${locIdx}/${s.index}`,
        })),
      })),
    };
    res.json(projected);
  } catch (err: any) {
    console.error('[/api/reconciliation/preview/:id] Error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Screenshot proxy — streams the underlying GCS or local file through with
// session auth. Keeps the screenshot URIs out of the browser entirely.
app.get('/api/reconciliation/preview/:id/screenshot/:loc/:step', requireSessionUser, async (req, res) => {
  try {
    const { getPreview } = await import('./reconciliation/preview_store.js');
    const preview = await getPreview(req.params.id as string);
    if (!preview) { res.status(404).json({ error: 'preview not found or expired' }); return; }

    const locIdx  = Number(req.params.loc);
    const stepIdx = Number(req.params.step);
    const loc = preview.locations[locIdx];
    if (!loc) { res.status(404).json({ error: 'location index out of range' }); return; }
    const step = loc.steps.find(s => s.index === stepIdx);
    if (!step) { res.status(404).json({ error: 'step not found' }); return; }

    const uri = step.screenshotUri;
    res.setHeader('Cache-Control', 'private, max-age=900');
    res.setHeader('Content-Type', 'image/png');

    if (uri.startsWith('file://')) {
      const filePath = uri.replace(/^file:\/\//, '');
      const { createReadStream } = await import('fs');
      createReadStream(filePath).on('error', e => res.status(404).end(`local read error: ${e.message}`)).pipe(res);
      return;
    }

    if (uri.startsWith('gs://')) {
      // Fetch via REST + ADC token.
      const m = uri.match(/^gs:\/\/([^/]+)\/(.+)$/);
      if (!m) { res.status(500).end('malformed gs:// URI'); return; }
      const [, bucket, objectKey] = m;
      // Reuse the screenshot-sink token logic.
      const { default: getAdc } = await import('./reconciliation/adc-token.js');
      const token = await getAdc();
      const gcsUrl = `https://storage.googleapis.com/storage/v1/b/${encodeURIComponent(bucket)}/o/${encodeURIComponent(objectKey)}?alt=media`;
      const r = await fetch(gcsUrl, { headers: { Authorization: `Bearer ${token}` } });
      if (!r.ok) { res.status(r.status).end(await r.text().catch(() => '')); return; }
      const buf = Buffer.from(await r.arrayBuffer());
      res.end(buf);
      return;
    }

    res.status(400).end(`unsupported screenshot URI: ${uri.slice(0, 64)}`);
  } catch (err: any) {
    console.error('[screenshot proxy] Error:', err.message);
    res.status(500).end(err.message);
  }
});

// HTML view — small dedicated page rendered from /public/reconciliation-preview.html
app.get('/reconciliation/preview/:id', (req, res) => {
  if (!req.session.user) { res.redirect('/'); return; }
  res.sendFile(join(__dirname, '..', 'public', 'reconciliation-preview.html'));
});

// ─── Winin deposit reconciliation (Sportsbook Finance) ──────────────────────
// Ledger for operator-approved deposits. The Winin worker agent (Python, on a
// dedicated VM) POSTs proposals after email+Citrix verification; Carlos reviews
// in the Sportsbook Finance tile and approves/rejects; the worker polls for
// approved rows, executes the IWCS deposit, and POSTs the result back.
//
// Worker-only endpoints accept either a session user OR a WININ_WORKER_TOKEN
// shared secret passed in X-Winin-Worker-Token. Approve/reject require a real
// user session so we can attribute the decision.

/**
 * Auth guard that accepts session users OR a worker with a matching
 * X-Winin-Worker-Token header. If WININ_WORKER_TOKEN is unset in the env,
 * worker auth is disabled and only session users pass.
 */
function requireWininWorkerOrAuth(
  req: express.Request,
  res: express.Response,
  next: express.NextFunction,
) {
  if (req.session.user) return next();
  const wanted = process.env.WININ_WORKER_TOKEN;
  const got    = req.header('X-Winin-Worker-Token');
  if (wanted && got && wanted === got) {
    (req as any).wininWorkerAuthenticated = true;
    return next();
  }
  if (req.originalUrl.startsWith('/api/')) {
    res.status(401).json({ detail: 'Not authenticated. Provide a session or X-Winin-Worker-Token.' });
    return;
  }
  res.redirect('/');
}

/** Refuse a request whose authentication is only worker-token. Used by routes
 *  that must attribute an action to a specific logged-in human (approve, reject). */
function requireSessionUser(
  req: express.Request,
  res: express.Response,
  next: express.NextFunction,
) {
  if (req.session.user) return next();
  res.status(403).json({
    detail: 'This action requires a logged-in user; worker token is not sufficient.',
  });
}

/** Either an authenticated session OR a valid bearer token.
 *  Used on routes the Chrome extension calls from chrome-extension:// origin
 *  where SameSite=Lax session cookies don't attach. Two bearer formats are
 *  accepted, tried in order:
 *
 *    1. A signed express-session cookie value forwarded by the Restaurant Uber
 *       Bridge extension (zero-config path — extension just reads the
 *       operator's existing Restaurant session cookie via chrome.cookies).
 *    2. A long-lived mint token (legacy/admin path).
 *
 *  Either way the verified user is injected as `req.session.user` so
 *  downstream handlers don't branch on auth source. */
async function requireSessionOrBearer(
  req: express.Request,
  res: express.Response,
  next: express.NextFunction,
): Promise<void> {
  if (req.session.user) { next(); return; }
  const header = req.get('Authorization') || '';
  const match = header.match(/^Bearer (.+)$/);
  if (!match) {
    res.status(401).json({ detail: 'Authentication required (session cookie or Authorization: Bearer …).' });
    return;
  }
  const candidate = match[1].trim();
  try {
    const auth = await import('./auth/extension-token.js');

    // Path 1 — signed session cookie from the extension.
    if (candidate.startsWith('s:') || candidate.startsWith('s%3A')) {
      const sess = await auth.verifySessionCookieBearer(candidate);
      if (sess) {
        (req as any).session = (req as any).session || {};
        (req as any).session.user = sess.raw;
        next();
        return;
      }
      res.status(401).json({ detail: 'Restaurant session expired. Sign back into the dashboard, then click Sync.' });
      return;
    }

    // Path 2 — mint token.
    const result = await auth.verifyExtensionToken(candidate);
    if (!result) {
      res.status(401).json({ detail: 'Invalid or revoked bearer token.' });
      return;
    }
    (req as any).session = (req as any).session || {};
    (req as any).session.user = { userId: result.userId, name: result.userEmail, email: result.userEmail };
    next();
  } catch (err: any) {
    console.error('[requireSessionOrBearer]', err);
    res.status(500).json({ detail: 'Auth check failed' });
  }
}

// ── Sportsbook Compliance — read-only API for the tile + agent ──────────────
// All compliance reads require a logged-in human. The hourly poller runs
// in-process and does not need a request to fire; the /refresh route is a
// manual override for ops.
app.use('/api/compliance', requireAuth);

app.get('/api/compliance/digest', async (_req, res) => {
  try {
    const digest = await getLatestComplianceDigest();
    const status = getCompliancePollerStatus();
    res.json({ digest, pollerStatus: status });
  } catch (err: any) {
    console.error('[/api/compliance/digest] Error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/compliance/items', async (req, res) => {
  try {
    const sinceDays = req.query.sinceDays ? Number(req.query.sinceDays) : 14;
    const sinceDate = new Date(Date.now() - sinceDays * 86_400_000);
    const items = await listComplianceItems({
      jurisdiction:    typeof req.query.jurisdiction === 'string' ? req.query.jurisdiction : undefined,
      sourceId:        typeof req.query.sourceId === 'string' ? req.query.sourceId : undefined,
      severity:        typeof req.query.severity === 'string' && req.query.severity
        ? req.query.severity.split(',') as any
        : undefined,
      actionableOnly:  req.query.actionable === 'true',
      sinceDate,
      limit:           req.query.limit ? Math.min(200, Number(req.query.limit)) : 100,
    });
    res.json({ count: items.length, items });
  } catch (err: any) {
    console.error('[/api/compliance/items] Error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/compliance/items/:id', async (req, res) => {
  try {
    const item = await getComplianceItem(req.params.id);
    if (!item) { res.status(404).json({ error: 'Not found' }); return; }
    res.json(item);
  } catch (err: any) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/compliance/deadlines', async (req, res) => {
  try {
    const withinDays = req.query.withinDays ? Number(req.query.withinDays) : 90;
    const includeOverdue = req.query.includeOverdue !== 'false';
    const deadlines = await listComplianceDeadlines({ withinDays, includeOverdue });
    res.json({ count: deadlines.length, deadlines });
  } catch (err: any) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/compliance/sources', async (_req, res) => {
  try {
    const lastFetches = await complianceLastFetches();
    res.json({
      sources: COMPLIANCE_SOURCES.map(s => ({
        id:           s.id,
        name:         s.name,
        url:          s.url,
        homeUrl:      s.homeUrl ?? s.url,
        jurisdiction: s.jurisdiction,
        pillLabel:    s.pillLabel,
        fetchType:    s.fetchType,
        lastFetch:    lastFetches[s.id] ?? null,
      })),
    });
  } catch (err: any) {
    res.status(500).json({ error: err.message });
  }
});

// Manual refresh — fire-and-forget. Returns immediately; results land in the next /digest poll.
app.post('/api/compliance/refresh', async (_req, res) => {
  res.json({ status: 'refresh started', startedAt: new Date().toISOString() });
  runCompliancePollOnce().catch(err => console.error('[compliance refresh] error:', err.message));
});

// All Winin deposit routes accept either a session user OR the worker token.
// Approve/reject then additionally require a session user at the handler level
// so human attribution is captured.
app.use('/api/winin/deposits', requireWininWorkerOrAuth);

// POST /api/winin/deposits — worker submits a new proposal (or upserts an
// existing pending one for the same emailId).
app.post('/api/winin/deposits', async (req, res) => {
  try {
    const input = req.body as WininProposalInput;
    if (!input || typeof input !== 'object') {
      res.status(400).json({ error: 'JSON body required' });
      return;
    }
    const doc = await submitWininProposal(input);
    res.status(201).json(doc);
  } catch (err: any) {
    console.error('[/api/winin/deposits POST] Error:', err.message);
    // Validation errors thrown by submitProposal are 400; idempotency conflicts are 409.
    const code = /already in status/.test(err.message) ? 409
               : /required|must be|Invalid/.test(err.message) ? 400
               : 500;
    res.status(code).json({ error: err.message });
  }
});

// GET /api/winin/deposits — list proposals with optional filters.
// Query params:
//   status   = pending | approved | rejected | executed | failed (csv accepted)
//   limit    = number (default 200, cap 1000)
//   phone    = digits-only exact match
//   minAmount= number
//   since    = ISO date; filters createdAt >= since
//   until    = ISO date; filters createdAt < until
app.get('/api/winin/deposits', async (req, res) => {
  try {
    const statusParam = typeof req.query.status === 'string' ? req.query.status : undefined;
    const statuses: WininDepositStatus[] | undefined = statusParam
      ? statusParam.split(',').map(s => s.trim()).filter(Boolean) as WininDepositStatus[]
      : undefined;
    const limit     = req.query.limit     ? Math.min(1000, Number(req.query.limit) || 200) : 200;
    const phone     = typeof req.query.phone === 'string' ? req.query.phone : undefined;
    const minAmount = req.query.minAmount ? Number(req.query.minAmount) : undefined;
    const sinceDate = typeof req.query.since === 'string' ? new Date(req.query.since) : undefined;
    const untilDate = typeof req.query.until === 'string' ? new Date(req.query.until) : undefined;
    if (sinceDate && Number.isNaN(sinceDate.getTime())) {
      res.status(400).json({ error: `Invalid 'since' date: ${req.query.since}` });
      return;
    }
    if (untilDate && Number.isNaN(untilDate.getTime())) {
      res.status(400).json({ error: `Invalid 'until' date: ${req.query.until}` });
      return;
    }
    const rows = await listWininProposals({
      status: statuses && statuses.length > 0 ? statuses : undefined,
      limit, phone, minAmount, sinceDate, untilDate,
    });
    res.json({ deposits: rows, count: rows.length });
  } catch (err: any) {
    console.error('[/api/winin/deposits GET] Error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// GET /api/winin/cfo/dashboard — single-shot aggregation for the CFO-grade
// Sportsbook Finance dashboard. Pure read; ~300ms on production volume;
// dashboard auto-refreshes against this every 10s. See src/winin/cfo-aggregate.ts
// for the contract — Tier 2/3 (IWCS balances + P&L) are exposed as null
// hooks until the Citrix worker writes the underlying collections.
app.get('/api/winin/cfo/dashboard', async (req, res) => {
  try {
    const windowDays = Math.min(180, Math.max(1, Number(req.query.days) || 30));
    const { buildCfoDashboard } = await import('./winin/cfo-aggregate.js');
    const { wininCustomersCol } = await import('./winin/customer-store.js');
    const col = await wininCustomersCol();
    const data = await buildCfoDashboard(col, windowDays);
    res.json(data);
  } catch (err: any) {
    console.error('[/api/winin/cfo/dashboard]', err.message);
    res.status(500).json({ error: err.message });
  }
});

// GET /api/winin/deposits/summary — daily summary aggregation for the
// Sportsbook Finance orient context and the ledger's dashboard banner.
app.get('/api/winin/deposits/summary', async (req, res) => {
  try {
    const dateParam = typeof req.query.date === 'string' ? req.query.date : undefined;
    const day = dateParam ? new Date(dateParam) : new Date();
    if (dateParam && Number.isNaN(day.getTime())) {
      res.status(400).json({ error: `Invalid 'date' parameter: ${dateParam}` });
      return;
    }
    const summary = await summarizeWininDay(day);
    res.json(summary);
  } catch (err: any) {
    console.error('[/api/winin/deposits/summary] Error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// GET /api/winin/deposits/:id — single proposal
app.get('/api/winin/deposits/:id', async (req, res) => {
  try {
    const doc = await getWininProposal(req.params.id);
    if (!doc) {
      res.status(404).json({ error: `Deposit ${req.params.id} not found` });
      return;
    }
    res.json(doc);
  } catch (err: any) {
    console.error(`[/api/winin/deposits/${req.params.id}] Error:`, err.message);
    res.status(500).json({ error: err.message });
  }
});

// POST /api/winin/deposits/:id/approve — a logged-in human approves.
// Session auth is required here so approvedBy captures who clicked.
// Body may include:
//   { amount?: number } — deposit amount Carlos confirmed in the Sportsbook
//                         Value input. If omitted, extracted.amount is used.
//   { note?: string   } — free-text note Carlos confirmed in the Note input.
//                         The worker pastes this into IWCS's deposit-note field
//                         on execute. Omit (or empty) → no note captured.
app.post('/api/winin/deposits/:id/approve', requireSessionUser, async (req, res) => {
  const id = String(req.params.id);
  try {
    const user = req.session.user!;
    const body = (req.body && typeof req.body === 'object') ? req.body : {};

    let approvedAmount: number | null = null;
    if (Object.prototype.hasOwnProperty.call(body, 'amount')) {
      const raw = body.amount;
      if (raw === null) {
        approvedAmount = null;
      } else {
        const n = Number(raw);
        if (!isFinite(n) || n <= 0) {
          res.status(400).json({ error: `amount must be a positive number, got ${raw}` });
          return;
        }
        approvedAmount = n;
      }
    }

    let approvedNote: string | null = null;
    if (Object.prototype.hasOwnProperty.call(body, 'note')) {
      const raw = body.note;
      if (raw === null || raw === undefined) {
        approvedNote = null;
      } else if (typeof raw !== 'string') {
        res.status(400).json({ error: `note must be a string, got ${typeof raw}` });
        return;
      } else {
        approvedNote = raw;
      }
    }

    // Pre-flight gate check — refuse BEFORE the Mongo flip when the
    // graph's gate (runGate) would fail. This prevents stuck-approved
    // rows in the customer-store. Carlos sees the activation blocker
    // immediately in the UI; no manual reject needed afterwards.
    //
    // The current pending doc is needed for the cap check; getWininProposal
    // is a cheap read.
    const proposalForCheck = await getWininProposal(id);
    if (proposalForCheck) {
      const pre = preflightCheck(proposalForCheck);
      if (!pre.ok) {
        res.status(412).json({
          error:       pre.reason,
          reasonCode:  pre.reasonCode,
          activationBlocker: true,
          docId:       id,
        });
        return;
      }
    }
    // If the proposal doesn't exist, the approve call below will return
    // a 404-equivalent error — handled by the outer try/catch.

    const doc = await approveWininProposal(id, user.userId, approvedAmount, approvedNote);

    // 2026-05-14: run the deposit graph synchronously after the Mongo
    // flip. The vision agent typically takes 20-40s and Cloud Run's
    // default request timeout is 5 min, so the UI gets a single
    // round-trip with both the approval AND the IWCS outcome. If a
    // run is interrupted (server restart mid-graph), the row stays
    // at 'approved' status and POST /api/winin/deposits/:id/execute
    // re-runs the graph (recordExecution's requireStatus guard keeps
    // this idempotent).
    //
    // WININ_LIVE unset → the NotImplementedDriver refuses cleanly with
    // citrix_connect_failed, which surfaces in graphResult and the row
    // ends up status='failed' in the customer-store. That's the
    // expected D9 behavior until all 5 activation gates clear.
    let graphResult;
    try {
      graphResult = await runDepositGraphForProposal(doc, {
        userId: user.userId, name: user.name, email: user.email,
      });
    } catch (err: any) {
      if (err instanceof DepositMappingError) {
        // The doc itself is malformed — refuse cleanly so the operator
        // can fix the row. The proposal IS already approved in Mongo,
        // which is fine; /execute can be called once the data is fixed.
        console.error(`[/api/winin/deposits/${id}/approve] mapping error: ${err.message}`);
        res.status(422).json({
          approve: 'ok',
          docId:   id,
          error:   `proposal approved but graph could not be built: ${err.message}`,
        });
        return;
      }
      // Uncaught graph exception. The row may be stuck at 'approved'.
      // Surface as 500 with a recovery hint.
      console.error(`[/api/winin/deposits/${id}/approve] graph threw: ${err?.message ?? err}`);
      res.status(500).json({
        approve: 'ok',
        docId:   id,
        error:   `proposal approved but graph execution threw: ${err?.message ?? err}. ` +
                 `Retry with POST /api/winin/deposits/${id}/execute once the underlying issue is resolved.`,
      });
      return;
    }

    // Happy path: return the approved doc AND the graph's terminal
    // outcome. The UI can render both pieces (approval timestamp,
    // who approved, plus the IWCS ledger ref + balance change).
    res.json({ ...doc, graphResult });
  } catch (err: any) {
    console.error(`[/api/winin/deposits/${id}/approve] Error:`, err.message);
    const code = /not found/.test(err.message) ? 404
               : /cannot be approved/.test(err.message) ? 409
               : /must be a positive|exceeds \d+ char/.test(err.message) ? 400
               : 500;
    res.status(code).json({ error: err.message });
  }
});

// POST /api/winin/deposits/:id/approve-stream — SSE variant of /approve.
//
// Same end-state semantics as POST /approve (Mongo flip → LangGraph run →
// terminal status), but streams one `event: node` per LangGraph node as
// it executes, followed by `event: complete` with the final terminal state
// (or `event: error` on a hard failure). The UI's Approve button uses this
// endpoint so Carlos watches the deposit progress through
//   record_audit_pending → citrix_connect → verify_customer →
//   execute_deposit → balance_drift_check → complete_audit
// in real time, with the "balances match" verdict surfacing the moment
// balance_drift_check passes.
//
// Why POST + streamed body (not GET + EventSource): the kickoff is a state
// mutation (Mongo flip to 'approved'), and we want the SSE to be a
// single round-trip rather than POST-then-EventSource indirection. The
// browser's fetch() supports streamed response bodies; the UI parses
// SSE frames manually from the ReadableStream reader.
app.post('/api/winin/deposits/:id/approve-stream', requireSessionUser, async (req, res) => {
  const id = String(req.params.id);
  const user = req.session.user!;

  // Set SSE headers BEFORE any await — once the response starts streaming
  // there's no going back to a JSON error response. Any failures after this
  // point are surfaced as `event: error` frames.
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  const send = (event: string, payload: unknown) => {
    res.write(`event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`);
    if (typeof (res as any).flush === 'function') (res as any).flush();
  };

  // Cloud Run reaps idle SSE connections after ~60s; the deposit graph
  // typically runs 20-40s but Citrix cold-starts can push it past 60s.
  // Heartbeat every 15s keeps the connection alive.
  const heartbeat = setInterval(() => res.write(': keep-alive\n\n'), 15_000);

  try {
    const body = (req.body && typeof req.body === 'object') ? req.body : {};

    let approvedAmount: number | null = null;
    if (Object.prototype.hasOwnProperty.call(body, 'amount')) {
      const raw = body.amount;
      if (raw === null) approvedAmount = null;
      else {
        const n = Number(raw);
        if (!isFinite(n) || n <= 0) {
          send('error', { error: `amount must be a positive number, got ${raw}` });
          return;
        }
        approvedAmount = n;
      }
    }

    let approvedNote: string | null = null;
    if (Object.prototype.hasOwnProperty.call(body, 'note')) {
      const raw = body.note;
      if (raw === null || raw === undefined) approvedNote = null;
      else if (typeof raw !== 'string') {
        send('error', { error: `note must be a string, got ${typeof raw}` });
        return;
      } else approvedNote = raw;
    }

    // Pre-flight gate — mirror /approve. Refuse before the Mongo flip so
    // an activation blocker doesn't leave a row stuck approved.
    const proposalForCheck = await getWininProposal(id);
    if (proposalForCheck) {
      const pre = preflightCheck(proposalForCheck);
      if (!pre.ok) {
        send('error', {
          error:       pre.reason,
          reasonCode:  pre.reasonCode,
          activationBlocker: true,
          docId:       id,
        });
        return;
      }
    }

    // Phase 1: approve in Mongo (flips status to 'approved'). Emit a
    // marker so the UI can render the approval-captured state immediately,
    // before the LangGraph nodes start ticking.
    send('approved', { docId: id, by: user.userId, at: new Date().toISOString() });
    const doc = await approveWininProposal(id, user.userId, approvedAmount, approvedNote);

    // Phase 2: stream the deposit graph node-by-node.
    let graphResult;
    try {
      const stream = streamDepositGraphForProposal(doc, {
        userId: user.userId, name: user.name, email: user.email,
      });
      while (true) {
        const next = await stream.next();
        if (next.done) {
          graphResult = next.value;
          break;
        }
        // Each yielded event is one LangGraph node's outcome. The UI
        // renders these as a progress checklist; the moment
        // balance_drift_check passes, the "✓ balances match" indicator
        // lights up.
        send('node', next.value);
      }
    } catch (err: any) {
      if (err instanceof DepositMappingError) {
        send('error', {
          docId: id,
          error: `proposal approved but graph could not be built: ${err.message}`,
        });
        return;
      }
      send('error', {
        docId: id,
        error: `proposal approved but graph execution threw: ${err?.message ?? err}. ` +
               `Retry with POST /api/winin/deposits/${id}/execute once the underlying issue is resolved.`,
      });
      return;
    }

    // Phase 3: terminal. Re-read the proposal so the UI gets the
    // post-execution state (status='executed', execution.balanceBefore/After,
    // execution.txId) — this is what the table will display once the
    // user closes the streaming panel.
    const finalDoc = await getWininProposal(id);
    send('complete', { doc: finalDoc, graphResult });
  } catch (err: any) {
    console.error(`[/api/winin/deposits/${id}/approve-stream] Error:`, err.message);
    send('error', { error: err.message });
  } finally {
    clearInterval(heartbeat);
    res.end();
  }
});

// POST /api/winin/deposits/:id/execute — re-run the deposit graph for
// an already-approved-but-not-executed row.
//
// Recovery endpoint for the (rare) case where /approve completed the
// Mongo flip but the graph couldn't run to completion — e.g. the server
// crashed mid-flight, or a transient sidecar outage caused a hard
// failure before write_customer_audit landed. The graph is naturally
// idempotent against an 'approved' row (recordExecution's requireStatus
// guard, plus the per-customer Mongo lock), so calling /execute on a
// row that already executed is safe — it'll surface either the existing
// terminal status or a fresh attempt.
//
// Session auth required so the audit row names the human who triggered
// the retry.
app.post('/api/winin/deposits/:id/execute', requireSessionUser, async (req, res) => {
  const id = String(req.params.id);
  try {
    const user = req.session.user!;
    const doc = await getWininProposal(id);
    if (!doc) {
      res.status(404).json({ error: `Deposit ${id} not found` });
      return;
    }
    if (doc.status !== 'approved') {
      res.status(409).json({
        error:  `cannot execute: status is "${doc.status}", expected "approved"`,
        status: doc.status,
      });
      return;
    }

    // Same preflight as /approve — refuse BEFORE invoking the graph if
    // the gate would fail. Without this, /execute calls would burn
    // graph runs on rows that we already know will fail at runGate.
    const pre = preflightCheck(doc);
    if (!pre.ok) {
      res.status(412).json({
        error:       pre.reason,
        reasonCode:  pre.reasonCode,
        activationBlocker: true,
        docId:       id,
      });
      return;
    }

    let graphResult;
    try {
      graphResult = await runDepositGraphForProposal(doc, {
        userId: user.userId, name: user.name, email: user.email,
      });
    } catch (err: any) {
      if (err instanceof DepositMappingError) {
        res.status(422).json({ error: err.message });
        return;
      }
      console.error(`[/api/winin/deposits/${id}/execute] graph threw: ${err?.message ?? err}`);
      res.status(500).json({
        error: `graph execution threw: ${err?.message ?? err}. ` +
               `Row is still at 'approved' — retry once the underlying issue is resolved.`,
      });
      return;
    }
    res.json({ id, graphResult });
  } catch (err: any) {
    console.error(`[/api/winin/deposits/${id}/execute] Error: ${err.message}`);
    res.status(500).json({ error: err.message });
  }
});

// POST /api/winin/deposits/:id/reject — a logged-in human rejects.
app.post('/api/winin/deposits/:id/reject', requireSessionUser, async (req, res) => {
  const id = String(req.params.id);
  try {
    const user   = req.session.user!;
    const reason = typeof req.body?.reason === 'string' ? req.body.reason : null;
    const doc    = await rejectWininProposal(id, user.userId, reason);
    res.json(doc);
  } catch (err: any) {
    console.error(`[/api/winin/deposits/${id}/reject] Error:`, err.message);
    const code = /not found/.test(err.message) ? 404
               : /cannot be rejected/.test(err.message) ? 409
               : 500;
    res.status(code).json({ error: err.message });
  }
});

// POST /api/winin/deposits/:id/executed — DEPRECATED 2026-05-14.
//
// Travis design decision: the deposit-graph is now the single writer of the
// customer profile's execution state. The graph's write_customer_audit node
// (see src/winin/deposit-graph.ts) calls recordExecution() directly, then
// verify_customer_audit re-reads the customer doc and asserts coherence with
// the IWCS receipt. Two writers on the same field is the split-brain pattern
// we removed earlier in this session, so this HTTP route is now closed.
//
// A graph-side node for post-execute customer confirmation reply (D-006) is
// a follow-up — until then, confirmation emails fire only when this route
// (now deprecated) is invoked. Production runs fail-closed (NotImplementedDriver)
// so no execution attempts reach this code path today.
app.post('/api/winin/deposits/:id/executed', async (req, res) => {
  const id = String(req.params.id);
  res.status(410).json({
    error: 'deprecated',
    detail:
      `POST /api/winin/deposits/:id/executed has been replaced by the deposit-graph's ` +
      `write_customer_audit + verify_customer_audit nodes. The graph runs in-process ` +
      `and writes the customer profile directly. If you reached this endpoint, your ` +
      `call path predates the 2026-05-14 approval-flow review — update to invoke ` +
      `runWininDepositGraph() instead.`,
    transactionId: id,
  });
  return;
  // ─── legacy implementation preserved below for reference only ────────────
  try {
    const body = req.body as Omit<WininExecutionResult, 'executedAt'> & { executedAt?: string | Date };
    if (!body || typeof body !== 'object') {
      res.status(400).json({ error: 'JSON body required' });
      return;
    }
    if (!body.txId) {
      res.status(400).json({ error: 'txId is required' });
      return;
    }
    const doc = await recordWininExecution(id, body);
    res.json(doc);
    if (doc.status === 'executed' && !doc.execution?.error && !doc.confirmationEmail?.sent) {
      void import('./winin/notify.js')
        .then(({ sendAndRecordConfirmation }) => sendAndRecordConfirmation(doc))
        .catch(err => console.error(`[winin-notify] dynamic import failed for ${id}:`, err?.message ?? err));
    }
  } catch (err: any) {
    console.error(`[/api/winin/deposits/${id}/executed] Error:`, err.message);
    const code = /not found/.test(err.message) ? 404
               : /cannot record execution|required/.test(err.message) ? 409
               : 500;
    res.status(code).json({ error: err.message });
  }
});

// POST /api/winin/deposits/:id/resend-confirmation — manual retry path
// for an operator (or the Sportsbook Finance agent) to re-attempt the
// post-deposit confirmation reply when an earlier attempt failed.
// Worker token NOT accepted — this is a human action only, since the
// operator is the right person to verify why the previous reply failed.
app.post('/api/winin/deposits/:id/resend-confirmation', requireSessionUser, async (req, res) => {
  const id = String(req.params.id);
  try {
    const { getProposal } = await import('./winin/store.js');
    const doc = await getProposal(id);
    if (!doc) { res.status(404).json({ error: 'proposal not found' }); return; }
    if (doc.status !== 'executed') {
      res.status(409).json({ error: `proposal is ${doc.status}; can only resend confirmation for executed rows` });
      return;
    }
    if (doc.execution?.error) {
      res.status(409).json({ error: `proposal has execution error; refusing to send confirmation: ${doc.execution.error}` });
      return;
    }
    const { sendDepositConfirmation, recordConfirmationOutcome } = await import('./winin/notify.js');
    const outcome = await sendDepositConfirmation(doc);
    await recordConfirmationOutcome(id, outcome);
    res.json({ outcome });
  } catch (err: any) {
    console.error(`[/api/winin/deposits/${id}/resend-confirmation] Error:`, err.message);
    res.status(500).json({ error: err.message });
  }
});

// ─── Winin email source: connect, config, fetch, mark-read ──────────────────
// These endpoints let the Sportsbook Finance tile set up the designated
// deposit inbox (OAuth flow → tokens stored via src/email/oauth.ts), and
// let the Winin worker replace its filesystem fixture source with real
// Gmail fetches.
//
// Auth:
//   GET  /config         session — shows "is a source configured? what is it?"
//   POST /config         session — explicitly set or clear the source
//   GET  /connect-url    session — returns Google OAuth URL with state=add:<uid>:winin
//   GET  /unprocessed    worker-or-session — worker poll endpoint
//   POST /:id/processed  worker-or-session — worker marks a message read after use

app.use('/api/winin/emails', requireWininWorkerOrAuth);

/** GET /api/winin/emails/config — current state of the deposit email source. */
app.get('/api/winin/emails/config', async (req, res) => {
  try {
    const src = await getWininDepositSource();
    if (!src) {
      res.json({ configured: false, connectUrlPath: '/api/winin/emails/connect-url' });
      return;
    }
    // Confirm the OAuth token row is still in MongoDB. If the user revoked
    // access (or we wiped the row manually), surface that as "reauth needed".
    const tokenPresent = await hasToken(src.userId, src.accountId);
    res.json({
      configured:       true,
      tokenPresent,
      address:          src.address,
      provider:         src.provider,
      accountId:        src.accountId,
      setAt:            src.setAt,
      connectUrlPath:   '/api/winin/emails/connect-url',
    });
  } catch (err: any) {
    console.error('[/api/winin/emails/config GET]', err.message);
    res.status(500).json({ error: err.message });
  }
});

/** POST /api/winin/emails/config — explicit set or clear (session only).
 *  Body: { accountId: string | null }  */
app.post('/api/winin/emails/config', requireSessionUser, async (req, res) => {
  try {
    const user = req.session.user!;
    const body = (req.body && typeof req.body === 'object') ? req.body : {};
    if (body.accountId === null || body.accountId === undefined) {
      await clearWininDepositSource();
      res.json({ configured: false });
      return;
    }
    const accountId = String(body.accountId);
    const userAccounts = await getUserAccountsMongo(user.userId);
    const match = userAccounts.find(a => a._id === accountId);
    if (!match) {
      res.status(404).json({
        error: `accountId ${accountId} is not linked to user ${user.userId}`,
      });
      return;
    }
    if (match.provider !== 'gmail') {
      res.status(400).json({
        error: `Winin deposit source requires a Gmail account; got provider=${match.provider}`,
      });
      return;
    }
    if (!(await hasToken(user.userId, accountId))) {
      res.status(409).json({
        error: `account ${accountId} has no OAuth token yet — re-run the connect flow`,
      });
      return;
    }
    const saved = await setWininDepositSource({
      userId:    user.userId,
      accountId,
      address:   match.address,
      provider:  match.provider,
    });
    res.json({ configured: true, ...saved });
  } catch (err: any) {
    console.error('[/api/winin/emails/config POST]', err.message);
    res.status(500).json({ error: err.message });
  }
});

/** GET /api/winin/emails/connect-url — returns Google OAuth consent URL.
 *  State encodes "add:<userId>:winin" so the /auth/google/callback handler
 *  both stores tokens AND calls setWininDepositSource for the new account. */
app.get('/api/winin/emails/connect-url', requireSessionUser, async (req, res) => {
  try {
    const user = req.session.user!;
    // getAuthUrl() sets state=add:<userId>; override with the winin-tagged variant.
    const u = new URL(getAuthUrl(user.userId));
    u.searchParams.set('state', `add:${user.userId}:winin`);
    res.json({ url: u.toString() });
  } catch (err: any) {
    console.error('[/api/winin/emails/connect-url]', err.message);
    res.status(500).json({ error: err.message });
  }
});

/** GET /api/winin/emails/unprocessed — worker fetches deposit emails. */
app.get('/api/winin/emails/unprocessed', async (req, res) => {
  try {
    const src = await getWininDepositSource();
    if (!src) {
      res.status(404).json({
        error: 'No deposit inbox configured. Use POST /api/winin/emails/config or the connect-url flow.',
      });
      return;
    }
    if (!(await hasToken(src.userId, src.accountId))) {
      res.status(401).json({
        error: `OAuth token missing for ${src.address} — user must reconnect via connect-url`,
      });
      return;
    }
    const limit = req.query.limit ? Math.min(200, Number(req.query.limit) || 50) : 50;
    // We need an EmailAccount shape for fetchGmailMessages; look it up.
    const accounts = await getUserAccountsMongo(src.userId);
    const account = accounts.find(a => a._id === src.accountId);
    if (!account) {
      res.status(500).json({
        error: `deposit source account ${src.accountId} no longer registered — reconfigure`,
      });
      return;
    }
    const emails = await fetchWorkerDepositEmails(src.userId, {
      id:           account._id,
      email:        account.address,
      label:        account.label,
      businessLine: account.businessLine,
      active:       true,
      provider:     account.provider,
    }, limit);
    res.json({ count: emails.length, emails });
  } catch (err: any) {
    console.error('[/api/winin/emails/unprocessed]', err.message);
    // Gmail auth failures are worth surfacing as 401 so the worker/UI can react.
    if (/invalid_grant|invalid_credentials|unauthorized|token.*expired/i.test(err.message)) {
      res.status(401).json({ error: err.message });
      return;
    }
    res.status(500).json({ error: err.message });
  }
});

/** GET /api/winin/emails/preview — read-only preview of the latest unread emails
 *  from the connected Winin inbox, classified by the source router. Does NOT
 *  mark messages read, does NOT create proposals, does NOT call Citrix.
 *  Purpose: confirm the OAuth connection works and surface the routing verdict
 *  on real production data before wiring up the full email→proposal pipeline.
 *
 *  Auth: session (operator-triggered from the dashboard). Returns:
 *    { fetched, routed: [{ source|null, quarantine|null, from, subject, receivedAt, messageId }] }
 */
app.get('/api/winin/emails/preview', requireSessionUser, async (req, res) => {
  try {
    const src = await getWininDepositSource();
    if (!src) {
      res.status(404).json({ error: 'No deposit inbox configured. Connect one first.' });
      return;
    }
    if (!(await hasToken(src.userId, src.accountId))) {
      res.status(401).json({ error: `OAuth token missing for ${src.address} — reconnect required.` });
      return;
    }
    const limit = req.query.limit ? Math.min(100, Math.max(1, Number(req.query.limit) || 25)) : 25;

    const accounts = await getUserAccountsMongo(src.userId);
    const account  = accounts.find(a => a._id === src.accountId);
    if (!account) {
      res.status(500).json({ error: `deposit source account ${src.accountId} no longer registered — reconfigure.` });
      return;
    }

    const emails = await fetchWorkerDepositEmails(src.userId, {
      id:           account._id,
      email:        account.address,
      label:        account.label,
      businessLine: account.businessLine,
      active:       true,
      provider:     account.provider,
    }, limit);

    // Pure routing pass. routeDepositEmail never throws and always returns a
    // verdict; we surface { source, quarantine } so the operator can see at
    // a glance which emails would flow into ATH-Móvil / Cash App parsers and
    // which would be quarantined as unknown_sender etc.
    const routed = emails.map(e => {
      const verdict = routeDepositEmail({
        message_id:  e.id,
        thread_id:   '',                  // not used by router
        from:        e.from,
        subject:     e.subject,
        raw_eml:     '',
        received_at: e.receivedAt,
      } as any);
      return {
        messageId:  e.id,
        from:       e.from,
        subject:    e.subject,
        receivedAt: e.receivedAt,
        source:     verdict.source,
        quarantine: verdict.quarantine,
      };
    });

    // Cross-reference the inbox against the ledger so the operator can see at
    // a glance which previewed emails have already been turned into deposit
    // proposals and what stage of the lifecycle each one is at.
    //
    // Two layers join in here:
    //   1. winin_customers.transactions[] — the proposal (status pill,
    //      ledger-of-record for what the operator approved). Joined by
    //      emailId == Gmail messageId.
    //   2. winin_deposit_events — the durable WAL written by the deposit
    //      LangGraph (Phase A+C). Joined by idempotencyKey, which is
    //      embedded in the proposal once the graph short-circuits or
    //      completes. Surfacing it here is what closes the loop on
    //      "I don't see a status for if the email has been processed."
    const messageIds = routed.map(r => r.messageId).filter(Boolean);
    const proposalByEmail = await getWininProposalsByEmailIds(messageIds);
    const idempotencyKeys: string[] = [];
    for (const p of proposalByEmail.values()) {
      const k = (p as any).idempotencyKey as string | undefined;
      if (k) idempotencyKeys.push(k);
    }
    const ledgerByKey = new Map<string, { status: string; reasonCode: string | null; ledgerRef: string | null; balanceAfter: number | null; recoverySource: string | null }>();
    if (idempotencyKeys.length > 0) {
      try {
        // audit_store exports `wininDepositsCol` (returns the
        // winin_deposit_events WAL — name collision with store.ts is
        // historical; imported with an alias here to avoid confusion).
        const { wininDepositsCol: wininDepositEventsCol } = await import('./winin/audit_store.js');
        const evCol = await wininDepositEventsCol();
        const evs = await evCol.find({ idempotencyKey: { $in: idempotencyKeys } }).toArray();
        for (const ev of evs as any[]) {
          ledgerByKey.set(ev.idempotencyKey, {
            status:          ev.status,
            reasonCode:      ev.reasonCode ?? null,
            ledgerRef:       ev.ledgerRef ?? null,
            balanceAfter:    ev.balanceAfter ?? null,
            recoverySource:  ev.recoverySource ?? null,
          });
        }
      } catch (err: any) {
        // Ledger-layer lookup is best-effort; if it fails, fall back to the
        // proposal status alone rather than 500ing the whole preview.
        console.warn('[/api/winin/emails/preview] ledger lookup failed:', err.message);
      }
    }

    const enriched = routed.map(r => {
      const p = proposalByEmail.get(r.messageId);
      if (!p) return { ...r, processed: null };
      const idempotencyKey = (p as any).idempotencyKey ?? null;
      const ledger = idempotencyKey ? ledgerByKey.get(idempotencyKey) ?? null : null;
      return {
        ...r,
        processed: {
          proposalId:     p._id,
          status:         p.status,                           // pending|approved|executed|failed|rejected
          depositAmount:  p.approvedAmount ?? p.extracted?.amount ?? null,
          txId:           p.execution?.txId ?? null,
          balanceBefore:  p.execution?.balanceBefore ?? null,
          balanceAfter:   p.execution?.balanceAfter ?? null,
          executedAt:     p.execution?.executedAt ?? null,
          executionError: p.execution?.error ?? null,
          rejectionReason: p.rejectionReason ?? null,
          idempotencyKey,
          ledger,                                             // null if no WAL row yet
        },
      };
    });

    res.json({ fetched: enriched.length, address: src.address, routed: enriched });
  } catch (err: any) {
    console.error('[/api/winin/emails/preview]', err.message);
    if (/invalid_grant|invalid_credentials|unauthorized|token.*expired/i.test(err.message)) {
      res.status(401).json({ error: err.message });
      return;
    }
    res.status(500).json({ error: err.message });
  }
});

/** GET /api/winin/poller/status — diagnostic. Surfaced under the dashboard so
 *  the operator can see the autonomous poller's health + last-tick result. */
app.get('/api/winin/poller/status', requireSessionUser, async (_req, res) => {
  res.json(getWininPollerStatus());
});

/** GET /api/winin/reconcile/status — latest result from the reconcile poller.
 *  The dashboard's backlog tile reads this to surface "last reconcile X min
 *  ago, Y matched" alongside the local-pending count. When
 *  endpointImplemented=false on the result, the UI explains that the
 *  sidecar's /list-recent-deposits isn't wired yet and the local backlog
 *  count is a best-effort upper bound. */
app.get('/api/winin/reconcile/status', requireSessionUser, async (_req, res) => {
  res.json(getLatestReconcileResult());
});

/** POST /api/winin/reconcile/force — operator-triggered one-shot reconcile.
 *  Same code path as the periodic sweep; respects single-flight. */
app.post('/api/winin/reconcile/force', requireSessionUser, async (_req, res) => {
  try {
    const result = await forceReconcileNow();
    res.json(result);
  } catch (err: any) {
    res.status(500).json({ error: err?.message ?? String(err) });
  }
});

/** POST /api/winin/emails/process-now — force an immediate sweep (bypasses the
 *  poller's cadence). The deposit-ingest LangGraph runs the same as the
 *  scheduled tick; single-flight protection prevents overlap with a tick that
 *  may have just started. Operator-initiated; rarely needed in normal
 *  operation (the poller runs every 180s by default). */
app.post('/api/winin/emails/process-now', requireSessionUser, async (_req, res) => {
  try {
    const r = await runDepositIngestSweepOnce();
    res.json({
      fetched:      r.fetched,
      created:      r.byOutcome.created,
      updated:      r.byOutcome.updated,
      savedUnread:  r.byOutcome.saved_unread,
      quarantined:  r.byOutcome.quarantined,
      parseFailed:  r.byOutcome.parse_failed,
      duplicate:    r.byOutcome.duplicate,
      submitFailed: r.byOutcome.submit_failed,
      skipped:      r.skipped,
      errorMessage: r.errorMessage,
    });
  } catch (err: any) {
    console.error('[/api/winin/emails/process-now]', err.message);
    res.status(500).json({ error: err.message });
  }
});

/**
 * POST /api/winin/admin/backfill-inbox — one-shot historical backfill.
 *
 * Walks every message in the configured Winin inbox matching known
 * deposit-sender domains (paginated, hard-capped at 5000), runs the
 * deposit-ingest graph for each with a NO-OP markRead callback (historical
 * emails do not have their Gmail labels touched), and reports aggregate
 * counts. Idempotent — the graph's check_idempotency short-circuits
 * already-ingested messages by transaction id.
 *
 * Intended to be invoked once after the parser/router fixes ship, to
 * populate `winin_customers` from inbox history. The autonomous poller
 * continues to process new unread emails going forward.
 */
app.post('/api/winin/admin/backfill-inbox', requireSessionUser, async (req, res) => {
  try {
    const hardCap = Math.max(1, Math.min(5000, Number(req.query.cap ?? 5000)));
    const src = await getWininDepositSource();
    if (!src) { res.status(404).json({ error: 'no winin deposit source configured' }); return; }
    if (!(await hasToken(src.userId, src.accountId))) {
      res.status(401).json({ error: 'OAuth token missing/revoked for the deposit inbox' });
      return;
    }
    const accounts = await getUserAccountsMongo(src.userId);
    const account  = accounts.find(a => a._id === src.accountId);
    if (!account) { res.status(404).json({ error: `account ${src.accountId} not in user_accounts` }); return; }

    const { fetchAllInboxDepositEmails } = await import('./winin/emails.js');
    const { runDepositIngestGraph } = await import('./winin/deposit-ingest-graph.js');

    const startedAt = new Date();
    const emails = await fetchAllInboxDepositEmails(src.userId, {
      id:           account._id,
      email:        account.address,
      label:        account.label,
      businessLine: account.businessLine,
      active:       true,
      provider:     account.provider,
    }, hardCap);

    // Process sequentially — the graph's writes hit Mongo, sequential keeps
    // the load predictable and the log line readable. Concurrency could be
    // added later if 5000 messages takes too long; ATH-Móvil cadence makes
    // it unlikely to need.
    const counts: Record<string, number> = {
      created: 0, updated: 0, saved_unread: 0, quarantined: 0,
      parse_failed: 0, duplicate: 0, submit_failed: 0, refund_recognized: 0,
    };
    const noopMarkRead = async (_: string) => {};   // historical: do NOT touch Gmail labels

    for (const e of emails) {
      const r = await runDepositIngestGraph({
        messageId:  e.id,
        from:       e.from,
        subject:    e.subject,
        body:       e.body ?? '',
        receivedAt: e.receivedAt,
        markRead:   noopMarkRead,
      });
      counts[r.outcome] = (counts[r.outcome] ?? 0) + 1;
    }

    const finishedAt = new Date();
    console.log(
      `[winin-backfill] done in ${(finishedAt.getTime() - startedAt.getTime()) / 1000}s; ` +
      `fetched=${emails.length} ${Object.entries(counts).map(([k, v]) => `${k}=${v}`).join(' ')}`,
    );
    res.json({
      startedAt: startedAt.toISOString(),
      finishedAt: finishedAt.toISOString(),
      durationSec: Math.round((finishedAt.getTime() - startedAt.getTime()) / 1000),
      fetched: emails.length,
      hardCap,
      counts,
    });
  } catch (err: any) {
    console.error('[/api/winin/admin/backfill-inbox]', err.message);
    res.status(500).json({ error: err.message });
  }
});

/** POST /api/winin/emails/:messageId/processed — mark a Gmail msg read. */
app.post('/api/winin/emails/:messageId/processed', async (req, res) => {
  const messageId = String(req.params.messageId);
  try {
    const src = await getWininDepositSource();
    if (!src) {
      res.status(404).json({ error: 'No deposit inbox configured' });
      return;
    }
    await markGmailMessageRead(src.userId, src.accountId, messageId);
    res.json({ ok: true, messageId });
  } catch (err: any) {
    console.error(`[/api/winin/emails/${messageId}/processed]`, err.message);
    res.status(500).json({ error: err.message });
  }
});


// ─── Menu items endpoint ─────────────────────────────────────────────────────
// Lightweight endpoint for the Menu agent dashboard — top items only, no BI overhead.

app.use('/api/menu', requireAuth);

app.get('/api/menu/items', async (req, res) => {
  const cached = cacheGet('menu:items');
  if (cached) { res.json(cached); return; }
  try {
    const today = todayBusinessDate();
    const d7    = dateToBusinessDate(new Date(Date.now() - 7  * 24 * 60 * 60 * 1000));
    const d28   = dateToBusinessDate(new Date(Date.now() - 28 * 24 * 60 * 60 * 1000));
    const [items28, items7, itemsToday] = await Promise.all([
      getTopItems(d28, today, 20).catch(() => []),
      getTopItems(d7,  today, 15).catch(() => []),
      getTopItems(today, today, 10).catch(() => []),
    ]);
    const toN = (v: any) => v != null ? Number(v) : 0;
    const mapItems = (rows: any[]) => rows.map(r => ({
      item:         r.item,
      category:     r.category || '',
      totalQty:     toN(r.totalQty),
      totalRevenue: toN(r.totalRevenue),
    }));
    const result = {
      topItems:      mapItems(items28 as any[]),
      topItemsWeek:  mapItems(items7  as any[]),
      topItemsToday: mapItems(itemsToday as any[]),
      dateRange: { from: d28, to: today },
      building: false,
      fetchedAt: new Date().toISOString(),
    };
    // If no MenuItem data exists yet, kick off a background ingest and signal the UI
    if (result.topItems.length === 0) {
      console.log('[/api/menu/items] No MenuItem nodes — triggering background backfill');
      backfillHistory(7).catch(e => console.error('[menu-backfill]', e.message));
      result.building = true;
    }
    if (!result.building) cacheSet('menu:items', result, 10 * 60 * 1000); // cache only when we have data
    res.json(result);
  } catch (err: any) {
    console.error('[/api/menu/items] Error:', err.message);
    res.status(500).json({ detail: err.message });
  }
});

// ─── Email account setup ──────────────────────────────────────────────────────

app.get('/auth/setup', async (req, res) => {
  if (!req.session.user) { res.redirect('/'); return; }

  const user = req.session.user;
  const accounts = await getUserAccounts(user.userId);

  const rows = (await Promise.all(accounts.map(async a => {
    const isOutlook = a.provider === 'outlook';
    const authorized = isOutlook
      ? await hasOutlookToken(user.userId, a.id)
      : await hasToken(user.userId, a.id);
    const icon = authorized ? '\u2705' : '\u274C';
    const providerBadge = isOutlook
      ? `<span style="font-size:0.7rem;background:rgba(0,120,212,0.2);color:#4da6ff;padding:2px 7px;border-radius:4px;font-weight:700">OUTLOOK</span>`
      : `<span style="font-size:0.7rem;background:rgba(234,67,53,0.2);color:#f47a7a;padding:2px 7px;border-radius:4px;font-weight:700">GMAIL</span>`;
    const status = authorized
      ? `<span style="color:#00b894">Connected</span>`
      : `<span style="color:#f47a7a">No token</span>`;
    return `<tr style="border-bottom:1px solid rgba(255,255,255,0.06)">
      <td style="padding:12px 16px">${icon}</td>
      <td style="padding:12px 16px;font-weight:600">${a.label} ${providerBadge}</td>
      <td style="padding:12px 16px;color:rgba(255,255,255,0.5);font-size:0.85rem">${a.email}</td>
      <td style="padding:12px 16px">${status}</td>
    </tr>`;
  }))).join('');

  const gmailUrl = getAuthUrl(user.userId);
  const outlookUrl = getMicrosoftAuthUrl(user.userId);

  res.send(`<!DOCTYPE html>
<html>
<head>
  <title>Email Setup</title>
  <link href="https://fonts.googleapis.com/css2?family=Nunito:wght@400;600;700;900&display=swap" rel="stylesheet">
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: Nunito, sans-serif; background: #1e1e2e; color: white; min-height: 100vh; padding: 2rem; }
    h1 { font-size: 1.4rem; margin-bottom: 0.5rem; }
    p { color: rgba(255,255,255,0.5); margin-bottom: 2rem; font-size: 0.9rem; }
    table { width: 100%; border-collapse: collapse; background: rgba(255,255,255,0.04); border-radius: 12px; overflow: hidden; }
    th { text-align: left; padding: 10px 16px; font-size: 0.7rem; text-transform: uppercase; letter-spacing: 1px; color: rgba(255,255,255,0.3); background: rgba(255,255,255,0.06); }
    a { color: #f47a7a; }
    .back { display:inline-block; margin-bottom:1.5rem; color: rgba(255,255,255,0.4); text-decoration:none; font-size:0.85rem; }
    .back:hover { color: white; }
    .actions { display:flex; gap:0.75rem; margin-top:1.5rem; flex-wrap:wrap; }
    .btn-add { display:inline-flex; align-items:center; gap:0.5rem; background:#dd3333; color:white; padding:10px 20px; border-radius:8px; text-decoration:none; font-weight:600; }
    .btn-ms { display:inline-flex; align-items:center; gap:0.5rem; background:rgba(0,120,212,0.2); border:1px solid rgba(0,120,212,0.4); color:white; padding:10px 20px; border-radius:8px; text-decoration:none; font-weight:600; }
    .btn-ms:hover { background:rgba(0,120,212,0.35); }
  </style>
</head>
<body>
  <a href="/dashboard.html" class="back">&larr; Back to Command Center</a>
  <h1>&#9993; Your Email Accounts</h1>
  <p>Connected Gmail and Outlook accounts. Add accounts to expand the Email agent's access.</p>
  ${accounts.length > 0 ? `<table>
    <thead><tr><th></th><th>Account</th><th>Email</th><th>Status</th></tr></thead>
    <tbody>${rows}</tbody>
  </table>` : '<p style="color:rgba(255,255,255,0.4)">No accounts connected yet.</p>'}
  <div class="actions">
    <a href="${gmailUrl}" class="btn-add">
      <svg width="16" height="16" viewBox="0 0 48 48"><path fill="#EA4335" d="M24 9.5c3.54 0 6.71 1.22 9.21 3.6l6.85-6.85C35.9 2.38 30.47 0 24 0 14.62 0 6.51 5.38 2.56 13.22l7.98 6.19C12.43 13.72 17.74 9.5 24 9.5z"/><path fill="#4285F4" d="M46.98 24.55c0-1.57-.15-3.09-.38-4.55H24v9.02h12.94c-.58 2.96-2.26 5.48-4.78 7.18l7.73 6c4.51-4.18 7.09-10.36 7.09-17.65z"/><path fill="#FBBC05" d="M10.53 28.59c-.48-1.45-.76-2.99-.76-4.59s.27-3.14.76-4.59l-7.98-6.19C.92 16.46 0 20.12 0 24c0 3.88.92 7.54 2.56 10.78l7.97-6.19z"/><path fill="#34A853" d="M24 48c6.48 0 11.93-2.13 15.89-5.81l-7.73-6c-2.15 1.45-4.92 2.3-8.16 2.3-6.26 0-11.57-4.22-13.47-9.91l-7.98 6.19C6.51 42.62 14.62 48 24 48z"/></svg>
      + Add Gmail Account
    </a>
    <a href="${outlookUrl}" class="btn-ms">
      <svg width="16" height="16" viewBox="0 0 21 21"><rect x="1" y="1" width="9" height="9" fill="#F25022"/><rect x="11" y="1" width="9" height="9" fill="#7FBA00"/><rect x="1" y="11" width="9" height="9" fill="#00A4EF"/><rect x="11" y="11" width="9" height="9" fill="#FFB900"/></svg>
      + Add Outlook Account
    </a>
  </div>
</body>
</html>`);
});

// Google OAuth callback — for adding additional accounts
app.get('/auth/google/callback', async (req, res) => {
  const code = String(req.query.code || '');
  const state = String(req.query.state || '');

  if (!code || !state) {
    res.status(400).send('Missing code or state parameter');
    return;
  }

  // Parse state: "add:<userId>" or "add:<userId>:<tag>"
  // Supported tags:
  //   (none)   — link an account for general use (existing behavior)
  //   winin    — also mark this account as the Winin deposit source
  const stateParts = state.split(':');
  if (stateParts[0] !== 'add' || !stateParts[1]) {
    res.status(400).send('Malformed state parameter');
    return;
  }
  const userId    = stateParts[1];
  const stateTag  = stateParts[2] || '';
  if (!userId || !req.session.user || req.session.user.userId !== userId) {
    res.status(403).send('Invalid session. Please sign in again.');
    return;
  }

  try {
    // We need a temporary accountId — the callback will give us the actual email
    const tempAccountId = 'pending';
    const token = await handleCallback(code, userId, tempAccountId);
    const actualEmail = token.email || '';
    const accountId = emailToAccountId(actualEmail);

    // Re-save token under the correct accountId, then drop the placeholder so
    // we don't leak stale credentials of whoever last started an OAuth flow.
    const { saveToken } = await import('./email/oauth.js');
    await saveToken(userId, accountId, token);
    await deleteToken(userId, tempAccountId);

    // Register the account in MongoDB (source of truth) + Neo4j (graph ref)
    // Use the email as the business line so each inbox is grouped separately.
    // Clear any prior reauth-required state from a previous failed grant.
    const { upsertEmailAccount, markAccountHealthy } = await import('./db/mongo.js');
    await upsertEmailAccount({
      _id: accountId,
      userId,
      address: actualEmail,
      provider: 'gmail',
      label: actualEmail.split('@')[0],
      businessLine: actualEmail,
    });
    await markAccountHealthy(accountId);
    await write(EMAIL_QUERIES.registerEmailAccount, {
      userId,
      accountId,
      address: actualEmail,
      label: actualEmail.split('@')[0],
      businessLine: actualEmail,
    });

    invalidateCache(userId);

    // If the OAuth flow was initiated from the Winin setup UI (state tag
    // "winin"), also designate this newly-linked account as the deposit
    // source so the Sportsbook Finance tile + worker can find it.
    if (stateTag === 'winin') {
      await setWininDepositSource({
        userId,
        accountId,
        address:  actualEmail,
        provider: 'gmail',
      });
    }

    res.send(`<!DOCTYPE html>
<html>
<head>
  <title>Connected!</title>
  <link href="https://fonts.googleapis.com/css2?family=Nunito:wght@400;600;700;900&display=swap" rel="stylesheet">
  <style>body{font-family:Nunito,sans-serif;background:#1e1e2e;color:white;display:flex;align-items:center;justify-content:center;min-height:100vh;flex-direction:column;gap:1rem;}
  .card{background:rgba(255,255,255,0.06);border:1px solid rgba(255,255,255,0.1);border-radius:16px;padding:2rem 2.5rem;text-align:center;max-width:440px;}
  h2{font-size:1.3rem;margin-bottom:0.5rem;} p{color:rgba(255,255,255,0.5);font-size:0.9rem;}
  a{display:inline-block;margin-top:1.5rem;background:#dd3333;color:white;padding:8px 20px;border-radius:8px;text-decoration:none;font-weight:600;}</style>
</head>
<body>
  <div class="card">
    <div style="font-size:2.5rem;margin-bottom:1rem">&#9989;</div>
    <h2>Account connected!</h2>
    <p>Authorized as <strong>${actualEmail}</strong>.<br>The Email agent can now access this inbox.</p>
    <a href="/auth/setup">Back to Setup</a>
    &nbsp;
    <a href="/dashboard.html" style="background:rgba(255,255,255,0.08);border:1px solid rgba(255,255,255,0.12)">Open Command Center</a>
  </div>
</body>
</html>`);
  } catch (err: any) {
    res.status(500).send(`
      <body style="font-family:sans-serif;background:#1e1e2e;color:white;padding:2rem">
        <h2>&#10060; Authorization failed</h2>
        <p>${err.message}</p>
        <a href="/auth/setup" style="color:#f47a7a">Back to Setup</a>
      </body>`);
  }
});

// Outlook callback — for adding additional Outlook accounts when already logged in
app.get('/auth/outlook/callback', async (req, res) => {
  const code = String(req.query.code || '');
  const state = String(req.query.state || '');
  const error = String(req.query.error || '');

  if (error) {
    res.status(400).send(`<body style="font-family:sans-serif;background:#1e1e2e;color:white;padding:2rem">
      <h2>&#10060; Microsoft authorization cancelled</h2>
      <p>${req.query.error_description || error}</p>
      <a href="/auth/setup" style="color:#4da6ff">Back to Setup</a></body>`);
    return;
  }

  if (!code || !state) { res.status(400).send('Missing code or state'); return; }

  const userId = state.replace('add:', '');
  if (!userId || !req.session.user || req.session.user.userId !== userId) {
    res.status(403).send('Invalid session. Please sign in again.');
    return;
  }

  try {
    const token = await handleOutlookCallback(code, userId, 'pending');
    const actualEmail = token.email || '';
    const accountId = emailToAccountId(actualEmail);

    // Re-save under correct accountId, then drop the placeholder.
    const { saveOutlookToken } = await import('./email/outlook-oauth.js');
    await saveOutlookToken(userId, accountId, { ...token, email: actualEmail });
    await deleteOutlookToken(userId, 'pending');

    const { upsertEmailAccount, markAccountHealthy } = await import('./db/mongo.js');
    await upsertEmailAccount({
      _id: accountId,
      userId,
      address: actualEmail,
      provider: 'outlook',
      label: token.display_name || actualEmail.split('@')[0],
      businessLine: actualEmail,
    });
    await markAccountHealthy(accountId);
    await write(EMAIL_QUERIES.registerEmailAccount, {
      userId,
      accountId,
      address: actualEmail,
      label: token.display_name || actualEmail.split('@')[0],
      businessLine: actualEmail,
    });

    invalidateCache(userId);

    // Background: fetch last 50 Outlook emails immediately so they're ready
    const sessionUser = req.session.user!;
    getInbox(sessionUser.userId, sessionUser.name, { force: true })
      .then(() => console.log(`[outlook] Initial 50-email sync complete for ${actualEmail}`))
      .catch(e => console.warn(`[outlook] Initial sync failed for ${actualEmail}:`, e.message));

    res.send(`<!DOCTYPE html>
<html>
<head>
  <title>Outlook Connected!</title>
  <link href="https://fonts.googleapis.com/css2?family=Nunito:wght@400;600;700;900&display=swap" rel="stylesheet">
  <style>body{font-family:Nunito,sans-serif;background:#1e1e2e;color:white;display:flex;align-items:center;justify-content:center;min-height:100vh;flex-direction:column;gap:1rem;}
  .card{background:rgba(255,255,255,0.06);border:1px solid rgba(255,255,255,0.1);border-radius:16px;padding:2rem 2.5rem;text-align:center;max-width:440px;}
  h2{font-size:1.3rem;margin-bottom:0.5rem;} p{color:rgba(255,255,255,0.5);font-size:0.9rem;}
  a{display:inline-block;margin-top:1.5rem;background:#0078d4;color:white;padding:8px 20px;border-radius:8px;text-decoration:none;font-weight:600;}</style>
</head>
<body>
  <div class="card">
    <div style="font-size:2.5rem;margin-bottom:1rem">&#9989;</div>
    <h2>Outlook connected!</h2>
    <p>Authorized as <strong>${actualEmail}</strong>.<br>The Email agent can now access this inbox.</p>
    <a href="/auth/setup">Back to Setup</a>
    &nbsp;
    <a href="/dashboard.html" style="background:rgba(255,255,255,0.08);border:1px solid rgba(255,255,255,0.12)">Open Command Center</a>
  </div>
</body>
</html>`);
  } catch (err: any) {
    res.status(500).send(`
      <body style="font-family:sans-serif;background:#1e1e2e;color:white;padding:2rem">
        <h2>&#10060; Outlook authorization failed</h2>
        <p>${err.message}</p>
        <a href="/auth/setup" style="color:#4da6ff">Back to Setup</a>
      </body>`);
  }
});

// ─── Email agent routes ───────────────────────────────────────────────────────

app.post('/api/email/chat', async (req, res) => {
  try {
    const { message, history } = req.body;
    if (!message) { res.status(400).json({ detail: 'message is required' }); return; }
    const user = req.session.user!;
    const result = await handleEmailQuery(user.userId, user.name, message, history || []);
    res.json(result);
  } catch (err: any) {
    console.error('[/api/email/chat] Error:', err.message);
    res.status(500).json({ detail: err.message });
  }
});

app.get('/api/email/inbox', async (req, res) => {
  try {
    const user = req.session.user!;
    const force = req.query.refresh === 'true';
    const inbox = await getInbox(user.userId, user.name, { force });
    res.json({
      fetchedAt: inbox.fetchedAt,
      totalUnread: inbox.totalUnread,
      byAccount: inbox.byAccount,
      urgentCount: inbox.urgent.length,
      highCount: inbox.high.length,
      normalCount: inbox.normal.length,
      urgent: inbox.urgent.map(toSummaryItem),
      high: inbox.high.slice(0, 10).map(toSummaryItem),
      // Normal-priority rows: previously surfaced only as a count, which left
      // users with nothing to click once urgent + high were triaged. Now
      // rendered as actionable rows (capped to keep the payload bounded).
      normal: inbox.normal.slice(0, 30).map(toSummaryItem),
      reauthRequired: inbox.reauthRequired || [],
    });
  } catch (err: any) {
    console.error('[/api/email/inbox] Error:', err.message);
    res.status(500).json({ detail: err.message });
  }
});

// SSE variant of /api/email/inbox — emits one `progress` event per stage
// (loading-accounts → checking-tokens → fetching X → analyzing X → indexing X
// → done) so the dashboard can show what's happening in real time instead of
// a bare spinner. Final payload is delivered as a `complete` event with the
// same JSON shape as the non-streaming endpoint.
app.get('/api/email/inbox/stream', async (req, res) => {
  if (!req.session.user) {
    res.status(401).json({ error: 'not authenticated' });
    return;
  }
  const user = req.session.user;
  const force = req.query.refresh === 'true';

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  const sendEvent = (event: string, payload: unknown) => {
    res.write(`event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`);
    if (typeof (res as any).flush === 'function') (res as any).flush();
  };

  // Heartbeat so Cloud Run / proxies don't reap an idle connection mid-stream.
  const heartbeat = setInterval(() => res.write(': keep-alive\n\n'), 15_000);

  try {
    const inbox = await getInbox(user.userId, user.name, {
      force,
      onProgress: (evt) => sendEvent('progress', evt),
    });
    sendEvent('complete', {
      fetchedAt: inbox.fetchedAt,
      totalUnread: inbox.totalUnread,
      byAccount: inbox.byAccount,
      urgentCount: inbox.urgent.length,
      highCount: inbox.high.length,
      normalCount: inbox.normal.length,
      urgent: inbox.urgent.map(toSummaryItem),
      high: inbox.high.slice(0, 10).map(toSummaryItem),
      normal: inbox.normal.slice(0, 30).map(toSummaryItem),
      reauthRequired: inbox.reauthRequired || [],
    });
  } catch (err: any) {
    console.error('[/api/email/inbox/stream] Error:', err.message);
    sendEvent('error', { message: err.message || String(err) });
  } finally {
    clearInterval(heartbeat);
    res.end();
  }
});

app.get('/api/email/search', async (req, res) => {
  try {
    const q = String(req.query.q || '');
    if (!q) { res.status(400).json({ detail: 'q param required' }); return; }
    const results = searchInbox(req.session.user!.userId, q);
    res.json({ query: q, count: results.length, results: results.map(toSummaryItem) });
  } catch (err: any) {
    res.status(500).json({ detail: err.message });
  }
});

app.post('/api/email/refresh', (req, res) => {
  invalidateCache(req.session.user!.userId);
  res.json({ ok: true });
});

// User's registered email accounts
app.get('/api/email/accounts', async (req, res) => {
  try {
    const user = req.session.user!;
    const accounts = await getUserAccounts(user.userId);
    const enriched = await Promise.all(accounts.map(async a => {
      const tokenPresent = a.provider === 'outlook'
        ? await hasOutlookToken(user.userId, a.id)
        : await hasToken(user.userId, a.id);
      // tokenPresent = a row exists in `oauth_tokens` for this account.
      // The dashboard should treat needsReauth=true as "broken, click to reconnect"
      // even when the token row is still in Mongo (last fetch failed with auth error).
      return {
        ...a,
        hasToken: tokenPresent && !a.needsReauth,
        tokenFilePresent: tokenPresent,
      };
    }));
    res.json({
      accounts: enriched,
      addAccountUrl: getAuthUrl(user.userId),
      addOutlookUrl: getMicrosoftAuthUrl(user.userId),
    });
  } catch (err: any) {
    res.status(500).json({ detail: err.message });
  }
});

// Update account label or business line
app.patch('/api/email/accounts/:accountId', async (req, res) => {
  try {
    const user = req.session.user!;
    const { accountId } = req.params;
    const { label, businessLine } = req.body;

    // Verify the account belongs to this user
    const accounts = await getUserAccounts(user.userId);
    const account = accounts.find(a => a.id === accountId);
    if (!account) { res.status(404).json({ detail: 'Account not found' }); return; }

    const updates: Record<string, any> = {};
    if (label) updates.label = label;
    if (businessLine) updates.businessLine = businessLine;

    if (Object.keys(updates).length === 0) {
      res.status(400).json({ detail: 'Nothing to update' });
      return;
    }

    // Update MongoDB
    const { accountsCol } = await import('./db/mongo.js');
    const col = await accountsCol();
    await col.updateOne({ _id: accountId }, { $set: updates });

    // Update Neo4j ref
    const setClauses = Object.entries(updates).map(([k, v]) => `ea.${k} = $${k}`).join(', ');
    await write(`MATCH (ea:EmailAccount {accountId: $accountId}) SET ${setClauses}`, { accountId, ...updates });

    // Invalidate inbox cache so next fetch uses new labels
    invalidateCache(user.userId);

    res.json({ ok: true, updated: updates });
  } catch (err: any) {
    res.status(500).json({ detail: err.message });
  }
});

// Disconnect a single email account: deletes its OAuth token, removes the
// account doc + Neo4j ref, and busts the inbox cache. The user's Restaurant session
// stays alive — this is per-mailbox, not the same as /auth/logout.
app.delete('/api/email/accounts/:accountId', async (req, res) => {
  try {
    const user = req.session.user!;
    const { accountId } = req.params;

    const accounts = await getUserAccounts(user.userId);
    const account = accounts.find(a => a.id === accountId);
    if (!account) { res.status(404).json({ detail: 'Account not found' }); return; }

    if (account.provider === 'outlook') {
      await deleteOutlookToken(user.userId, accountId);
    } else {
      await deleteToken(user.userId, accountId);
    }

    const { accountsCol } = await import('./db/mongo.js');
    const col = await accountsCol();
    await col.deleteOne({ _id: accountId });

    await write('MATCH (ea:EmailAccount {accountId: $accountId}) DETACH DELETE ea', { accountId });

    invalidateCache(user.userId);

    console.log(`[email] Disconnected ${account.provider} account ${account.email} (${accountId}) for ${user.email}`);
    res.json({ ok: true, disconnected: account.email });
  } catch (err: any) {
    res.status(500).json({ detail: err.message });
  }
});

// ─── Email open / draft / send ───────────────────────────────────────────────

// Fetch full message body (re-fetches from provider — body not stored in MongoDB)
app.get('/api/email/message/:accountId/:uid', async (req, res) => {
  try {
    const user = req.session.user!;
    const { accountId, uid } = req.params;
    const accounts = await getUserAccounts(user.userId);
    const account = accounts.find(a => a.id === accountId);
    if (!account) { res.status(404).json({ detail: 'Account not found' }); return; }
    const msg = await fetchFullMessage(user.userId, accountId, uid, account.provider || 'gmail');
    res.json(msg);
  } catch (err: any) {
    console.error('[/api/email/message] Error:', err.message);
    res.status(500).json({ detail: err.message });
  }
});

// AI-draft a reply for a given email
app.post('/api/email/draft-reply', async (req, res) => {
  try {
    const user = req.session.user!;
    const { subject, from, fromName, body, summary, actionNeeded } = req.body as {
      subject: string; from: string; fromName: string;
      body: string; summary?: string; actionNeeded?: string;
    };

    const Anthropic = (await import('@anthropic-ai/sdk')).default;
    const ai = new Anthropic();

    const prompt = [
      `You are drafting a professional email reply on behalf of ${user.name}.`,
      ``,
      `Original email:`,
      `From: ${fromName || from} <${from}>`,
      `Subject: ${subject}`,
      `---`,
      body.slice(0, 2000),
      `---`,
      summary ? `AI summary: ${summary}` : '',
      actionNeeded && actionNeeded !== 'None' ? `Action needed: ${actionNeeded}` : '',
      ``,
      `Write a concise, professional reply. Be direct and warm. Do not include a subject line or salutation header — just the body text starting with the greeting. Sign off as ${user.name}.`,
    ].filter(Boolean).join('\n');

    const response = await ai.messages.create({
      model: 'claude-haiku-4-5-20251001',
      max_tokens: 512,
      messages: [{ role: 'user', content: prompt }],
    });

    const draft = response.content[0].type === 'text' ? response.content[0].text : '';
    res.json({ draft });
  } catch (err: any) {
    console.error('[/api/email/draft-reply] Error:', err.message);
    res.status(500).json({ detail: err.message });
  }
});

// Send a reply
app.post('/api/email/send-reply', async (req, res) => {
  const user = req.session.user!;
  const { accountId, uid, to, subject, threadId, messageId, replyBody, provider } = req.body as {
    accountId: string; uid: string; to: string; subject: string;
    threadId: string; messageId?: string; replyBody: string; provider: string;
  };

  if (!replyBody?.trim()) { res.status(400).json({ detail: 'replyBody is required' }); return; }

  const accounts = await getUserAccounts(user.userId);
  const account = accounts.find(a => a.id === accountId);
  if (!account) { res.status(404).json({ detail: 'Account not found' }); return; }

  try {
    await sendReply(user.userId, accountId, uid, provider || account.provider || 'gmail', {
      to,
      subject,
      threadId,
      messageId,
      replyBody,
      fromEmail: account.email,
    });

    // Mark the source email as replied so it disappears from the inbox view.
    // Bust the user's inbox cache so the next render reflects it immediately.
    const { markEmailReplied } = await import('./db/mongo.js');
    await markEmailReplied(uid, user.userId);
    invalidateCache(user.userId);

    console.log(`[email] Reply sent via ${provider} for ${user.email} → ${to} (uid=${uid})`);
    res.json({ ok: true, repliedAt: new Date().toISOString() });
  } catch (err: any) {
    const errMsg: string = err?.message || String(err);
    const isAuthError = /invalid_grant|invalid_credentials|401|unauthorized|token.*expired|refresh.*failed/i.test(errMsg);
    console.error(`[/api/email/send-reply] ${isAuthError ? 'AUTH' : 'ERROR'} for ${accountId}:`, errMsg);

    if (isAuthError) {
      // Persist the auth-failure state so the dashboard can surface "Reconnect"
      // on this account, instead of pretending the send merely failed.
      const { markAccountNeedsReauth } = await import('./db/mongo.js');
      await markAccountNeedsReauth(accountId, errMsg).catch(() => {});
      res.status(401).json({
        error: 'reauth_required',
        accountId,
        accountAddress: account.email,
        detail: 'OAuth token for this account is no longer valid. Reconnect the account from the email setup page.',
      });
      return;
    }

    res.status(500).json({ detail: errMsg });
  }
});

// Mark an email as dismissed (user closed the dialog without replying). Mirrors
// the post-send markEmailReplied path — same auto-disappear contract, never
// touches the source mailbox.
app.post('/api/email/dismiss', async (req, res) => {
  try {
    const user = req.session.user!;
    const { accountId, uid } = req.body as { accountId: string; uid: string };
    if (!uid) { res.status(400).json({ detail: 'uid is required' }); return; }

    const accounts = await getUserAccounts(user.userId);
    const account = accounts.find(a => a.id === accountId);
    if (!account) { res.status(404).json({ detail: 'Account not found' }); return; }

    const { markEmailDismissed } = await import('./db/mongo.js');
    await markEmailDismissed(uid, user.userId);
    invalidateCache(user.userId);

    res.json({ ok: true, dismissedAt: new Date().toISOString() });
  } catch (err: any) {
    res.status(500).json({ detail: err.message });
  }
});

function toSummaryItem(e: import('./email/types.js').TriagedEmail) {
  return {
    uid: e.uid,
    accountId: e.accountId,
    accountLabel: e.accountLabel,
    businessLine: e.businessLine,
    from: e.from,
    fromName: e.fromName,
    subject: e.subject,
    snippet: e.snippet,
    receivedAt: e.receivedAt,
    isRead: e.isRead,
    hasAttachments: e.hasAttachments,
    priority: e.priority,
    category: e.category,
    summary: e.summary,
    actionNeeded: e.actionNeeded,
    suggestedReply: e.suggestedReply,
    tags: e.tags,
    notifyWhatsApp: e.notifyWhatsApp,
  };
}

// Team task endpoint
app.post('/api/team', async (req, res) => {
  try {
    const { goal } = req.body;
    if (!goal) { res.status(400).json({ detail: 'goal is required' }); return; }
    const result = await handleTeamTask(goal, req.session.user!.name);
    res.json({ result });
  } catch (err: any) {
    console.error('[/api/team] Error:', err.message);
    res.status(500).json({ detail: err.message });
  }
});

// ─── Finance Dashboard API ───────────────────────────────────────────────────

app.use('/api/finance', requireAuth);

app.get('/api/finance/dashboard', async (req, res) => {
  const cached = cacheGet('finance:dashboard');
  if (cached) { res.json(cached); return; }

  try {
    const todayNum  = todayBusinessDate();
    const todayDate = new Date();

    // Week start: Monday of current week
    const dow       = todayDate.getDay(); // 0=Sun, 1=Mon
    const daysToMon = dow === 0 ? 6 : dow - 1;
    const weekStartD = new Date(todayDate);
    weekStartD.setDate(todayDate.getDate() - daysToMon);
    const weekStartNum = dateToBusinessDate(weekStartD);

    // Month start: 1st of current month
    const monthStartD   = new Date(todayDate.getFullYear(), todayDate.getMonth(), 1);
    const monthStartNum = dateToBusinessDate(monthStartD);

    const todayIso      = toastDateToIso(todayNum);
    const weekStartIso  = toastDateToIso(weekStartNum);
    const monthStartIso = toastDateToIso(monthStartNum);

    const { sumLaborAllBakeriesByDay } = await import('./bakery/labor_store.js');

    const [
      rankingToday, rankingWeek, rankingMonth,
      topItems, trend,
      r365WeekRows, r365MonthRows,
      toastLaborWeek, toastLaborMonth, toastLaborToday,
    ] = await Promise.all([
      getLocationRanking(todayNum, todayNum).catch(() => []),
      getLocationRanking(weekStartNum, todayNum).catch(() => []),
      getLocationRanking(monthStartNum, todayNum).catch(() => []),
      getTopItems(monthStartNum, todayNum, 10).catch(() => []),
      getRevenueTrend(weekStartNum, todayNum).catch(() => []),
      getR365RowsInRange(weekStartIso, todayIso).catch(() => []),
      getR365RowsInRange(monthStartIso, todayIso).catch(() => []),
      sumLaborAllBakeriesByDay(String(weekStartNum),  String(todayNum)).catch(() => []),
      sumLaborAllBakeriesByDay(String(monthStartNum), String(todayNum)).catch(() => []),
      sumLaborAllBakeriesByDay(String(todayNum),      String(todayNum)).catch(() => []),
    ]);

    // Build per-location labor totals from Toast (the source of truth for 2026+).
    // Map: location → { laborCost, regularHours, overtimeHours, liveOnClock }.
    function aggregateToastLabor(rows: { location: string; laborCost: number; regularHours: number; overtimeHours: number; liveOnClock: number }[]) {
      const out: Record<string, { laborCost: number; regularHours: number; overtimeHours: number; liveOnClock: number }> = {};
      for (const r of rows) {
        if (!out[r.location]) out[r.location] = { laborCost: 0, regularHours: 0, overtimeHours: 0, liveOnClock: 0 };
        out[r.location].laborCost     += r.laborCost;
        out[r.location].regularHours  += r.regularHours;
        out[r.location].overtimeHours += r.overtimeHours;
        out[r.location].liveOnClock   += r.liveOnClock;
      }
      return out;
    }
    const toastLaborByLocWeek  = aggregateToastLabor(toastLaborWeek);
    const toastLaborByLocMonth = aggregateToastLabor(toastLaborMonth);
    const toastLaborByLocToday = aggregateToastLabor(toastLaborToday);

    // Summarize a Toast ranking result into totals
    function rankSum(rows: any[]) {
      const rev    = rows.reduce((s: number, r: any) => s + Number(r.totalRevenue || 0), 0);
      const orders = rows.reduce((s: number, r: any) => s + Number(r.totalOrders  || 0), 0);
      const tips   = rows.reduce((s: number, r: any) => s + Number(r.totalTips    || 0), 0);
      return {
        totalRevenue: Math.round(rev * 100) / 100,
        totalOrders:  orders || null,
        avgCheck:     orders > 0 ? Math.round(rev / orders * 100) / 100 : null,
        totalTips:    tips   || null,
      };
    }

    // Summarize labor for a window. Prefers Toast (live, 3-min cadence) and
    // falls back to R365 only when Toast has no data (Restaurant stopped recording
    // labor in R365 in 2022, so this fallback is mostly historical).
    function laborSumPreferToast(
      toastByLoc: Record<string, { laborCost: number }>,
      r365Rows:   any[],
      revenueRows: any[],
    ) {
      const toastTotal = Object.values(toastByLoc).reduce((s, v) => s + v.laborCost, 0);
      if (toastTotal > 0) {
        // Use Toast labor + Toast revenue (totalRevenue already in revenueRows from Neo4j)
        const netSales = revenueRows.reduce((s: number, r: any) => s + Number(r.totalRevenue || 0), 0);
        return {
          laborPct:    netSales > 0 ? Math.round((toastTotal / netSales) * 10000) / 100 : null,
          laborCost:   Math.round(toastTotal * 100) / 100,
          laborSource: 'toast' as const,
        };
      }
      // Fallback: R365 derived
      let laborCost = 0, netSales = 0;
      for (const r of r365Rows) { laborCost += r.laborCost || 0; netSales += r.netSales || 0; }
      return {
        laborPct:    netSales > 0 ? Math.round((laborCost / netSales) * 10000) / 100 : null,
        laborCost:   Math.round(laborCost * 100) / 100,
        laborSource: laborCost > 0 ? 'r365' as const : 'unavailable' as const,
      };
    }

    // Today: read from Neo4j only. The bakery poller (src/bakery/poller.ts)
    // ingests Toast every 15 min — until then the Today KPIs surface zero/null
    // and the tile shows "—". The previous live-Toast fallback paginated
    // /ordersBulk for all 15 stores synchronously and could take 60–90s,
    // breaking the AJAX-tile UX (slow first paint, repeated cache misses
    // because the live path could only cache 30s).
    const todayRows = rankingToday as any[];
    const todayIsLive = false;

    const windowToday: any = { ...rankSum(todayRows),    ...laborSumPreferToast(toastLaborByLocToday, [],            todayRows) };
    const windowWeek: any  = { ...rankSum(rankingWeek),  ...laborSumPreferToast(toastLaborByLocWeek,  r365WeekRows,  rankingWeek),  weekStart:  weekStartNum  };
    const windowMonth: any = { ...rankSum(rankingMonth), ...laborSumPreferToast(toastLaborByLocMonth, r365MonthRows, rankingMonth), monthStart: monthStartNum };

    // ── Enrich month ranking for the location table ──────────────────────────
    const r365MonthByLocation: Record<string, { laborCost: number; netSales: number; guestCount: number; laborHours: number; days: number }> = {};
    for (const row of r365MonthRows) {
      if (!r365MonthByLocation[row.location]) {
        r365MonthByLocation[row.location] = { laborCost: 0, netSales: 0, guestCount: 0, laborHours: 0, days: 0 };
      }
      const agg = r365MonthByLocation[row.location];
      agg.laborCost  += row.laborCost  || 0;
      agg.netSales   += row.netSales   || 0;
      agg.guestCount += row.guestCount || 0;
      agg.laborHours += row.laborHours || 0;
      agg.days       += 1;
    }

    let dataSource: 'toast' | 'r365' | 'live-toast' = 'toast';
    let enrichedRanking: any[];

    if (rankingMonth.length > 0) {
      // Toast Neo4j has data — enrich with Toast labor (preferred) or R365 labor (fallback).
      enrichedRanking = rankingMonth.map((r: any) => {
        const toastLab = toastLaborByLocMonth[r.location];
        const r365agg  = r365MonthByLocation[r.location];
        const totalRev = r.totalRevenue != null ? Number(r.totalRevenue) : null;

        let laborPct:    number | null;
        let laborCost:   number | null;
        let laborHours:  number | null;
        let laborSource: 'toast' | 'r365' | 'unavailable';
        let liveOnClock: number | null = null;

        if (toastLab && toastLab.laborCost > 0 && totalRev && totalRev > 0) {
          laborCost   = Math.round(toastLab.laborCost * 100) / 100;
          laborHours  = Math.round((toastLab.regularHours + toastLab.overtimeHours) * 100) / 100;
          laborPct    = Math.round((toastLab.laborCost / totalRev) * 10000) / 100;
          laborSource = 'toast';
          liveOnClock = toastLab.liveOnClock;
        } else if (r365agg && r365agg.netSales > 0 && r365agg.laborCost > 0) {
          laborCost   = Math.round(r365agg.laborCost  * 100) / 100;
          laborHours  = Math.round(r365agg.laborHours * 100) / 100;
          laborPct    = Math.round((r365agg.laborCost / r365agg.netSales) * 10000) / 100;
          laborSource = 'r365';
        } else {
          laborCost   = null;
          laborHours  = null;
          laborPct    = null;
          laborSource = 'unavailable';
        }

        return {
          location:     r.location,
          city:         r.city,
          totalOrders:  r.totalOrders  != null ? Number(r.totalOrders)  : null,
          totalRevenue: totalRev,
          avgCheck:     r.avgCheck     != null ? Number(r.avgCheck)     : null,
          totalTips:    r.totalTips    != null ? Number(r.totalTips)    : null,
          laborPct,
          laborCost,
          laborHours,
          laborSource,
          liveOnClock,
          netSales:     r365agg?.netSales   ?? null,
          guestCount:   r365agg?.guestCount ?? null,
          r365Days:     r365agg?.days       ?? 0,
        };
      });
    } else if (Object.keys(r365MonthByLocation).length > 0) {
      // Toast Neo4j not yet populated — derive ranking from R365
      dataSource = 'r365';
      enrichedRanking = Object.entries(r365MonthByLocation).map(([location, d]) => ({
        location,
        totalRevenue: Math.round(d.netSales * 100) / 100,
        totalOrders:  null,
        avgCheck:     null,
        totalTips:    null,
        laborPct:     d.netSales > 0 ? Math.round((d.laborCost / d.netSales) * 10000) / 100 : null,
        laborCost:    Math.round(d.laborCost * 100) / 100,
        laborHours:   Math.round(d.laborHours * 100) / 100,
        netSales:     Math.round(d.netSales * 100) / 100,
        guestCount:   d.guestCount,
        r365Days:     d.days,
      })).sort((a, b) => b.totalRevenue - a.totalRevenue);
    } else {
      // Both Neo4j and R365 are empty — surface an empty ranking. The poller
      // will populate Mongo + Neo4j on its 15m / 60m cadence; until then the
      // tile shows "syncing…". We do NOT hit Toast API synchronously here —
      // see comment above on `todayRows` for the rationale.
      enrichedRanking = [];
      dataSource = 'toast';
    }

    const totalRevenue   = enrichedRanking.reduce((s, r) => s + Number(r.totalRevenue || 0), 0);
    const totalOrders    = enrichedRanking.reduce((s, r) => s + Number(r.totalOrders  || 0), 0);
    const totalTips      = enrichedRanking.reduce((s, r) => s + Number(r.totalTips    || 0), 0);
    const chainLaborCost = enrichedRanking.reduce((s, r) => s + Number(r.laborCost    || 0), 0);
    const chainNetSales  = enrichedRanking.reduce((s, r) => s + Number(r.netSales     || 0), 0);
    const avgLaborPct    = chainNetSales > 0 ? Math.round((chainLaborCost / chainNetSales) * 10000) / 100 : null;

    // Inject today's live revenue into the weekly trend so the chart bar shows up.
    // Same pattern as ops dashboard — trend comes from Neo4j which won't have today yet.
    const trendArr = trend as any[];
    if (todayIsLive && windowToday.totalRevenue > 0) {
      const alreadyInTrend = trendArr.some((t: any) => t.date === todayNum);
      if (!alreadyInTrend) {
        trendArr.push({ date: todayNum, revenue: windowToday.totalRevenue, orders: windowToday.totalOrders ?? null });
        trendArr.sort((a: any, b: any) => a.date - b.date);
      }
    }

    const payload = {
      windows: { today: windowToday, week: windowWeek, month: windowMonth },
      summary: {
        totalRevenue,
        totalOrders:  totalOrders  || null,
        avgCheck:     totalOrders > 0 ? Math.round(totalRevenue / totalOrders * 100) / 100 : null,
        totalTips:    totalTips    || null,
        avgLaborPct,
        locations:    enrichedRanking.length,
        dateRange:    { from: monthStartNum, to: todayNum },
      },
      ranking:     enrichedRanking,
      trend:       trendArr,
      topItems,
      r365RowCount: r365MonthRows.length,
      dataSource,
      todayIsLive:  todayIsLive,
      fetchedAt:    new Date().toISOString(),
    };

    if (enrichedRanking.length > 0 || todayRows.length > 0) {
      const ttl = dataSource === 'toast' ? 60_000 : 20_000;
      cacheSet('finance:dashboard', payload, ttl);
    }
    res.json(payload);
  } catch (err: any) {
    console.error('[/api/finance/dashboard] Error:', err.message, err.stack?.split('\n')[1]);
    res.status(500).json({ error: err.message });
  }
});

// AI semantic insights — pre-canned VoyageAI vector queries for the finance dashboard
// Prescriptive Insights — rule-based detection + LLM-generated recommendation.
// Replaced the previous vector-search version (returned stale + non-actionable
// rows because vector similarity ≠ numerical extremes). See
// src/finance/insights_engine.ts for the rule definitions.
app.get('/api/finance/insights', async (req, res) => {
  const cached = cacheGet('finance:insights');
  if (cached) { res.json(cached); return; }
  try {
    const { getPrescriptiveInsights } = await import('./finance/insights_engine.js');
    const payload = await getPrescriptiveInsights({ perKindLimit: 3 });
    // 30 min cache — detection is cheap, LLM recommendations are the expensive bit.
    cacheSet('finance:insights', payload, 30 * 60 * 1000);
    res.json(payload);
  } catch (err: any) {
    console.error('[/api/finance/insights] Error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ─── Internal admin routes (no session auth, secret header required) ─────────

const INTERNAL_SECRET = process.env.INTERNAL_SECRET || '';

app.post('/api/admin/reembed', async (req, res) => {
  if (!INTERNAL_SECRET || req.headers['x-internal-secret'] !== INTERNAL_SECRET) {
    res.status(403).json({ error: 'Forbidden' });
    return;
  }
  res.json({ status: 'reembed started' });
  backfillAllOrderEmbeddings()
    .then(total => console.log(`[toast-reembed] Complete: ${total} orders embedded`))
    .catch(e => console.error('[toast-reembed] error:', e.message));
});

// Recovery for the close-on-dismiss rollout: clears dismissedAt on emails
// dismissed in the last N hours by the given user. Source mailbox untouched —
// dashboard-side flag only. Idempotent.
app.post('/api/admin/undismiss-recent', async (req, res) => {
  if (!INTERNAL_SECRET || req.headers['x-internal-secret'] !== INTERNAL_SECRET) {
    res.status(403).json({ error: 'Forbidden' });
    return;
  }
  let userId = String(req.query.userId || req.body?.userId || '');
  const email = String(req.query.email || req.body?.email || '').toLowerCase();
  const hoursBack = Number(req.query.hoursBack || req.body?.hoursBack || 2);
  if (!userId && !email) { res.status(400).json({ error: 'userId or email required' }); return; }
  if (!userId && email) {
    const { getDb } = await import('./db/mongo.js');
    const db = await getDb();
    // First try users (Google login email = User._id is the userId).
    const userDoc = await db.collection('users').findOne({ email });
    if (userDoc) {
      userId = String(userDoc._id);
    } else {
      // Fallback: connected mailbox address (a connected account, not the login).
      const acc = await db.collection('emailAccounts').findOne({ address: email });
      if (!acc) { res.status(404).json({ error: `no user or mailbox found for ${email}` }); return; }
      userId = (acc as any).userId;
    }
  }
  if (!Number.isFinite(hoursBack) || hoursBack <= 0 || hoursBack > 168) {
    res.status(400).json({ error: 'hoursBack must be a positive number ≤ 168' });
    return;
  }
  try {
    const { undismissRecent } = await import('./db/mongo.js');
    const restored = await undismissRecent(userId, hoursBack);
    invalidateCache(userId);
    console.log(`[admin/undismiss-recent] user=${userId} hours=${hoursBack} restored=${restored}`);
    res.json({ ok: true, restored, userId, hoursBack });
  } catch (err: any) {
    res.status(500).json({ error: err.message });
  }
});

// Token refresher: read current status (any logged-in user) or kick off an
// out-of-band sweep (internal secret required, since it touches every account).
app.get('/api/admin/token-refresher/status', (_req, res) => {
  res.json(getTokenRefresherStatus());
});

app.post('/api/admin/token-refresher/run', async (req, res) => {
  if (!INTERNAL_SECRET || req.headers['x-internal-secret'] !== INTERNAL_SECRET) {
    res.status(403).json({ error: 'Forbidden' });
    return;
  }
  try {
    const result = await runTokenRefresherOnce();
    res.json({ ok: true, result });
  } catch (err: any) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

// Backfill embeddings for Email nodes that are missing them
app.post('/api/admin/reembed-emails', async (req, res) => {
  if (!INTERNAL_SECRET || req.headers['x-internal-secret'] !== INTERNAL_SECRET) {
    res.status(403).json({ error: 'Forbidden' });
    return;
  }
  try {
    const { query: neo4jQuery } = await import('./graph/driver.js');
    const { embedEmailsBatch } = await import('./graph/embeddings.js');
    // Fetch all unembedded email nodes with their stored fields
    const unembedded = await neo4jQuery<{
      uid: string; subject: string; from: string; fromName: string;
      summary: string; category: string; actionRequired: string; tags: string[];
    }>(`MATCH (e:Email) WHERE e.embedding IS NULL
        RETURN e.uid AS uid, e.subject AS subject, e.from AS from,
               e.fromName AS fromName, e.summary AS summary,
               e.category AS category, e.actionRequired AS actionRequired,
               e.tags AS tags`, {});
    if (unembedded.length === 0) {
      res.json({ status: 'ok', embedded: 0, message: 'All emails already embedded' });
      return;
    }
    const embedded = await embedEmailsBatch(unembedded.map(e => ({
      uid: e.uid, subject: e.subject || '', from: e.from, fromName: e.fromName,
      summary: e.summary, category: e.category, actionRequired: e.actionRequired, tags: e.tags,
    })));
    console.log(`[admin-reembed-emails] Embedded ${embedded} emails`);
    res.json({ status: 'ok', embedded, total: unembedded.length });
  } catch (e: any) {
    res.status(500).json({ error: e.message });
  }
});

app.post('/api/admin/backfill', async (req, res) => {
  if (!INTERNAL_SECRET || req.headers['x-internal-secret'] !== INTERNAL_SECRET) {
    res.status(403).json({ error: 'Forbidden' });
    return;
  }
  const days = Number(req.body?.days) || 30;
  res.json({ status: 'backfill started', days });
  backfillHistory(days)
    .then(() => {
      cacheInvalidate('finance:dashboard');
      cacheInvalidate('ops:dashboard');
      cacheInvalidate('reports:insights');
      console.log(`[admin-backfill] Complete (${days} days), caches cleared`);
    })
    .catch(e => console.error('[admin-backfill] error:', e.message));
});

/**
 * Streaming SSE backfill endpoint — keeps Cloud Run instance alive for multi-hour runs.
 * Usage: curl -N -X GET "https://HOST/api/admin/backfill-stream?days=365" \
 *             -H "x-internal-secret: SECRET"
 * Streams one SSE event per day ingested, then embeds all new orders, clears caches.
 */
app.get('/api/admin/backfill-stream', async (req, res) => {
  if (!INTERNAL_SECRET || req.headers['x-internal-secret'] !== INTERNAL_SECRET) {
    res.status(403).json({ error: 'Forbidden' });
    return;
  }
  const days = Number(req.query.days) || 30;
  const skipDays = Number(req.query.skipDays) || 0;

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  const send = (msg: string) => {
    res.write(`data: ${msg}\n\n`);
    // Express with compression may buffer — flush if available
    if (typeof (res as any).flush === 'function') (res as any).flush();
  };

  const rangeDesc = skipDays > 0
    ? `days ${skipDays + 1}–${skipDays + days} ago`
    : `last ${days} days`;
  send(`Starting Toast backfill: ${rangeDesc} across all 15 locations...`);

  try {
    await backfillHistory(days, send, skipDays);
    send('Backfill complete. Starting embedding pass...');
    await backfillAllOrderEmbeddings(send);
    cacheInvalidate('finance:dashboard');
    cacheInvalidate('ops:dashboard');
    cacheInvalidate('reports:insights');
    send('All done. Caches cleared. Database is up to date.');
  } catch (e: any) {
    send(`ERROR: ${e.message}`);
    console.error('[admin-backfill-stream] error:', e.message);
  }

  res.end();
});

// Import R365 rows from external CSV merge — accepts batches of pre-merged rows
app.post('/api/admin/import-r365', async (req, res) => {
  if (!INTERNAL_SECRET || req.headers['x-internal-secret'] !== INTERNAL_SECRET) {
    res.status(403).json({ error: 'Forbidden' });
    return;
  }
  const rows = req.body?.rows;
  if (!Array.isArray(rows) || rows.length === 0) {
    res.status(400).json({ error: 'rows array required' });
    return;
  }
  const { appendR365Rows } = await import('./r365/store.js');
  try {
    await appendR365Rows(rows);
    res.json({ status: 'ok', imported: rows.length });
  } catch (e: any) {
    res.status(500).json({ error: e.message });
  }
});

// Admin: trigger a fresh 15-test data-quality run (auth-gated). The new
// report is persisted so the next /get_data_quality_report tool call sees
// it. Slow (~10s); use sparingly. Without ?refresh, returns the latest
// cached report read-only.
app.get('/api/admin/data-quality', async (req, res) => {
  if (!INTERNAL_SECRET || req.headers['x-internal-secret'] !== INTERNAL_SECRET) {
    res.status(403).json({ error: 'Forbidden' }); return;
  }
  try {
    const { refreshReport, loadLatestReport } = await import('./data-quality/store.js');
    const refresh = req.query.refresh === 'true';
    const report = refresh
      ? await refreshReport(30)
      : (await loadLatestReport()) ?? await refreshReport(30);
    res.json(report);
  } catch (err: any) {
    console.error('[/api/admin/data-quality]', err.stack || err.message);
    res.status(500).json({ error: err.message });
  }
});

// Diagnostic: count records in MongoDB vs Neo4j for each data source
app.get('/api/admin/db-counts', async (req, res) => {
  if (!INTERNAL_SECRET || req.headers['x-internal-secret'] !== INTERNAL_SECRET) {
    res.status(403).json({ error: 'Forbidden' }); return;
  }
  try {
    const { getDb }   = await import('./db/mongo.js');
    const { query: neo4jQuery } = await import('./graph/driver.js');
    const db = await getDb();
    const [
      r365Mongo, r365Neo4j, r365Embedded,
      toastNeo4j, toastEmbedded, toastVoided, toastUnembeddedNonVoided,
      r365DateRange, toastDateRange, toastLocationCounts,
      emailNeo4j, emailEmbedded, emailMongo,
    ] = await Promise.all([
      db.collection('r365_rows').countDocuments(),
      neo4jQuery<{ c: number }>('MATCH (n:R365DaySummary) RETURN count(n) AS c', {}).then(r => Number(r[0]?.c ?? 0)),
      neo4jQuery<{ c: number }>('MATCH (n:R365DaySummary) WHERE n.embedding IS NOT NULL RETURN count(n) AS c', {}).then(r => Number(r[0]?.c ?? 0)),
      neo4jQuery<{ c: number }>('MATCH (n:ToastOrder) RETURN count(n) AS c', {}).then(r => Number(r[0]?.c ?? 0)),
      neo4jQuery<{ c: number }>('MATCH (n:ToastOrder) WHERE n.embedding IS NOT NULL RETURN count(n) AS c', {}).then(r => Number(r[0]?.c ?? 0)),
      neo4jQuery<{ c: number }>('MATCH (n:ToastOrder) WHERE n.voided = true RETURN count(n) AS c', {}).then(r => Number(r[0]?.c ?? 0)),
      neo4jQuery<{ c: number }>('MATCH (n:ToastOrder) WHERE n.embedding IS NULL AND NOT n.voided RETURN count(n) AS c', {}).then(r => Number(r[0]?.c ?? 0)),
      // R365 date coverage from MongoDB
      db.collection('r365_rows').aggregate([
        { $group: { _id: null, minDate: { $min: '$date' }, maxDate: { $max: '$date' }, locations: { $addToSet: '$location' } } },
      ]).toArray().then(r => r[0] ? { min: r[0].minDate, max: r[0].maxDate, locations: r[0].locations.length } : null),
      // Toast date coverage from Neo4j
      neo4jQuery<{ minDate: number; maxDate: number; locations: number }>(
        `MATCH (o:ToastOrder) WHERE NOT o.voided
         RETURN min(o.businessDate) AS minDate, max(o.businessDate) AS maxDate,
                count(DISTINCT o.locationName) AS locations`,
        {},
      ).then(r => r[0] ? { min: r[0].minDate, max: r[0].maxDate, locations: Number(r[0].locations) } : null),
      // Toast orders per location + firstBusinessDate from location node
      neo4jQuery<{ location: string; orders: number; minDate: number; maxDate: number; firstBusinessDate: number | null }>(
        `MATCH (o:ToastOrder) WHERE NOT o.voided
         OPTIONAL MATCH (l:ToastLocation {guid: o.locationGuid})
         RETURN o.locationName AS location, count(o) AS orders,
                min(o.businessDate) AS minDate, max(o.businessDate) AS maxDate,
                l.firstBusinessDate AS firstBusinessDate
         ORDER BY orders DESC`,
        {},
      ).then(r => r.map(row => ({
        location: row.location,
        orders: Number(row.orders),
        from: row.minDate,
        to: row.maxDate,
        firstBusinessDate: row.firstBusinessDate ?? null,
      }))),
      neo4jQuery<{ c: number }>('MATCH (n:Email) RETURN count(n) AS c', {}).then(r => Number(r[0]?.c ?? 0)),
      neo4jQuery<{ c: number }>('MATCH (n:Email) WHERE n.embedding IS NOT NULL RETURN count(n) AS c', {}).then(r => Number(r[0]?.c ?? 0)),
      db.collection('emails').countDocuments().catch(() => 0),
    ]);
    res.json({
      r365: {
        mongo: r365Mongo, neo4jNodes: r365Neo4j, neo4jEmbedded: r365Embedded,
        gap: r365Mongo - r365Embedded,
        coverage: r365DateRange,
      },
      toast: {
        neo4jOrders: toastNeo4j, neo4jEmbedded: toastEmbedded,
        voided: toastVoided, unembeddedNonVoided: toastUnembeddedNonVoided,
        gap: toastNeo4j - toastEmbedded,
        coverage: toastDateRange,
        byLocation: toastLocationCounts,
      },
      email: {
        mongo: emailMongo,
        neo4jNodes: emailNeo4j,
        neo4jEmbedded: emailEmbedded,
        unembedded: emailNeo4j - emailEmbedded,
        note: emailNeo4j === 0 ? 'No emails synced yet — connect Gmail to populate' : null,
      },
    });
  } catch (e: any) {
    res.status(500).json({ error: e.message });
  }
});

// ─── Toast POS routes ────────────────────────────────────────────────────────

app.use('/api/toast', requireAuth);

// Backfill last N days across all locations — runs in background, clears dashboard cache when done
app.post('/api/toast/backfill', async (req, res) => {
  const days = Number(req.body?.days) || 7;
  res.json({ status: 'backfill started', days });
  backfillHistory(days)
    .then(() => {
      cacheInvalidate('finance:dashboard'); // bust cache so next load gets fresh data
      console.log(`[toast-backfill] Complete (${days} days), dashboard cache cleared`);
    })
    .catch(e => console.error('[toast-backfill] error:', e.message));
});

// Sync today (or specific date) across all locations — responds immediately, runs in background
app.post('/api/toast/sync', async (req, res) => {
  const { businessDate } = req.body;
  const date = businessDate || todayBusinessDate();
  res.json({ status: 'sync started', date });
  ingestAllLocations(date, true)
    .catch(e => console.error('[toast-sync] error:', e.message));
});

// Backfill embeddings for all ToastOrder nodes that are missing them — runs in background
app.post('/api/toast/reembed', async (req, res) => {
  res.json({ status: 'reembed started' });
  backfillAllOrderEmbeddings()
    .then(total => console.log(`[toast-reembed] Complete: ${total} orders embedded`))
    .catch(e => console.error('[toast-reembed] error:', e.message));
});

// Revenue summary
app.get('/api/toast/revenue', async (req, res) => {
  try {
    const today = todayBusinessDate();
    const d7 = dateToBusinessDate(new Date(Date.now() - 7 * 24 * 60 * 60 * 1000));
    const startDate = Number(req.query.startDate) || d7;
    const endDate = Number(req.query.endDate) || today;
    const [ranking, trend, topItems] = await Promise.all([
      getLocationRanking(startDate, endDate),
      getRevenueTrend(startDate, endDate),
      getTopItems(startDate, endDate, 20),
    ]);
    res.json({ startDate, endDate, ranking, trend, topItems });
  } catch (err: any) {
    res.status(500).json({ error: err.message });
  }
});

// Semantic search
app.get('/api/toast/search', async (req, res) => {
  try {
    const q = String(req.query.q || '');
    if (!q) { res.status(400).json({ error: 'q is required' }); return; }
    const results = await searchOrders(q, 20);
    res.json({ query: q, results });
  } catch (err: any) {
    res.status(500).json({ error: err.message });
  }
});

// ─── R365 routes ─────────────────────────────────────────────────────────────

// Incremental sync — called by Cloud Scheduler hourly (no auth — scheduler has no session)
app.post('/api/r365/sync', async (req, res) => {
  res.json({ status: 'sync started' });
  runScrapeAndStore().catch(e => console.error('[r365] sync error:', e.message));
});

app.use('/api/r365', requireAuth);

// Read latest R365 data from MongoDB
app.get('/api/r365/data', async (req, res) => {
  try {
    const result = await getLatestSales();
    if (!result) { res.status(404).json({ error: 'No R365 data yet — trigger /api/r365/sync first' }); return; }
    res.json(result);
  } catch (err: any) {
    res.status(500).json({ error: err.message });
  }
});

// Level-0 sync — scrape ALL 26k+ historical rows into MongoDB once
// Hit this once manually to seed; agents always read from DB after that
app.post('/api/r365/level0', requireAuth, async (req, res) => {
  res.json({ status: 'level-0 sync started — this takes several minutes' });
  runLevel0Sync().catch(e => console.error('[r365-l0] error:', e.message));
});

// Uber Eats → R365 reconciliation routes (operator button + cron + SSE stream).
// Mounted before the catch-all so the SPA fallback can't intercept them.
registerUberRoutes(app, { requireSessionUser, requireSessionOrBearer });

// ── Restaurant Uber Bridge extension — bearer token CRUD ─────────────────────────
// The dashboard mints a long-lived bearer token here; the operator pastes
// it into the Chrome extension's options. Token uploads go through
// /api/uber-reconciliation/storage-state/upload using requireSessionOrBearer.
app.get('/api/me/extension-token', requireSessionUser, async (req, res) => {
  try {
    const { getExtensionTokenStatus } = await import('./auth/extension-token.js');
    const user = req.session.user!;
    const status = await getExtensionTokenStatus(user.userId);
    res.json(status);
  } catch (err: any) {
    res.status(500).json({ error: String(err?.message ?? err) });
  }
});
app.post('/api/me/extension-token', requireSessionUser, async (req, res) => {
  try {
    const { mintExtensionToken } = await import('./auth/extension-token.js');
    const user = req.session.user!;
    const out  = await mintExtensionToken({ userId: user.userId, userEmail: user.email ?? user.userId });
    // Return the RAW token exactly once. Subsequent GETs only return the
    // prefix; this is by design (it's the only time the operator can copy it).
    res.json({ token: out.token, status: out.status });
  } catch (err: any) {
    res.status(500).json({ error: String(err?.message ?? err) });
  }
});
app.delete('/api/me/extension-token', requireSessionUser, async (req, res) => {
  try {
    const { revokeExtensionToken } = await import('./auth/extension-token.js');
    const user = req.session.user!;
    await revokeExtensionToken(user.userId);
    res.json({ ok: true });
  } catch (err: any) {
    res.status(500).json({ error: String(err?.message ?? err) });
  }
});

// Catch-all
app.get('*', (req, res) => {
  if (req.path.startsWith('/auth/')) { res.status(404).send('Not found'); return; }
  if (req.path === '/' && req.session.user) { res.redirect('/dashboard.html'); return; }
  res.sendFile(join(__dirname, '..', 'public', 'index.html'));
});

app.listen(PORT, () => {
  console.log(`\n  Agent Platform`);
  console.log(`  Running at http://localhost:${PORT}`);
  console.log(`  Agents: bakery, bakery-sales, bakery-menu, bakery-labor, bakery-finance, email, sportsbook, executive, property, fitness`);
  console.log(`  Email system: dynamic (accounts registered on login)\n`);
  // Uber reconciliation pre-flight — logs a loud warning if live mode is
  // configured without the required credentials. Doesn't block boot;
  // dashboard + agent still load so the operator can see what's missing.
  import('./reconciliation/uem-login.js')
    .then(({ preflightUberLiveDriverEnv }) => preflightUberLiveDriverEnv())
    .catch((err) => console.warn(`[uber preflight] check skipped: ${String(err)}`));
});
