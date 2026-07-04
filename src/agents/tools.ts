// Anthropic tool definitions + executors for all agents
// Every tool here is a real function call — no string stubs.

import type { Tool } from '@anthropic-ai/sdk/resources/messages.js';
import { getLocationRanking, getTopItems, getRevenueTrend } from '../toast/schema.js';
import { searchOrders } from '../toast/embeddings.js';
import { searchR365 } from '../r365/embeddings.js';
import { searchSimilarEmails } from '../graph/embeddings.js';
import { getInbox, getAccountEmails, getUserAccounts } from '../email/inbox.js';
import { searchPastConversations } from '../conversations/store.js';
import { getRecentR365Rows, getR365RowsInRange } from '../r365/store.js';
import { ingestAllLocations, todayBusinessDate } from '../toast/ingest.js';
import { runReconciliation } from '../reconciliation/engine.js';
import { checkDataCoherence } from '../reconciliation/coherence.js';
import { loadLatestReport, refreshReport } from '../data-quality/store.js';
import {
  listProposals as listWininProposals,
  getProposal as getWininProposal,
  summarizeDay as summarizeWininDay,
  type WininDepositStatus,
} from '../winin/store.js';
import {
  listItems as listComplianceItems,
  listUpcomingDeadlines as listComplianceDeadlines,
  getLatestDigest as getLatestComplianceDigest,
  lastFetchPerSource as complianceLastFetches,
} from '../compliance/store.js';
import { COMPLIANCE_SOURCES } from '../compliance/sources.js';
import type { ComplianceSeverity } from '../compliance/types.js';

// Per-bakery accessors — give chat agents direct read access to the
// per-bakery Mongo collections (labor, cash, employees, jobs, info, r365).
import {
  laborCol, liveShifts, sumLaborByDay, eachBakeryLocation,
} from '../bakery/labor_store.js';
import { employeesCol, employeeByGuid }     from '../bakery/employees_store.js';
import { jobsCol, jobByGuid }               from '../bakery/jobs_store.js';
import { cashCol }                          from '../bakery/cash_store.js';
import { getInfo }                          from '../bakery/info_store.js';
import { getR365ForLocation }               from '../bakery/r365_store.js';
import { RESTAURANTS }                      from '../toast/client.js';
import { getDataFreshness }                 from './freshness.js';
import { cacheGet, cacheSet, TTL }          from '../cache.js';

/** Cache wrapper for deterministic, poll-fed read tools. Underlying compute
 *  fires only on cache miss. TTLs are aligned with poller cadence so the
 *  agent's first parallel tool batch in a chat turn is mostly cache hits
 *  during the same business minute / hour. */
async function cached<T>(key: string, ttlMs: number, compute: () => Promise<T>): Promise<T> {
  const hit = cacheGet(key);
  if (hit !== null) return hit;
  const result = await compute();
  cacheSet(key, result, ttlMs);
  return result;
}

// ─── Tool schemas ─────────────────────────────────────────────────────────────

export const TOAST_TOOLS: Tool[] = [
  {
    name: 'search_toast_orders',
    description: 'PRIMARY tool for Toast questions. Hybrid RAG: semantic search across Toast POS orders + optional structured filters (date range, location). One round-trip retrieval — no per-bakery scatter. Use for almost every Toast question: chain-wide ranking, location performance, revenue trends, dayparts, item performance, "busy Saturday mornings", "high-tip dine-in", "slow Mondays at Kendall". Returns each matching order: location, businessDate (YYYYMMDD), revenue, items[]. Pass dateFrom/dateTo to scope; default topK=100 is enough for chain-wide charts over a week.',
    input_schema: {
      type: 'object' as const,
      properties: {
        query:    { type: 'string', description: 'Natural language description of what you want to retrieve' },
        topK:     { type: 'number', description: 'Max rows to return. Default 100, max 500. Bump this for chain-wide multi-week charts.' },
        dateFrom: { type: 'number', description: 'Optional inclusive lower bound, YYYYMMDD integer (e.g. 20260501). Use this to scope time windows.' },
        dateTo:   { type: 'number', description: 'Optional inclusive upper bound, YYYYMMDD integer (e.g. 20260508).' },
        location: { type: 'string', description: 'Optional exact canonical location name (e.g. "Islamorada", "Bird Road").' },
      },
      required: ['query'],
    },
  },
  {
    name: 'get_location_ranking',
    description: 'Get all 15 Restaurant Bakery locations ranked by revenue for a date range. Returns revenue, orders, avg check, tips per location.',
    input_schema: {
      type: 'object' as const,
      properties: {
        startDate: { type: 'number', description: 'Start date as YYYYMMDD integer (e.g. 20260406)' },
        endDate:   { type: 'number', description: 'End date as YYYYMMDD integer (e.g. 20260413)' },
      },
      required: ['startDate', 'endDate'],
    },
  },
  {
    name: 'get_top_items',
    description: 'Get the top selling menu items across all locations for a date range.',
    input_schema: {
      type: 'object' as const,
      properties: {
        startDate: { type: 'number', description: 'Start date as YYYYMMDD integer' },
        endDate:   { type: 'number', description: 'End date as YYYYMMDD integer' },
        limit:     { type: 'number', description: 'Number of items to return (default 15)' },
      },
      required: ['startDate', 'endDate'],
    },
  },
  {
    name: 'get_revenue_trend',
    description: 'Get day-by-day revenue and order count trend for the chain.',
    input_schema: {
      type: 'object' as const,
      properties: {
        startDate: { type: 'number', description: 'Start date as YYYYMMDD integer' },
        endDate:   { type: 'number', description: 'End date as YYYYMMDD integer' },
      },
      required: ['startDate', 'endDate'],
    },
  },
];

export const R365_TOOLS: Tool[] = [
  {
    name: 'search_r365',
    description: 'PRIMARY tool for R365 / Finance / Labor questions. Hybrid RAG: semantic search across R365 daily summaries + optional structured filters (date range, location). One round-trip retrieval — no per-bakery scatter. Use for almost every R365 question: cash reconciliation, P&L, paidout analysis, over/short, labor cost %, guest count, "approved vs in-progress days", chain-wide rollups, single-location deep-dives. Returns each matching day: location, date (YYYY-MM-DD), netSales, laborCost, laborPct, guestCount, paidoutTotal, overShort. Pass dateFrom/dateTo to scope; default topK=100 covers a 1-week chain-wide chart.',
    input_schema: {
      type: 'object' as const,
      properties: {
        query:    { type: 'string', description: 'Natural language description of what you want to retrieve' },
        topK:     { type: 'number', description: 'Max rows to return. Default 100, max 500. 119 covers 17 locations × 7 days; bump for multi-week.' },
        dateFrom: { type: 'string', description: 'Optional inclusive lower bound, ISO YYYY-MM-DD (e.g. "2026-05-01").' },
        dateTo:   { type: 'string', description: 'Optional inclusive upper bound, ISO YYYY-MM-DD (e.g. "2026-05-08").' },
        location: { type: 'string', description: 'Optional exact canonical location name (e.g. "Islamorada", "Bird Road").' },
      },
      required: ['query'],
    },
  },
  {
    name: 'get_r365_window',
    description: 'Get R365 aggregated totals (net sales, labor cost, labor %, guest count, paidout, over/short) per location for a specific date window. Paidout reduces expected deposit — use for cash reconciliation.',
    input_schema: {
      type: 'object' as const,
      properties: {
        startDate: { type: 'string', description: 'Start date as YYYY-MM-DD' },
        endDate:   { type: 'string', description: 'End date as YYYY-MM-DD' },
      },
      required: ['startDate', 'endDate'],
    },
  },
];

export const RECON_TOOLS: Tool[] = [
  {
    name: 'get_reconciliation',
    description: 'Match Toast POS revenue against R365 net sales per location per day. Returns matched, discrepancy, r365_pending, missing_r365, and missing_toast records with per-location match rates and largest deltas. Use to find revenue gaps, detect cash discrepancies, or verify that R365 books match Toast POS. Toast history may not extend as far back as R365 — missing_toast records are expected for pre-Toast dates.',
    input_schema: {
      type: 'object' as const,
      properties: {
        days: { type: 'number', description: 'Number of days to look back (default 7, max 365)' },
      },
      required: [],
    },
  },
  {
    name: 'check_data_coherence',
    description: 'MANDATORY GATE before concluding "theft", "skimming", "probable cash handling failure", or any cash-loss escalation. Inspects the DSS data underlying the overShort signal and tells you whether it is trustworthy. Returns: per-row flags (not_approved, no_deposit, no_paidout, toast_missing, toast_mismatch, overshort_extreme), per-location coherence rate, chain-wide pattern (systematic_negative / systematic_positive / mixed / isolated), and an `interpretation` field you should QUOTE before drawing your own conclusion. Key insights this tool encodes: (1) chain-wide same-direction overShort is a MEASUREMENT/data-entry pattern, NOT theft — theft is local; (2) Islamorada has a documented chronic incoherent-DSS backlog and must never be flagged theft without a per-day Toast↔R365 sales match; (3) DSS rows in "In Progress" or with blank totalDeposit cannot be interpreted as cash signals.',
    input_schema: {
      type: 'object' as const,
      properties: {
        location: { type: 'string', description: 'Optional canonical location name to scope the check (e.g. "Islamorada"). Omit for chain-wide.' },
        dateFrom: { type: 'string', description: 'Inclusive lower bound, YYYY-MM-DD.' },
        dateTo:   { type: 'string', description: 'Inclusive upper bound, YYYY-MM-DD.' },
      },
      required: ['dateFrom', 'dateTo'],
    },
  },
];

export const WININ_TOOLS: Tool[] = [
  {
    name: 'list_winin_deposits',
    description: 'List Winin deposit proposals from the Sportsbook Finance ledger. Filter by status (pending/approved/rejected/executed/failed), amount, phone, or date range. Returns up to `limit` rows sorted newest-first. Use this to show Carlos the current queue or investigate a specific customer. Approvals/rejections must go through the dashboard UI — this tool is read-only.',
    input_schema: {
      type: 'object' as const,
      properties: {
        status:    {
          type: 'string',
          description: 'Comma-separated list of statuses to include. Valid values: pending, approved, rejected, executed, failed. Omit for all statuses.',
        },
        limit:     { type: 'number', description: 'Max rows to return (default 50, max 500)' },
        phone:     { type: 'string', description: 'Digits-only exact phone match to pull a customer\'s history' },
        minAmount: { type: 'number', description: 'Only return deposits with amount >= this value (USD)' },
        since:     { type: 'string', description: 'ISO date-time; only rows where createdAt >= since' },
        until:     { type: 'string', description: 'ISO date-time; only rows where createdAt < until' },
      },
      required: [],
    },
  },
  {
    name: 'get_winin_deposit',
    description: 'Fetch a single Winin deposit proposal by its ID. Returns the full record including extracted email fields, IWCS wallet lookup, match verdict, status history, and execution result when available.',
    input_schema: {
      type: 'object' as const,
      properties: {
        id: { type: 'string', description: 'Deposit ID (e.g. "winin-em-0001"). IDs are returned by list_winin_deposits.' },
      },
      required: ['id'],
    },
  },
  {
    name: 'summarize_winin_deposits_today',
    description: 'Aggregate summary of today\'s Winin deposit activity: counts by status, total approved/executed amount, match rate, mismatch rate, phone-not-found rate, high-value pending rows, recent mismatches. Use this for a quick ledger snapshot when Carlos opens the tile.',
    input_schema: {
      type: 'object' as const,
      properties: {
        date: { type: 'string', description: 'ISO date (YYYY-MM-DD) to summarize. Defaults to today.' },
      },
      required: [],
    },
  },
];

export const BAKERY_TOOLS: Tool[] = [
  {
    name: 'list_clocked_in',
    description: 'List employees currently clocked in (their shift outDate is null) across one or all bakeries. Returns name, location, role/job title, in-time, hours-so-far, hourly wage, and labor-cost accrued during the shift. Use to answer "who is on the clock right now at X" or "how many staff are working chain-wide right now". Live data — refreshed every 3 minutes during business hours.',
    input_schema: {
      type: 'object' as const,
      properties: {
        location: { type: 'string', description: 'Bakery name (e.g. "Hollywood", "Bird Road"). Omit to scan all 15 stores.' },
      },
      required: [],
    },
  },
  {
    name: 'get_labor_by_role',
    description: 'Aggregate Toast Time labor cost + hours grouped by job title (Cashier, Baker, Manager, …) for one bakery in a date range. Use to answer "where is the labor budget going" or "how much do we spend on prep vs front-of-house at Hollywood". Returns rows sorted by cost descending.',
    input_schema: {
      type: 'object' as const,
      properties: {
        location:  { type: 'string', description: 'Bakery name' },
        startDate: { type: 'string', description: 'YYYYMMDD start business date' },
        endDate:   { type: 'string', description: 'YYYYMMDD end business date (inclusive)' },
      },
      required: ['location', 'startDate', 'endDate'],
    },
  },
  {
    name: 'get_employee_shifts',
    description: 'Shift history for a specific employee at one bakery. Returns the last N shifts with dates, hours worked, role title, and wage. Use to answer "show me Maria Rodriguez\'s recent shifts at Coral Way" or "how many hours did John work this week".',
    input_schema: {
      type: 'object' as const,
      properties: {
        location:     { type: 'string', description: 'Bakery name' },
        employeeName: { type: 'string', description: 'First/last name fragment, case-insensitive substring match' },
        limit:        { type: 'number', description: 'Max shifts to return (default 20, max 200)' },
      },
      required: ['location', 'employeeName'],
    },
  },
  {
    name: 'list_employees',
    description: 'Search the per-bakery employee directory. Returns name, email, and job titles. Use to answer "who works at Hollywood" or "find John Smith". Note: same person at multiple stores has separate Toast guids per store — search both stores to find them all.',
    input_schema: {
      type: 'object' as const,
      properties: {
        location: { type: 'string', description: 'Bakery name. Omit to search across all 15 stores (slower).' },
        query:    { type: 'string', description: 'Name fragment, case-insensitive. Omit for full directory.' },
        limit:    { type: 'number', description: 'Max results (default 50, max 500)' },
      },
      required: [],
    },
  },
  {
    name: 'get_cash_anomalies',
    description: 'Cash-management entries for a bakery in a date range — drawer close-out overage/shortage, paid-outs (cash withdrawals from drawer), paid-ins, no-sales. Use to audit cash control. Skips routine CASH_COLLECTED entries unless explicitly requested.',
    input_schema: {
      type: 'object' as const,
      properties: {
        location:   { type: 'string', description: 'Bakery name' },
        startDate:  { type: 'string', description: 'YYYYMMDD start' },
        endDate:    { type: 'string', description: 'YYYYMMDD end (inclusive)' },
        types:      { type: 'string', description: 'Comma-separated entry types (e.g. "CLOSE_OUT_OVERAGE,PAID_OUT"). Omit for all non-CASH_COLLECTED.' },
        minAmount:  { type: 'number', description: 'Only entries with abs(amount) >= this value. Default 0.' },
      },
      required: ['location', 'startDate', 'endDate'],
    },
  },
  {
    name: 'get_bakery_info',
    description: 'Restaurant metadata for one bakery: full street address, timezone, currency, first-business-date, management group. Use to answer "what timezone is Tampa in", "give me Hollywood\'s address", or "when did this store open".',
    input_schema: {
      type: 'object' as const,
      properties: {
        location: { type: 'string', description: 'Bakery name' },
      },
      required: ['location'],
    },
  },
  {
    name: 'get_r365_for_bakery',
    description: 'Per-bakery R365 day-sales rows in an ISO date range. Returns per-day netSales, totalDeposit, overShort, status, guestCount. We have ~6 years of history per store (since ~2020). Use for single-store deep-dives, year-over-year comparisons, or trend analysis.',
    input_schema: {
      type: 'object' as const,
      properties: {
        location:  { type: 'string', description: 'Bakery name' },
        startDate: { type: 'string', description: 'YYYY-MM-DD start (ISO)' },
        endDate:   { type: 'string', description: 'YYYY-MM-DD end (ISO, inclusive)' },
        limit:     { type: 'number', description: 'Max rows (default 90, max 1000)' },
      },
      required: ['location', 'startDate', 'endDate'],
    },
  },
  {
    name: 'compute_splh',
    description: 'Sales-Per-Labor-Hour (SPLH) for one bakery in a date range. Computed as (Toast revenue) / (Toast labor hours). The canonical restaurant productivity metric — target varies but cafes often aim for $80–150/hour. Returns SPLH plus the underlying revenue and hours so the agent can sanity-check.',
    input_schema: {
      type: 'object' as const,
      properties: {
        location:  { type: 'string', description: 'Bakery name' },
        startDate: { type: 'string', description: 'YYYYMMDD start business date' },
        endDate:   { type: 'string', description: 'YYYYMMDD end business date (inclusive)' },
      },
      required: ['location', 'startDate', 'endDate'],
    },
  },
];

export const COMPLIANCE_TOOLS: Tool[] = [
  {
    name: 'list_compliance_items',
    description: 'List Sportsbook regulatory news items the crawler has captured. Filter by jurisdiction (PR, US, INDUSTRY, OTHER), severity (critical, high, medium, low, info), source, or first-seen date. Returns newest-first. Use this to answer "what new compliance news this week", "any FinCEN updates", "anything critical I missed".',
    input_schema: {
      type: 'object' as const,
      properties: {
        jurisdiction:    { type: 'string', description: 'Filter to a single jurisdiction: PR | US | INDUSTRY | OTHER' },
        severity:        { type: 'string', description: 'Comma-separated list of severities: critical, high, medium, low, info. Omit for all.' },
        sourceId:        { type: 'string', description: 'Filter to a single source id (prgc, hacienda-pr, fincen-news, irs-news, aga-news, sbc-americas)' },
        actionableOnly:  { type: 'boolean', description: 'When true, return only items the LLM extractor flagged as actionable for a PR sportsbook operator.' },
        sinceDays:       { type: 'number', description: 'Only items first seen in the last N days (default 7).' },
        limit:           { type: 'number', description: 'Max items (default 25, max 100).' },
      },
      required: [],
    },
  },
  {
    name: 'list_compliance_deadlines',
    description: 'List upcoming regulatory deadlines extracted from compliance items. Sorted soonest-first. By default returns deadlines within 90 days, including overdue ones (so Carlos sees what he might have missed). Use this to answer "what deadlines this week/month", "anything overdue", "next license renewal".',
    input_schema: {
      type: 'object' as const,
      properties: {
        withinDays:      { type: 'number', description: 'Time horizon in days (default 90).' },
        includeOverdue:  { type: 'boolean', description: 'Include deadlines that have already passed (default true).' },
      },
      required: [],
    },
  },
  {
    name: 'get_compliance_digest',
    description: 'Fetch the latest persisted compliance digest — the daily briefing the Compliance tile shows at the top. Includes a one-paragraph briefing, top new items, upcoming deadlines, and counts. Use this to give Carlos a fast orientation on tile open.',
    input_schema: { type: 'object' as const, properties: {}, required: [] },
  },
  {
    name: 'list_compliance_sources',
    description: 'List the configured compliance sources and their last-fetch status. Use this to answer "where does this come from", "when was X last refreshed", "is anything failing".',
    input_schema: { type: 'object' as const, properties: {}, required: [] },
  },
];

export const MEMORY_TOOLS: Tool[] = [
  {
    name: 'search_past_conversations',
    description: 'PRIMARY tool for "what did we talk about", "what did you tell me last week", "did Carlos ask about X before". Hybrid RAG over the same user\'s past chat history across every agent (Voyage 512-dim + Neo4j vector index, with citation edges into Email / Toast orders / R365 day summaries — so prior conversations remember which specific nouns they referenced). Returns each matching ASSISTANT turn: agent that answered, conversation date, the answer text, similarity score. Use it BEFORE answering anything historical, anything that references "earlier", "yesterday", "last time", or anything the user implies was previously discussed. Cross-agent by default — a Finance question can pull a thread the Sales agent answered. Pass agent=<id> to scope to one agent only.',
    input_schema: {
      type: 'object' as const,
      properties: {
        query:    { type: 'string', description: 'Natural-language description of what you\'re trying to recall.' },
        topK:     { type: 'number', description: 'Max past turns to return. Default 10, max 50.' },
        agent:    { type: 'string', description: 'Optional — restrict to one agent id (e.g. "bakery-finance", "bakery-sales"). Default cross-agent.' },
        dateFrom: { type: 'string', description: 'Optional ISO datetime lower bound (e.g. "2026-04-01" or "2026-04-01T00:00:00Z").' },
        dateTo:   { type: 'string', description: 'Optional ISO datetime upper bound.' },
        location: { type: 'string', description: 'Optional canonical location name (e.g. "Bird Road"). Filters to past turns that mentioned that location.' },
      },
      required: ['query'],
    },
  },
];

export const QUALITY_TOOLS: Tool[] = [
  {
    name: 'get_data_quality_report',
    description: 'PRIMARY TRUST GATE — call this BEFORE any answer that depends on R365 cash-layer data, on labor-% comparisons, or on chain-wide aggregates. Returns the latest 15-test data-quality report across five dimensions (coherence, validity, timeliness, centrality, completeness) plus a one-paragraph `headline` field you should QUOTE when qualifying your answer. Use the per-test `affectsRevenue` / `affectsCash` / `affectsLabor` / `affectsEmail` flags to decide which findings to surface for the user\'s specific question. If a relevant test has status="fail", lead the answer with that limitation rather than the data itself. Cheap (returns the cached report from Mongo, not a fresh 15-test run); call it freely. Pass refresh=true only when the user explicitly asks "is the data fresh now?".',
    input_schema: {
      type: 'object' as const,
      properties: {
        refresh: { type: 'boolean', description: 'If true, run all 15 tests now (slow, ~10s) instead of returning the cached report. Default false.' },
      },
      required: [],
    },
  },
  {
    name: 'get_proven_cash_overshort',
    description: 'TRUSTED CASH AGGREGATE. Returns chain-wide and per-location overShort/cash-variance numbers computed ONLY from rows where the Toast-derived cash model and the manager-Approved R365 reconciliation INDEPENDENTLY AGREE within $5 (the "proven corpus"). Travis\'s framing 2026-05-09: if the model is correct, it\'s validated by manager sign-off; we trust those rows and only those rows. Use this whenever the user asks "what\'s the over/short", "is cash being lost", "how much cash variance" — instead of pulling raw R365 overShort which mixes proven and unproven rows. Disclose the corpus size in the answer ("based on N rows where both sources independently agree…"). Optionally filter by location.',
    input_schema: {
      type: 'object' as const,
      properties: {
        location: { type: 'string', description: 'Optional canonical location name (e.g. "Bird Road") to scope to one store.' },
      },
      required: [],
    },
  },
  {
    name: 'get_cash_rule',
    description: 'DATA-DISCOVERED CASH-HANDLING RULE per location. Returns the empirical noise floor and confidence tier for each store, fitted from 60 days of manager-Approved historical data. Critical findings the agent should incorporate: (1) Manager recordedOS is drawer-count noise (σ ≈ $82 chain-wide), structurally INDEPENDENT of the cash equation — do not treat recordedOS as a cash-loss signal. (2) The cash equation totalDeposit ≈ cashSales − paidouts has σ ≈ $355 chain-wide. (3) Per-location tiers: Tier-1 stores (Bird Road, Pinecrest, Miramar, Quail Roost, Sunset, Kendall) follow the rule cleanly with σ ≈ $60-$120; Tier-3 stores (Coral Way σ=$365, Ft Lauderdale, Hollywood) have significant off-system cash flows. Use the per-location signalThresholdUSD (≈ 2σ) as the threshold for flagging unusual cash variance — anything below is consistent with that store\'s natural noise and should not be escalated.',
    input_schema: {
      type: 'object' as const,
      properties: {
        location: { type: 'string', description: 'Optional canonical location name. If omitted, returns chain-wide + all per-location entries.' },
      },
      required: [],
    },
  },
];

export const FRESHNESS_TOOLS: Tool[] = [
  {
    name: 'get_data_freshness',
    description:
      'Live freshness probe for every data source the agent reads from: Toast POS (latest businessDate + count), R365 (latest reportDate + savedAt + days pending review + a sample of pending location/date pairs), reconciliation (last DSS approval attempt + currently-pending count + failed-in-last-24h), and email accounts (total + how many need reauth + which addresses + last successful refresh). ' +
      'CALL THIS IN PARALLEL WITH YOUR FIRST DATA QUERIES on every new conversation, and any time the user challenges a numeric claim. Use the result to: (a) disclose data age in your answer (e.g. "R365 last imported yesterday at 11pm; 6 days unposted"), (b) skip stale paths, (c) surface broken pipes (e.g. "two email accounts need reconnect"). ' +
      'Each section may return { error: "..." } if its backend probe failed — that means the freshness signal itself is unreliable; say so explicitly rather than treating absence as freshness.',
    input_schema: { type: 'object' as const, properties: {}, required: [] },
  },
];

export const EMAIL_TOOLS: Tool[] = [
  {
    name: 'search_emails',
    description: 'PRIMARY tool for email questions. Hybrid RAG: semantic search across the unified inbox using Voyage embeddings + Neo4j vector index. One round-trip. Use for "vendor complaints last week", "maintenance requests at Kendall", "contracts expiring", "HR issues", "health inspection notices", "ATH Movil deposits", "anything from Carlos this month". Returns each matching email: subject, fromName, account, businessLine, summary, actionNeeded, tags, receivedAt. Default topK=20; bump to 100 for long-window scans.',
    input_schema: {
      type: 'object' as const,
      properties: {
        query: { type: 'string', description: 'Natural language description of what you want to retrieve' },
        topK:  { type: 'number', description: 'Max results to return. Default 20, max 100.' },
      },
      required: ['query'],
    },
  },
  {
    name: 'get_inbox',
    description: 'Fetch the user\'s unified-inbox summary across all connected email accounts. Returns: totalUnread, urgent[], high[], normal[], low[], junk[] — already AI-triaged with priority + action-needed. Use when the user asks "what\'s in my inbox", "what needs attention", "any urgent stuff", or starts the conversation. Pass `force=true` to bypass cache and re-fetch from Gmail/Outlook.',
    input_schema: {
      type: 'object' as const,
      properties: {
        force: { type: 'boolean', description: 'Force a fresh fetch from the email providers (slower). Default false uses cached inbox.' },
      },
      required: [],
    },
  },
  {
    name: 'get_account_emails',
    description: 'Drill into ONE email account\'s inbox (e.g. just the Bakery account, just Winin, just personal). Use after the user names a specific account. Returns the same triaged-email shape as get_inbox but scoped to one account. Pair with list_email_accounts to discover the account ID.',
    input_schema: {
      type: 'object' as const,
      properties: {
        accountId: { type: 'string', description: 'The account ID returned by list_email_accounts.' },
      },
      required: ['accountId'],
    },
  },
  {
    name: 'list_email_accounts',
    description: 'Show the user\'s connected email accounts. Returns one entry per account: id, label (display name), email, businessLine. Use when the user asks "which inboxes are you watching" or you need an accountId to pass to get_account_emails.',
    input_schema: {
      type: 'object' as const,
      properties: {},
      required: [],
    },
  },
];

export const UBER_TOOLS: Tool[] = [
  {
    name: 'get_uber_ledger',
    description: 'PRIMARY tool for "what reconciliations are pending / stuck / done" questions. Reads the uber_reconciliation_ledger collection — one row per (locationCode, payPeriodStart), mutable state machine. Returns the board grouped by state: escalated, failed, running, ready, expected, approved. Use this FIRST for any reconciliation status question. Each row includes locationCode, payPeriod, state, attemptCount, lastReasonCode, bdNumber (if approved), diffAmount, needsOperatorReview, operatorNote, expectedSettlementDate, lastRunCompletedAt.',
    input_schema: {
      type: 'object' as const,
      properties: {
        state:           { type: 'string', description: 'Filter to one state: expected | ready | running | approved | escalated | failed' },
        location:        { type: 'string', description: 'Optional substring filter on locationCode.' },
        payPeriodStart:  { type: 'string', description: 'Optional ISO YYYY-MM-DD pay-period filter.' },
        needsOperatorReview: { type: 'boolean', description: 'Only return rows where needsOperatorReview=true (escalated + failed).' },
        limit:           { type: 'number', description: 'Max rows (default 200, max 1000).' },
      },
      required: [],
    },
  },
  {
    name: 'search_uber_reconciliations',
    description: 'PRIMARY tool for Uber-payout questions. Reads the uber_reconciliation_events Mongo collection — one row per reconciliation attempt. Returns: locationCode, payPeriodStart, payPeriodEnd, status (pending|approved|refused|escalated), outcome, reasonCode, uberTransactionId, uberPayout.totalPayout, mappedLinesTotal, residualAmount (= /Diff), residualAccountId, attemptNumber, r365Bd.bdNumber, startedAt, completedAt, reason. Use for "what happened to last week\'s Uber run at Quail Roost", "show me all escalations in May", "which locations have not been reconciled yet this week", "why did Hollywood refuse", "/Diff distribution by location". Filter by locationCode, payPeriodStart, status, or date range.',
    input_schema: {
      type: 'object' as const,
      properties: {
        location:        { type: 'string',  description: 'Canonical R365 location code, e.g. "21 - Quail Roost" or just "Quail Roost" (substring match).' },
        status:          { type: 'string',  description: 'pending | approved | refused | escalated' },
        payPeriodStart:  { type: 'string',  description: 'ISO YYYY-MM-DD — match exactly to a Mon pay-period start.' },
        dateFrom:        { type: 'string',  description: 'ISO YYYY-MM-DD — startedAt lower bound.' },
        dateTo:          { type: 'string',  description: 'ISO YYYY-MM-DD — startedAt upper bound.' },
        limit:           { type: 'number',  description: 'Max rows (default 50, max 500).' },
      },
      required: [],
    },
  },
  {
    name: 'get_uber_location_mapping',
    description: 'Fetch the canonical (R365 location ↔ UEM store ↔ checking account) triples from the cao_store_mapping collection. Use to answer "which locations have Uber configured", "what\'s Quail Roost\'s checking account", or to verify the mapping before the user runs a reconciliation. Returns one entry per locationCode with uemStoreName, r365CheckingAccount, lastVerifiedAt.',
    input_schema: {
      type: 'object' as const,
      properties: {
        location: { type: 'string', description: 'Optional substring match to scope to one location.' },
      },
      required: [],
    },
  },
  {
    name: 'get_uber_diff_distribution',
    description: 'Aggregate the /Diff (44500 - Ubereats /Diff) residual distribution across approved Uber reconciliations, by location, over a date window. Returns per-location: n (runs), mean diffAmount, max |diffAmount|. Use to surface "which locations are accumulating residual drift" — a per-location mean that\'s trending away from zero is the early-warning indicator for an upstream Uber category-mapping change.',
    input_schema: {
      type: 'object' as const,
      properties: {
        sinceIso: { type: 'string', description: 'ISO date or datetime; aggregate from this point forward. Default: 90 days ago.' },
      },
      required: [],
    },
  },
];

// Per-agent tool sets
//
// FRESHNESS_TOOLS is attached to every data-bearing agent so they can ground
// every numeric answer in disclosed data age. Pure-chat agents (sportsbook-
// marketing, property-*, fitness-*) intentionally don't get it — they have
// no numeric claims to ground.
export const AGENT_TOOLS: Record<string, Tool[]> = {
  // ── Bakery LOB — every bakery agent gets BAKERY_TOOLS so chat has total
  //    information awareness over the per-bakery Mongo collections (labor,
  //    cash, employees, jobs, info, r365). Existing Toast / R365 / Recon /
  //    Email tools cover graph queries + cross-LOB reads.
  'bakery':                    [...FRESHNESS_TOOLS, ...QUALITY_TOOLS, ...MEMORY_TOOLS, ...TOAST_TOOLS, ...R365_TOOLS, ...RECON_TOOLS, ...EMAIL_TOOLS, ...BAKERY_TOOLS],
  'bakery-sales':              [...FRESHNESS_TOOLS, ...QUALITY_TOOLS, ...MEMORY_TOOLS, TOAST_TOOLS[1], TOAST_TOOLS[3], TOAST_TOOLS[0], ...BAKERY_TOOLS],
  'bakery-menu':               [...FRESHNESS_TOOLS, ...QUALITY_TOOLS, ...MEMORY_TOOLS, TOAST_TOOLS[2], TOAST_TOOLS[0], ...BAKERY_TOOLS],
  // Labor + Finance agents NEED chain-wide Toast access. Toast is the
  // machine-collected source of truth; R365 is the human-entered cash
  // layer with known low coherence (~14% chain-wide). Without TOAST_TOOLS
  // here, these agents were forced to quote R365 numbers as authoritative
  // for revenue — which is wrong.
  'bakery-labor':              [...FRESHNESS_TOOLS, ...QUALITY_TOOLS, ...MEMORY_TOOLS, ...TOAST_TOOLS, ...R365_TOOLS, ...BAKERY_TOOLS],
  'bakery-finance':            [...FRESHNESS_TOOLS, ...QUALITY_TOOLS, ...MEMORY_TOOLS, ...TOAST_TOOLS, ...R365_TOOLS, ...RECON_TOOLS, ...BAKERY_TOOLS],
  // Bakery → Uber: owns the weekly Uber Eats payout reconciliation into R365.
  // Gets R365 + RECON for cross-checking Toast vs R365 sales; UBER_TOOLS for
  // its own audit collection + store-mapping + /Diff distribution analytics.
  'bakery-uber':               [...FRESHNESS_TOOLS, ...QUALITY_TOOLS, ...MEMORY_TOOLS, ...R365_TOOLS, ...RECON_TOOLS, ...UBER_TOOLS],
  'bakery-email':              [...FRESHNESS_TOOLS, ...QUALITY_TOOLS, ...MEMORY_TOOLS, ...EMAIL_TOOLS],
  // Legacy frontend alias — public/app.js has used 'email' as the agent id
  // since the original Email Command Center, before the bakery- prefix was
  // standardised. ALL_AGENTS already aliases 'email' → bakeryEmailAgent,
  // and AGENT_TOOLS must mirror that or /api/chat/stream returns 400 for
  // an "agent without tools" → "Could not reach the server" in the UI.
  'email':                     [...FRESHNESS_TOOLS, ...MEMORY_TOOLS, ...EMAIL_TOOLS],
  'bakery-reconciliation':     [],  // dashboard-driven workflow — no LLM tools needed

  // ── Cross-LOB ───────────────────────────────────────────────────────────────
  'executive':         [...FRESHNESS_TOOLS, ...QUALITY_TOOLS, ...MEMORY_TOOLS, ...TOAST_TOOLS, ...R365_TOOLS, ...RECON_TOOLS, ...EMAIL_TOOLS, ...BAKERY_TOOLS],
  'assistant':         [...FRESHNESS_TOOLS, ...QUALITY_TOOLS, ...MEMORY_TOOLS, ...TOAST_TOOLS, ...R365_TOOLS, ...RECON_TOOLS, ...EMAIL_TOOLS, ...BAKERY_TOOLS],

  // ── Sportsbook LOB ──────────────────────────────────────────────────────────
  'sportsbook':            [...FRESHNESS_TOOLS, ...WININ_TOOLS, ...COMPLIANCE_TOOLS],
  'sportsbook-finance':    [...FRESHNESS_TOOLS, ...WININ_TOOLS],
  'sportsbook-compliance': [...FRESHNESS_TOOLS, ...COMPLIANCE_TOOLS],
  'sportsbook-marketing':  [],

  // ── Property LOB ────────────────────────────────────────────────────────────
  'property':          [],
  'property-finance':  [],
  'property-ops':      [],
  'property-leasing':  [],

  // ── Fitness LOB ─────────────────────────────────────────────────────────────
  'fitness':           [],
  'fitness-finance':   [],
  'fitness-ops':       [],
  'fitness-marketing': [],
};

// ─── Tool executor ────────────────────────────────────────────────────────────

/**
 * Execute a tool call by name, route to the real function.
 * userId is needed for email search/inbox scoping. userName is passed
 * through to the email triager for personalised summaries (defaults to
 * empty string when missing, which the triager handles).
 */
export async function executeTool(
  name: string,
  input: Record<string, any>,
  userId?: string,
  userName?: string,
): Promise<any> {
  switch (name) {

    case 'get_data_freshness': {
      return getDataFreshness();
    }

    case 'get_cash_rule': {
      const { getDb } = await import('../db/mongo.js');
      const db = await getDb();
      const rule = await db.collection('cash_rule').findOne({});
      if (!rule) {
        return { error: 'No fitted cash rule available. Run scripts/fit-cash-rules.ts to populate.' };
      }
      delete (rule as any)._id;
      if (typeof input.location === 'string' && input.location) {
        const loc = (rule as any).perLocation?.find((p: any) => p.location === input.location);
        if (!loc) return {
          warning: `No fitted rule for ${input.location}. Returning chain-wide.`,
          chainwide:        (rule as any).chainwide,
          interpretation:   (rule as any).interpretation,
        };
        return {
          location:               loc.location,
          confidence:             loc.confidence,
          rowsFitted:             loc.n,
          r2:                     +loc.r2.toFixed(3),
          noiseFloorUSD:          loc.noiseFloorUSD,
          signalThresholdUSD:     loc.signalThresholdUSD,
          managerRecordedOSSigmaUSD: +loc.recordedOSSigma.toFixed(0),
          interpretation:
            loc.confidence === 'high'
              ? `${loc.location}: cash rule fits cleanly (R²=${loc.r2.toFixed(2)}, σ=$${loc.noiseFloorUSD}). Cash variance > $${loc.signalThresholdUSD} on a single day is statistically notable; below that is natural noise.`
              : loc.confidence === 'low'
                ? `${loc.location}: cash equation does NOT fit reliably (R²=${loc.r2.toFixed(2)}, σ=$${loc.noiseFloorUSD}). Off-system cash flows dominate this store. Do not interpret single-day cash variance as signal; only multi-week persistent patterns above $${loc.signalThresholdUSD} are meaningful.`
                : `${loc.location}: moderate fit (R²=${loc.r2.toFixed(2)}, σ=$${loc.noiseFloorUSD}). Qualify cash-variance answers; signal threshold is ~$${loc.signalThresholdUSD}.`,
        };
      }
      return rule;
    }

    case 'get_proven_cash_overshort': {
      const { getDb } = await import('../db/mongo.js');
      const db = await getDb();
      let corpus = await db.collection('proven_cash_corpus').findOne({});
      if (!corpus) {
        // First call — trigger a fresh DQ run to populate the corpus.
        await refreshReport(30);
        corpus = await db.collection('proven_cash_corpus').findOne({});
        if (!corpus) return { error: 'No proven corpus available yet. Run /api/admin/data-quality?refresh=true.' };
      }
      delete (corpus as any)._id;
      // Optional location filter.
      if (typeof input.location === 'string' && input.location) {
        const loc = (corpus as any).byLocation?.find((b: any) => b.location === input.location);
        if (!loc) return {
          warning: `No proven rows for ${input.location} in the current window.`,
          windowDays: (corpus as any).windowDays,
          dateFrom: (corpus as any).dateFrom,
          dateTo:   (corpus as any).dateTo,
          rows: 0,
        };
        return {
          location:           loc.location,
          rows:               loc.rows,
          recordedOSSum:      loc.recordedOSSum,
          cashSalesSum:       loc.cashSalesSum,
          overShortPctOfCash: loc.overShortPctOfCash,
          windowDays:         (corpus as any).windowDays,
          dateFrom:           (corpus as any).dateFrom,
          dateTo:             (corpus as any).dateTo,
          interpretation:     `${loc.rows} location-days where the Toast model and manager-Approved R365 reconciliation independently agree within $5 — the cash-variance signal on this corpus is trustworthy. ${loc.location}: ${loc.overShortPctOfCash}% over/short on $${loc.cashSalesSum.toFixed(2)} of cash sales.`,
        };
      }
      return corpus;
    }

    case 'get_data_quality_report': {
      // Default: return the cached report (cheap). Pass refresh=true to
      // re-run all 15 tests now (~10s); the result is also persisted so
      // subsequent calls hit the new cached snapshot.
      const refresh = !!input.refresh;
      const report = refresh
        ? await refreshReport(30)
        : (await loadLatestReport()) ?? await refreshReport(30);
      // Compact projection — drop heavy details so the LLM context stays
      // bounded; per-test observations are kept (those are the whole point).
      return {
        runAt:      report.runAt,
        windowDays: report.windowDays,
        headline:   report.headline,
        summary:    report.summary,
        results: report.results.map(r => ({
          id:             r.id,
          name:           r.name,
          dimension:      r.dimension,
          status:         r.status,
          score:          +r.score.toFixed(3),
          metrics:        r.metrics,
          observations:   r.observations,
          recommendation: r.recommendation,
          affects: {
            revenue: !!r.affectsRevenue,
            cash:    !!r.affectsCash,
            labor:   !!r.affectsLabor,
            email:   !!r.affectsEmail,
          },
        })),
      };
    }

    case 'search_toast_orders': {
      const results = await searchOrders(input.query, {
        topK:     input.topK,
        dateFrom: input.dateFrom != null ? Number(input.dateFrom) : undefined,
        dateTo:   input.dateTo   != null ? Number(input.dateTo)   : undefined,
        location: typeof input.location === 'string' ? input.location : undefined,
      });
      return { results, count: results.length };
    }

    case 'get_location_ranking': return cached(
      `tool:get_location_ranking:${input.startDate}:${input.endDate}`,
      TTL.TOAST_3MIN,
      async () => {
      let rows = await getLocationRanking(input.startDate, input.endDate);
      // Neo4j empty — fall back to live Toast API and trigger background ingest
      if (rows.length === 0) {
        console.log('[tools] Neo4j empty for ranking, fetching live from Toast API...');
        const { fetchOrders, RESTAURANTS } = await import('../toast/client.js');
        const locationData: any[] = [];
        await Promise.all(
          Object.entries(RESTAURANTS).map(async ([name, guid]) => {
            try {
              const orders = await fetchOrders(guid, String(input.endDate));
              let rev = 0, tips = 0, count = 0;
              for (const o of orders) {
                if (o.voided || o.deleted) continue;
                count++;
                for (const c of o.checks) {
                  // Net revenue = totalAmount - taxAmount - tipAmount (matches Toast admin "Net Sales")
                  const checkTips = (c.payments || []).reduce((s: number, p: any) => s + (p.tipAmount || 0), 0);
                  rev += (c.totalAmount || 0) - (c.taxAmount || 0) - checkTips;
                  for (const p of c.payments) tips += p.tipAmount || 0;
                }
              }
              if (count > 0) locationData.push({ location: name, totalOrders: count, totalRevenue: Math.round(rev * 100) / 100, totalTips: Math.round(tips * 100) / 100, avgCheck: Math.round(rev / count * 100) / 100 });
            } catch { /* skip */ }
          })
        );
        rows = locationData.sort((a, b) => b.totalRevenue - a.totalRevenue);
        // Kick off background ingest for next time
        ingestAllLocations(todayBusinessDate(), true).catch(() => {});
      }
      return { ranking: rows, dateRange: { from: input.startDate, to: input.endDate }, source: rows.length > 0 ? 'live' : 'empty' };
    });

    case 'get_top_items': return cached(
      `tool:get_top_items:${input.startDate}:${input.endDate}:${input.limit || 15}`,
      TTL.TOAST_3MIN,
      async () => {
      let items = await getTopItems(input.startDate, input.endDate, input.limit || 15);
      if (items.length === 0) {
        // Fall back to live Toast API
        const { fetchOrders, RESTAURANTS } = await import('../toast/client.js');
        const allItems: Record<string, number> = {};
        await Promise.all(
          Object.entries(RESTAURANTS).map(async ([, guid]) => {
            try {
              const orders = await fetchOrders(guid, String(input.endDate));
              for (const o of orders) {
                if (o.voided || o.deleted) continue;
                for (const c of o.checks)
                  for (const s of c.selections)
                    if (!s.voided) allItems[s.displayName] = (allItems[s.displayName] || 0) + (s.quantity || 1);
              }
            } catch { /* skip */ }
          })
        );
        items = Object.entries(allItems).sort((a, b) => b[1] - a[1]).slice(0, input.limit || 15).map(([item, totalQty]) => ({ item, totalQty }));
      }
      return { items, dateRange: { from: input.startDate, to: input.endDate } };
    });

    case 'get_revenue_trend': return cached(
      `tool:get_revenue_trend:${input.startDate}:${input.endDate}`,
      TTL.TOAST_3MIN,
      async () => {
      let trend = await getRevenueTrend(input.startDate, input.endDate);
      if (trend.length === 0) {
        // Single-day fallback from live API
        const { fetchOrders, RESTAURANTS } = await import('../toast/client.js');
        let rev = 0, orders = 0;
        await Promise.all(
          Object.entries(RESTAURANTS).map(async ([, guid]) => {
            try {
              const o = await fetchOrders(guid, String(input.endDate));
              for (const ord of o) {
                if (ord.voided || ord.deleted) continue;
                orders++;
                // Net revenue = totalAmount - taxAmount (matches Toast admin "Net Sales")
                for (const c of ord.checks) rev += (c.totalAmount || 0) - (c.taxAmount || 0);
              }
            } catch { /* skip */ }
          })
        );
        trend = [{ date: input.endDate, orders, revenue: Math.round(rev * 100) / 100 }];
      }
      return { trend, dateRange: { from: input.startDate, to: input.endDate } };
    });

    case 'search_r365': {
      const results = await searchR365(input.query, {
        topK:     input.topK,
        dateFrom: typeof input.dateFrom === 'string' ? input.dateFrom : undefined,
        dateTo:   typeof input.dateTo   === 'string' ? input.dateTo   : undefined,
        location: typeof input.location === 'string' ? input.location : undefined,
      });
      return { results, count: results.length };
    }

    case 'get_r365_window': return cached(
      `tool:get_r365_window:${input.startDate}:${input.endDate}`,
      TTL.R365_60MIN,
      async () => {
      const { startDate, endDate } = input;
      const filtered = await getR365RowsInRange(startDate, endDate);
      // Aggregate per location
      const byLoc: Record<string, { netSales: number; laborCost: number; laborHours: number; guestCount: number; paidoutTotal: number; overShort: number; days: number }> = {};
      for (const r of filtered) {
        if (!byLoc[r.location]) byLoc[r.location] = { netSales: 0, laborCost: 0, laborHours: 0, guestCount: 0, paidoutTotal: 0, overShort: 0, days: 0 };
        byLoc[r.location].netSales     += r.netSales;
        byLoc[r.location].laborCost    += r.laborCost;
        byLoc[r.location].laborHours   += r.laborHours;
        byLoc[r.location].guestCount   += r.guestCount;
        byLoc[r.location].paidoutTotal += (r as any).paidoutTotal ?? 0;
        byLoc[r.location].overShort    += r.overShort ?? 0;
        byLoc[r.location].days         += 1;
      }
      const summary = Object.entries(byLoc).map(([location, d]) => ({
        location,
        netSales:            d.netSales,
        laborCost:           d.laborCost,
        laborHours:          d.laborHours,
        laborPct:            d.netSales > 0 ? Math.round((d.laborCost / d.netSales) * 10000) / 100 : null,
        guestCount:          d.guestCount,
        paidoutTotal:        d.paidoutTotal,
        overShort:           d.overShort,
        expectedDeposit:     Math.round((d.netSales - d.paidoutTotal) * 100) / 100,
        days:                d.days,
      })).sort((a, b) => b.netSales - a.netSales);
      return { summary, dateRange: { from: startDate, to: endDate } };
    });

    case 'search_emails': {
      if (!userId) return { error: 'userId required for email search' };
      const topK = Math.min(Number(input.topK) || 20, 100);
      const results = await searchSimilarEmails(input.query, topK, undefined, userId);
      return { results, count: results.length };
    }

    case 'get_inbox': {
      if (!userId) return { error: 'userId required for inbox' };
      const inbox = await getInbox(userId, userName ?? '', { force: !!input.force });
      // Compact shape — drop heavy fields (snippet, attachmentTexts, suggestedReply)
      // the LLM doesn't need to reason about top-level triage.
      const trim = (e: any) => ({
        uid:          e.uid,
        accountId:    e.accountId,
        accountLabel: e.accountLabel,
        businessLine: e.businessLine,
        from:         e.fromName || e.from,
        subject:      e.subject,
        receivedAt:   e.receivedAt,
        priority:     e.priority,
        category:     e.category,
        summary:      e.summary,
        actionNeeded: e.actionNeeded,
        tags:         e.tags,
        hasAttachments: e.hasAttachments,
      });
      return {
        totalUnread: inbox.totalUnread,
        urgent:      (inbox.urgent  || []).map(trim),
        high:        (inbox.high    || []).map(trim),
        normal:      (inbox.normal  || []).map(trim),
        low:         (inbox.low     || []).map(trim),
        junk:        (inbox.junk    || []).map(trim),
        fetchedAt:   inbox.fetchedAt,
      };
    }

    case 'get_account_emails': {
      if (!userId) return { error: 'userId required for account emails' };
      if (!input.accountId) return { error: 'accountId required — call list_email_accounts first' };
      const emails = await getAccountEmails(userId, userName ?? '', input.accountId);
      const trimmed = emails.map(e => ({
        uid:          e.uid,
        accountId:    e.accountId,
        accountLabel: e.accountLabel,
        businessLine: e.businessLine,
        from:         e.fromName || e.from,
        subject:      e.subject,
        receivedAt:   e.receivedAt,
        priority:     e.priority,
        category:     e.category,
        summary:      e.summary,
        actionNeeded: e.actionNeeded,
        tags:         e.tags,
        hasAttachments: e.hasAttachments,
      }));
      return { account: input.accountId, count: trimmed.length, emails: trimmed };
    }

    case 'list_email_accounts': {
      if (!userId) return { error: 'userId required for accounts' };
      const accounts = await getUserAccounts(userId);
      return {
        count: accounts.length,
        accounts: accounts.map(a => ({
          id:           a.id,
          label:        a.label,
          email:        a.email,
          businessLine: a.businessLine,
        })),
      };
    }

    case 'search_past_conversations': {
      if (!userId) return { error: 'userId required for conversation search' };
      if (!input.query) return { error: 'query is required' };
      const hits = await searchPastConversations(userId, input.query, {
        topK:     typeof input.topK     === 'number' ? input.topK     : undefined,
        agent:    typeof input.agent    === 'string' ? input.agent    : undefined,
        dateFrom: typeof input.dateFrom === 'string' ? input.dateFrom : undefined,
        dateTo:   typeof input.dateTo   === 'string' ? input.dateTo   : undefined,
        location: typeof input.location === 'string' ? input.location : undefined,
      });
      // Compact shape — drop the embedding-only fields the LLM doesn't need.
      return {
        count:   hits.length,
        results: hits.map(h => ({
          agent:          h.agent,
          conversationId: h.conversationId,
          turn:           h.turn,
          when:           h.createdAt,
          // Trim excerpts so the LLM context stays bounded — it can ask for
          // a specific conversationId via a follow-up tool call if it needs more.
          text:           h.text.length > 1200 ? h.text.slice(0, 1200) + '…' : h.text,
          score:          h.score,
        })),
      };
    }

    case 'get_reconciliation': return cached(
      `tool:get_reconciliation:${Math.min(Number(input.days) || 7, 365)}`,
      TTL.RECON_5MIN,
      async () => {
      const days = Math.min(Number(input.days) || 7, 365);
      const summary = await runReconciliation(days);
      // Return a compact view so the LLM doesn't get overwhelmed by 100+ raw records
      const discrepancies = summary.records.filter(r => r.status === 'discrepancy');
      const pending       = summary.records.filter(r => r.status === 'r365_pending');
      const missing       = summary.records.filter(r => r.status === 'missing_r365' || r.status === 'missing_toast');
      return {
        stats:           summary.byStatus,
        dateRange:       summary.dateRange,
        byLocation:      summary.byLocation,
        discrepancies:   discrepancies.slice(0, 20).map(r => ({
          location: r.location, date: r.date,
          toast: r.toastRevenue, r365: r.r365NetSales,
          delta: r.delta, deltaPct: r.deltaPct,
        })),
        pending:         pending.slice(0, 10).map(r => ({ location: r.location, date: r.date, r365NetSales: r.r365NetSales })),
        missing:         missing.slice(0, 10).map(r => ({ location: r.location, date: r.date, status: r.status })),
        fetchedAt:       summary.fetchedAt,
      };
    });

    case 'check_data_coherence': {
      if (!input.dateFrom || !input.dateTo) {
        return { error: 'dateFrom and dateTo are required (YYYY-MM-DD)' };
      }
      const result = await checkDataCoherence({
        location: typeof input.location === 'string' ? input.location : undefined,
        dateFrom: String(input.dateFrom),
        dateTo:   String(input.dateTo),
      });
      // Return a compact shape: keep the headline interpretation prominent,
      // include byLocation for the agent to point at outliers, and trim the
      // per-row detail to the worst offenders so the LLM context stays bounded.
      const incoherent = result.rows
        .filter(r => !r.coherent)
        .sort((a, b) => Math.abs(b.overShort) - Math.abs(a.overShort))
        .slice(0, 30);
      return {
        dateRange:        result.dateRange,
        summary:          result.summary,   // includes the `interpretation` headline to QUOTE
        byLocation:       result.byLocation,
        incoherentRows:   incoherent,
        totalRowsChecked: result.rows.length,
        fetchedAt:        result.fetchedAt,
      };
    }

    case 'get_uber_ledger': {
      const { listLedger, getLedgerBoard } = await import('../reconciliation/uber-ledger.js');
      // If no narrowing filter is provided, return the board view (grouped
      // by state) — the operator-friendly shape. With filters, return a
      // flat array.
      const hasFilter = !!(input.state || input.location || input.payPeriodStart || input.needsOperatorReview !== undefined);
      if (!hasFilter) {
        const board = await getLedgerBoard();
        return {
          shape: 'board',
          counts: {
            expected:  board.expected.length,
            ready:     board.ready.length,
            running:   board.running.length,
            approved:  board.approved.length,
            escalated: board.escalated.length,
            failed:    board.failed.length,
            total:     Object.values(board).reduce((s, arr) => s + arr.length, 0),
          },
          board: {
            // Operator-attention states first; approved last (terminal).
            escalated: board.escalated,
            failed:    board.failed,
            running:   board.running,
            ready:     board.ready,
            expected:  board.expected,
            approved:  board.approved,
          },
          interpretation: (board.escalated.length + board.failed.length) > 0
            ? `${board.escalated.length + board.failed.length} row(s) need operator review (escalated or failed). ${board.ready.length} ready to run.`
            : board.ready.length > 0
              ? `${board.ready.length} row(s) ready to run; everything else either pending settlement or already approved.`
              : board.expected.length > 0
                ? `${board.expected.length} row(s) waiting for settlement date (Uber pays out weekly on Tuesdays); nothing actionable until then.`
                : 'No reconciliations in the ledger. Operator may need to populate it via the admin route.',
        };
      }
      const limit = Math.min(Math.max(Number(input.limit) || 200, 1), 1000);
      const rows = await listLedger({
        state:           input.state as any,
        locationCode:    typeof input.location === 'string' ? input.location : undefined,
        payPeriodStart:  typeof input.payPeriodStart === 'string' ? input.payPeriodStart : undefined,
        needsOperatorReview: typeof input.needsOperatorReview === 'boolean' ? input.needsOperatorReview : undefined,
        limit,
      });
      return { shape: 'flat', count: rows.length, results: rows };
    }

    case 'search_uber_reconciliations': {
      const { uberReconCol } = await import('../reconciliation/uber-audit-store.js');
      const col = await uberReconCol();
      const filter: Record<string, unknown> = {};
      if (typeof input.location === 'string' && input.location) {
        // Substring match — operator natural language might say "Quail Roost"
        // while the canonical locationCode is "21 - Quail Roost".
        filter.locationCode = { $regex: input.location.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), $options: 'i' };
      }
      if (typeof input.status === 'string' && input.status) {
        filter.status = input.status;
      }
      if (typeof input.payPeriodStart === 'string' && input.payPeriodStart) {
        filter.payPeriodStart = input.payPeriodStart;
      }
      if (typeof input.dateFrom === 'string' || typeof input.dateTo === 'string') {
        const startedAt: Record<string, Date> = {};
        if (typeof input.dateFrom === 'string') startedAt.$gte = new Date(input.dateFrom);
        if (typeof input.dateTo   === 'string') startedAt.$lte = new Date(input.dateTo);
        filter.startedAt = startedAt;
      }
      const limit = Math.min(Math.max(Number(input.limit) || 50, 1), 500);
      const docs = await col.find(filter, {
        projection: {
          _id: 1, locationCode: 1, payPeriodStart: 1, payPeriodEnd: 1,
          status: 1, outcome: 1, reasonCode: 1, reason: 1, attemptNumber: 1,
          uberTransactionId: 1, mappedLinesTotal: 1, residualAmount: 1, residualAccountId: 1,
          'r365Bd.bdNumber': 1, 'r365Bd.status': 1,
          'uberPayout.totalPayout': 1, 'uberPayout.settlementDate': 1,
          startedAt: 1, completedAt: 1, source: 1,
        },
        sort: { startedAt: -1 },
        limit,
      }).toArray();
      return {
        count: docs.length,
        filter,
        results: docs.map(d => ({
          runId:             d._id,
          locationCode:      d.locationCode,
          payPeriod:         `${d.payPeriodStart}..${d.payPeriodEnd}`,
          status:            d.status,
          outcome:           d.outcome,
          reasonCode:        d.reasonCode,
          reason:            d.reason,
          attemptNumber:     d.attemptNumber,
          uberTransactionId: d.uberTransactionId,
          uberTotalPayout:   d.uberPayout?.totalPayout ?? null,
          settlementDate:    d.uberPayout?.settlementDate ?? null,
          mappedLinesTotal:  d.mappedLinesTotal,
          residualAmount:    d.residualAmount,
          residualAccountId: d.residualAccountId,
          bdNumber:          d.r365Bd?.bdNumber ?? null,
          bdStatus:          d.r365Bd?.status   ?? null,
          source:            d.source,
          startedAt:         d.startedAt,
          completedAt:       d.completedAt,
        })),
      };
    }

    case 'get_uber_location_mapping': {
      const { storeMappingCol } = await import('../reconciliation/uber-store-mapping.js');
      const col = await storeMappingCol();
      const filter: Record<string, unknown> = {};
      if (typeof input.location === 'string' && input.location) {
        filter.locationCode = { $regex: input.location.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), $options: 'i' };
      }
      const docs = await col.find(filter, {
        projection: { _id: 0, locationCode: 1, uemStoreName: 1, r365Location: 1, r365CheckingAccount: 1, lastVerifiedAt: 1 },
      }).toArray();
      return {
        count:   docs.length,
        results: docs,
        note:    docs.length === 0
          ? 'No store mappings configured. An operator must seed cao_store_mapping before any Uber reconciliation can run (R-UBER-1).'
          : undefined,
      };
    }

    case 'get_uber_diff_distribution': {
      const { uberDiffDistributionByLocation } = await import('../reconciliation/uber-audit-store.js');
      const defaultSince = new Date(Date.now() - 90 * 24 * 60 * 60 * 1000).toISOString();
      const sinceIso = typeof input.sinceIso === 'string' && input.sinceIso ? input.sinceIso : defaultSince;
      const rows = await uberDiffDistributionByLocation(sinceIso);
      return {
        sinceIso,
        count: rows.length,
        results: rows,
        interpretation: rows.length === 0
          ? 'No approved Uber reconciliations in the window. Either nothing has run yet or all runs escalated/refused.'
          : `Aggregated /Diff residuals across ${rows.length} location(s). Per-location mean should hover near $0; trending away from zero is the early-warning signal that an upstream Uber category mapping has drifted. Compare each location's mean against the soft-cap (default max($1.00, 0.1% × payout)).`,
      };
    }

    case 'list_winin_deposits': {
      const statuses: WininDepositStatus[] | undefined = typeof input.status === 'string' && input.status
        ? input.status.split(',').map((s: string) => s.trim()).filter(Boolean) as WininDepositStatus[]
        : undefined;
      const limit = input.limit ? Math.min(500, Number(input.limit) || 50) : 50;
      const sinceDate = input.since ? new Date(input.since) : undefined;
      const untilDate = input.until ? new Date(input.until) : undefined;
      if (sinceDate && Number.isNaN(sinceDate.getTime())) {
        return { error: `Invalid 'since' date: ${input.since}` };
      }
      if (untilDate && Number.isNaN(untilDate.getTime())) {
        return { error: `Invalid 'until' date: ${input.until}` };
      }
      const rows = await listWininProposals({
        status:    statuses && statuses.length > 0 ? statuses : undefined,
        limit,
        phone:     typeof input.phone === 'string' ? input.phone : undefined,
        minAmount: typeof input.minAmount === 'number' ? input.minAmount : undefined,
        sinceDate, untilDate,
      });
      // Return a compact shape so the LLM doesn't drown in fields. Include the
      // information needed to talk about each row: identity, amounts, match, status.
      return {
        count: rows.length,
        deposits: rows.map(r => ({
          id:                 r._id,
          emailId:            r.emailId,
          receivedAt:         r.receivedAt,
          status:             r.status,
          match:              r.match.overall,
          matchNotes:         r.match.notes,
          emailName:          r.extracted.customerName,
          walletName:         r.wallet.customer,
          phone:              r.extracted.phone,
          amount:             r.extracted.amount,
          promoCode:          r.extracted.promoCode,
          isFirstDeposit:     r.extracted.isFirstDeposit,
          balanceBefore:      r.wallet.balance,
          balanceAfter:       r.execution?.balanceAfter ?? null,
          txId:               r.execution?.txId ?? null,
          rejectionReason:    r.rejectionReason,
        })),
      };
    }

    case 'get_winin_deposit': {
      if (!input.id || typeof input.id !== 'string') {
        return { error: 'id is required' };
      }
      const doc = await getWininProposal(input.id);
      if (!doc) return { error: `Deposit ${input.id} not found` };
      return doc;
    }

    case 'summarize_winin_deposits_today': {
      const day = typeof input.date === 'string' && input.date ? new Date(input.date) : new Date();
      if (Number.isNaN(day.getTime())) {
        return { error: `Invalid date: ${input.date}` };
      }
      const summary = await summarizeWininDay(day);
      return {
        date:               summary.date,
        total:              summary.total,
        totalAmount:        summary.totalAmount,
        byStatus:           summary.byStatus,
        matchRate:          summary.matchRate,
        mismatchRate:       summary.mismatchRate,
        phoneNotFoundRate:  summary.phoneNotFoundRate,
        largestPending:     summary.largestPending,
        highValuePending:   summary.highValuePending.map(r => ({
          id: r._id, name: r.extracted.customerName, phone: r.extracted.phone, amount: r.extracted.amount,
        })),
        recentMismatches:   summary.recentMismatches.map(r => ({
          id: r._id, name: r.extracted.customerName, phone: r.extracted.phone, amount: r.extracted.amount,
          notes: r.match.notes,
        })),
      };
    }

    case 'list_compliance_items': return cached(
      `tool:list_compliance_items:${JSON.stringify({s:input.severity,j:input.jurisdiction,src:input.sourceId,a:input.actionableOnly,d:input.sinceDays,l:input.limit})}`,
      TTL.COMPLIANCE_60MIN,
      async () => {
      const sevs: ComplianceSeverity[] | undefined = typeof input.severity === 'string' && input.severity
        ? input.severity.split(',').map((s: string) => s.trim()).filter(Boolean) as ComplianceSeverity[]
        : undefined;
      const sinceDays = typeof input.sinceDays === 'number' ? input.sinceDays : 7;
      const sinceDate = new Date(Date.now() - sinceDays * 86_400_000);
      const items = await listComplianceItems({
        jurisdiction:    typeof input.jurisdiction === 'string' ? input.jurisdiction : undefined,
        severity:        sevs && sevs.length > 0 ? sevs : undefined,
        sourceId:        typeof input.sourceId === 'string' ? input.sourceId : undefined,
        actionableOnly:  Boolean(input.actionableOnly),
        sinceDate,
        limit:           input.limit ? Math.min(100, Number(input.limit) || 25) : 25,
      });
      return {
        count: items.length,
        items: items.map(i => ({
          id:                 i._id,
          source:             i.sourceName,
          jurisdiction:       i.jurisdiction,
          title:              i.title,
          url:                i.url,
          publishedAt:        i.publishedAt,
          firstSeenAt:        i.firstSeenAt,
          severity:           i.severity,
          summary:            i.summary,
          topics:             i.topics,
          deadlines:          i.deadlines,
          actionableForWinin: i.actionableForWinin,
        })),
      };
    });

    case 'list_compliance_deadlines': return cached(
      `tool:list_compliance_deadlines:${typeof input.withinDays === 'number' ? input.withinDays : 90}:${input.includeOverdue !== false}`,
      TTL.COMPLIANCE_60MIN,
      async () => {
      const withinDays = typeof input.withinDays === 'number' ? input.withinDays : 90;
      const includeOverdue = input.includeOverdue !== false;
      const deadlines = await listComplianceDeadlines({ withinDays, includeOverdue });
      return {
        count:     deadlines.length,
        deadlines: deadlines.map(d => ({
          dueDate:    d.dueDate,
          daysOut:    Math.floor((d.dueDate.getTime() - Date.now()) / 86_400_000),
          type:       d.type,
          label:      d.label,
          severity:   d.severity,
          source:     d.sourceName,
          itemTitle:  d.itemTitle,
          itemUrl:    d.itemUrl,
        })),
      };
    });

    case 'get_compliance_digest': return cached(
      `tool:get_compliance_digest`,
      TTL.COMPLIANCE_60MIN,
      async () => {
      const digest = await getLatestComplianceDigest();
      if (!digest) return { error: 'No digest available yet — the poller has not produced one. It runs hourly after server boot.' };
      return digest;
    });

    case 'list_compliance_sources': return cached(
      `tool:list_compliance_sources`,
      TTL.COMPLIANCE_60MIN,
      async () => {
      const lastFetches = await complianceLastFetches();
      return {
        sources: COMPLIANCE_SOURCES.map(s => {
          const last = lastFetches[s.id];
          return {
            id:           s.id,
            name:         s.name,
            url:          s.url,
            jurisdiction: s.jurisdiction,
            fetchType:    s.fetchType,
            lastFetched:  last ? last.startedAt : null,
            lastOk:       last ? last.ok : null,
            lastError:    last ? last.error : null,
            itemsLastRun: last ? last.itemsExtracted : 0,
          };
        }),
      };
    });

    // ─── Per-bakery (BAKERY_TOOLS) ───────────────────────────────────────────

    case 'list_clocked_in': {
      const target = typeof input.location === 'string' ? canonicalBakery(input.location) : null;
      const bakeries = target
        ? [{ name: target, guid: RESTAURANTS[target], collection: '' }]
        : eachBakeryLocation();
      const out: any[] = [];
      const now = Date.now();
      for (const b of bakeries) {
        if (!b.name) continue;
        const live = await liveShifts(b.name);
        for (const s of live) {
          const [emp, job] = await Promise.all([
            employeeByGuid(b.name, s.employeeGuid),
            jobByGuid(b.name, s.jobGuid),
          ]);
          const elapsedH = Math.max(0, (now - s.inDate.getTime()) / 3_600_000);
          out.push({
            location:       b.name,
            employee:       emp?.fullName ?? '(unknown)',
            role:           job?.title ?? '(unknown)',
            inAt:           s.inDate,
            hoursSoFar:     Math.round(elapsedH * 100) / 100,
            hourlyWage:     s.hourlyWage,
            laborCostSoFar: Math.round(elapsedH * s.hourlyWage * 100) / 100,
          });
        }
      }
      out.sort((a, b) => a.inAt.getTime() - b.inAt.getTime());
      return { count: out.length, shifts: out };
    }

    case 'get_labor_by_role': {
      const location = canonicalBakery(input.location);
      if (!location) return { error: `Unknown bakery: ${input.location}` };
      const startStr = String(input.startDate);
      const endStr   = String(input.endDate);
      const lcol = await laborCol(location);
      const jcol = await jobsCol(location);
      const [shifts, jobs] = await Promise.all([
        lcol.find({ businessDate: { $gte: startStr, $lte: endStr }, deleted: { $ne: true } }).toArray(),
        jcol.find({}).toArray(),
      ]);
      const jobByGuidMap = new Map(jobs.map(j => [j._id, j]));
      const agg = new Map<string, { title: string; laborCost: number; regularHours: number; overtimeHours: number; shiftCount: number }>();
      for (const s of shifts) {
        const job = jobByGuidMap.get(s.jobGuid);
        const title = job?.title ?? '(unknown role)';
        const r = agg.get(title) ?? { title, laborCost: 0, regularHours: 0, overtimeHours: 0, shiftCount: 0 };
        r.laborCost     += s.laborCost;
        r.regularHours  += s.regularHours;
        r.overtimeHours += s.overtimeHours;
        r.shiftCount    += 1;
        agg.set(title, r);
      }
      const rows = [...agg.values()]
        .map(r => ({
          ...r,
          laborCost:     Math.round(r.laborCost     * 100) / 100,
          regularHours:  Math.round(r.regularHours  * 100) / 100,
          overtimeHours: Math.round(r.overtimeHours * 100) / 100,
        }))
        .sort((a, b) => b.laborCost - a.laborCost);
      const total = rows.reduce((s, r) => s + r.laborCost, 0);
      return { location, dateRange: { from: startStr, to: endStr }, totalLaborCost: Math.round(total * 100) / 100, byRole: rows };
    }

    case 'get_employee_shifts': {
      const location = canonicalBakery(input.location);
      if (!location) return { error: `Unknown bakery: ${input.location}` };
      const query = String(input.employeeName ?? '').trim().toLowerCase();
      if (!query) return { error: 'employeeName is required' };
      const limit = Math.min(200, Number(input.limit) || 20);

      const ecol = await employeesCol(location);
      const matches = await ecol.find({}).toArray();
      const filtered = matches.filter(e => e.fullName.toLowerCase().includes(query));
      if (filtered.length === 0) return { location, query, matches: [], shifts: [] };

      const guids = filtered.map(e => e._id);
      const lcol = await laborCol(location);
      const shifts = await lcol.find({ employeeGuid: { $in: guids }, deleted: { $ne: true } }).sort({ inDate: -1 }).limit(limit).toArray();
      const jcol = await jobsCol(location);
      const jobs = await jcol.find({}).toArray();
      const jobByGuidMap = new Map(jobs.map(j => [j._id, j]));
      const empByGuid = new Map(filtered.map(e => [e._id, e]));
      return {
        location,
        query,
        matches: filtered.map(e => ({ guid: e._id, fullName: e.fullName, email: e.email })),
        shifts: shifts.map(s => ({
          businessDate: s.businessDate,
          employee:     empByGuid.get(s.employeeGuid)?.fullName ?? '(unknown)',
          role:         jobByGuidMap.get(s.jobGuid)?.title ?? '(unknown)',
          inDate:       s.inDate, outDate: s.outDate,
          regularHours: s.regularHours, overtimeHours: s.overtimeHours,
          hourlyWage:   s.hourlyWage, laborCost: s.laborCost,
          deleted:      s.deleted,
        })),
      };
    }

    case 'list_employees': {
      const target = typeof input.location === 'string' ? canonicalBakery(input.location) : null;
      const query  = typeof input.query === 'string' ? input.query.trim().toLowerCase() : '';
      const limit  = Math.min(500, Number(input.limit) || 50);
      const bakeries = target ? [target] : eachBakeryLocation().map(b => b.name);
      const out: any[] = [];
      for (const loc of bakeries) {
        const col = await employeesCol(loc);
        const filter = query ? { fullName: { $regex: query, $options: 'i' } as any } : {};
        const rows = await col.find(filter).limit(limit).toArray();
        for (const e of rows) {
          out.push({
            location: loc,
            fullName: e.fullName,
            email:    e.email,
            jobs:     e.jobs.map(j => j.title),
          });
          if (out.length >= limit) break;
        }
        if (out.length >= limit) break;
      }
      return { count: out.length, employees: out };
    }

    case 'get_cash_anomalies': {
      const location = canonicalBakery(input.location);
      if (!location) return { error: `Unknown bakery: ${input.location}` };
      const startStr = String(input.startDate);
      const endStr   = String(input.endDate);
      const types: string[] | null = typeof input.types === 'string' && input.types
        ? input.types.split(',').map((s: string) => s.trim()).filter(Boolean)
        : null;
      const minAmount = typeof input.minAmount === 'number' ? input.minAmount : 0;

      const col = await cashCol(location);
      const filter: any = { businessDate: { $gte: startStr, $lte: endStr } };
      if (types) filter.type = { $in: types };
      else       filter.type = { $ne: 'CASH_COLLECTED' };
      const rows = await col.find(filter).sort({ date: -1 }).toArray();
      const filtered = rows.filter(r => Math.abs(r.amount) >= minAmount);
      const summary: Record<string, { count: number; total: number }> = {};
      for (const r of filtered) {
        if (!summary[r.type]) summary[r.type] = { count: 0, total: 0 };
        summary[r.type].count += 1;
        summary[r.type].total += r.amount;
      }
      for (const k of Object.keys(summary)) summary[k].total = Math.round(summary[k].total * 100) / 100;
      return {
        location, dateRange: { from: startStr, to: endStr },
        summary,
        entries: filtered.slice(0, 50).map(e => ({
          businessDate: e.businessDate, date: e.date, type: e.type,
          amount: e.amount, reason: e.reasonName, noSale: e.noSale,
        })),
        truncated: filtered.length > 50,
      };
    }

    case 'get_bakery_info': {
      const location = canonicalBakery(input.location);
      if (!location) return { error: `Unknown bakery: ${input.location}` };
      const info = await getInfo(location);
      if (!info) return { error: `No info doc for ${location} yet — bakery poller may not have run.` };
      return info;
    }

    case 'get_r365_for_bakery': {
      const location = canonicalBakery(input.location);
      if (!location) return { error: `Unknown bakery: ${input.location}` };
      const limit = Math.min(1000, Number(input.limit) || 90);
      const rows = await getR365ForLocation(location, String(input.startDate), String(input.endDate));
      return {
        location,
        dateRange: { from: input.startDate, to: input.endDate },
        count: Math.min(rows.length, limit),
        truncated: rows.length > limit,
        rows: rows.slice(0, limit).map(r => ({
          date: r.date, status: r.status, netSales: r.netSales,
          totalDeposit: r.totalDeposit, overShort: r.overShort, guestCount: r.guestCount,
        })),
      };
    }

    case 'compute_splh': {
      const location = canonicalBakery(input.location);
      if (!location) return { error: `Unknown bakery: ${input.location}` };
      const start = Number(input.startDate);
      const end   = Number(input.endDate);
      // Toast revenue from Neo4j ranking (single-location filter)
      const ranking = await getLocationRanking(start, end).catch(() => []);
      const row = (ranking as any[]).find((r: any) => r.location === location);
      const revenue = row && row.totalRevenue != null ? Number(row.totalRevenue) : 0;
      // Labor hours from per-bakery labor collection
      const dailyTotals = await sumLaborByDay(location, String(start), String(end));
      const laborHours = dailyTotals.reduce((s, d) => s + d.regularHours + d.overtimeHours, 0);
      const laborCost  = dailyTotals.reduce((s, d) => s + d.laborCost, 0);
      const splh = laborHours > 0 ? Math.round((revenue / laborHours) * 100) / 100 : null;
      return {
        location, dateRange: { from: start, to: end },
        revenue: Math.round(revenue * 100) / 100,
        laborHours: Math.round(laborHours * 100) / 100,
        laborCost: Math.round(laborCost * 100) / 100,
        splh,
        guidance: splh == null
          ? 'No labor hours in window; SPLH not computable.'
          : splh < 80  ? 'Below typical cafe target ($80–150/hr) — may indicate overstaffing.'
          : splh > 150 ? 'Above typical cafe target — may indicate understaffing or strong sales.'
          : 'Within typical cafe target ($80–150/hr).',
      };
    }

    default:
      return { error: `Unknown tool: ${name}` };
  }
}

/** Find the canonical RESTAURANTS key (e.g. "Bird Road") from a fuzzy
 *  user input — matches case-insensitively, tolerates trailing whitespace,
 *  underscores, hyphens. Returns null if no unique match. */
function canonicalBakery(input: string): string | null {
  if (!input || typeof input !== 'string') return null;
  const normalize = (s: string) => s.toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();
  const target = normalize(input);
  if (!target) return null;
  for (const k of Object.keys(RESTAURANTS)) {
    if (normalize(k) === target) return k;
  }
  // Substring fallback — allow "kendall" to match "Kendall", "n miami" → "N Miami Beach"
  const matches = Object.keys(RESTAURANTS).filter(k => normalize(k).includes(target));
  return matches.length === 1 ? matches[0] : null;
}
