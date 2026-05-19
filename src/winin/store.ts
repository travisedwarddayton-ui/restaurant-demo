// Winin deposit ledger — thin API over the customer-centric source of truth
// (`winin_customers` collection; deposits live as `transactions[]` inside the
// customer doc). See src/winin/customer-store.ts for the schema.
//
// History (2026-05-13): this module used to own its own `winin_deposits`
// collection. Per Travis's directive, we collapsed to ONE collection with
// deposits embedded as transactions. Production `winin_deposits` was empty
// (verified 0 rows), so we skipped the dual-write/migrate path entirely and
// inverted the writes directly. This file now adapts the old API surface
// (submitProposal / approveProposal / listProposals / etc.) onto
// customer-store calls so callers (server.ts routes, the deposit-ingest
// graph, the Python worker) don't change.
//
// `WininDepositDoc` and `WininTransaction` are structurally identical — the
// store functions return transactions as deposit docs without copying.

import { getDb } from '../db/mongo.js';
import {
  wininCustomersCol,
  upsertCustomerWithTransaction,
  updateTransactionFields,
  getCustomerByTransactionId,
  pluckTransaction,
} from './customer-store.js';
import type { WininTransaction } from './customer-store.js';
import type { DepositSource } from './types.js';

// ─── Types ────────────────────────────────────────────────────────────────────

export type WininDepositStatus =
  | 'pending'    // proposal submitted by worker, awaiting Carlos's review
  | 'approved'   // Carlos approved; execution queued
  | 'rejected'   // Carlos rejected; no deposit will occur
  | 'executed'   // worker completed the deposit in IWCS
  | 'failed';    // worker attempted execution but IWCS rejected/errored

export type WininMatchVerdict = 'match' | 'mismatch' | 'unverified';

export interface WininExtractedFields {
  customerName:    string;
  phone:           string;   // digits-only; never stored with formatting
  amount:          number;   // USD; rounded to 2 decimals on write
  promoCode:       string | null;
  isFirstDeposit:  boolean;
  rawMessage:      string;   // body of the email, preserved for audit
  // D-005: deposit source label that feeds the canonical IWCS Reason
  // ("ATH Movil <date> <time> <nickname>"). The Python parser sets it
  // per branch — "ATH Movil" today, "Cash App" once that parser lands.
  // Optional for backwards-compat with pre-D-005 ledger rows.
  source?:         string;
  // D-005: pre-rendered canonical Reason string the worker proposes on
  // every email. The ledger UI prefills the editable Note input from
  // this; Carlos accepts or overrides before clicking Approve. Whatever
  // ends up in approvedNote is what the bot types into IWCS — defaultReason
  // is the prefill, never the post (D3 human-in-the-loop).
  defaultReason?:  string;
}

export interface WininWalletLookup {
  phone:       string;            // same digits-only format as extracted.phone
  customer:    string | null;     // null when IWCS returned "not found"
  balance:     number | null;     // USD; null when not found
  lookedUpAt:  Date;
  // G-6 / G-7: customer-banner reads. All optional — older proposals
  // (pre-G-6) do not have these. Treat undefined as "not yet captured."
  accountStatus?:     string | null;
  canLogOn?:          boolean | null;
  excludedAreas?:     string | null;
  suspension?:        string | null;
  failedClawbacks?:   string | null;
  verificationState?: string | null;
  language?:          string | null;   // used by buildConfirmationBody (G-7)
}

export interface WininMatch {
  overall:     WininMatchVerdict;
  nameMatch:   boolean;           // case-insensitive, token-set compare
  phoneFound:  boolean;
  notes:       string | null;     // human-readable explanation when mismatch
}

export interface WininExecutionResult {
  txId:                string;                                      // worker-generated, unique
  balanceBefore:       number | null;
  balanceAfter:        number | null;
  voucherApplied:      { code: string; amount: number } | null;     // non-null when FIRST_DEP voucher was created
  executedAt:          Date;
  evidenceScreenshot:  string | null;                               // path on the worker VM or object-storage URL
  error:               string | null;                               // non-null when status='failed'
}

export interface WininDepositDoc {
  _id:           string;                // proposal ID: `winin-<emailId>` for idempotent submits
  emailId:       string;
  emailFrom:     string;
  emailSubject:  string;
  receivedAt:    Date;

  extracted:  WininExtractedFields;
  wallet:     WininWalletLookup;
  match:      WininMatch;

  status:      WininDepositStatus;
  createdAt:   Date;
  updatedAt:   Date;

  approvedAt:        Date | null;
  approvedBy:        string | null;    // userId of the human who approved
  // Amount Carlos confirmed at approval time. Usually identical to
  // extracted.amount (the email); may differ if Carlos overrode the value
  // from the deposit-amount input field in the ledger UI before clicking
  // Approve. Null while pending. When executing, the worker MUST use this
  // if set, falling back to extracted.amount when null.
  approvedAmount:    number | null;
  // Free-text note Carlos confirmed at approval time. Mirrors the string
  // Carlos types into IWCS by hand today ("Customer Name M/D/YYYY h:MM AM")
  // — the executor pastes it into IWCS's deposit-note field so the audit
  // trail matches what a manual operator would have recorded.
  approvedNote:      string | null;
  rejectedAt:        Date | null;
  rejectedBy:        string | null;
  rejectionReason:   string | null;

  execution:  WininExecutionResult | null;

  evidenceScreenshots:  string[];      // verification shots from the worker

  // Per-status-transition audit log. Append-only; lets mapDocToCandidate
  // and the dashboard reconstruct the proposal's history without joining
  // to winin_deposit_events. Each entry mirrors what store.ts already
  // writes at line 387/484/541. Travis 2026-05-19 — typed explicitly so
  // mapDocToCandidate can read reasonCode for operator-override detection.
  audit?: Array<{
    at:          Date;
    by:          string;
    fromStatus:  WininDepositStatus | null;
    toStatus:    WininDepositStatus;
    reasonCode:  string;
    note?:       string | null;
  }>;

  // Cross-system idempotency key (`WININ-yyyymmdd-<sha12>`). Mirrored from
  // the embedded transaction; null/undefined on legacy rows that ingested
  // before Phase A+C. Surfaced to the inbox-preview UI so the operator can
  // see at a glance which emails have hit the durable winin_deposit_events
  // WAL.
  idempotencyKey?: string | null;

  // Customer confirmation reply state (D-006). Set by src/winin/notify.ts
  // after recordExecution transitions a row to 'executed'. Decoupled
  // from execution itself so a failed reply never rolls back the
  // posted deposit. Absent on rows whose ingest predates the feature
  // — treat undefined as "not yet attempted."
  confirmationEmail?: {
    sent:     boolean;
    sentAt:   Date;
    threadId: string | null;
    error:    string | null;
  };
}

// Input shape for POST /api/winin/deposits — what the worker sends.
export interface WininProposalInput {
  emailId:       string;
  emailFrom:     string;
  emailSubject:  string;
  receivedAt:    Date | string;        // ISO string accepted; coerced on write
  extracted:     WininExtractedFields;
  wallet:        Omit<WininWalletLookup, 'lookedUpAt'> & { lookedUpAt?: Date | string };
  evidenceScreenshots?: string[];
}

// Aggregation returned by /api/winin/deposits/summary — the Finance agent's
// orient context pulls this on first message.
export interface WininDailySummary {
  date:          string;                                // YYYY-MM-DD, local
  total:         number;                                // deposit count
  totalAmount:   number;                                // USD, approved+executed+pending
  byStatus:      Record<WininDepositStatus, number>;
  matchRate:     number;                                // pct of proposals with match.overall==='match'
  mismatchRate:  number;                                // pct mismatch
  phoneNotFoundRate: number;                            // pct with phoneFound === false
  largestPending:    number | null;                     // max amount where status==='pending'
  highValuePending:  WininDepositDoc[];                 // pending rows > $500
  recentMismatches:  WininDepositDoc[];                 // last 5 mismatches
}

// ─── Collection accessor ─────────────────────────────────────────────────────
//
// `wininDepositsCol` is retained for backwards-compat with callers that still
// import it (e.g. the legacy CFO-aggregate path before its refactor). It now
// returns the `winin_customers` collection — readers that aggregate over it
// must $unwind transactions[]. Direct .find({ status: ... }) patterns from
// before the refactor no longer work and have been migrated to the
// listProposals() helper.

export const WININ_CUSTOMERS_COLLECTION = 'winin_customers';

export async function wininDepositsCol() {
  return wininCustomersCol();
}

// ─── Match computation ───────────────────────────────────────────────────────

/** Normalize a name for comparison — lowercase, collapse whitespace, strip punctuation. */
function normalizeName(s: string): string {
  return s.toLowerCase().replace(/[^\p{L}\s]/gu, ' ').split(/\s+/).filter(Boolean).join(' ');
}

/** Are two names the same human, tolerating word-order and extra middle names? */
function namesMatch(a: string, b: string): boolean {
  const na = normalizeName(a);
  const nb = normalizeName(b);
  if (!na || !nb) return false;
  if (na === nb) return true;
  const sa = new Set(na.split(' '));
  const sb = new Set(nb.split(' '));
  // Full token-set equality, OR one is a subset of the other (middle-name difference)
  if (sa.size === sb.size && [...sa].every(t => sb.has(t))) return true;
  const smaller = sa.size < sb.size ? sa : sb;
  const larger  = sa.size < sb.size ? sb : sa;
  return [...smaller].every(t => larger.has(t));
}

export function computeMatch(extracted: WininExtractedFields, wallet: WininWalletLookup): WininMatch {
  if (!wallet.customer) {
    return { overall: 'mismatch', nameMatch: false, phoneFound: false, notes: 'phone not found in IWCS' };
  }
  const ok = namesMatch(extracted.customerName, wallet.customer);
  if (ok) {
    return { overall: 'match', nameMatch: true, phoneFound: true, notes: null };
  }
  return {
    overall: 'mismatch',
    nameMatch: false,
    phoneFound: true,
    notes: `name mismatch: email says "${extracted.customerName}" but IWCS says "${wallet.customer}"`,
  };
}

// ─── Write operations ────────────────────────────────────────────────────────

function round2(n: number): number { return Math.round(n * 100) / 100; }

function coerceDate(d: Date | string): Date {
  if (d instanceof Date) return d;
  const parsed = new Date(d);
  if (Number.isNaN(parsed.getTime())) {
    throw new Error(`Invalid date value: ${d}`);
  }
  return parsed;
}

function validateProposal(input: WininProposalInput): void {
  if (!input.emailId)     throw new Error('emailId is required');
  if (!input.emailFrom)   throw new Error('emailFrom is required');
  if (!input.receivedAt)  throw new Error('receivedAt is required');
  if (!input.extracted)   throw new Error('extracted is required');
  if (!input.extracted.customerName)       throw new Error('extracted.customerName is required');
  if (!input.extracted.phone)              throw new Error('extracted.phone is required');
  if (!/^\d{7,15}$/.test(input.extracted.phone)) {
    throw new Error(`extracted.phone must be 7-15 digits, got: ${input.extracted.phone}`);
  }
  if (typeof input.extracted.amount !== 'number' || !isFinite(input.extracted.amount)) {
    throw new Error('extracted.amount must be a finite number');
  }
  if (input.extracted.amount <= 0) {
    throw new Error(`extracted.amount must be positive, got: ${input.extracted.amount}`);
  }
  if (!input.wallet) throw new Error('wallet is required');
  if (!input.wallet.phone) throw new Error('wallet.phone is required');
  if (input.wallet.phone !== input.extracted.phone) {
    throw new Error('wallet.phone must match extracted.phone (digits only, same number)');
  }
}


// ─── Source-label inference ──────────────────────────────────────────────────
//
// Convert the heterogeneous "source" signals on an inbound proposal
// (`extracted.source` literal from the parser, or `emailFrom` domain) into the
// canonical DepositSource label used by the customer-store. Centralized so
// the parser, the legacy worker path, and the dashboard agree on labels.

function inferDepositSourceFromInput(input: WininProposalInput): DepositSource | null {
  const s = (input.extracted as any).source as string | undefined;
  if (s === 'ATH Movil' || s === 'ATH-Móvil') return 'ATH-Móvil';
  if (s === 'Cash App') return 'Cash App';
  const from = (input.emailFrom ?? '').toLowerCase();
  if (from.includes('athmovil'))   return 'ATH-Móvil';
  if (from.includes('cash.app') || from.includes('square.com')) return 'Cash App';
  return null;
}

/** Project a WininTransaction (the embedded form inside a customer doc) back
 *  into the legacy WininDepositDoc shape callers expect. The two are
 *  structurally identical — this is a typed cast. */
function txAsDeposit(t: WininTransaction): WininDepositDoc {
  return t as unknown as WininDepositDoc;
}

// ─── Write: submitProposal (autonomous, with IWCS lookup) ────────────────────

/**
 * Submit a new proposal or update an existing one (idempotent on emailId).
 *
 * Re-submitting for the same emailId while it is already executed/failed/
 * rejected is refused — those states represent completed lifecycle decisions.
 * pending and approved rows can be re-submitted (the latter happens when an
 * autonomous re-ingest beats the worker to the execute queue).
 */
export async function submitProposal(input: WininProposalInput): Promise<WininDepositDoc> {
  validateProposal(input);

  const _id = `winin-${input.emailId}`;
  const now = new Date();

  const existing = pluckTransaction(await getCustomerByTransactionId(_id), _id);
  const RESUBMITTABLE: WininDepositStatus[] = ['pending', 'approved'];
  if (existing && !RESUBMITTABLE.includes(existing.status)) {
    throw new Error(
      `Cannot re-submit proposal ${_id}: it is already in status "${existing.status}". ` +
      `Delete the record manually if a genuine re-do is intended.`,
    );
  }

  const extracted: WininExtractedFields = {
    customerName:    input.extracted.customerName.trim(),
    phone:           input.extracted.phone,
    amount:          round2(input.extracted.amount),
    promoCode:       input.extracted.promoCode ? input.extracted.promoCode.toUpperCase() : null,
    isFirstDeposit:  Boolean(input.extracted.isFirstDeposit),
    rawMessage:      input.extracted.rawMessage ?? '',
    ...(input.extracted.source        ? { source:        input.extracted.source        } : {}),
    ...(input.extracted.defaultReason ? { defaultReason: input.extracted.defaultReason } : {}),
  };

  const wallet: WininWalletLookup = {
    phone:       input.wallet.phone,
    customer:    input.wallet.customer ?? null,
    balance:     input.wallet.balance === null || input.wallet.balance === undefined ? null : round2(input.wallet.balance),
    lookedUpAt:  input.wallet.lookedUpAt ? coerceDate(input.wallet.lookedUpAt) : now,
  };

  const match = computeMatch(extracted, wallet);

  // Autonomous-mode disposition (per 2026-05-09 directive). Match →
  // auto-approve; mismatch → auto-reject; unverified → pending (chat-agent
  // surface). The strict-zero coherence gate runs post-execute in the
  // worker, flipping the row to 'failed' if books don't close.
  let status:           WininDepositStatus;
  let approvedAt:       Date | null = null;
  let approvedBy:       string | null = null;
  let approvedAmount:   number | null = null;
  let approvedNote:     string | null = null;
  let rejectedAt:       Date | null = null;
  let rejectedBy:       string | null = null;
  let rejectionReason:  string | null = null;

  if (match.overall === 'match') {
    status         = 'approved';
    approvedAt     = now;
    approvedBy     = 'auto';
    approvedAmount = extracted.amount;
    approvedNote   = extracted.defaultReason ?? null;
  } else if (match.overall === 'mismatch') {
    status          = 'rejected';
    rejectedAt      = now;
    rejectedBy      = 'auto';
    rejectionReason = match.notes ?? 'auto: name/phone mismatch';
  } else {
    status = 'pending';
  }

  // Build the transaction shape. createdAt is preserved on re-submit so the
  // audit trail's "first seen" is stable; updatedAt advances every write.
  const transaction: WininTransaction = {
    _id,
    emailId:              input.emailId,
    emailFrom:            input.emailFrom,
    emailSubject:         input.emailSubject ?? '',
    receivedAt:           coerceDate(input.receivedAt),
    extracted,
    wallet,
    match,
    status,
    createdAt:            existing?.createdAt ?? now,
    updatedAt:            now,
    approvedAt:           approvedAt   ?? existing?.approvedAt   ?? null,
    approvedBy:           approvedBy   ?? existing?.approvedBy   ?? null,
    approvedAmount:       approvedAmount ?? existing?.approvedAmount ?? null,
    approvedNote:         approvedNote ?? existing?.approvedNote ?? null,
    rejectedAt:           rejectedAt   ?? existing?.rejectedAt   ?? null,
    rejectedBy:           rejectedBy   ?? existing?.rejectedBy   ?? null,
    rejectionReason:      rejectionReason ?? existing?.rejectionReason ?? null,
    execution:            existing?.execution ?? null,
    evidenceScreenshots:  input.evidenceScreenshots ?? existing?.evidenceScreenshots ?? [],
    // Audit: preserve any existing trail and append the new state transition.
    // On a fresh insert, this is the first entry. On a re-submit (existing
    // row in pending/approved), the trail captures the autonomous re-decision.
    audit: [
      ...(existing?.audit ?? []),
      {
        at:         now,
        by:         'system',
        fromStatus: existing?.status ?? null,
        toStatus:   status,
        reasonCode: match.overall === 'match'    ? 'autonomous_match_approved'
                   : match.overall === 'mismatch' ? 'autonomous_mismatch_rejected'
                   :                                'ingested',
        note:       match.overall === 'mismatch' ? rejectionReason : approvedNote,
      },
    ],
    ...(existing?.confirmationEmail ? { confirmationEmail: existing.confirmationEmail } : {}),
  };

  const source = inferDepositSourceFromInput(input);
  if (!source) {
    throw new Error(`submitProposal: cannot infer DepositSource from input (extracted.source=${(input.extracted as any).source}, from=${input.emailFrom})`);
  }
  await upsertCustomerWithTransaction({
    phone:        extracted.phone,
    customerName: extracted.customerName,
    source,
    transaction,
  });

  return txAsDeposit(transaction);
}

// ─── Write: submitProposalAwaitingLookup (deferred-lookup, from email parser) ─

/**
 * Land a proposal whose IWCS wallet lookup hasn't been performed yet.
 * Status is always 'pending'; match.overall='unverified'. Re-submitting a
 * pending row updates extracted/wallet/match in place. Refuses any other
 * status — those states have a real lifecycle decision recorded.
 */
export async function submitProposalAwaitingLookup(input: WininProposalInput): Promise<WininDepositDoc> {
  validateProposal(input);

  const _id = `winin-${input.emailId}`;
  const now = new Date();

  const existing = pluckTransaction(await getCustomerByTransactionId(_id), _id);
  if (existing && existing.status !== 'pending') {
    throw new Error(
      `Cannot re-submit awaiting-lookup proposal ${_id}: it is already in status "${existing.status}". ` +
      `Use submitProposal (with a real wallet lookup) instead.`,
    );
  }

  const extracted: WininExtractedFields = {
    customerName:    input.extracted.customerName.trim(),
    phone:           input.extracted.phone,
    amount:          round2(input.extracted.amount),
    promoCode:       input.extracted.promoCode ? input.extracted.promoCode.toUpperCase() : null,
    isFirstDeposit:  Boolean(input.extracted.isFirstDeposit),
    rawMessage:      input.extracted.rawMessage ?? '',
    ...(input.extracted.source        ? { source:        input.extracted.source        } : {}),
    ...(input.extracted.defaultReason ? { defaultReason: input.extracted.defaultReason } : {}),
  };

  const wallet: WininWalletLookup = {
    phone:       input.extracted.phone,
    customer:    null,
    balance:     null,
    lookedUpAt:  now,
  };
  const match: WininMatch = {
    overall:    'unverified',
    nameMatch:  false,
    phoneFound: false,
    notes:      'IWCS lookup deferred — proposal awaiting human review or Citrix-worker activation',
  };

  const transaction: WininTransaction = {
    _id,
    emailId:              input.emailId,
    emailFrom:            input.emailFrom,
    emailSubject:         input.emailSubject ?? '',
    receivedAt:           coerceDate(input.receivedAt),
    extracted,
    wallet,
    match,
    status:               'pending',
    createdAt:            existing?.createdAt ?? now,
    updatedAt:            now,
    approvedAt:           null,
    approvedBy:           null,
    approvedAmount:       null,
    approvedNote:         null,
    rejectedAt:           null,
    rejectedBy:           null,
    rejectionReason:      null,
    execution:            null,
    evidenceScreenshots:  input.evidenceScreenshots ?? existing?.evidenceScreenshots ?? [],
    audit: [
      ...(existing?.audit ?? []),
      {
        at:         now,
        by:         'system',
        fromStatus: existing?.status ?? null,
        toStatus:   'pending',
        reasonCode: 'ingested_awaiting_lookup',
        note:       'IWCS lookup deferred — awaiting human review or Citrix worker',
      },
    ],
  };

  const source = inferDepositSourceFromInput(input);
  if (!source) {
    throw new Error(`submitProposalAwaitingLookup: cannot infer DepositSource (extracted.source=${(input.extracted as any).source}, from=${input.emailFrom})`);
  }
  await upsertCustomerWithTransaction({
    phone:        extracted.phone,
    customerName: extracted.customerName,
    source,
    transaction,
  });

  return txAsDeposit(transaction);
}

// ─── Lifecycle transitions ───────────────────────────────────────────────────

export async function approveProposal(
  id: string,
  approvedBy: string,
  approvedAmount: number | null = null,
  approvedNote:   string | null = null,
): Promise<WininDepositDoc> {
  if (approvedAmount !== null) {
    if (!isFinite(approvedAmount) || approvedAmount <= 0) {
      throw new Error(`approvedAmount must be a positive finite number, got ${approvedAmount}`);
    }
    approvedAmount = round2(approvedAmount);
  }
  if (approvedNote !== null) {
    approvedNote = approvedNote.trim();
    if (approvedNote.length === 0) approvedNote = null;
    else if (approvedNote.length > 500) {
      throw new Error(`approvedNote exceeds 500 char limit (got ${approvedNote.length})`);
    }
  }
  const now = new Date();
  // Atomic precondition: only approve if status is pending. The audit row
  // is pushed in the SAME atomic update — no observer window where the
  // transaction is 'approved' without its matching audit entry.
  const customer = await updateTransactionFields(
    id,
    { status: 'approved', approvedAt: now, approvedBy, approvedAmount, approvedNote, updatedAt: now },
    {
      requireStatus: 'pending',
      audit: {
        at:         now,
        by:         approvedBy,
        fromStatus: 'pending',
        toStatus:   'approved',
        reasonCode: 'approved_by_operator',
        note:       approvedNote,
      },
    },
  );
  if (!customer) {
    // Disambiguate: not-found vs wrong-status.
    const c = await getCustomerByTransactionId(id);
    const tx = pluckTransaction(c, id);
    if (!tx) throw new Error(`Deposit ${id} not found`);
    throw new Error(`Deposit ${id} cannot be approved — status is "${tx.status}"`);
  }
  const tx = pluckTransaction(customer, id);
  return txAsDeposit(tx!);
}

export async function rejectProposal(
  id: string,
  rejectedBy: string,
  reason: string | null = null,
): Promise<WininDepositDoc> {
  const now = new Date();
  // Read the current status so the audit row's fromStatus is accurate.
  // updateTransactionFields permits both pending and approved → rejected.
  const before = pluckTransaction(await getCustomerByTransactionId(id), id);
  const customer = await updateTransactionFields(
    id,
    { status: 'rejected', rejectedAt: now, rejectedBy, rejectionReason: reason, updatedAt: now },
    {
      requireStatus: ['pending', 'approved'],
      audit: {
        at:         now,
        by:         rejectedBy,
        fromStatus: before?.status ?? null,
        toStatus:   'rejected',
        reasonCode: 'rejected_by_operator',
        note:       reason,
      },
    },
  );
  if (!customer) {
    const c = await getCustomerByTransactionId(id);
    const tx = pluckTransaction(c, id);
    if (!tx) throw new Error(`Deposit ${id} not found`);
    throw new Error(`Deposit ${id} cannot be rejected — status is "${tx.status}"`);
  }
  const tx = pluckTransaction(customer, id);
  return txAsDeposit(tx!);
}

/** Record the worker's execution result. Transitions approved → executed
 *  (or failed, except voucher-only failures which stay executed because the
 *  customer's cash did land — see the existing comments below).
 *
 *  `actor` defaults to 'system' for the legacy HTTP-callback path; the new
 *  deposit-graph `write_customer_audit` node passes `'graph:<runId>'` so
 *  the audit trail names the actual writer. */
export async function recordExecution(
  id: string,
  result: Omit<WininExecutionResult, 'executedAt'> & { executedAt?: Date | string },
  actor: string = 'system',
): Promise<WininDepositDoc> {
  if (!result.txId) throw new Error('execution.txId is required');

  const now = new Date();
  const execution: WininExecutionResult = {
    txId:                result.txId,
    balanceBefore:       result.balanceBefore === null || result.balanceBefore === undefined ? null : round2(result.balanceBefore),
    balanceAfter:        result.balanceAfter  === null || result.balanceAfter  === undefined ? null : round2(result.balanceAfter),
    voucherApplied:      result.voucherApplied ?? null,
    executedAt:          result.executedAt ? coerceDate(result.executedAt) : now,
    evidenceScreenshot:  result.evidenceScreenshot ?? null,
    error:               result.error ?? null,
  };
  // Voucher-only failures: customer's cash landed; only the FTDM voucher
  // needs manual issuance. Still 'executed' from a money-movement perspective.
  const isVoucherOnlyError =
    typeof execution.error === 'string' && execution.error.startsWith('[voucher]');
  const finalStatus: WininDepositStatus =
    execution.error && !isVoucherOnlyError ? 'failed' : 'executed';

  const customer = await updateTransactionFields(
    id,
    { status: finalStatus, execution, updatedAt: now },
    {
      requireStatus: 'approved',
      audit: {
        at:            now,
        by:            actor,
        fromStatus:    'approved',
        toStatus:      finalStatus,
        reasonCode:    finalStatus === 'failed' ? 'iwcs_execution_failed' : 'iwcs_execution_saved',
        ledgerRef:     execution.txId,
        screenshotUri: execution.evidenceScreenshot,
        note:          execution.error,
      },
    },
  );
  if (!customer) {
    const c = await getCustomerByTransactionId(id);
    const tx = pluckTransaction(c, id);
    if (!tx) throw new Error(`Deposit ${id} not found`);
    throw new Error(`Deposit ${id} cannot record execution — status is "${tx.status}", must be "approved"`);
  }
  const tx = pluckTransaction(customer, id);
  return txAsDeposit(tx!);
}

// ─── Read operations ─────────────────────────────────────────────────────────

export interface ListProposalsOpts {
  status?:     WininDepositStatus | WininDepositStatus[];
  limit?:      number;
  sinceDate?:  Date;       // filter by transaction createdAt >= sinceDate
  untilDate?:  Date;       // filter by transaction createdAt < untilDate
  minAmount?:  number;
  phone?:      string;     // exact digits match
}

/** List transactions across all customers, projected as legacy deposit docs.
 *  Uses an aggregation pipeline: $unwind transactions → $match → $sort →
 *  $limit. The per-customer index on identity.phone covers the phone filter;
 *  the multikey index on transactions.status + updatedAt covers the rest. */
export async function listProposals(opts: ListProposalsOpts = {}): Promise<WininDepositDoc[]> {
  const col = await wininCustomersCol();

  // Outer $match narrows by customer-doc fields BEFORE unwinding — keeps the
  // pipeline cheap when filtering by phone.
  const outerMatch: any = {};
  if (opts.phone) outerMatch['identity.phone'] = opts.phone;

  // Inner $match narrows by transaction-level fields AFTER unwinding.
  const innerMatch: any = {};
  if (opts.status) {
    innerMatch['transactions.status'] = Array.isArray(opts.status) ? { $in: opts.status } : opts.status;
  }
  if (opts.sinceDate || opts.untilDate) {
    innerMatch['transactions.createdAt'] = {};
    if (opts.sinceDate) innerMatch['transactions.createdAt'].$gte = opts.sinceDate;
    if (opts.untilDate) innerMatch['transactions.createdAt'].$lt  = opts.untilDate;
  }
  if (opts.minAmount !== undefined) {
    innerMatch['transactions.extracted.amount'] = { $gte: opts.minAmount };
  }
  if (opts.phone) {
    innerMatch['transactions.extracted.phone'] = opts.phone;
  }

  const pipeline: any[] = [];
  if (Object.keys(outerMatch).length) pipeline.push({ $match: outerMatch });
  pipeline.push({ $unwind: '$transactions' });
  if (Object.keys(innerMatch).length) pipeline.push({ $match: innerMatch });
  pipeline.push({ $replaceRoot: { newRoot: '$transactions' } });
  pipeline.push({ $sort: { createdAt: -1 } });
  pipeline.push({ $limit: opts.limit ?? 200 });

  const rows = await col.aggregate(pipeline).toArray();
  return rows as unknown as WininDepositDoc[];
}

export async function getProposal(id: string): Promise<WininDepositDoc | null> {
  const customer = await getCustomerByTransactionId(id);
  const tx = pluckTransaction(customer, id);
  return tx ? txAsDeposit(tx) : null;
}

/** Bulk lookup: given a list of Gmail message IDs, return any proposals
 *  whose `emailId` matches one of them. Used by the inbox-preview UI to
 *  cross-reference unread messages against the ledger so the operator can
 *  see at a glance which emails have already been processed.
 *
 *  Returns a Map keyed by emailId. Missing entries mean "no proposal yet"
 *  (i.e. the deposit-ingest-graph hasn't ingested this email — typically
 *  because the source-router quarantined it). One $match → $unwind →
 *  $match aggregation; uses the existing multikey index. */
export async function getProposalsByEmailIds(emailIds: string[]): Promise<Map<string, WininDepositDoc>> {
  const out = new Map<string, WininDepositDoc>();
  if (emailIds.length === 0) return out;
  const col = await wininCustomersCol();
  const pipeline: any[] = [
    // The outer match is conservative — every emailId is also a transaction
    // _id (`winin-<emailId>`), so we narrow customer docs by transaction
    // membership before unwinding the array.
    { $match: { 'transactions.emailId': { $in: emailIds } } },
    { $unwind: '$transactions' },
    { $match: { 'transactions.emailId': { $in: emailIds } } },
    { $replaceRoot: { newRoot: '$transactions' } },
  ];
  const rows = (await col.aggregate(pipeline).toArray()) as unknown as WininDepositDoc[];
  for (const r of rows) out.set(r.emailId, r);
  return out;
}

/** Daily summary scoped to calendar day in the server's timezone.
 *  Used by the Finance agent's orient context so the first message lands
 *  with a populated ledger snapshot. */
export async function summarizeDay(day: Date = new Date()): Promise<WininDailySummary> {
  const startOfDay = new Date(day);
  startOfDay.setHours(0, 0, 0, 0);
  const endOfDay = new Date(startOfDay);
  endOfDay.setDate(endOfDay.getDate() + 1);

  const rows = await listProposals({ sinceDate: startOfDay, untilDate: endOfDay, limit: 10_000 });

  const byStatus: Record<WininDepositStatus, number> = {
    pending: 0, approved: 0, rejected: 0, executed: 0, failed: 0,
  };
  let totalAmount = 0;
  let matchCount = 0;
  let mismatchCount = 0;
  let phoneNotFound = 0;
  let largestPending: number | null = null;
  const highValuePending: WininDepositDoc[] = [];
  const recentMismatches: WininDepositDoc[] = [];

  for (const r of rows) {
    byStatus[r.status]++;
    if (r.status !== 'rejected' && r.status !== 'failed') {
      totalAmount += r.extracted.amount;
    }
    if (r.match.overall === 'match')      matchCount++;
    if (r.match.overall === 'mismatch')   mismatchCount++;
    if (!r.match.phoneFound)              phoneNotFound++;
    if (r.status === 'pending') {
      if (largestPending === null || r.extracted.amount > largestPending) {
        largestPending = r.extracted.amount;
      }
      if (r.extracted.amount > 500) highValuePending.push(r);
    }
    if (r.match.overall === 'mismatch' && recentMismatches.length < 5) {
      recentMismatches.push(r);
    }
  }

  const total = rows.length;
  const pct = (n: number): number => total === 0 ? 0 : Math.round((n / total) * 1000) / 10;

  return {
    date:               startOfDay.toISOString().slice(0, 10),
    total,
    totalAmount:        round2(totalAmount),
    byStatus,
    matchRate:          pct(matchCount),
    mismatchRate:       pct(mismatchCount),
    phoneNotFoundRate:  pct(phoneNotFound),
    largestPending,
    highValuePending,
    recentMismatches,
  };
}
