// Approve → graph wiring.
//
// The approve handler in src/server.ts flips a proposal from 'pending'
// to 'approved' in Mongo, then kicks off the deposit graph synchronously
// in the same request. This module owns the bridge from
// WininDepositDoc (Mongo shape) to DepositGraphInput (graph shape),
// because that mapping has several non-obvious steps:
//
//   • WininExtractedFields stores `source` as the IWCS label string
//     ("ATH Movil") for the canonical Reason renderer. The graph's
//     DepositSource enum uses the typed form ("ATH-Móvil"). We recover
//     the enum value by re-running the source-router on the email's
//     From: header — the source-router is the single authority for
//     "this email is from X".
//   • amount is in dollars on the doc, cents in the candidate.
//     approvedAmount overrides extracted.amount when set (Carlos may
//     have corrected the parsed value before clicking Approve).
//   • transaction_ref isn't a separate field — emailId is the natural
//     idempotency key (every email has a unique Gmail messageId, and
//     the audit collection's (source, transaction_ref) index keeps the
//     duplicate-prevention contract intact).
//   • reasonNote prefers approvedNote (what Carlos confirmed) over
//     extracted.defaultReason (what the parser proposed). Null skips
//     the IWCS Reason step on the sidecar's vision goal.
//
// Synchronous-by-design — the vision agent runs 30-60s and the
// operator clicks Approve expecting an outcome. Cloud Run's 5-minute
// default request timeout has plenty of headroom; the Python sidecar's
// process-wide mutex serializes anyway so async wouldn't help. If a
// run is interrupted (server crash, deploy), the row stays at
// 'approved' status and `POST /api/winin/deposits/:id/execute`
// re-runs the graph against it (idempotent because the per-customer
// lock + recordExecution's requireStatus guard).

import { runWininDepositGraph, streamWininDepositGraph } from './deposit-graph.js';
import type { DepositGraphNodeEvent } from './deposit-graph.js';
import { routeDepositEmail } from './source-router.js';
import type {
  WininDepositDoc,
} from './store.js';
import type {
  DepositCandidate,
  DepositGraphResult,
  WininDepositReason,
} from './types.js';

export interface GraphRunUser {
  userId:  string;
  name:    string;
  email:   string;
}

export class DepositMappingError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'DepositMappingError';
  }
}

/** Pre-graph gate check. Mirrors the conditions runGate enforces inside
 *  the graph, but runs BEFORE the customer-store status flip so a failed
 *  gate doesn't leave a row stuck at 'approved'. Both `/approve` and
 *  `/execute` handlers call this before invoking the graph.
 *
 *  Why duplicate runGate: defense in depth. runGate is inside the graph
 *  so it ALSO fires from any other graph caller (cron, retry, etc.).
 *  This preflight check protects the HTTP layer from corrupting state. */
export interface PreflightResult {
  ok:         boolean;
  reasonCode?: WininDepositReason;
  reason?:    string;
}

export function preflightCheck(doc: WininDepositDoc): PreflightResult {
  // Mirrors runGate node logic — keep in sync.
  const memo = (process.env.WININ_OPERATOR_MEMO ?? '').trim();
  if (memo === '') {
    return {
      ok: false,
      reasonCode: 'operator_memo_unset',
      reason:     'WININ_OPERATOR_MEMO env is not set. Set it on the TS service to the bot nickname Carlos assigns before approving deposits.',
    };
  }
  if (memo.toLowerCase() === 'deal approved') {
    return {
      ok: false,
      reasonCode: 'operator_memo_unset',
      reason:     'WININ_OPERATOR_MEMO is set to "deal approved" — that is Carlos\'s personal nickname. The bot must have its own distinct nickname.',
    };
  }

  // Amount cap — staged activation knob. The cap is optional; absent
  // means no cap.
  const amountDollars = doc.approvedAmount ?? doc.extracted.amount;
  if (!Number.isFinite(amountDollars) || amountDollars <= 0) {
    return {
      ok: false,
      reasonCode: 'audit_pending_failed',   // closest existing code; refusal happens before pending row would write
      reason:     `proposal has non-positive amount: approvedAmount=${doc.approvedAmount}, extracted.amount=${doc.extracted.amount}`,
    };
  }
  const amountCents = Math.round(amountDollars * 100);
  const capRaw = process.env.WININ_MAX_DEPOSIT_CENTS;
  if (capRaw !== undefined && capRaw !== '') {
    const cap = parseInt(capRaw, 10);
    if (Number.isFinite(cap) && cap > 0 && amountCents > cap) {
      return {
        ok: false,
        reasonCode: 'amount_over_cap',
        reason:     `deposit amount $${(amountCents/100).toFixed(2)} exceeds activation cap $${(cap/100).toFixed(2)} (WININ_MAX_DEPOSIT_CENTS=${cap}). Raise the cap or wait for staged rollout.`,
      };
    }
  }

  return { ok: true };
}

/** Map a stored WininDepositDoc to a DepositCandidate ready for the
 *  graph. Throws DepositMappingError when the doc is missing fields
 *  that the candidate requires (so the approve handler can return
 *  a clean 4xx). */
export function mapDocToCandidate(doc: WininDepositDoc): DepositCandidate {
  // Resolve the typed DepositSource by re-running the source-router on
  // the email's From: header. We can't trust extracted.source here
  // because it's the IWCS-label string ("ATH Movil"), not the enum.
  const route = routeDepositEmail({
    message_id:  doc.emailId,
    thread_id:   '',                     // unused by source-router
    from:        doc.emailFrom,
    subject:     doc.emailSubject,
    raw_eml:     '',                     // unused by source-router
    received_at: doc.receivedAt instanceof Date ? doc.receivedAt : new Date(doc.receivedAt),
  });
  if (route.source === null) {
    throw new DepositMappingError(
      `cannot derive DepositSource from emailFrom="${doc.emailFrom}": ${route.reason}. ` +
      `This row's email source isn't recognized — it should never have been accepted into the inbox.`,
    );
  }

  // Carlos may have overridden the parsed amount in the ledger UI.
  // approvedAmount wins when set; extracted.amount is the fallback.
  const amountDollars = doc.approvedAmount ?? doc.extracted.amount;
  if (!Number.isFinite(amountDollars) || amountDollars <= 0) {
    throw new DepositMappingError(
      `proposal ${doc._id} has non-positive amount: ` +
      `approvedAmount=${doc.approvedAmount}, extracted.amount=${doc.extracted.amount}`,
    );
  }
  // Round half-up to cents — money in cents is the only unambiguous
  // representation downstream. Mirror src/winin/store.ts round2 semantics.
  const amount_cents = Math.round(amountDollars * 100);

  if (!doc.extracted.phone) {
    throw new DepositMappingError(`proposal ${doc._id} has empty extracted.phone — cannot deposit without a phone`);
  }
  if (!doc.extracted.customerName) {
    throw new DepositMappingError(`proposal ${doc._id} has empty extracted.customerName — cannot deposit without a name to match`);
  }

  const received_at =
    doc.receivedAt instanceof Date ? doc.receivedAt : new Date(doc.receivedAt);

  // Travis 2026-05-19: operator-level override detection. If the
  // proposal's audit log shows the human explicitly approved despite a
  // name divergence (reasonCode='manual_override_name_variant'), thread
  // the flag through to the graph so verify_customer can skip the strict
  // name-equality refusal AND log that the override was honored.
  const auditLog = Array.isArray(doc.audit) ? doc.audit : [];
  const nameVariantOverride = auditLog.some(
    (e) => e && (e as { reasonCode?: string }).reasonCode === 'manual_override_name_variant',
  );
  const operatorOverrides = nameVariantOverride ? { nameVariant: true } : undefined;

  return {
    customer_name:   doc.extracted.customerName,
    customer_phone:  doc.extracted.phone,
    // We don't store a separate customer_email — emailFrom is the
    // closest stable identifier. The graph uses customer_email only
    // for diagnostics today, never for routing decisions.
    customer_email:  doc.emailFrom,
    source:          route.source,
    amount_cents,
    // (source, transaction_ref) is the audit-row idempotency key in
    // winin_deposit_events. emailId is naturally unique per email, so
    // using it here gives the (source, emailId) pair the same
    // deduplication semantics the audit collection was designed for.
    transaction_ref: doc.emailId,
    raw_email_id:    doc.emailId,
    // Propagated into computeIdempotencyKey for the human-readable
    // date prefix. The hash itself is date-independent.
    received_at,
    ...(operatorOverrides ? { operatorOverrides } : {}),
  };
}

/** Build the full graph input from a doc + the approving user. Reads
 *  WININ_OPERATOR_MEMO from env. */
export function buildGraphInput(doc: WininDepositDoc, user: GraphRunUser): {
  candidate:    DepositCandidate;
  operatorMemo: string;
  reasonNote:   string | null;
  user:         GraphRunUser;
} {
  const candidate = mapDocToCandidate(doc);
  // approvedNote is what Carlos confirmed and what the bot will type
  // into IWCS. Fall back to defaultReason (the parser-built canonical
  // string) when Carlos didn't override it.
  const reasonNote =
       (doc.approvedNote && doc.approvedNote.trim()) ? doc.approvedNote
     : (doc.extracted.defaultReason && doc.extracted.defaultReason.trim()) ? doc.extracted.defaultReason
     : null;
  const operatorMemo = process.env.WININ_OPERATOR_MEMO ?? '';
  return { candidate, operatorMemo, reasonNote, user };
}

/** Run the deposit graph against a stored proposal. The caller (the
 *  approve handler or the /execute recovery route) is responsible for
 *  having already confirmed the doc is in the 'approved' state — this
 *  function does not enforce that, because the graph's own
 *  recordExecution() requireStatus guard is the authoritative check. */
export async function runDepositGraphForProposal(
  doc:  WininDepositDoc,
  user: GraphRunUser,
): Promise<DepositGraphResult> {
  const input = buildGraphInput(doc, user);
  return runWininDepositGraph(input);
}

/** Streaming variant of runDepositGraphForProposal. Yields one event per
 *  LangGraph node as it executes, then returns the terminal result. The
 *  approve SSE endpoint forwards each yielded event to the UI verbatim,
 *  so Carlos sees the deposit progress through citrix_connect →
 *  verify_customer → execute_deposit → balance_drift_check →
 *  complete_audit in real time instead of waiting on a single 20-40s
 *  request that gives no feedback. */
export async function* streamDepositGraphForProposal(
  doc:  WininDepositDoc,
  user: GraphRunUser,
): AsyncGenerator<DepositGraphNodeEvent, DepositGraphResult, void> {
  const input = buildGraphInput(doc, user);
  return yield* streamWininDepositGraph(input);
}
