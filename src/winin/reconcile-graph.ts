// Winin deposit reconciliation LangGraph — IWCS-truth backlog.
//
// Travis 2026-05-14: "Backlog implies that it is not processed. The workflow
// should be pulling what is there already and comparing that to what is in
// the ledger, the gap is the backlog. You can't assume that emails equal
// backlog."
//
// This file is the workflow. Runs every 10 min via the reconcile poller:
//
//   pull_iwcs_state → pull_local_pending → match → write_reconciliations → emit_summary
//
// At each step:
//   • pull_iwcs_state    — call sidecar /list-recent-deposits for the last
//                          N days of posted-in-IWCS deposits.
//   • pull_local_pending — read winin_customers.transactions[] where
//                          status ∈ {pending, approved} in the same window.
//   • match              — for each local row, try a HARD match first (the
//                          IWCS row's operatorMemo contains the proposal's
//                          idempotencyKey) then a SOFT match (phone exact
//                          AND amount cents-exact AND IWCS postedAt within
//                          ±2hr of email receivedAt). Travis 2026-05-14
//                          chose the strict policy.
//   • write_reconciliations — for each matched row, flip status to
//                          'executed' with execution receipt synthesized
//                          from the IWCS row, plus an audit transition.
//                          Hard match → recoverySource='cron_reconcile'.
//                          Soft match → recoverySource='carlos_manual'.
//   • emit_summary       — terminal state: counts + dollars reconciled.
//
// Safety properties:
//   • Read-only on IWCS. The reconcile call never mutates IWCS state.
//   • Idempotent. Re-running against the same IWCS result set produces
//     the same final state (already-executed rows are skipped).
//   • Strict match (Travis 2026-05-14): a false-positive match would
//     wrong-mark a pending row as executed, and the customer wouldn't
//     get credited. Soft match requires phone digits exact, amount cents
//     exact, time within ±2 hours of email receipt — narrow enough that
//     a duplicate same-day deposit by the same customer is the only
//     way to collide, which is exceedingly rare in production.
//   • Audit trail. Every reconciliation appends a transactions[].audit
//     row recording the IWCS evidence (ledgerRef, operatorMemo,
//     postedAt) so a wrong match can be diagnosed and rolled back.

import { Annotation, StateGraph, START, END } from '@langchain/langgraph';
import { listRecentDeposits, isAuthLatchTrippedSignature, isStorefrontAuthFailedSignature } from './iwcs-driver.js';
import type { IwcsDepositRecord } from './iwcs-driver.js';
import { listProposals } from './store.js';
import { updateTransactionFields, getCustomerByTransactionId, pluckTransaction } from './customer-store.js';
import type { WininDepositDoc } from './store.js';
import type { TransactionAudit } from './customer-store.js';
import { extractIdempotencyKey } from './idempotency.js';

// ─── Output shape ──────────────────────────────────────────────────────────

export interface ReconcileMatch {
  proposalId:      string;
  emailId:         string;
  customerPhone:   string;
  amountCents:     number;
  matchType:       'hard' | 'soft';
  iwcsLedgerRef:   string | null;
  iwcsOperatorMemo: string | null;
  iwcsPostedAt:    string;
  recoverySource:  'cron_reconcile' | 'carlos_manual';
}

export interface ReconcileResult {
  /** ISO timestamp of this run. */
  asOf:                  string;
  /** Sidecar reported the endpoint is implemented (false = no data, no-op run). */
  endpointImplemented:   boolean;
  /** What the sidecar fetched. */
  iwcsDepositsFetched:   number;
  iwcsDepositsWindowDays: number;
  /** Local pending+approved proposals considered for matching. */
  localPendingConsidered: number;
  /** Successful matches written. */
  matches:               ReconcileMatch[];
  /** Of the local pending+approved, how many are STILL pending after this run. */
  remainingBacklogCount: number;
  remainingBacklogCents: number;
  /** Best-effort sidecar diagnostics. */
  sidecarError:          string | null;
}

// ─── State annotation ──────────────────────────────────────────────────────

const ReconcileState = Annotation.Root({
  sinceDays:           Annotation<number>(),
  iwcsDeposits:        Annotation<IwcsDepositRecord[]>(),
  endpointImplemented: Annotation<boolean>(),
  sidecarError:        Annotation<string | null>(),
  localPending:        Annotation<WininDepositDoc[]>(),
  matches:             Annotation<ReconcileMatch[]>(),
  asOf:                Annotation<string>(),
});

type State = typeof ReconcileState.State;

// ─── Pure helpers (exported for tests) ─────────────────────────────────────

/** Hard-match candidate: the IWCS row's operatorMemo contains the proposal's
 *  idempotencyKey. Only fires for deposits the platform itself posted. */
export function findHardMatch(
  proposal: WininDepositDoc,
  iwcsDeposits: IwcsDepositRecord[],
): IwcsDepositRecord | null {
  const key = (proposal as any).idempotencyKey as string | undefined;
  if (!key) return null;
  for (const d of iwcsDeposits) {
    // Sidecar pre-extracts idempotencyKey when found; we also do a defensive
    // substring scan of operatorMemo in case the pre-extract missed.
    if (d.idempotencyKey === key) return d;
    if (d.operatorMemo && d.operatorMemo.includes(key)) return d;
    if (d.operatorMemo && extractIdempotencyKey(d.operatorMemo) === key) return d;
  }
  return null;
}

/** Soft-match candidate: phone exact + amount cents-exact + IWCS postedAt
 *  within ±2hr of the email's receivedAt. Strict policy per Travis
 *  2026-05-14 — narrow enough that false positives require a same-day
 *  identical-amount duplicate deposit by the same customer.
 *
 *  Returns the FIRST match in chronological order. Ties (rare) go to
 *  the oldest IWCS row.  */
const SOFT_MATCH_WINDOW_MS = 2 * 60 * 60 * 1000;

export function findSoftMatch(
  proposal: WininDepositDoc,
  iwcsDeposits: IwcsDepositRecord[],
): IwcsDepositRecord | null {
  const emailPhone = proposal.extracted?.phone;
  const emailAmountCents = Math.round((proposal.extracted?.amount ?? 0) * 100);
  const emailReceivedMs = proposal.receivedAt instanceof Date
    ? proposal.receivedAt.getTime()
    : new Date(proposal.receivedAt as any).getTime();
  if (!emailPhone || emailAmountCents <= 0 || !Number.isFinite(emailReceivedMs)) {
    return null;
  }

  let best: IwcsDepositRecord | null = null;
  let bestPostedMs = Infinity;
  for (const d of iwcsDeposits) {
    if (d.phone !== emailPhone) continue;
    const iwcsAmountCents = Math.round(d.amount * 100);
    if (iwcsAmountCents !== emailAmountCents) continue;
    const postedMs = new Date(d.postedAt).getTime();
    if (!Number.isFinite(postedMs)) continue;
    if (Math.abs(postedMs - emailReceivedMs) > SOFT_MATCH_WINDOW_MS) continue;
    if (postedMs < bestPostedMs) {
      best = d;
      bestPostedMs = postedMs;
    }
  }
  return best;
}

// ─── Nodes ─────────────────────────────────────────────────────────────────

async function pullIwcsState(s: State): Promise<Partial<State>> {
  try {
    const receipt = await listRecentDeposits({ sinceDays: s.sinceDays });
    return {
      iwcsDeposits:        receipt.deposits,
      endpointImplemented: receipt.endpointImplemented,
      sidecarError:        receipt.error,
      asOf:                receipt.asOf,
    };
  } catch (err: any) {
    // Sidecar unreachable / logged out / latch tripped / 5xx. Treat as
    // no-data and emit a clean summary with the error stashed.
    //
    // Tag known unrecoverable states explicitly so the dashboard's reconcile-
    // status subtitle can surface the right operator action distinct from
    // generic sidecar errors. Mirrors the deposit-ingest-graph prefixes.
    //   [AUTH_LATCH_TRIPPED]     — sidecar restart needed
    //   [STOREFRONT_AUTH_FAILED] — Secret Manager winin-citrix-password rotation needed
    const msg = err?.message ?? String(err);
    let prefix = '';
    if (isAuthLatchTrippedSignature(err))           prefix = '[AUTH_LATCH_TRIPPED] ';
    else if (isStorefrontAuthFailedSignature(err))  prefix = '[STOREFRONT_AUTH_FAILED] ';
    return {
      iwcsDeposits:        [],
      endpointImplemented: false,
      sidecarError:        `${prefix}${msg}`,
      asOf:                new Date().toISOString(),
    };
  }
}

async function pullLocalPending(s: State): Promise<Partial<State>> {
  // Mirror the IWCS query window: only consider local rows whose
  // receivedAt is within the window, otherwise we'd consider rows
  // beyond what /list-recent-deposits could possibly know about.
  const sinceDate = new Date(Date.now() - s.sinceDays * 86_400_000);
  const rows = await listProposals({
    status: ['pending', 'approved'],
    sinceDate,
    limit: 5_000,
  });
  return { localPending: rows };
}

function matchAll(s: State): Partial<State> {
  // Skip work cleanly when no IWCS data was fetched. Match[] empty;
  // the summary node will surface endpointImplemented=false.
  if (!s.iwcsDeposits || s.iwcsDeposits.length === 0) {
    return { matches: [] };
  }
  const matches: ReconcileMatch[] = [];
  for (const proposal of s.localPending ?? []) {
    const hard = findHardMatch(proposal, s.iwcsDeposits);
    if (hard) {
      matches.push({
        proposalId:       proposal._id,
        emailId:          proposal.emailId,
        customerPhone:    proposal.extracted?.phone ?? '',
        amountCents:      Math.round((proposal.extracted?.amount ?? 0) * 100),
        matchType:        'hard',
        iwcsLedgerRef:    hard.ledgerRef,
        iwcsOperatorMemo: hard.operatorMemo,
        iwcsPostedAt:     hard.postedAt,
        recoverySource:   'cron_reconcile',
      });
      continue;
    }
    const soft = findSoftMatch(proposal, s.iwcsDeposits);
    if (soft) {
      matches.push({
        proposalId:       proposal._id,
        emailId:          proposal.emailId,
        customerPhone:    proposal.extracted?.phone ?? '',
        amountCents:      Math.round((proposal.extracted?.amount ?? 0) * 100),
        matchType:        'soft',
        iwcsLedgerRef:    soft.ledgerRef,
        iwcsOperatorMemo: soft.operatorMemo,
        iwcsPostedAt:     soft.postedAt,
        recoverySource:   'carlos_manual',
      });
    }
  }
  return { matches };
}

async function writeReconciliations(s: State): Promise<Partial<State>> {
  for (const m of s.matches ?? []) {
    // Re-read the current proposal to ensure status hasn't already
    // transitioned (Travis's autonomous flow might have executed it in
    // the window between pullLocalPending and writeReconciliations).
    // Idempotent: if it's already 'executed', skip.
    const customer = await getCustomerByTransactionId(m.proposalId);
    const tx = pluckTransaction(customer, m.proposalId);
    if (!tx || tx.status === 'executed' || tx.status === 'rejected' || tx.status === 'failed') {
      continue;
    }

    const audit: TransactionAudit = {
      at:         new Date(),
      by:         'system',
      fromStatus: tx.status,
      toStatus:   'executed',
      reasonCode: 'reconciled_iwcs_truth',
      note:       `${m.matchType}-matched to IWCS ledgerRef=${m.iwcsLedgerRef ?? 'unknown'} postedAt=${m.iwcsPostedAt} memo=${m.iwcsOperatorMemo ?? 'n/a'} recoverySource=${m.recoverySource}`,
    };

    // Synthetic execution receipt: we don't know IWCS balances (the
    // reconcile list doesn't expose them), but we do know the deposit
    // landed. Mark balances null and surface ledgerRef + a synthetic
    // txId that names the recoverySource — that's what the dashboard
    // uses to distinguish auto-posted from reconciled rows.
    await updateTransactionFields(m.proposalId, {
      status: 'executed',
      execution: {
        txId:               `RECON-${m.recoverySource}-${m.proposalId}`,
        balanceBefore:      null,
        balanceAfter:       null,
        voucherApplied:     null,
        executedAt:         new Date(m.iwcsPostedAt),
        evidenceScreenshot: null,
        error:              null,
      } as any,
    }, { audit });
  }
  return {};
}

function emitSummary(s: State): Partial<State> {
  return {};   // result composed in run() below from the accumulated state
}

// ─── Build + run ──────────────────────────────────────────────────────────

let _compiled: ReturnType<ReturnType<typeof buildGraph>['compile']> | null = null;

function buildGraph() {
  return new StateGraph(ReconcileState)
    .addNode('pull_iwcs_state',         pullIwcsState)
    .addNode('pull_local_pending',      pullLocalPending)
    .addNode('match',                   matchAll)
    .addNode('write_reconciliations',   writeReconciliations)
    .addNode('emit_summary',            emitSummary)
    .addEdge(START,                    'pull_iwcs_state')
    .addEdge('pull_iwcs_state',         'pull_local_pending')
    .addEdge('pull_local_pending',      'match')
    .addEdge('match',                   'write_reconciliations')
    .addEdge('write_reconciliations',   'emit_summary')
    .addEdge('emit_summary',            END);
}

/** Run the reconcile graph. Returns a structured summary the poller
 *  surfaces to the dashboard. */
export async function runReconcileGraph(sinceDays: number = 30): Promise<ReconcileResult> {
  if (!_compiled) _compiled = buildGraph().compile();
  const final = await _compiled.invoke({ sinceDays } as any);

  // After matching+writing, what's left in pending+approved is the
  // genuine backlog. Re-read so we're authoritative.
  const sinceDate = new Date(Date.now() - sinceDays * 86_400_000);
  const stillPending = await listProposals({
    status: ['pending', 'approved'],
    sinceDate,
    limit: 100_000,
  });
  const remainingBacklogCount = stillPending.length;
  const remainingBacklogCents = stillPending.reduce(
    (acc, r) => acc + Math.round((r.extracted?.amount ?? 0) * 100), 0,
  );

  return {
    asOf:                   final.asOf,
    endpointImplemented:    final.endpointImplemented,
    iwcsDepositsFetched:    final.iwcsDeposits?.length ?? 0,
    iwcsDepositsWindowDays: sinceDays,
    localPendingConsidered: final.localPending?.length ?? 0,
    matches:                final.matches ?? [],
    remainingBacklogCount,
    remainingBacklogCents,
    sidecarError:           final.sidecarError,
  };
}
