// Winin deposit graph — LangGraph state machine for the IWCS Top-Up Agent.
//
// 2026-05-14 refactor: collapsed from 14 nodes to 10. The IWCS interaction
// layer (8 fine-grained nodes: connect_vpn / launch_citrix / launch_iwcs /
// lookup_customer / verify_name / navigate_to_topup / submit_topup /
// read_ledger_ref / verify_balance_delta) collapses to 3 coarse nodes
// (citrix_connect / verify_customer / execute_deposit) plus the unchanged
// balance_drift_check. The collapse mirrors the way the Python sidecar
// drives IWCS: vision-agent goals are atomic and can't be paused mid-canvas,
// so the only honest node decomposition is per-goal.
//
// The orchestration layer (run_gate, record_audit_pending, acquire_lock,
// write_customer_audit, verify_customer_audit, complete_audit) stays
// granular — those nodes are Mongo writes + lock management + coherence
// verification, all of which DO admit fine-grained decomposition.
//
// Pattern reminders:
//   • Pattern A (auto-retry): Mongo writes/reads, network calls. 3 attempts
//     with backoff via retryWithBackoff.
//   • Pattern B (no retry; post-condition verify): execute_deposit — the
//     irreversible IWCS write. A retry could double-credit. Failure
//     surfaces via the DepositReceipt.error field; the graph fails the row.
//   • Pattern C (semantic fast-fail): name_mismatch, balance_drift,
//     compliance_refused, customer_audit_mismatch — retrying the same
//     state produces the same answer.
//
// Mirrors `src/reconciliation/dss-commit-graph.ts` for CAO. Inherits the
// V1 (structured reasonCode persisted to audit log) and V2 (3-retry +
// audit_persist_failed escalation) semantics shipped today.

import { Annotation, StateGraph, START, END } from '@langchain/langgraph';
import { randomUUID } from 'crypto';
import {
  recordDepositAttempt,
  completeDepositAttempt,
  acquireCustomerLock,
  acquireOrConfirmOwnership,
  releaseCustomerLock,
  findEventByIdempotencyKey,
} from './audit_store.js';
import { computeIdempotencyKey, formatNoteWithIdempotencyKey } from './idempotency.js';
import {
  healthz,
  verifyCustomer,
  executeDeposit,
  listCustomerBalanceHistory,
  isStorefrontAuthFailedSignature,
} from './iwcs-driver.js';
import type { CustomerBalanceHistoryReceipt } from './iwcs-driver.js';
import { recordExecution } from './store.js';
import { getCustomerByTransactionId, pluckTransaction } from './customer-store.js';
import { retryWithBackoff } from './retry.js';
import type {
  DepositCandidate,
  DepositGraphInput,
  DepositGraphResult,
  WininDepositReason,
} from './types.js';
import type { WalletReceipt, DepositReceipt } from './iwcs-driver.js';

// Pattern A retry config — longer backoff for network/Citrix nodes (sessions
// are expensive to establish) than for Mongo (cheap). 3 attempts everywhere.
// Read env per-call (not at module load) so tests can override AFTER import.
// Tests set WININ_RETRY_*_BACKOFF_MS=0 to keep the unit-test budget under the
// default vitest 5s timeout without changing production timing.
const envInt = (name: string, fallback: number): number => {
  const v = Number(process.env[name]);
  return Number.isFinite(v) && v >= 0 ? v : fallback;
};
const retryMongo   = () => ({ attempts: 3, backoffMs: envInt('WININ_RETRY_MONGO_BACKOFF_MS',   200),  backoffFactor: 3 });
const retryNetwork = () => ({ attempts: 3, backoffMs: envInt('WININ_RETRY_NETWORK_BACKOFF_MS', 2000), backoffFactor: 2.5 });
const retryIwcsRead = () => ({ attempts: 3, backoffMs: envInt('WININ_RETRY_IWCS_BACKOFF_MS',    500),  backoffFactor: 3 });

// ─── State annotation ──────────────────────────────────────────────────────

const DepositState = Annotation.Root({
  // Inputs (immutable per run)
  candidate:    Annotation<DepositCandidate>(),
  operatorMemo: Annotation<string>(),
  user:         Annotation<{ userId: string; name: string; email: string }>(),
  /** Pre-formatted canonical Reason string the Python sidecar types into
   *  the IWCS Adjust Balance form. Built by the caller (the approve
   *  handler) from extracted-deposit + receivedAt + operator nickname.
   *  Null skips the Reason step in the sidecar's vision goal. */
  reasonNote:   Annotation<string | null>(),

  // Computed
  auditEventId:   Annotation<string | null>(),
  /** Cross-system deterministic key — computed in recordAuditPending and
   *  threaded forward to executeDeposit so the sidecar types it into the
   *  IWCS Note. See idempotency.ts (`computeIdempotencyKey`). */
  idempotencyKey: Annotation<string | null>(),
  /** The full Note string the bot actually typed into IWCS (reasonNote
   *  with the [idempotencyKey] tag appended). Persisted to the audit
   *  row by completeAudit so reconcile cron can substring-match against
   *  IWCS-side notes without recomputing. Set in executeDepositNode
   *  just before the sidecar call. */
  iwcsNoteTyped:  Annotation<string | null>(),
  /** Set by recoverOpenAttempts when it detects a prior 'saved' attempt
   *  with the same idempotencyKey. Tells completeAudit to skip the
   *  mongo update — the prior row already carries the terminal state;
   *  this graph run is just returning the cached outcome. */
  shortCircuit:   Annotation<'recovered_saved' | null>(),
  /** Unique id used as the lock-holder for the per-customer Mongo lock.
   *  Set in acquireLock, cleared in completeAudit after release. */
  runId:          Annotation<string | null>(),
  iwcsCustomer:   Annotation<WalletReceipt | null>(),
  balanceBefore:  Annotation<number | null>(),
  balanceAfter:   Annotation<number | null>(),
  ledgerRef:      Annotation<string | null>(),
  screenshotUri:  Annotation<string | null>(),

  /** When checkAlreadyDoneManually couldn't conclusively verify (e.g.
   *  sidecar endpoint not yet implemented), this carries the explanation
   *  for the audit row + operator console "duplicate check skipped"
   *  banner. Null on a clean pass or clean fail. */
  duplicateCheckSkippedReason: Annotation<string | null>(),

  // Terminal
  outcome:    Annotation<'saved' | 'failed' | 'quarantined' | null>(),
  reasonCode: Annotation<WininDepositReason | null>(),
  reason:     Annotation<string | null>(),
});

type State = typeof DepositState.State;

// Strict-zero tolerance — same as CAO default, but configurable per
// Mitigation 7. Half a cent unless the operator overrides at runtime.
function strictZeroEpsilon(): number {
  const v = Number(process.env.WININ_STRICT_ZERO_EPSILON);
  return Number.isFinite(v) && v >= 0 ? v : 0.005;
}

// ─── Node 1 — runGate ──────────────────────────────────────────────────────
//
// Refuses if operatorMemo is unset or equals Carlos's personal nickname.
// Memo 20260318 182145:95-96 establishes "deal approved" as Carlos's
// personal nickname; the bot must have its own. Architecture.md §3.F.5
// requires fail-closed default.

async function runGate(s: State): Promise<Partial<State>> {
  const memo = (s.operatorMemo ?? '').trim();
  if (memo === '') {
    return {
      outcome:    'failed',
      reasonCode: 'operator_memo_unset',
      reason:     'WININ_OPERATOR_MEMO env is not set. The bot needs an assigned nickname from Carlos before it can write to IWCS.',
    };
  }
  if (memo.toLowerCase() === 'deal approved') {
    return {
      outcome:    'failed',
      reasonCode: 'operator_memo_unset',
      reason:     'operatorMemo is set to "deal approved" — that is Carlos\'s personal nickname (memo 20260318 182145:95-96). The bot must have its own distinct nickname so audit trails distinguish bot-credited from human-approved deposits.',
    };
  }

  // Mitigation 1 — deposit amount cap. When WININ_MAX_DEPOSIT_CENTS is
  // set, refuse anything larger. Activation can ramp $5 → $25 → $100
  // → $500 → unset by adjusting one env var per stage, with no code
  // change needed. The cap is optional: unset means no cap (existing
  // behavior, preserves test suite).
  const capRaw = process.env.WININ_MAX_DEPOSIT_CENTS;
  if (capRaw !== undefined && capRaw !== '') {
    const cap = parseInt(capRaw, 10);
    if (Number.isFinite(cap) && cap > 0 && s.candidate.amount_cents > cap) {
      return {
        outcome:    'failed',
        reasonCode: 'amount_over_cap',
        reason:     `deposit amount $${(s.candidate.amount_cents/100).toFixed(2)} exceeds activation cap $${(cap/100).toFixed(2)} (WININ_MAX_DEPOSIT_CENTS=${cap}). Refusing pre-action — no IWCS state touched.`,
      };
    }
  }
  return {};   // pass-through
}

// ─── Node 1.5 — recoverOpenAttempts (Phase B durability gate) ──────────────
//
// Runs BEFORE recordAuditPending. Computes the cross-system idempotency
// key from the candidate's identity tuple and looks up any existing
// ledger row by that key. The outcome determines the graph's next move:
//
//   no prior row              → continue to recordAuditPending (new run)
//   prior row, status='saved' → short-circuit: return the cached outcome,
//                                no new ledger row, no IWCS call. This
//                                is the load-bearing protection against
//                                operator-panic re-clicks of /approve.
//   prior row, status='failed', reasonCode in SAFE_RETRY_REASONS
//                             → continue (the prior attempt never
//                                touched IWCS, so a new attempt is
//                                safe; a new ledger row will be added
//                                with attemptNumber=N+1)
//   prior row, status='failed', reasonCode otherwise
//                             → refuse: prior failure may have left
//                                IWCS in an unknown state; manual
//                                reconciliation required.
//   prior row, status='pending'
//                             → refuse: prior graph crashed mid-flight;
//                                we cannot determine IWCS state without
//                                /find-deposit (Phase B sidecar work).
//                                Manual reconciliation required.
//
// SAFE_RETRY_REASONS: failures that provably occurred BEFORE any IWCS
// write. The taxonomy is intentionally conservative — any reason that
// could imply an IWCS-side write is excluded (iwcs_execute_failed,
// balance_drift, customer_audit_*). Better to require human review
// than to risk a double-credit.

const SAFE_RETRY_REASONS: ReadonlySet<string> = new Set([
  // Pre-IWCS configuration / gate failures
  'operator_memo_unset',
  'amount_over_cap',
  'audit_pending_failed',
  'concurrent_customer_run',
  // Sidecar connectivity layer never reached IWCS
  'citrix_connect_failed',
  // Read-only customer verification failures
  'customer_not_found',
  'compliance_refused',
  'name_mismatch',
  // Pre-write duplicate-check scrape failed. The Balance-history page is
  // read-only — any failure at this node (timeout, sidecar throw, vision-
  // agent step cap) provably leaves IWCS untouched. Travis 2026-05-19:
  // omitting this caused the first /execute retry to refuse with
  // iwcs_execute_failed when the underlying attempt only ever read the
  // page. The duplicate check itself will re-run on retry and remains
  // the load-bearing guard.
  'balance_history_check_failed',
]);

async function recoverOpenAttempts(s: State): Promise<Partial<State>> {
  // Compute the key once, BEFORE the lookup. Both this node and
  // recordAuditPending need it — pass it forward via state to avoid
  // recomputation drift.
  const idempotencyKey = computeIdempotencyKey({
    source:          s.candidate.source,
    transaction_ref: s.candidate.transaction_ref,
    amount_cents:    s.candidate.amount_cents,
    customer_phone:  s.candidate.customer_phone,
    received_at:     s.candidate.received_at ?? new Date(),
  });

  let prior: Awaited<ReturnType<typeof findEventByIdempotencyKey>>;
  try {
    prior = await findEventByIdempotencyKey(idempotencyKey);
  } catch (err: any) {
    // Mongo read failure — fail closed. We'd rather refuse than risk a
    // double-credit by skipping the recovery check.
    return {
      idempotencyKey,
      outcome:    'failed',
      reasonCode: 'audit_pending_failed',
      reason:     `ledger lookup by idempotencyKey ${idempotencyKey} failed: ${err?.message ?? err}. ` +
                  `Cannot safely proceed without verifying whether a prior attempt exists.`,
    };
  }

  if (!prior) {
    // First attempt — proceed normally with the computed key
    return { idempotencyKey };
  }

  if (prior.status === 'saved') {
    // Cache-hit recovery. Return the prior outcome without touching
    // IWCS or creating a new ledger row. The /approve handler's
    // response carries the original ledgerRef + balances, so the UI
    // sees a successful completion (idempotent retry of /approve).
    // shortCircuit=recovered_saved tells completeAudit to NOT update
    // the prior row's terminal fields (they're already correct).
    return {
      idempotencyKey,
      outcome:        'saved',
      reasonCode:     'saved',
      reason:         `recovery: prior attempt #${prior.attemptNumber} (audit ${prior._id}) ` +
                      `already saved at ${prior.completedAt?.toISOString() ?? '<unknown>'} ` +
                      `with ledgerRef=${prior.ledgerRef}. Skipping IWCS re-write.`,
      ledgerRef:      prior.ledgerRef,
      balanceBefore:  prior.balanceBefore,
      balanceAfter:   prior.balanceAfter,
      auditEventId:   prior._id,
      iwcsCustomer:   null,    // not re-read; recovery path
      screenshotUri:  prior.screenshotUri,
      shortCircuit:   'recovered_saved',
    };
  }

  if (prior.status === 'failed') {
    const code = prior.reasonCode ?? '';
    if (SAFE_RETRY_REASONS.has(code)) {
      // Prior failure occurred before any IWCS write — safe to attempt
      // again. The new attempt's recordAuditPending will insert a new
      // row with attemptNumber = priorCount + 1.
      return { idempotencyKey };
    }
    // Prior failure may have left IWCS in an unknown state.
    return {
      idempotencyKey,
      outcome:    'failed',
      reasonCode: 'iwcs_execute_failed',
      reason:     `prior attempt #${prior.attemptNumber} (audit ${prior._id}) failed with ` +
                  `reasonCode="${code}", which may have left IWCS in an unknown state. ` +
                  `Cannot safely retry without verifying IWCS-side reality (Phase B /find-deposit). ` +
                  `Manual reconciliation required before re-approving.`,
    };
  }

  // status === 'pending' — prior graph crashed between recordAuditPending
  // and completeAudit. The terminal state is unknown until we can ask
  // IWCS (Phase B will wire this to the sidecar's /find-deposit).
  return {
    idempotencyKey,
    outcome:    'failed',
    reasonCode: 'audit_pending_failed',
    reason:     `prior attempt #${prior.attemptNumber} (audit ${prior._id}) is still 'pending' ` +
                `(started ${prior.startedAt.toISOString()}, never completed). Graph likely crashed mid-flight. ` +
                `Cannot determine IWCS state without /find-deposit (Phase B sidecar). ` +
                `Manual reconciliation required.`,
  };
}

// ─── Node 2 — recordAuditPending ────────────────────────────────────────────
//
// Pre-write a 'pending' row to winin_deposit_events. If Mongo is down,
// abort BEFORE touching Citrix. V2 (CAO 4cba771) pattern: no IWCS write
// without a corresponding audit trail.

async function recordAuditPending(s: State): Promise<Partial<State>> {
  // Phase B: the idempotencyKey was computed and verified-not-already-
  // completed by recoverOpenAttempts. Use it as-is from state. Fall back
  // to recomputation only for the legacy case where the graph was
  // invoked without going through recoverOpenAttempts (which shouldn't
  // happen in production but keeps unit tests that bypass the new node
  // working).
  const idempotencyKey =
    s.idempotencyKey ??
    computeIdempotencyKey({
      source:          s.candidate.source,
      transaction_ref: s.candidate.transaction_ref,
      amount_cents:    s.candidate.amount_cents,
      customer_phone:  s.candidate.customer_phone,
      received_at:     s.candidate.received_at ?? new Date(),
    });

  try {
    const id = await retryWithBackoff(
      () => recordDepositAttempt({
        transaction_ref:      s.candidate.transaction_ref,
        source:               s.candidate.source,
        raw_email_id:         s.candidate.raw_email_id,
        customer_phone:       s.candidate.customer_phone,
        customer_name_email:  s.candidate.customer_name,
        amount_cents:         s.candidate.amount_cents,
        approvedBy:           s.user.userId,
        approvedByName:       s.user.name,
        approvedByEmail:      s.user.email,
        operatorMemo:         s.operatorMemo,
        idempotencyKey,
      }),
      { ...retryMongo(), label: `record_audit_pending ${s.candidate.transaction_ref}` },
    );

    // Mirror the idempotencyKey onto the embedded transaction so the
    // inbox-preview UI can join Gmail messages → proposal → winin_deposit_events
    // WAL in one read. Best-effort — a failure here doesn't roll back the
    // WAL write (the WAL is still the source of truth and the LangGraph
    // will repeat the link on any subsequent touch).
    //
    // The proposal _id is "winin-<emailId>", which equals
    // s.candidate.raw_email_id => "winin-<raw_email_id>".
    try {
      const { updateTransactionFields } = await import('./customer-store.js');
      const txId = `winin-${s.candidate.raw_email_id}`;
      await updateTransactionFields(txId, { idempotencyKey });
    } catch (linkErr: any) {
      console.warn(
        `[deposit-graph] idempotencyKey mirror to proposal failed (non-fatal): ${linkErr?.message ?? linkErr}`,
      );
    }

    return { auditEventId: id, idempotencyKey };
  } catch (err: any) {
    return {
      outcome:    'failed',
      reasonCode: 'audit_pending_failed',
      reason:     `failed to record pending audit event after retries: ${err?.message ?? err}`,
    };
  }
}

// ─── Mitigation 2 — per-customer lock acquire ──────────────────────────────
//
// Prevents two concurrent graphs for the same customer_phone from racing
// the balance read/submit. The lock document's _id is the phone, so
// Mongo's unique-key constraint enforces mutual exclusion atomically.

async function acquireLock(s: State): Promise<Partial<State>> {
  const runId = randomUUID();
  const ttlMs = parseInt(process.env.WININ_LOCK_TTL_MS ?? '300000', 10);

  let outcome: 'acquired' | 'already-mine' | 'contended';
  try {
    outcome = await retryWithBackoff(
      () => acquireOrConfirmOwnership(s.candidate.customer_phone, runId, ttlMs),
      { ...retryMongo(), label: `acquire_lock ${s.candidate.customer_phone}` },
    );
  } catch (err: any) {
    return {
      outcome:    'failed',
      reasonCode: 'audit_pending_failed',
      reason:     `failed to acquire per-customer lock after retries: ${err?.message ?? err}`,
    };
  }
  if (outcome === 'contended') {
    return {
      outcome:    'failed',
      reasonCode: 'concurrent_customer_run',
      reason:     `another graph is currently processing a deposit for ${s.candidate.customer_phone}. Refusing — the queue will retry this candidate when the in-flight run releases the lock (TTL ${Math.round(ttlMs/1000)}s).`,
    };
  }
  return { runId };
}

// Retained for tests and legacy callers; new graph code uses
// acquireOrConfirmOwnership via Pattern A retry instead.
void acquireCustomerLock;

// ─── Node 4 — citrixConnect (collapsed: VPN + Citrix + IWCS launch) ────────
//
// The Python sidecar owns the warm session. This node only needs to
// confirm the sidecar is reachable and reports ok — opening the session
// itself happens lazily on the sidecar's first /verify or /deposit.
//
// Pattern A retry: network failures are the textbook transient class.

async function citrixConnectNode(_s: State): Promise<Partial<State>> {
  try {
    const h = await retryWithBackoff(
      () => healthz(),
      { ...retryNetwork(), label: 'citrix_connect' },
    );
    if (!h.ok) {
      return {
        outcome:    'failed',
        reasonCode: 'citrix_connect_failed',
        reason:     `sidecar /healthz returned ok=false (session=${h.sessionState}, execute_enabled=${h.executeEnabled}). Verify the sidecar process is healthy and execute is enabled.`,
      };
    }
    if (!h.executeEnabled) {
      return {
        outcome:    'failed',
        reasonCode: 'citrix_connect_failed',
        reason:     `sidecar reports execute_enabled=false. Set WININ_EXECUTE_ENABLED=true on the sidecar and restart it before deposits can post.`,
      };
    }
    return {};
  } catch (err: any) {
    // StoreFront cred stale — distinct reasonCode so ops sees the
    // actionable "rotate winin-citrix-password" message instead of
    // chasing a generic connectivity error.
    if (isStorefrontAuthFailedSignature(err)) {
      return {
        outcome:    'failed',
        reasonCode: 'storefront_auth_failed',
        reason:     `Citrix StoreFront rejected the bot credential ("Incorrect user name or password"). Rotate winin-citrix-password in Secret Manager (project=spring-iris-316216) and update /etc/winin-worker/env on winin-vpn-gw, then restart winin-worker.service. Do NOT retry without rotating — every attempt adds an AD bad-password event against cdevarona.`,
      };
    }
    return {
      outcome:    'failed',
      reasonCode: 'citrix_connect_failed',
      reason:     `Citrix sidecar unreachable after retries: ${err?.message ?? err}`,
    };
  }
}

// ─── Node 5 — verifyCustomer (collapsed: lookup + compliance + name check) ──
//
// Single sidecar call returns: customer name, balance, all compliance
// fields, AND a pre-computed compliance refusal reason (G-6). The graph
// then layers a name-match check on top.
//
// Pattern A retry: the IWCS DOM read can be transient (e.g. canvas not
// yet rendered, vision agent re-attempts). Semantic outcomes (customer
// not found, compliance block, name mismatch) are NOT retried — they
// won't change on a repeat read of the same state.

function normalizeName(s: string): string {
  return s.trim().replace(/\s+/g, ' ').toLowerCase();
}

async function verifyCustomerNode(s: State): Promise<Partial<State>> {
  let wallet: WalletReceipt;
  try {
    wallet = await retryWithBackoff(
      () => verifyCustomer(s.candidate.customer_phone),
      { ...retryIwcsRead(), label: `verify_customer ${s.candidate.customer_phone}` },
    );
  } catch (err: any) {
    if (isStorefrontAuthFailedSignature(err)) {
      return {
        outcome:    'failed',
        reasonCode: 'storefront_auth_failed',
        reason:     `Citrix StoreFront rejected the bot credential during /verify ("Incorrect user name or password"). Rotate winin-citrix-password in Secret Manager (project=spring-iris-316216) and update /etc/winin-worker/env on winin-vpn-gw, then restart winin-worker.service.`,
      };
    }
    return {
      outcome:    'failed',
      reasonCode: 'citrix_connect_failed',
      reason:     `sidecar /verify failed after retries for phone ${s.candidate.customer_phone}: ${err?.message ?? err}`,
    };
  }

  if (wallet.customer === null) {
    return {
      outcome:    'failed',
      reasonCode: 'customer_not_found',
      reason:     `IWCS has no customer record for phone ${s.candidate.customer_phone} (or the lookup returned multiple matches and refused to disambiguate). Operator must enroll / disambiguate.`,
    };
  }

  // G-6 compliance gate — server-computed in the sidecar so both sides
  // can't drift on what counts as a refusal. Non-null = refuse.
  if (wallet.complianceBlock) {
    return {
      iwcsCustomer: wallet,
      balanceBefore: wallet.balance,
      outcome:    'failed',
      reasonCode: 'compliance_refused',
      reason:     `${wallet.complianceBlock} (customer ${wallet.customer}, phone ${s.candidate.customer_phone})`,
    };
  }

  // Email-vs-IWCS name strict equality. Normalized: trim, collapse
  // whitespace, lowercase. No fuzzy match — anti-requirement §4.6.3.
  //
  // Travis 2026-05-19: operator-confirmed nickname/variant escape hatch.
  // When the proposal carries operatorOverrides.nameVariant=true (set by
  // mapDocToCandidate when the audit log shows a manual_override_name_variant
  // entry), skip the refusal but log the override into the audit trail.
  // This honors a human operator who has independently verified that the
  // IWCS-side name and the email-side name refer to the same person
  // (typical case — legal name vs ATH-Móvil display nickname).
  const emailName = normalizeName(s.candidate.customer_name);
  const iwcsName  = normalizeName(wallet.customer);
  if (emailName !== iwcsName) {
    if (s.candidate.operatorOverrides?.nameVariant) {
      // Honored override — do NOT refuse. The audit row will reflect the
      // mismatch was bypassed by operator confirmation (visible via the
      // proposal's audit log entry that triggered the override).
      console.warn(
        `[deposit-graph/verify_customer] name_variant override honored for ` +
        `tx ${s.candidate.transaction_ref}: ` +
        `email="${s.candidate.customer_name}" vs IWCS="${wallet.customer}" — ` +
        `operator confirmed same person via proposal audit log.`,
      );
      // fall through to the rest of verify_customer
    } else {
      return {
        iwcsCustomer: wallet,
        balanceBefore: wallet.balance,
        outcome:    'failed',
        reasonCode: 'name_mismatch',
        reason:     `Name on IWCS record "${wallet.customer}" does not match name in email "${s.candidate.customer_name}". Refusing to credit — operator must verify identity.`,
      };
    }
  }

  if (wallet.balance === null) {
    return {
      outcome:    'failed',
      reasonCode: 'citrix_connect_failed',
      reason:     `verify returned a customer name "${wallet.customer}" but balance=null — sidecar could not read the pre-deposit balance, refusing to post without one.`,
    };
  }
  return { iwcsCustomer: wallet, balanceBefore: wallet.balance };
}

// ─── Node 5.5 — checkAlreadyDoneManually (pre-write duplicate check) ──────
//
// Travis 2026-05-18 directive — before the irreversible IWCS write, read
// the customer's Balance history via the inline "Balance history" button
// on the IWCS customer detail page and bail if a row matches the email's
// amount + receivedAt window. Closes the double-credit risk surface:
// without this, if Carlos has already processed the deposit manually
// while the bot's row was sitting in 'pending', the bot's write would
// stack a second credit on top of the manual one.
//
// Fail-closed: if the history read itself fails, we DO NOT write. The
// duplicate-risk surface is too high to proceed under uncertainty.
// Exception: when `endpointImplemented: false` (NotImplementedDriver
// or sidecar version pre-dating this feature), pass through with the
// gap noted in the audit row — the graph still functions in shadow
// mode and the operator console surfaces "duplicate check skipped"
// distinctly from a clean pass.
//
// Window choice: 7 days back, ±48h around email.receivedAt for the
// match. Email-receivedAt drift across timezones + manual-processing
// delays of 24h are both observed in the canonical workflow; ±48h
// catches both without false-positiving on a genuinely-distinct
// next-day deposit. Amount match is cents-exact (no fuzz).

async function checkAlreadyDoneManually(s: State): Promise<Partial<State>> {
  let receipt: CustomerBalanceHistoryReceipt;
  try {
    receipt = await listCustomerBalanceHistory({
      phone:     s.candidate.customer_phone,
      sinceDays: 7,
    });
  } catch (err: any) {
    if (isStorefrontAuthFailedSignature(err)) {
      return {
        outcome:    'failed',
        reasonCode: 'storefront_auth_failed',
        reason:     `Citrix StoreFront rejected the bot credential during pre-write duplicate check. Rotate winin-citrix-password in Secret Manager (project=spring-iris-316216) and update /etc/winin-worker/env on winin-vpn-gw, then restart winin-worker.service.`,
      };
    }
    return {
      outcome:    'failed',
      reasonCode: 'balance_history_check_failed',
      reason:     `Pre-write Balance history check threw (fail-closed to prevent double-credit risk): ${err?.message ?? err}`,
    };
  }

  if (!receipt.endpointImplemented) {
    // Sidecar feature not yet present — graph passes through. The audit
    // row carries this in the reason field so the operator console can
    // surface "duplicate check skipped — sidecar pre-dates the feature".
    return {
      duplicateCheckSkippedReason: `sidecar /customer-balance-history not implemented (${receipt.error ?? 'no detail'})`,
    } as Partial<State>;
  }

  if (receipt.error) {
    return {
      outcome:    'failed',
      reasonCode: 'balance_history_check_failed',
      reason:     `IWCS Balance history scrape returned error (fail-closed): ${receipt.error}`,
    };
  }

  // Match check. Amount: cents-exact. Date: ±48h around email.receivedAt
  // (parsed from candidate.email_received_at_iso if present; otherwise
  // amount-only match which is conservative — false-positives are safe,
  // false-negatives are not).
  const expCents = s.candidate.amount_cents;
  const emailAtRaw = (s.candidate as any).email_received_at_iso
                  ?? (s.candidate as any).email_received_at
                  ?? null;
  const emailAt = emailAtRaw ? new Date(emailAtRaw) : null;
  const emailAtValid = emailAt && !isNaN(emailAt.getTime());

  const match = receipt.history.find(row => {
    if (row.amount == null) return false;
    const rowCents = Math.round(Math.abs(row.amount) * 100);
    if (rowCents !== expCents) return false;
    if (!emailAtValid) return true;  // conservative: amount-only match
    if (!row.postedAt) return true;  // conservative: amount-only when row date unparseable
    const rowAt = new Date(row.postedAt);
    if (isNaN(rowAt.getTime())) return true;
    const hoursDiff = Math.abs(rowAt.getTime() - emailAt!.getTime()) / 36e5;
    return hoursDiff <= 48;
  });

  if (match) {
    const memoNote = match.operatorMemo ? ` (memo: "${match.operatorMemo}")` : '';
    const refNote  = match.ledgerRef    ? ` [ledgerRef ${match.ledgerRef}]`  : '';
    return {
      outcome:    'failed',
      reasonCode: 'already_done_manually',
      reason:     `IWCS Balance history shows a matching deposit already posted for phone ${s.candidate.customer_phone}: ` +
                  `$${(match.amount ?? 0).toFixed(2)} ${match.transactionClass ?? '(class unknown)'} ` +
                  `at ${match.postedAt ?? '(time unknown)'}${refNote}${memoNote}. ` +
                  `Skipping IWCS write to prevent double-credit. ` +
                  `If this is wrong (genuinely two distinct deposits of the same amount within 48h), operator must override via UI.`,
    };
  }

  return {};
}

// ─── Node 6 — executeDeposit (the irreversible IWCS write) ─────────────────
//
// THE single non-retryable node. The Python sidecar's CitrixClient.deposit
// drives the whole Adjust Balance flow via the vision agent: navigates,
// fills Transaction class / type / amount / reason / external ref, submits,
// and reads back balance_after + ledger ref. Internal strict-zero check
// inside deposit() compares against the asked amount; the next node
// (balanceDriftCheck) layers a SECOND strict-zero against the email amount
// to catch operator-override drift.
//
// Pattern B: NEVER retry. A retry of this node could double-credit the
// customer because there's no IWCS un-top-up API and the sidecar's
// post-condition verify is done internally before returning. If
// executeDeposit's HTTP layer throws (timeout, etc.), we cannot know
// whether the write happened, and we fail the row with that ambiguity in
// the audit trail rather than retrying blindly.

async function executeDepositNode(s: State): Promise<Partial<State>> {
  // Compose the IWCS Note: reasonNote with the [WININ-...] tag appended.
  // The tag is what the reconcile cron (Phase D) will substring-match
  // against IWCS Customer Logs to detect ghost-writes or crash-recovery
  // candidates. If somehow idempotencyKey wasn't set (shouldn't happen —
  // recordAuditPending guarantees it), fall back to the bare reasonNote
  // so we still attempt the deposit; reconcile will flag the missing tag.
  const noteToType =
    s.idempotencyKey
      ? formatNoteWithIdempotencyKey(s.reasonNote, s.idempotencyKey)
      : (s.reasonNote ?? null);

  // Pattern B — single attempt, NO retry wrapper here. The transport-level
  // timeout is the only "give up after N ms" signal; any HTTP error means
  // we surface the ambiguity in the audit trail.
  let receipt: DepositReceipt;
  try {
    receipt = await executeDeposit({
      phone:          s.candidate.customer_phone,
      amount:         s.candidate.amount_cents / 100,
      note:           noteToType,
      externalRef:    s.candidate.raw_email_id,
      idempotencyKey: s.idempotencyKey ?? undefined,
      screenshot:     `exec_${s.candidate.raw_email_id}.png`,
    });
  } catch (err: any) {
    return {
      outcome:       'failed',
      reasonCode:    'iwcs_execute_failed',
      iwcsNoteTyped: noteToType,
      reason:        `sidecar /deposit threw before producing a receipt — DO NOT retry. ` +
                     `IWCS state is unknown (the write may or may not have landed). ` +
                     `Operator must verify the customer balance in IWCS before any retry. ` +
                     `Underlying error: ${err?.message ?? err}`,
    };
  }

  // Persist the captured artifacts regardless of outcome — they're useful
  // for forensic reconstruction even when error is set. iwcsNoteTyped is
  // what we BELIEVE was typed (the sidecar's vision agent honors whatever
  // we pass as `note`); reconcile cron cross-checks IWCS-side reality.
  const captured: Partial<State> = {
    balanceBefore: receipt.balanceBefore,
    balanceAfter:  receipt.balanceAfter,
    ledgerRef:     receipt.ledgerRef,
    screenshotUri: receipt.evidencePath,
    iwcsNoteTyped: noteToType,
  };

  if (receipt.error) {
    return {
      ...captured,
      outcome:    'failed',
      reasonCode: 'iwcs_execute_failed',
      reason:     `sidecar /deposit returned with error: ${receipt.error}`,
    };
  }
  return captured;
}

// ─── Node 7 — balanceDriftCheck (TS-side strict-zero against email amount) ──
//
// The sidecar's CitrixClient.deposit already validates that the wallet
// moved by exactly the amount it asked for. This node adds a SECOND
// strict-zero check: did the wallet move by exactly the EMAIL-stated
// amount? Catches operator-override drift (where approvedAmount diverges
// from extracted.amount).
//
// Pattern C — semantic fast-fail. Reading the same state twice produces
// the same answer, so no retry. No auto-rollback (IWCS has no un-top-up
// operation) — the audit row tells the operator to reconcile manually.

async function balanceDriftCheck(s: State): Promise<Partial<State>> {
  const expected = s.candidate.amount_cents / 100;
  const before   = s.balanceBefore ?? 0;
  const after    = s.balanceAfter ?? 0;
  const observed = after - before;
  const drift    = observed - expected;
  const epsilon  = strictZeroEpsilon();

  if (Math.abs(drift) > epsilon) {
    return {
      outcome:    'failed',
      reasonCode: 'balance_drift',
      reason:     `Post-submit balance delta $${observed.toFixed(2)} differs from email-stated amount $${expected.toFixed(2)} by $${drift.toFixed(2)} (epsilon $${epsilon.toFixed(3)}). IWCS has no un-top-up operation — the customer balance is now wrong and requires manual operator reconciliation. Ledger ref: ${s.ledgerRef ?? '(unknown)'}.`,
    };
  }
  return {};
}

// ─── Node 8 — writeCustomerAudit ───────────────────────────────────────────
//
// Travis 2026-05-14 directive: "the audit trail in the customer profile
// should be updated recording the state." This node is the single writer
// of the customer profile's execution result — recordExecution() flips the
// transaction's status from 'approved' to 'executed' AND atomically pushes
// an audit row onto transactions.$.audit[] in the same Mongo op.

async function writeCustomerAuditNode(s: State): Promise<Partial<State>> {
  const transactionId = `winin-${s.candidate.raw_email_id}`;
  const actor = s.runId ? `graph:${s.runId}` : 'graph:unknown';

  // Pattern A retry: Mongo write. recordExecution is idempotent via its
  // requireStatus:'approved' guard — a successful first attempt that we
  // didn't see (response lost) followed by a retry would see status=
  // 'executed' and throw the "cannot record execution" sentinel. Fast-fail
  // on that signal — the first write actually landed.
  const isSemanticAlreadyTerminal = (err: any) => {
    const msg = String(err?.message ?? err);
    return /cannot record execution — status is "(executed|failed)"/.test(msg);
  };
  try {
    await retryWithBackoff(
      () => recordExecution(
        transactionId,
        {
          txId:                s.ledgerRef ?? `iwcs-${randomUUID()}`,
          balanceBefore:       s.balanceBefore,
          balanceAfter:        s.balanceAfter,
          voucherApplied:      null,   // FTDM voucher handling — separate node, future work
          executedAt:          new Date(),
          evidenceScreenshot:  s.screenshotUri ?? null,
          error:               null,
        },
        actor,
      ),
      {
        ...retryMongo(),
        label: `write_customer_audit ${transactionId}`,
        shouldRetry: (err) => !isSemanticAlreadyTerminal(err),
      },
    );
    return {};
  } catch (err: any) {
    if (isSemanticAlreadyTerminal(err)) {
      console.warn(`[winin-graph] write_customer_audit: ${transactionId} already in terminal state on retry — proceeding to verify`);
      return {};
    }
    return {
      outcome:    'failed',
      reasonCode: 'customer_audit_write_failed',
      reason:     `Customer profile write failed for ${transactionId} after retries: ${err?.message ?? err}. ` +
                  `IWCS balance change already happened (passed balance_drift_check) — ` +
                  `customer profile is now out of sync with IWCS truth. Operator must reconcile manually. ` +
                  `Ledger ref: ${s.ledgerRef ?? '(unknown)'}.`,
    };
  }
}

// ─── Node 9 — verifyCustomerAudit (Mongo ↔ IWCS strict-zero coherence) ─────
//
// Reads back winin_customers.transactions[i] and asserts that what we just
// wrote agrees with the IWCS receipt the graph captured. Only after this
// passes do we set outcome='saved'.

async function verifyCustomerAuditNode(s: State): Promise<Partial<State>> {
  const transactionId = `winin-${s.candidate.raw_email_id}`;
  const expectedAmount = s.candidate.amount_cents / 100;
  const expectedLedger = s.ledgerRef;
  const epsilon = strictZeroEpsilon();

  const customer = await retryWithBackoff(
    () => getCustomerByTransactionId(transactionId),
    { ...retryMongo(), label: `verify_customer_audit ${transactionId}` },
  );
  const tx = pluckTransaction(customer, transactionId);
  if (!tx) {
    return {
      outcome:    'failed',
      reasonCode: 'customer_audit_mismatch',
      reason:     `Customer profile re-read failed: transaction ${transactionId} not found after write. IWCS balance already credited; manual reconciliation required.`,
    };
  }

  const mismatches: string[] = [];
  if (tx.status !== 'executed') {
    mismatches.push(`status="${tx.status}" (expected "executed")`);
  }
  if (!tx.execution) {
    mismatches.push('execution=null (expected execution result populated)');
  } else {
    if (tx.execution.txId !== expectedLedger) {
      mismatches.push(`execution.txId="${tx.execution.txId}" (expected "${expectedLedger}")`);
    }
    if (tx.execution.balanceBefore !== s.balanceBefore) {
      mismatches.push(`execution.balanceBefore=${tx.execution.balanceBefore} (graph state: ${s.balanceBefore})`);
    }
    if (tx.execution.balanceAfter !== s.balanceAfter) {
      mismatches.push(`execution.balanceAfter=${tx.execution.balanceAfter} (graph state: ${s.balanceAfter})`);
    }
    const observed = (tx.execution.balanceAfter ?? 0) - (tx.execution.balanceBefore ?? 0);
    if (Math.abs(observed - expectedAmount) > epsilon) {
      mismatches.push(`execution delta $${observed.toFixed(2)} differs from expected $${expectedAmount.toFixed(2)} by more than $${epsilon}`);
    }
    if (!tx.execution.executedAt) {
      mismatches.push('execution.executedAt is null');
    }
  }
  const lastAudit = tx.audit?.[tx.audit.length - 1];
  if (!lastAudit) {
    mismatches.push('audit[] is empty (expected at least the iwcs_execution_saved row)');
  } else if (lastAudit.toStatus !== 'executed' || lastAudit.reasonCode !== 'iwcs_execution_saved') {
    mismatches.push(`audit[last] = { toStatus: "${lastAudit.toStatus}", reasonCode: "${lastAudit.reasonCode}" } (expected toStatus="executed", reasonCode="iwcs_execution_saved")`);
  }

  if (mismatches.length > 0) {
    return {
      outcome:    'failed',
      reasonCode: 'customer_audit_mismatch',
      reason:     `Customer profile re-read disagrees with IWCS receipt for ${transactionId}: ${mismatches.join('; ')}. ` +
                  `IWCS balance is correct (passed balance_drift_check); the discrepancy is in our records. Manual reconciliation required.`,
    };
  }
  return {
    outcome:    'saved',
    reasonCode: 'saved',
    reason:     `IWCS credit $${expectedAmount.toFixed(2)} confirmed (balance ${(s.balanceBefore ?? 0).toFixed(2)} → ${(s.balanceAfter ?? 0).toFixed(2)}, ledger ${s.ledgerRef}). ` +
                `Customer profile transactions[${transactionId}] re-read and verified consistent.`,
  };
}

// ─── Node 10 — completeAudit (V1 reasonCode + V2 retry-and-escalate) ───────

async function completeAudit(s: State): Promise<Partial<State>> {
  if (s.runId) {
    try {
      await releaseCustomerLock(s.candidate.customer_phone, s.runId);
    } catch (err: any) {
      console.error(`[winin-graph] failed to release customer lock (TTL will clean up): ${err?.message ?? err}`);
    }
  }
  if (s.auditEventId == null) return {};

  // Phase B: when recoverOpenAttempts short-circuited because a prior
  // 'saved' row exists for this idempotencyKey, the auditEventId in
  // state points at THE PRIOR ROW. Updating it would overwrite its
  // historical completedAt + ledgerRef + balances with the current run's
  // values — harmless in the happy case (the values match), but a lie
  // about the timeline. Skip the update entirely. The caller still
  // gets s.auditEventId in the response for UI display.
  if (s.shortCircuit === 'recovered_saved') {
    return {};
  }
  const status:      'saved' | 'failed' = s.outcome === 'saved' ? 'saved' : 'failed';
  const reasonCode   = s.reasonCode ?? (status === 'saved' ? 'saved' : 'audit_persist_failed');
  const errorMessage = status === 'failed' ? (s.reason ?? null) : null;
  const payload = {
    customer_name_iwcs: s.iwcsCustomer?.customer ?? undefined,
    ledgerRef:          s.ledgerRef,
    balanceBefore:      s.balanceBefore,
    balanceAfter:       s.balanceAfter,
    screenshotUri:      s.screenshotUri,
    // Ledger anchors (Phase A/C): what we typed into IWCS Notes and
    // who populated this terminal state. 'in_flight' means the
    // originating graph run got far enough to write the terminal
    // outcome itself. crash_recovery / cron_reconcile values are set
    // by the recovery node (Phase B) and reconcile cron (Phase D)
    // respectively.
    iwcsNoteTyped:      s.iwcsNoteTyped ?? undefined,
    recoverySource:     'in_flight' as const,
  };

  let lastErr: any = null;
  for (let attempt = 1; attempt <= 3; attempt++) {
    try {
      await completeDepositAttempt(s.auditEventId, status, reasonCode, errorMessage, payload);
      return {};
    } catch (err: any) {
      lastErr = err;
      console.error(`[winin-graph] audit persist attempt ${attempt}/3 failed: ${err?.message ?? err}`);
      if (attempt < 3) await new Promise(r => setTimeout(r, 200 * Math.pow(3, attempt - 1)));
    }
  }

  const wasSaved = status === 'saved';
  const baseMsg  = wasSaved
    ? `IWCS balance may already reflect the credit (graph reached saved state) but the audit event ${s.auditEventId} could not be persisted after 3 retries. DO NOT re-process this email — verify in IWCS directly and reconcile the audit manually.`
    : `Deposit failed (${reasonCode}) AND audit event ${s.auditEventId} could not be persisted after 3 retries.`;
  return {
    outcome:    'failed',
    reasonCode: 'audit_persist_failed',
    reason:     `${baseMsg} Last Mongo error: ${lastErr?.message ?? lastErr}`,
  };
}

// ─── Routers ───────────────────────────────────────────────────────────────

function continueOrAbort(next: string) {
  return (s: State) => (s.outcome === 'failed' ? 'complete_audit' : next);
}

/** Like continueOrAbort but also routes the 'saved' terminal outcome
 *  to complete_audit. Used after recoverOpenAttempts because that node
 *  can short-circuit with outcome='saved' (cached recovery) — we still
 *  need to flow into complete_audit so the lock cleanup runs and the
 *  graph result is returned. continueOrAbort would (incorrectly) send
 *  the saved-shortcut to record_audit_pending. */
function continueOrCompleteIfTerminal(next: string) {
  return (s: State) =>
    s.outcome === 'failed' || s.outcome === 'saved'
      ? 'complete_audit'
      : next;
}

// ─── Compile + run ─────────────────────────────────────────────────────────

let compiled: ReturnType<ReturnType<typeof buildGraph>['compile']> | null = null;

function buildGraph() {
  return new StateGraph(DepositState)
    .addNode('run_gate',              runGate)
    .addNode('recover_open_attempts', recoverOpenAttempts)
    .addNode('record_audit_pending',  recordAuditPending)
    .addNode('acquire_lock',          acquireLock)
    .addNode('citrix_connect',        citrixConnectNode)
    .addNode('verify_customer',       verifyCustomerNode)
    .addNode('check_already_done',    checkAlreadyDoneManually)
    .addNode('execute_deposit',       executeDepositNode)
    .addNode('balance_drift_check',   balanceDriftCheck)
    .addNode('write_customer_audit',  writeCustomerAuditNode)
    .addNode('verify_customer_audit', verifyCustomerAuditNode)
    .addNode('complete_audit',        completeAudit)
    .addEdge(START, 'run_gate')
    .addConditionalEdges('run_gate',              continueOrAbort('recover_open_attempts'),  ['recover_open_attempts',  'complete_audit'])
    // Phase B: recoverOpenAttempts may short-circuit with outcome='saved'
    // (cached) OR outcome='failed' (refuse unsafe-retry / pending crash).
    // Both go to complete_audit. Otherwise continue to record the new
    // pending attempt.
    .addConditionalEdges('recover_open_attempts', continueOrCompleteIfTerminal('record_audit_pending'), ['record_audit_pending', 'complete_audit'])
    .addConditionalEdges('record_audit_pending',  continueOrAbort('acquire_lock'),           ['acquire_lock',           'complete_audit'])
    .addConditionalEdges('acquire_lock',          continueOrAbort('citrix_connect'),         ['citrix_connect',         'complete_audit'])
    .addConditionalEdges('citrix_connect',        continueOrAbort('verify_customer'),        ['verify_customer',        'complete_audit'])
    .addConditionalEdges('verify_customer',       continueOrAbort('check_already_done'),     ['check_already_done',     'complete_audit'])
    .addConditionalEdges('check_already_done',    continueOrAbort('execute_deposit'),        ['execute_deposit',        'complete_audit'])
    .addConditionalEdges('execute_deposit',       continueOrAbort('balance_drift_check'),    ['balance_drift_check',    'complete_audit'])
    .addConditionalEdges('balance_drift_check',   continueOrAbort('write_customer_audit'),   ['write_customer_audit',   'complete_audit'])
    .addConditionalEdges('write_customer_audit',  continueOrAbort('verify_customer_audit'),  ['verify_customer_audit',  'complete_audit'])
    .addEdge('verify_customer_audit', 'complete_audit')
    .addEdge('complete_audit',        END);
}

function initialState(input: DepositGraphInput): State {
  return {
    candidate:      input.candidate,
    operatorMemo:   input.operatorMemo,
    user:           input.user,
    reasonNote:     input.reasonNote ?? null,
    auditEventId:   null,
    idempotencyKey: null,
    iwcsNoteTyped:  null,
    shortCircuit:   null,
    runId:          null,
    iwcsCustomer:   null,
    balanceBefore:  null,
    balanceAfter:   null,
    ledgerRef:      null,
    screenshotUri:  null,
    duplicateCheckSkippedReason: null,
    outcome:        null,
    reasonCode:     null,
    reason:         null,
  };
}

/** One per-node event emitted by the streaming variant. The SSE endpoint
 *  forwards these to the UI verbatim (renamed to camelCase fields the
 *  client expects). `outcome` is null for in-flight nodes; populated
 *  only when the graph reaches a terminal state. */
export interface DepositGraphNodeEvent {
  /** Snake_case node name as registered in buildGraph() — e.g.
   *  'record_audit_pending', 'execute_deposit', 'balance_drift_check'. */
  node:            string;
  /** Index in the sequence of nodes visited this run (0-based). */
  step:            number;
  /** Terminal outcome reached so far, if any. Non-null only on the final
   *  node (complete_audit) or any node that short-circuits the graph. */
  outcome:         'saved' | 'failed' | 'quarantined' | null;
  reasonCode:      string | null;
  /** Live balance state — populated incrementally:
   *  • verify_customer sets balanceBefore
   *  • execute_deposit sets balanceAfter
   *  • balance_drift_check verifies they tie out (no mutation) */
  balanceBefore:   number | null;
  balanceAfter:    number | null;
  ledgerRef:       string | null;
  idempotencyKey:  string | null;
  shortCircuit:    string | null;
}

export async function runWininDepositGraph(input: DepositGraphInput): Promise<DepositGraphResult> {
  if (!compiled) compiled = buildGraph().compile();

  const final = await compiled.invoke(initialState(input));

  const outcome: 'saved' | 'failed' | 'quarantined' =
    final.outcome === 'saved'        ? 'saved' :
    final.outcome === 'quarantined'  ? 'quarantined' :
                                       'failed';

  return {
    outcome,
    reasonCode:     final.reasonCode ?? (outcome === 'saved' ? 'saved' : 'audit_persist_failed'),
    reason:         final.reason     ?? (outcome === 'saved' ? 'committed' : 'unknown failure'),
    auditEventId:   final.auditEventId  ?? undefined,
    ledgerRef:      final.ledgerRef     ?? undefined,
    balanceBefore:  final.balanceBefore ?? undefined,
    balanceAfter:   final.balanceAfter  ?? undefined,
    screenshotUri:  final.screenshotUri ?? undefined,
  };
}

/** Streaming variant — yields one DepositGraphNodeEvent per node touched
 *  by the LangGraph, in the order they execute, then a final event with
 *  the terminal outcome. Used by the SSE Approve endpoint so the operator
 *  watches the deposit progress in real time instead of staring at a
 *  spinner for 20-40 seconds.
 *
 *  Implementation: LangGraph's `.stream()` yields one update per super-step
 *  (a Map keyed by node name → its partial state contribution). We
 *  accumulate state across yields ourselves so each emitted event carries
 *  the cumulative running state (not just the delta), which is what the
 *  UI wants — Carlos shouldn't need to client-side merge to know the
 *  current balance.
 *
 *  The final event's outcome is whatever complete_audit produces, mirroring
 *  the non-streaming runWininDepositGraph's return shape. */
export async function* streamWininDepositGraph(
  input: DepositGraphInput,
): AsyncGenerator<DepositGraphNodeEvent, DepositGraphResult, void> {
  if (!compiled) compiled = buildGraph().compile();

  let step = 0;
  // Cumulative state across super-steps. LangGraph's `.stream()` yields
  // each node's contribution; we keep the rolling merge so each emitted
  // event includes the running balanceBefore/balanceAfter/etc.
  let accum: Partial<State> = {};

  const stream = await compiled.stream(initialState(input), { streamMode: 'updates' });

  for await (const chunk of stream) {
    // `chunk` is an object whose keys are the node names that just ran in
    // this super-step. Values are their partial-state contributions.
    for (const [nodeName, partial] of Object.entries(chunk as Record<string, Partial<State>>)) {
      accum = { ...accum, ...partial };
      yield {
        node:           nodeName,
        step:           step++,
        outcome:        (accum.outcome ?? null) as 'saved' | 'failed' | 'quarantined' | null,
        reasonCode:     accum.reasonCode ?? null,
        balanceBefore:  accum.balanceBefore ?? null,
        balanceAfter:   accum.balanceAfter  ?? null,
        ledgerRef:      accum.ledgerRef     ?? null,
        idempotencyKey: accum.idempotencyKey ?? null,
        shortCircuit:   accum.shortCircuit   ?? null,
      };
    }
  }

  const outcome: 'saved' | 'failed' | 'quarantined' =
    accum.outcome === 'saved'        ? 'saved' :
    accum.outcome === 'quarantined'  ? 'quarantined' :
                                       'failed';

  return {
    outcome,
    reasonCode:     accum.reasonCode ?? (outcome === 'saved' ? 'saved' : 'audit_persist_failed'),
    reason:         accum.reason     ?? (outcome === 'saved' ? 'committed' : 'unknown failure'),
    auditEventId:   accum.auditEventId  ?? undefined,
    ledgerRef:      accum.ledgerRef     ?? undefined,
    balanceBefore:  accum.balanceBefore ?? undefined,
    balanceAfter:   accum.balanceAfter  ?? undefined,
    screenshotUri:  accum.screenshotUri ?? undefined,
  };
}
