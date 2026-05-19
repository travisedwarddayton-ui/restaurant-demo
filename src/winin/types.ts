// Winin deposit pipeline — shared types.
//
// Contracts shared across the inbox listener, source router, parsers,
// idempotency gate, deposit graph, confirmation replier, and operator
// console. Every consumer imports from here so the contracts cannot drift.
//
// Evidence anchors:
//   ~/winin-corpus/architecture.md §3 (component contracts)
//   ~/winin-corpus/findings.md "Canonical reconciliation flow"
//   ~/winin-corpus/memos/20260318 182145.txt:83-101 (canonical demo)

// ─── Inbound: parsed email → routed candidate ──────────────────────────────

/** Raw inbound deposit email from Gmail. Component A output → B input. */
export interface DepositEmail {
  message_id:  string;          // RFC 5322 Message-ID, stable across resends
  thread_id:   string;          // Gmail thread id (for confirmation reply)
  from:        string;
  subject:     string;
  raw_eml:     string;
  received_at: Date;
}

/** The two known payment sources. Adding a third requires a new parser
 *  AND an explicit decision in the router (architecture.md §4.6.4:
 *  "Never collapse the two sources into one parser"). */
export type DepositSource = 'ATH-Móvil' | 'Cash App';

/** Output of components C1 (ATH-Móvil parser) and C2 (Cash App parser).
 *  This is what flows into the deposit graph as input. */
export interface DepositCandidate {
  customer_name:   string;
  customer_phone:  string;       // PR mobile format, e.g. 939-555-1234
  customer_email:  string;
  source:          DepositSource;
  amount_cents:    number;       // integer cents — never floats for money
  transaction_ref: string;       // auditable ref from the payment source
  raw_email_id:    string;       // back-reference to DepositEmail.message_id
  /** UTC timestamp the deposit notification email was received. Used as
   *  the human-readable date prefix in the idempotencyKey ("WININ-
   *  20260514-..."). Optional for backward compat with code paths that
   *  predate the ledger work; missing means "compute key with today's
   *  date". Production callers (mapDocToCandidate) should always set it. */
  received_at?:    Date;
  /** Operator-level overrides on the safety gates that normally refuse
   *  autonomously. Set by mapDocToCandidate when the proposal's audit
   *  log shows the operator explicitly confirmed a known divergence
   *  (e.g. nickname/legal-name variant for the same human). The graph
   *  reads these to skip the corresponding gate AND log that an override
   *  was applied, so the audit trail captures both the divergence and
   *  the human decision. Travis 2026-05-19. */
  operatorOverrides?: {
    /** True when the operator explicitly approved despite IWCS name not
     *  exactly matching the email's sender name. Set by an audit log
     *  entry with reasonCode='manual_override_name_variant'. */
    nameVariant?: boolean;
  };
}

/** Quarantine reasons emitted by component B (router) and C1/C2 (parsers)
 *  when an email cannot be advanced to a DepositCandidate. */
export type QuarantineReason =
  | 'unknown_sender'              // B: From: header didn't match either source
  | 'parser_failed'               // C1/C2: regex didn't extract all required fields
  | 'missing_field'               // C1/C2: a required field was empty after parse
  | 'amount_unparseable'          // C1/C2: amount string couldn't be cents-ified
  | 'phone_unparseable';          // C1/C2: phone string couldn't be normalized

// ─── Deposit graph state ───────────────────────────────────────────────────

/** IWCS customer record as returned by the IWCS lookup. The driver
 *  abstracts whatever the actual IWCS DOM exposes; the graph only sees
 *  these fields. */
export interface IwcsCustomerRecord {
  name:    string;
  phone:   string;
  balance: number;              // current credit balance in dollars
}

/** Reason taxonomy for the deposit graph. Every terminal state writes
 *  one of these to the audit log. Mirrors CAO's CommitFailReason shape.
 *
 *  2026-05-14 — collapsed from the fine-grained 12-node-driver shape to
 *  the coarse 4-method sidecar shape. Removed: vpn_failed,
 *  iwcs_launch_failed, wrong_screen, form_load_failed, submit_failed,
 *  ledger_ref_missing, balance_read_unstable — these were artifacts of
 *  the selector-driven driver design that never shipped. The vision-
 *  driven sidecar collapses them into one of the new codes below.
 *
 *  See docs/winin-deposit-graph.md §4 for the full taxonomy. */
export type WininDepositReason =
  | 'saved'                          // happy path

  // Pre-action refusals (no IWCS state touched)
  | 'operator_memo_unset'
  | 'amount_over_cap'                // M1: deposit > WININ_MAX_DEPOSIT_CENTS
  | 'audit_pending_failed'
  | 'concurrent_customer_run'        // M2: another graph holds the per-customer lock

  // Sidecar connectivity layer (collapses old vpn_failed / citrix_failed /
  // iwcs_launch_failed — the Python sidecar handles all three internally).
  | 'citrix_connect_failed'

  // StoreFront credential is stale/rotated — sidecar's storefront_login.py
  // got "Incorrect user name or password" on the StoreFront login form
  // submission. Ops must rotate winin-citrix-password in Secret Manager
  // and update /etc/winin-worker/env on the sidecar VM. NOT retryable —
  // every retry adds an AD bad-password event, risks compounding lockout.
  | 'storefront_auth_failed'

  // Customer verification (lookup + compliance gate)
  | 'customer_not_found'             // sidecar returned customer=null
  | 'compliance_refused'             // G-6: sidecar's wallet_compliance_block returned a reason
  | 'name_mismatch'                  // email name doesn't match IWCS name

  // Pre-write duplicate detection (Travis 2026-05-18 — protects against
  // double-credit when Carlos has manually processed the same deposit).
  // Read IWCS per-customer Balance history before writing; bail if a
  // matching deposit is already there.
  | 'already_done_manually'          // IWCS Balance history shows a row matching the email amount + date
  | 'balance_history_check_failed'   // could not read IWCS history — fail-closed (no write under uncertainty)

  // Execute layer — the single non-retryable IWCS write
  | 'iwcs_execute_failed'            // sidecar /deposit returned with error field set
  | 'balance_drift'                  // strict-zero against email amount failed

  // Customer-profile audit verification (Travis 2026-05-14 directive).
  | 'customer_audit_write_failed'    // Mongo write of the execution result threw or matched nothing
  | 'customer_audit_mismatch'        // customer profile re-read disagreed with IWCS receipt

  // Audit persistence (V2 pattern from CAO 4cba771)
  | 'audit_persist_failed';

/** Input shape for runWininDepositGraph. */
export interface DepositGraphInput {
  candidate:    DepositCandidate;
  operatorMemo: string;
  user:         { userId: string; name: string; email: string };
  /** Pre-formatted canonical Reason string typed into IWCS Adjust Balance.
   *  Built by the caller (the approve handler) from extracted-deposit +
   *  receivedAt + operator nickname using the existing reason formatter.
   *  Null skips the Reason step on the sidecar's vision goal. */
  reasonNote?:  string | null;
  /** Override driver for tests + dry-run mode. Production callers MUST
   *  NOT supply this — production resolves the driver via WININ_LIVE. */
  driver?:      import('./iwcs-driver.js').IwcsDriver;
}

/** Output shape from runWininDepositGraph. */
export interface DepositGraphResult {
  outcome:      'saved' | 'failed' | 'quarantined';
  reasonCode:   WininDepositReason;
  reason:       string;

  // Populated when the graph progressed far enough for them to exist.
  auditEventId?: string;
  ledgerRef?:    string;
  balanceBefore?: number;
  balanceAfter?:  number;
  screenshotUri?: string;
}

// ─── Audit log row ─────────────────────────────────────────────────────────

export type WininAuditStatus = 'pending' | 'saved' | 'failed';

/** Source of a ledger row's recovery state. Tracks WHO populated this
 *  attempt's terminal fields:
 *   - 'in_flight':       the graph run that originated the attempt
 *                        wrote it (normal happy path).
 *   - 'crash_recovery':  the same graph run resumed mid-flight (e.g.
 *                        on retry of an /approve) and discovered the
 *                        IWCS write had completed; recovery node
 *                        populated the terminal fields by querying
 *                        the sidecar's /find-deposit.
 *   - 'cron_reconcile':  the reconcile cron found an IWCS row whose
 *                        idempotencyKey matched a ledger row stuck
 *                        in 'pending'; healed by populating the
 *                        terminal fields.
 *   - 'carlos_manual':   the reconcile cron found an IWCS row from
 *                        a non-bot operator (e.g. carlos.devarona)
 *                        that corresponds to a known proposal;
 *                        recorded for audit only — bot will not
 *                        re-attempt. */
export type RecoverySource =
  | 'in_flight'
  | 'crash_recovery'
  | 'cron_reconcile'
  | 'carlos_manual';

/** Schema for one row in the `winin_deposit_events` Mongo collection.
 *  Pre-written at 'pending' on entry to the graph; mutated to terminal
 *  state by completeDepositAttempt. Mirrors DSSApprovalEventDoc shape.
 *
 *  This collection IS the ledger — the canonical record of every
 *  IWCS-write attempt with both pre-call and post-call facts. The
 *  recovery semantics in deposit-graph rely on it being durable BEFORE
 *  any IWCS network call (architecturally a write-ahead log). */
export interface WininDepositEventDoc {
  _id:              string;       // UUID — one per attempt
  startedAt:        Date;
  completedAt:      Date | null;

  // Reference to the source email
  transaction_ref:  string;       // (source, transaction_ref) is the legacy dedup key
  source:           DepositSource;
  raw_email_id:     string;

  /** Cross-system deterministic key — sha256(source|ref|amount|phone),
   *  format `WININ-yyyymmdd-h12`. Stable across resends. Typed into
   *  the IWCS Note/external_ref field so the reconcile cron can match
   *  an IWCS row back to this ledger row. See idempotency.ts. Optional
   *  in the type to support pre-ledger rows; required in new writes. */
  idempotencyKey?:  string;

  /** What the bot actually typed into IWCS as the Note prefix. In
   *  practice equals operatorMemo + idempotencyKey + reasonNote; kept
   *  separately so reconcile can do a literal substring match against
   *  IWCS-side notes. Set after a successful executeDeposit. */
  iwcsNoteTyped?:   string;

  /** Provenance of this row's terminal state. See RecoverySource. */
  recoverySource?:  RecoverySource;

  // Customer + amount the attempt was for
  customer_phone:   string;
  customer_name_email: string;    // name as it appeared in email
  customer_name_iwcs?: string;    // name as IWCS returned (only after lookup)
  amount_cents:     number;

  // Who triggered (bot user)
  approvedBy:       string;
  approvedByName:   string;
  approvedByEmail:  string;
  operatorMemo:     string;       // the literal memo string written into IWCS

  // Terminal state + reasoning
  status:           WininAuditStatus;
  reasonCode:       string | null;
  errorMessage:     string | null;

  // Captured artifacts (populated incrementally)
  ledgerRef:        string | null;
  balanceBefore:    number | null;
  balanceAfter:     number | null;
  screenshotUri:    string | null;

  // Repeat-attempt support
  attemptNumber:    number;
}
