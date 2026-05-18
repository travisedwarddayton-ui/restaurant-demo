// IWCS driver interface — the only seam between the deposit graph and
// the concrete Citrix/IWCS runtime.
//
// 2026-05-14 refactor: collapsed from a 12-method fine-grained contract
// (connectVpn/launchCitrix/launchIwcs/findCustomerByPhone/readCustomerBalance/
// navigateAdjustFunds/openTopUpForm/currentScreenTitle/fillTopUpForm/
// submitTopUp/readLedgerRef/captureScreenshot) down to 4 coarse methods.
//
// Why coarsen: the production implementation (workers/winin-citrix/) drives
// the IWCS canvas with a vision agent, which is fundamentally atomic — you
// cannot pause a vision-agent goal mid-canvas to do side work and resume.
// The fine-grained methods were designed for a hypothetical selector-driven
// driver that never materialized. The vision-agent paradigm makes
// `executeDeposit` one indivisible call by construction.
//
// The graph orchestration stays granular (audit, lock, balance-drift verify,
// customer-profile coherence verify); only the IWCS interaction layer
// collapses. See src/winin/deposit-graph.ts for the new 10-node shape.
//
// Activation requires all FIVE:
//   1. WININ_LIVE=true env var set on Cloud Run (TS service)
//   2. WININ_SIDECAR_URL pointing at the Python sidecar on the VPN VM
//   3. WININ_SIDECAR_TOKEN set on BOTH the TS service and the sidecar
//   4. Citrix + IWCS credentials configured on the sidecar's environment
//   5. WININ_OPERATOR_MEMO set on the TS service (bot nickname Carlos assigns)
//
// Until then, the production default is `NotImplementedDriver`, which
// returns refusal responses with the exact unblock steps. NO best-guess
// selectors. NO partial implementation.

// Static import of the production driver. Module import is essentially
// free; the constructor (which validates env) only runs inside
// resolveIwcsDriver() when WININ_LIVE=true. ESM packages cannot use
// require() for lazy loading — the original lazy-require pattern threw
// "require is not defined" on Cloud Run revision 00051-jdh.
import { CitrixSidecarDriver } from './iwcs-driver-citrix.js';

// ─── Coarse method-result shapes ──────────────────────────────────────────
//
// Each method returns a strongly-typed receipt. Semantic failures live in
// the `error` field (string | null); transport / network / server failures
// are thrown by the implementation. The graph node interprets `error` as
// a fast-fail signal, NOT as a reason to retry — the underlying Citrix
// session has already mutated state when `error` is set.

/** Returned by verifyCustomer. Mirrors the WalletRecord the Python sidecar
 *  builds from the IWCS customer banner, plus a pre-computed compliance
 *  refusal reason (G-6). When `complianceBlock` is non-null, the customer
 *  cannot be credited and the graph short-circuits to a refusal audit row
 *  WITHOUT touching IWCS further. */
export interface WalletReceipt {
  phone:              string;
  customer:           string | null;       // null = phone not enrolled / multiple matches
  balance:            number | null;       // dollars
  accountStatus:      string | null;       // 'Open' etc.
  canLogOn:           boolean | null;
  excludedAreas:      string | null;       // '' = no exclusions; non-empty = self-exclusion
  suspension:         string | null;
  failedClawbacks:    string | null;       // 'N/N' format
  verificationState:  string | null;
  language:           string | null;
  /** Non-null = refuse this customer (G-6 compliance). Null = clear. */
  complianceBlock:    string | null;
}

/** Returned by executeDeposit. The Python side already enforces the internal
 *  strict-zero check (balance_after - balance_before vs the asked amount);
 *  the TS graph layers a SECOND strict-zero against the email-stated amount
 *  to catch operator-override drift. */
export interface DepositReceipt {
  phone:           string;
  amount:          number;                 // dollars; the value the sidecar wrote
  balanceBefore:   number | null;          // pre-write balance the sidecar saw
  balanceAfter:    number | null;          // post-write balance the sidecar read
  ledgerRef:       string | null;          // IWCS journal entry number; null if not shown
  evidencePath:    string | null;          // screenshot URI on the worker VM, if captured
  /** Null = success. Non-null = ambiguous; manual reconciliation needed. */
  error:           string | null;
}

/** Returned by issueVoucher. Voucher issuance follows deposit; a voucher
 *  failure NEVER rolls back a successful deposit (separate IWCS form). */
export interface VoucherReceipt {
  phone:             string;
  voucherType:       string;
  amount:            number;
  submitted:         boolean;              // true iff the Save button was clicked
  confirmationText:  string | null;        // verbatim success banner if any
  evidencePath:      string | null;
  error:             string | null;
}

/** Returned by roleCheck. The G-4 startup-health probe. Result is cached
 *  on the sidecar's CitrixClient instance for the process lifetime when
 *  ok=true; failures are NOT cached. */
export interface RoleCheckReceipt {
  ok:                       boolean;
  adjustBalanceVisible:     boolean;
  manageVouchersVisible:    boolean;
  notes:                    string;
  error:                    string | null;
}

/** Returned by healthz. The TS graph's connect() node consults this so
 *  the graph fails fast on a dead sidecar BEFORE writing the audit-pending
 *  row, avoiding orphaned attempts when connectivity is the problem. */
export interface SidecarHealth {
  ok:                boolean;
  sessionState:      'warm' | 'cold';
  uptimeSeconds:     number;
  executeEnabled:    boolean;
  storePath:         string;
  operatorNickname:  string;
}

/** One posted deposit as observed in IWCS by the reconcile pass. The
 *  sidecar's /list-recent-deposits scrapes the IWCS Customer Logs /
 *  Deposit History view; each row becomes one of these. The reconcile
 *  LangGraph matches these against local pending proposals to compute
 *  the TRUE backlog (= emails received − deposits actually in IWCS).
 *
 *  Two match keys:
 *    • idempotencyKey — present in `operatorMemo` only on deposits WE
 *      posted (`WININ-yyyymmdd-<sha12>` substring). Hard match.
 *    • (phone, amountCents, postedAt) — soft match for manual posts
 *      Carlos made by hand. Strict: phone digits-exact, amount cents-
 *      exact, postedAt within ±2hr of the email's receivedAt. */
export interface IwcsDepositRecord {
  postedAt:        string;         // ISO timestamp (Puerto Rico local → ISO)
  phone:           string;         // digits-only, 7-15 chars
  amount:          number;         // dollars
  ledgerRef:       string | null;  // IWCS internal journal id; null if not shown
  operatorMemo:    string | null;  // the "Notes" field; carries idempotencyKey for our posts
  idempotencyKey:  string | null;  // pre-extracted from operatorMemo by the sidecar for convenience
}

/** Returned by listRecentDeposits. Sidecar returns the page-scrape result
 *  plus an `endpointImplemented` flag so degraded behavior (returns empty
 *  list) is distinguishable from a real-empty-window. */
export interface ListRecentDepositsReceipt {
  /** False when the sidecar's vision goal hasn't been implemented yet;
   *  callers should NOT treat empty deposits[] as authoritative when
   *  this is false. */
  endpointImplemented: boolean;
  sinceDays:           number;
  /** Window end — ISO. The sidecar's clock; receipts older than this
   *  are not in the window. */
  asOf:                string;
  /** Deposits in chronological order (oldest first). */
  deposits:            IwcsDepositRecord[];
  /** Best-effort scrape diagnostics. */
  visionSteps:         number;
  error:               string | null;
}

/** One row of a customer's IWCS Balance history. Sidecar scrapes the
 *  per-customer ledger page (the inline "Balance history" button next to
 *  the customer panel — same surface a human operator clicks to verify
 *  recent activity). */
export interface CustomerBalanceHistoryRow {
  /** Posted-at timestamp. ISO 8601 preferred, or "YYYY-MM-DD HH:MM" which
   *  the caller normalizes. Null if the row couldn't be parsed. */
  postedAt:         string | null;
  /** USD amount, signed. Positive for credits (deposits), negative for
   *  withdrawals. The commit-graph duplicate check compares absolute
   *  cents against the email amount. */
  amount:           number | null;
  /** "Receipt", "Adjust", "Withdrawal", etc. */
  transactionClass: string | null;
  /** "MFCM Top up of credit account - manual" etc. */
  transactionType:  string | null;
  /** IWCS internal journal id if shown. */
  ledgerRef:        string | null;
  /** The Notes column — what an operator typed into the Reason field
   *  when they processed the deposit. Carries our idempotencyKey for
   *  bot-written rows. */
  operatorMemo:     string | null;
}

/** Returned by listCustomerBalanceHistory. Per-customer scrape of the
 *  IWCS Balance history view. Used by the commit graph's pre-write
 *  duplicate check (Travis 2026-05-18 directive) to detect deposits
 *  Carlos has already processed manually — those would otherwise become
 *  double-credits. Distinct from listRecentDeposits which is the
 *  operator-level global scrape. */
export interface CustomerBalanceHistoryReceipt {
  /** False when the sidecar's vision goal hasn't been implemented yet;
   *  callers should treat empty history[] as "unknown, not authoritative"
   *  in that case (and the commit graph's duplicate check passes through
   *  with an audit note rather than fail-closing the write). */
  endpointImplemented: boolean;
  /** The customer phone the lookup was scoped to (echoed back for
   *  forensic traceability). */
  phone:               string;
  sinceDays:           number;
  /** Window end — ISO. The sidecar's clock; rows older than this should
   *  not appear unless the date filter override allows it. */
  asOf:                string;
  /** Transactions in chronological order (oldest first). */
  history:             CustomerBalanceHistoryRow[];
  /** Best-effort scrape diagnostics. */
  visionSteps:         number;
  error:               string | null;
}

/** Returned by iwcsFullLogin. Re-establishes the sidecar's persistent
 *  Citrix session end-to-end: StoreFront login → wfica on Xvfb → IWCS
 *  login via vision. Used by the self-healing wrapper when a verify or
 *  execute call surfaces the "logged out" signature (Playwright timeout
 *  waiting for the #username locator). Success is `iwcsLoggedIn: true`. */
export interface IwcsFullLoginReceipt {
  storefrontLoginOk:   boolean;
  icaCaptured:         boolean;
  wficaSpawned:        boolean;
  iwcsLoginVisible:    boolean;
  iwcsLoggedIn:        boolean;
  iwcsError:           string | null;
  visionSteps:         number;
  visionInputTokens:   number;
  visionOutputTokens:  number;
  finalScreenshot:     string | null;
  xvfbWindowTitles:    string[];
  wficaStderrTail:     string | null;
  error:               string | null;
}

// ─── Method arg shapes ────────────────────────────────────────────────────

export interface ExecuteDepositArgs {
  phone:        string;
  /** Amount in DOLLARS (not cents) — the IWCS form is dollar-denominated. */
  amount:       number;
  /** Free-text Reason field. Already-formatted canonical string from the
   *  TS-side reason builder (e.g. "ATH Movil 4/22/2026 821am Devo").
   *  Empty / null skips the Reason step in the vision goal.
   *
   *  Ledger-aware callers (deposit-graph.executeDepositNode) compose the
   *  note as `<canonical reason> [<idempotencyKey>]` so the reconcile
   *  cron can substring-match an IWCS Note back to the originating
   *  ledger row. See formatNoteWithIdempotencyKey() in idempotency.ts. */
  note:         string | null;
  /** External reference field — the originating Gmail messageId so an
   *  IWCS auditor can backlink to the source email (G-8). */
  externalRef:  string | null;
  /** Cross-system idempotency key — passed through for the sidecar's
   *  use (currently informational, will be load-bearing once Phase B
   *  /find-deposit lands). The TS graph also embeds it in `note` so a
   *  human reading IWCS Notes can see it. */
  idempotencyKey?: string;
  /** Optional per-call cap override. Default uses the sidecar's
   *  WININ_MAX_DEPOSIT_AMOUNT. */
  maxAmount?:   number;
  /** Optional screenshot filename hint (written under the sidecar's
   *  WININ_SCREENSHOTS_DIR if set). */
  screenshot?:  string;
}

export interface IssueVoucherArgs {
  phone:         string;
  voucherType:   string;                   // exact IWCS dropdown literal
  amount:        number;
  description?:  string;
  note?:         string | null;
  screenshot?:   string;
}

// ─── The interface ────────────────────────────────────────────────────────

export interface IwcsDriver {
  /** Liveness probe. Returns the sidecar's session/health state; throws on
   *  network/auth failure. The graph's first IWCS-touching node calls this
   *  before any audit write so we never open an audit-pending row on a
   *  driver that is clearly down. */
  healthz(): Promise<SidecarHealth>;

  /** Phone-only customer lookup + compliance reads. The wallet receipt
   *  carries everything the graph needs to either refuse the deposit
   *  (complianceBlock non-null, customer null) or proceed (compliance
   *  clear, balance populated). NO writes performed. */
  verifyCustomer(phone: string): Promise<WalletReceipt>;

  /** The single irreversible write. Drives the IWCS Adjust Balance form
   *  end-to-end: navigate, fill (Transaction class / type / amount /
   *  reason / external ref), submit, then read back balance_after +
   *  ledger ref. Pattern B on the graph side — NEVER retried. */
  executeDeposit(args: ExecuteDepositArgs): Promise<DepositReceipt>;

  /** Post-deposit voucher issuance (Manage Vouchers → Add new). Errors
   *  here do NOT roll back a successful deposit; the graph records the
   *  outcome alongside the deposit audit row. */
  issueVoucher(args: IssueVoucherArgs): Promise<VoucherReceipt>;

  /** G-4 operator-role startup probe. Read-only — confirms the bot's
   *  IWCS operator can see Adjust Balance + Manage Vouchers on a known-
   *  good customer. Cached server-side. */
  roleCheck(testPhone: string): Promise<RoleCheckReceipt>;

  /** Force a full re-login of the sidecar's persistent Citrix session.
   *  No-args — credentials live in env on the sidecar (IWCS_USERNAME /
   *  IWCS_PASSWORD). Triggered by the self-healing wrapper when verify
   *  or execute surfaces the "logged out" signature; the wrapper calls
   *  this and then retries the original op once. */
  iwcsFullLogin(): Promise<IwcsFullLoginReceipt>;

  /** List recently-posted deposits from IWCS for reconciliation. The
   *  reconcile cron compares this against local pending proposals to
   *  compute the true backlog. Read-only — no IWCS state mutates.
   *
   *  Returns up to ~200 deposits or the last `sinceDays` days, whichever
   *  is smaller. The sidecar's vision agent navigates to IWCS's deposit
   *  history view; this can take 10-30 seconds. */
  listRecentDeposits(opts: { sinceDays: number }): Promise<ListRecentDepositsReceipt>;

  /** Per-customer Balance history scrape (Travis 2026-05-18 directive).
   *  Reads IWCS's per-customer ledger view — the inline "Balance history"
   *  button on the customer detail page (`/iwcs/jsps/cs/profile/details.faces`)
   *  — for the last `sinceDays` days.
   *
   *  This is the cheap operational substitute for the architecturally-
   *  blocked global `listRecentDeposits`: the global Logs surface
   *  requires hover-only navigation, but the per-customer Balance history
   *  is a plain inline button reachable from the page `verifyCustomer`
   *  already lands us on. Used by the commit graph's `checkAlreadyDoneManually`
   *  node to detect deposits Carlos has already processed manually —
   *  those would otherwise become double-credits when the bot writes
   *  on top.
   *
   *  Read-only — no IWCS state mutates. Vision-agent driven; expect
   *  10-30s wall time per call. */
  listCustomerBalanceHistory(args: { phone: string; sinceDays: number }): Promise<CustomerBalanceHistoryReceipt>;
}

// ─── The not-yet-implemented production default ────────────────────────────
//
// This is NOT a stub. It's a real implementation of the interface that
// refuses every write call cleanly. The deposit graph's error handling
// treats these refusals as connectivity failures and routes them to the
// operator console with the unblock steps.

const NOT_IMPLEMENTED_REASON = [
  'IWCS sidecar driver is intentionally not wired in this deployment.',
  'To activate live deposit processing, all five must be true:',
  '  1. WININ_LIVE=true env var set on the TS Cloud Run service',
  '  2. WININ_SIDECAR_URL pointing at the Python sidecar on the VPN VM',
  '     (e.g. http://10.x.x.x:8080)',
  '  3. WININ_SIDECAR_TOKEN matching the value set on the sidecar',
  '  4. Citrix + IWCS creds + WININ_EXECUTE_ENABLED=true on the sidecar',
  '  5. WININ_OPERATOR_MEMO env on the TS service (bot nickname from Carlos)',
  'Until then, every deposit refuses at the connect stage —',
  'NO IWCS state is touched and NO customer balance can change.',
].join(' ');

export class NotImplementedDriver implements IwcsDriver {
  async healthz(): Promise<SidecarHealth> {
    throw new Error(`healthz: ${NOT_IMPLEMENTED_REASON}`);
  }
  async verifyCustomer(): Promise<WalletReceipt> {
    throw new Error(`verifyCustomer: ${NOT_IMPLEMENTED_REASON}`);
  }
  async executeDeposit(args: ExecuteDepositArgs): Promise<DepositReceipt> {
    return {
      phone:          args.phone,
      amount:         args.amount,
      balanceBefore:  null,
      balanceAfter:   null,
      ledgerRef:      null,
      evidencePath:   null,
      error:          NOT_IMPLEMENTED_REASON,
    };
  }
  async issueVoucher(args: IssueVoucherArgs): Promise<VoucherReceipt> {
    return {
      phone:             args.phone,
      voucherType:       args.voucherType,
      amount:            args.amount,
      submitted:         false,
      confirmationText:  null,
      evidencePath:      null,
      error:             NOT_IMPLEMENTED_REASON,
    };
  }
  async roleCheck(): Promise<RoleCheckReceipt> {
    return {
      ok:                       false,
      adjustBalanceVisible:     false,
      manageVouchersVisible:    false,
      notes:                    '',
      error:                    NOT_IMPLEMENTED_REASON,
    };
  }
  async iwcsFullLogin(): Promise<IwcsFullLoginReceipt> {
    // Refuse with the same structured shape so the self-healing wrapper
    // sees `iwcsLoggedIn: false` and gives up gracefully. No throw — the
    // caller already has an in-flight verify failure it would prefer to
    // surface.
    return {
      storefrontLoginOk:   false,
      icaCaptured:         false,
      wficaSpawned:        false,
      iwcsLoginVisible:    false,
      iwcsLoggedIn:        false,
      iwcsError:           NOT_IMPLEMENTED_REASON,
      visionSteps:         0,
      visionInputTokens:   0,
      visionOutputTokens:  0,
      finalScreenshot:     null,
      xvfbWindowTitles:    [],
      wficaStderrTail:     null,
      error:               NOT_IMPLEMENTED_REASON,
    };
  }
  async listRecentDeposits(opts: { sinceDays: number }): Promise<ListRecentDepositsReceipt> {
    // Degrade cleanly: empty list with the implemented=false flag tells
    // the reconcile graph "no IWCS-side data available — leave the
    // backlog as local-only inference and surface that in the UI."
    return {
      endpointImplemented: false,
      sinceDays:           opts.sinceDays,
      asOf:                new Date().toISOString(),
      deposits:            [],
      visionSteps:         0,
      error:               NOT_IMPLEMENTED_REASON,
    };
  }
  async listCustomerBalanceHistory(args: { phone: string; sinceDays: number }): Promise<CustomerBalanceHistoryReceipt> {
    // Degrade cleanly. The commit-graph node interprets endpointImplemented=false
    // as "unknown — pass through with an audit note" so the graph still
    // operates in shadow / NotImplemented mode without erroring on every row.
    return {
      endpointImplemented: false,
      phone:               args.phone,
      sinceDays:           args.sinceDays,
      asOf:                new Date().toISOString(),
      history:             [],
      visionSteps:         0,
      error:               NOT_IMPLEMENTED_REASON,
    };
  }
}

// ─── Default resolver ──────────────────────────────────────────────────────
//
// Production callers MUST NOT instantiate a driver directly. They call
// `resolveIwcsDriver()`, which honors the WININ_LIVE flag.

let _cachedDriver: IwcsDriver | null = null;

export function resolveIwcsDriver(): IwcsDriver {
  if (_cachedDriver) return _cachedDriver;
  if (process.env.WININ_LIVE === 'true') {
    // Static import (top of file) — ESM packages cannot use require() for
    // lazy loading. The class constructor validates env synchronously and
    // throws if WININ_SIDECAR_URL / WININ_SIDECAR_TOKEN is missing, so
    // flipping WININ_LIVE without the rest of the env produces a loud,
    // immediate failure rather than a deposit that silently uses the
    // NotImplementedDriver.
    _cachedDriver = new CitrixSidecarDriver();
    return _cachedDriver;
  }
  _cachedDriver = new NotImplementedDriver();
  return _cachedDriver;
}

/** Test-only — reset the singleton between tests that mutate WININ_LIVE. */
export function resetIwcsDriverCache(): void {
  _cachedDriver = null;
}

// ─── Module-level free-function exports ────────────────────────────────────
//
// The graph imports these. Tests vi.mock() the module to replace them with
// vi.fn() stubs. Production calls flow through to the resolved driver.

export const healthz         = ()                          => resolveIwcsDriver().healthz();
export const verifyCustomer  = (phone: string)             => resolveIwcsDriver().verifyCustomer(phone);
export const executeDeposit  = (args: ExecuteDepositArgs)  => resolveIwcsDriver().executeDeposit(args);
export const issueVoucher    = (args: IssueVoucherArgs)    => resolveIwcsDriver().issueVoucher(args);
export const roleCheck       = (testPhone: string)         => resolveIwcsDriver().roleCheck(testPhone);
export const iwcsFullLogin   = ()                          => resolveIwcsDriver().iwcsFullLogin();
export const listRecentDeposits = (opts: { sinceDays: number }) => resolveIwcsDriver().listRecentDeposits(opts);
export const listCustomerBalanceHistory = (args: { phone: string; sinceDays: number }) =>
  resolveIwcsDriver().listCustomerBalanceHistory(args);

// ─── Self-healing wrappers ─────────────────────────────────────────────────
//
// When the sidecar's persistent Citrix session is logged out, every IWCS
// op surfaces a Playwright timeout waiting for the login-form locator
// `#username`. The wrapper below detects that signature and triggers
// /iwcs-full-login to re-establish the session, then retries the original
// op ONCE. Bounded by design: a second logged-out failure surfaces the
// original error and the caller falls through to its deferred path.
//
// Detection: Playwright's `waiting for locator("#username")` substring
// is uniquely diagnostic — that selector only appears on the IWCS login
// form, so the message can't be confused with a generic 500.

// The three distinct sidecar-session-needs-relogin signatures we recognize:
//   1. Old CitrixClient (Chrome-page) path was hung on the StoreFront login
//      form (#username locator).
//   2. The new XvfbPage/VisionAgent /verify rewrite returns 503 with
//      "IWCS session not warm" when the Xvfb session hasn't been
//      established yet (post-restart or post-StoreFront-cookie-expiry).
//   3. The original Page.fill timeout signature, kept as a fallback for
//      any code path still using CitrixClient.
const LOGGED_OUT_SIGNATURE = /waiting for locator\(["']#username["']\)|Page\.fill: Timeout.*#username|IWCS session not warm/;
const AUTH_LATCH_SIGNATURE = /auth_failure_latch_tripped/;
// StoreFront cred is stale/rotated. The sidecar's storefront_login.py
// subprocess dumps the page's innerText to stderr on tile-not-found
// (which is the actual failure shape — wait_for_selector("text=PR-ST-IWCS")
// times out because the page is still the StoreFront login form with
// the literal error text "Incorrect user name or password"). The sidecar
// 503's the request and that combined signature lands in our error message.
//
// We need BOTH substrings to match because either alone is ambiguous:
//   • "Incorrect user name or password" — could conceivably be in a
//     generic Citrix error page for other auth subsystems
//   • PR-ST-IWCS tile timeout — could be a UI rename or upsell modal
// The conjunction proves we got past wait_for_selector having seen the
// StoreFront login form refuse our submission.
// `\\?` tolerates the optional backslash escape when the sidecar's 503
// `detail` field is JSON-encoded (`\"text=PR-ST-IWCS\"`) vs raw (bare `"`
// or `'`) — both forms reach this matcher depending on whether the TS
// layer parsed the JSON before wrapping or not.
const STOREFRONT_AUTH_FAILED_SIGNATURE = /(Incorrect user name or password[\s\S]*waiting for locator\(\\?["']text=PR-ST-IWCS\\?["']\)|waiting for locator\(\\?["']text=PR-ST-IWCS\\?["']\)[\s\S]*Incorrect user name or password)/;

/** Returns true iff the error's message indicates the sidecar's Citrix
 *  session is stuck on the IWCS login form. Used by the self-healing
 *  wrappers to decide whether to attempt a re-login or surface the failure. */
export function isLoggedOutSignature(err: unknown): boolean {
  const msg = String((err as any)?.message ?? err);
  return LOGGED_OUT_SIGNATURE.test(msg);
}

/** Returns true iff the sidecar surfaced its AuthFailureLatch — the
 *  one-strike-and-disable safety mechanism that refuses every credentialed
 *  endpoint with HTTP 503 until the sidecar process restarts.
 *
 *  When the latch is tripped:
 *    • Retries are wasted (every attempt returns the same 503)
 *    • /iwcs-full-login won't help (it ALSO surfaces the latched 503,
 *      and is what likely tripped the latch in the first place)
 *    • Only ops intervention (sidecar restart) can clear it
 *
 *  The TS LangGraph and retry layers use this to fast-fail and fall
 *  through to deferred paths immediately, rather than burning 90s
 *  per email on doomed 3× retries. */
export function isAuthLatchTrippedSignature(err: unknown): boolean {
  const msg = String((err as any)?.message ?? err);
  return AUTH_LATCH_SIGNATURE.test(msg);
}

/** Returns true iff the sidecar's storefront_login.py subprocess hit
 *  the StoreFront login form's "Incorrect user name or password" error
 *  (i.e. the env-stored Citrix StoreFront credential is stale or rotated).
 *
 *  When this is tripped:
 *    • Retries are wasted — every attempt submits the same stale password
 *      and adds another bad-password event against the AD account, risking
 *      compounding lockout
 *    • /iwcs-full-login is what surfaced the signature — calling it again
 *      will make it worse
 *    • Only credential rotation (update Secret Manager winin-citrix-password +
 *      /etc/winin-worker/env on the sidecar VM) can clear it
 *
 *  Travis 2026-05-18: emerged when winin-citrix-password (Tori.5995) went
 *  stale and was rotated to Grace.5995 server-side without our Secret
 *  Manager / env knowing. This signature lets the LangGraph fail-fast with
 *  an actionable reasonCode instead of looping retries that compound lockout. */
export function isStorefrontAuthFailedSignature(err: unknown): boolean {
  const msg = String((err as any)?.message ?? err);
  return STOREFRONT_AUTH_FAILED_SIGNATURE.test(msg);
}

/** Predicate suitable for retryWithBackoff's `shouldRetry` option. Returns
 *  false (= "don't retry, surface immediately") on signatures that no amount
 *  of retrying can fix — auth latch tripped (needs sidecar restart) or
 *  StoreFront cred stale (needs credential rotation). True otherwise.
 *  Used by every IWCS-touching retry call site so dead-end failures
 *  fast-fail across the entire stack instead of burning 90s × N. */
export function shouldRetryIwcsCall(err: unknown): boolean {
  return !isAuthLatchTrippedSignature(err) && !isStorefrontAuthFailedSignature(err);
}

/** Verify a customer with one automatic re-login attempt on the
 *  "logged out" signature. Use this wrapper from the deposit-ingest
 *  graph's verify_customer node so the autonomous flow self-heals
 *  when Citrix sessions die overnight / on sidecar restarts.
 *
 *  Eager policy (per Travis 2026-05-14): every email pays the relogin
 *  cost on the first logged-out failure, because the alternative
 *  (lazy / once-per-sweep) means the first emails in the sweep wait
 *  for the next tick.
 *
 *  `driver` is injectable for tests; production callers omit it and
 *  the resolver's singleton is used. The default arg evaluates at
 *  call time so a test-set process.env.WININ_LIVE flip still applies. */
export async function verifyCustomerWithSelfHeal(
  phone: string,
  driver: IwcsDriver = resolveIwcsDriver(),
): Promise<WalletReceipt> {
  try {
    return await driver.verifyCustomer(phone);
  } catch (err) {
    // Auth latch tripped — sidecar is refusing everything until restart.
    // /iwcs-full-login would ALSO hit the latch (and probably tripped it
    // in the first place). Surface immediately so the caller's outer
    // retry layer can fast-fail on shouldRetry too.
    if (isAuthLatchTrippedSignature(err)) throw err;
    // StoreFront cred stale — /iwcs-full-login would hit the same wrong
    // password and add another AD bad-password event. Fast-fail with
    // the original error so the audit captures storefront_auth_failed.
    if (isStorefrontAuthFailedSignature(err)) throw err;
    // Logged-out signature → try one /iwcs-full-login then retry.
    if (!isLoggedOutSignature(err)) throw err;
    let loginOk = false;
    try {
      const login = await driver.iwcsFullLogin();
      loginOk = login.iwcsLoggedIn === true;
    } catch (loginErr) {
      // If iwcsFullLogin trips the latch (likely cause of the current
      // outage — Python asyncio bug in StoreFront phase), surface the
      // LATCH error rather than the original verify error, because the
      // latch is the actual operational state ops needs to see.
      if (isAuthLatchTrippedSignature(loginErr)) throw loginErr;
      // Same logic for storefront-auth-failed: if the relogin itself
      // surfaced stale-cred, surface that — ops needs to rotate the
      // secret, not chase the verify symptom.
      if (isStorefrontAuthFailedSignature(loginErr)) throw loginErr;
      // Don't surface other re-login errors; the caller cares about
      // the verify failure.
    }
    if (!loginOk) throw err;
    return await driver.verifyCustomer(phone);   // one bounded retry
  }
}
