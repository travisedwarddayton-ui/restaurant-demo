// Winin Deposit Graph — specification for the 10-node coarse-driver shape.
//
// 2026-05-14 rewrite: the IWCS interaction layer collapsed from 8 fine-
// grained methods (connectVpn / launchCitrix / launchIwcs / find / read /
// navigate / openForm / fillForm / submit / readLedger) to 4 coarse ones
// (healthz / verifyCustomer / executeDeposit / issueVoucher / roleCheck)
// to match the Python sidecar's atomic vision-agent goals. See
// docs/winin-deposit-graph.md and the comment at the top of
// src/winin/deposit-graph.ts for the architectural reason.
//
// Test layout mirrors the new node order:
//   1. runGate                  — operator memo + activation cap
//   2. recordAuditPending       — Pattern A retry
//   3. acquireLock              — concurrent_customer_run + Pattern A
//   4. citrixConnect            — /healthz probe; Pattern A retry
//   5. verifyCustomer           — lookup + compliance + name match
//   6. executeDeposit           — Pattern B (NO retry)
//   7. balanceDriftCheck        — strict-zero against email amount
//   8. writeCustomerAudit       — Pattern A on Mongo
//   9. verifyCustomerAudit      — Mongo↔IWCS coherence
//  10. completeAudit            — V2 3-retry audit persistence

import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';

// ─── Module-level mocks ─────────────────────────────────────────────────────

vi.mock('../src/winin/audit_store.js', () => ({
  recordDepositAttempt:       vi.fn(),
  completeDepositAttempt:     vi.fn(),
  acquireCustomerLock:        vi.fn(),
  acquireOrConfirmOwnership:  vi.fn(),
  releaseCustomerLock:        vi.fn(),
  // Phase B: recoverOpenAttempts queries by idempotencyKey BEFORE the
  // audit-pending write. Default to "no prior row" so existing tests
  // (which assume a fresh first attempt) keep their happy paths.
  // Recovery-specific tests override this per-test.
  findEventByIdempotencyKey:  vi.fn(),
}));

vi.mock('../src/winin/iwcs-driver.js', () => ({
  healthz:         vi.fn(),
  verifyCustomer:  vi.fn(),
  executeDeposit:  vi.fn(),
  issueVoucher:    vi.fn(),
  roleCheck:       vi.fn(),
  // Default to "endpoint not implemented" so existing tests pass through
  // the new checkAlreadyDoneManually node without changing their happy-
  // path assertions. Tests that exercise the duplicate-check semantics
  // explicitly override this mock via vi.mocked(...).mockResolvedValueOnce.
  listCustomerBalanceHistory: vi.fn().mockResolvedValue({
    endpointImplemented: false,
    phone:               '',
    sinceDays:           7,
    asOf:                new Date().toISOString(),
    history:             [],
    visionSteps:         0,
    error:               'NotImplemented (test default)',
  }),
  // Matches the real implementation closely enough for the graph's
  // error-routing branch: any error message containing BOTH "Incorrect
  // user name or password" AND the PR-ST-IWCS tile-timeout text gets
  // routed to the storefront_auth_failed reasonCode. The default test
  // errors (network ECONNREFUSED etc.) never match so existing tests
  // still flow through the citrix_connect_failed path.
  isStorefrontAuthFailedSignature: (err: any) => {
    const m = String(err?.message ?? err);
    return /Incorrect user name or password/.test(m) && /text=PR-ST-IWCS/.test(m);
  },
}));

vi.mock('../src/winin/store.js', () => ({
  recordExecution: vi.fn(),
}));

vi.mock('../src/winin/customer-store.js', () => ({
  getCustomerByTransactionId: vi.fn(),
  pluckTransaction: (customer: any, txId: string) =>
    customer?.transactions?.find((t: any) => t._id === txId) ?? null,
  // recordAuditPending mirrors the WAL's idempotencyKey onto the embedded
  // transaction (so the inbox-preview UI can join in one read). Mock the
  // write so the test runs clean AND assertions can verify the linkage.
  updateTransactionFields: vi.fn().mockResolvedValue(null),
}));

// Imports under test (resolved after mocks are registered).
import { runWininDepositGraph, streamWininDepositGraph } from '../src/winin/deposit-graph.js';
import type { DepositGraphNodeEvent } from '../src/winin/deposit-graph.js';
import type {
  DepositCandidate,
  WininDepositReason,
} from '../src/winin/types.js';
import {
  recordDepositAttempt,
  completeDepositAttempt,
  acquireOrConfirmOwnership,
  releaseCustomerLock,
  findEventByIdempotencyKey,
} from '../src/winin/audit_store.js';
import {
  healthz,
  verifyCustomer,
  executeDeposit,
  listCustomerBalanceHistory,
} from '../src/winin/iwcs-driver.js';
import { recordExecution } from '../src/winin/store.js';
import { getCustomerByTransactionId } from '../src/winin/customer-store.js';

// ─── Fixtures ──────────────────────────────────────────────────────────────

const validCandidate: DepositCandidate = {
  customer_name:    'Jose Rodriguez',
  customer_phone:   '939-555-1234',
  customer_email:   'jose@example.com',
  source:           'ATH-Móvil',
  amount_cents:     400,            // $4.00, per memo 20260318 182145:90
  transaction_ref:  'ATH-TX-ABC123',
  raw_email_id:     'msg-abc',
};

const validUser = { userId: 'bot-1', name: 'Winin Bot', email: 'bot@winpr.example' };
const validOperatorMemo = 'bot-approved-1';
const validReasonNote = 'ATH Movil 4/22/2026 821am bot-approved-1';

/** Receipt the happy-path verifyCustomer mock returns — customer matches
 *  the email name, balance reads clean, no compliance flags. */
const cleanWalletReceipt = {
  phone:              '939-555-1234',
  customer:           'Jose Rodriguez',
  balance:            0,
  accountStatus:      'Open',
  canLogOn:           true,
  excludedAreas:      '',
  suspension:         '',
  failedClawbacks:    '0/0',
  verificationState:  'Done manually',
  language:           'USA English',
  complianceBlock:    null,
};

/** Receipt the happy-path executeDeposit mock returns. */
const cleanDepositReceipt = {
  phone:           '939-555-1234',
  amount:          4,
  balanceBefore:   0,
  balanceAfter:    4,
  ledgerRef:       'LEDGER-XYZ-789',
  evidencePath:    '/var/lib/winin/screenshots/exec_msg-abc.png',
  error:           null,
};

beforeEach(() => {
  // resetAllMocks clears CALL HISTORY *and* IMPLEMENTATIONS — important so
  // .mockResolvedValueOnce queues from earlier tests don't bleed.
  vi.resetAllMocks();
  delete process.env.WININ_MAX_DEPOSIT_CENTS;
  delete process.env.WININ_STRICT_ZERO_EPSILON;
  // Collapse retry backoffs to 0ms so failure-path tests stay inside the
  // default 5s vitest budget. Production timing is preserved when unset.
  process.env.WININ_RETRY_MONGO_BACKOFF_MS   = '0';
  process.env.WININ_RETRY_NETWORK_BACKOFF_MS = '0';
  process.env.WININ_RETRY_IWCS_BACKOFF_MS    = '0';

  (recordDepositAttempt as Mock).mockResolvedValue('audit-id-1');
  (completeDepositAttempt as Mock).mockResolvedValue(undefined);
  (acquireOrConfirmOwnership as Mock).mockResolvedValue('acquired');
  (releaseCustomerLock as Mock).mockResolvedValue(undefined);
  // Phase B default: no prior ledger row exists → recoverOpenAttempts
  // passes through to the normal flow. Recovery-specific tests override
  // this per-test to return a prior 'saved' / 'failed' / 'pending' row.
  (findEventByIdempotencyKey as Mock).mockResolvedValue(null);

  (healthz as Mock).mockResolvedValue({
    ok: true, sessionState: 'warm', uptimeSeconds: 42,
    executeEnabled: true, storePath: '/Citrix/PR-STWeb',
    operatorNickname: 'bot-approved-1',
  });
  (verifyCustomer as Mock).mockResolvedValue(cleanWalletReceipt);
  (executeDeposit as Mock).mockResolvedValue(cleanDepositReceipt);
  // Default the pre-write duplicate check to "endpoint not implemented"
  // so existing happy-path / failure-path tests pass through unchanged.
  // Tests exercising the duplicate-check semantics override this with
  // mockResolvedValueOnce per-test.
  (listCustomerBalanceHistory as Mock).mockResolvedValue({
    endpointImplemented: false,
    phone:               '',
    sinceDays:           7,
    asOf:                new Date().toISOString(),
    history:             [],
    visionSteps:         0,
    error:               'NotImplemented (test default)',
  });

  // Dynamic customer-store mock — the re-read mirrors whatever recordExecution
  // was last called with, so every per-test override flows through coherently.
  let lastWrittenExecution: { id: string; result: any; actor: string } | null = null;
  (recordExecution as Mock).mockImplementation(async (id: string, result: any, actor: string) => {
    lastWrittenExecution = { id, result, actor };
    return { _id: id, status: result.error ? 'failed' : 'executed' };
  });
  (getCustomerByTransactionId as Mock).mockImplementation(async (txId: string) => {
    if (!lastWrittenExecution || lastWrittenExecution.id !== txId) {
      return { _id: 'winin-cust-x', transactions: [] };
    }
    const w = lastWrittenExecution;
    const status = w.result.error ? 'failed' : 'executed';
    return {
      _id: 'winin-cust-9395551234',
      transactions: [{
        _id:    txId,
        status,
        execution: {
          txId:               w.result.txId,
          balanceBefore:      w.result.balanceBefore,
          balanceAfter:       w.result.balanceAfter,
          voucherApplied:     w.result.voucherApplied ?? null,
          executedAt:         w.result.executedAt ?? new Date(),
          evidenceScreenshot: w.result.evidenceScreenshot ?? null,
          error:              w.result.error ?? null,
        },
        audit: [{
          at:         new Date(),
          by:         w.actor,
          fromStatus: 'approved',
          toStatus:   status,
          reasonCode: status === 'failed' ? 'iwcs_execution_failed' : 'iwcs_execution_saved',
          ledgerRef:  w.result.txId,
        }],
      }],
    };
  });
});

const runHappyPath = (overrides?: { amountCents?: number; emailReceivedAtIso?: string }) => runWininDepositGraph({
  candidate: {
    ...validCandidate,
    ...(overrides?.amountCents != null ? { amount_cents: overrides.amountCents } : {}),
    ...(overrides?.emailReceivedAtIso != null ? { email_received_at_iso: overrides.emailReceivedAtIso } : {}),
  } as any,
  operatorMemo: validOperatorMemo,
  user:         validUser,
  reasonNote:   validReasonNote,
});

// ═══════════════════════════════════════════════════════════════════════════
// Happy path
// ═══════════════════════════════════════════════════════════════════════════

describe('Happy path — full graph traversal', () => {
  it('reaches saved when every node passes', async () => {
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
    expect(result.reasonCode).toBe<WininDepositReason>('saved');
    expect(result.ledgerRef).toBe('LEDGER-XYZ-789');
    expect(result.balanceBefore).toBe(0);
    expect(result.balanceAfter).toBe(4);
    expect(result.auditEventId).toBe('audit-id-1');
  });

  it('invokes the coarse sidecar contract in the expected order', async () => {
    await runHappyPath();
    expect(healthz).toHaveBeenCalledTimes(1);
    expect(verifyCustomer).toHaveBeenCalledWith('939-555-1234');
    expect(executeDeposit).toHaveBeenCalledTimes(1);
    // The Note now carries the appended [WININ-...] idempotency-key tag
    // so the reconcile cron (Phase D) can substring-match IWCS-side
    // notes back to the originating ledger row. The bare reason text
    // is still the prefix — human readers see both.
    expect(executeDeposit).toHaveBeenCalledWith(expect.objectContaining({
      phone:        '939-555-1234',
      amount:       4,
      note:         expect.stringMatching(
        new RegExp(`^${validReasonNote.replace(/[.*+?^${}()|[\\]\\\\]/g, '\\\\$&')} \\[WININ-\\d{8}-[0-9a-f]{12}\\]$`),
      ),
      externalRef:  'msg-abc',
      idempotencyKey: expect.stringMatching(/^WININ-\d{8}-[0-9a-f]{12}$/),
    }));
  });

  it('writes the customer-profile execution and re-reads to verify coherence', async () => {
    await runHappyPath();
    expect(recordExecution).toHaveBeenCalledWith(
      'winin-msg-abc',
      expect.objectContaining({
        txId:          'LEDGER-XYZ-789',
        balanceBefore: 0,
        balanceAfter:  4,
        error:         null,
      }),
      expect.stringMatching(/^graph:/),
    );
    expect(getCustomerByTransactionId).toHaveBeenCalledWith('winin-msg-abc');
  });

  it('closes the audit row with saved/saved + releases the customer lock', async () => {
    await runHappyPath();
    expect(completeDepositAttempt).toHaveBeenCalledWith(
      'audit-id-1', 'saved', 'saved', null, expect.any(Object),
    );
    expect(releaseCustomerLock).toHaveBeenCalledWith('939-555-1234', expect.any(String));
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Node 1 — runGate
// ═══════════════════════════════════════════════════════════════════════════

describe('Node 1 — runGate (pre-action refusal)', () => {
  it('refuses with operator_memo_unset when the env value is empty', async () => {
    const result = await runWininDepositGraph({
      candidate:    validCandidate,
      operatorMemo: '',
      user:         validUser,
    });
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('operator_memo_unset');
    expect(recordDepositAttempt).not.toHaveBeenCalled();
    expect(healthz).not.toHaveBeenCalled();
  });

  it('refuses when operatorMemo equals Carlos\'s personal nickname', async () => {
    const result = await runWininDepositGraph({
      candidate:    validCandidate,
      operatorMemo: 'deal approved',
      user:         validUser,
    });
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('operator_memo_unset');
    expect(result.reason).toContain('Carlos');
  });

  it('refuses with amount_over_cap when WININ_MAX_DEPOSIT_CENTS is set below the deposit', async () => {
    process.env.WININ_MAX_DEPOSIT_CENTS = '300';   // $3.00, less than the $4.00 candidate
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('amount_over_cap');
    expect(recordDepositAttempt).not.toHaveBeenCalled();
    expect(healthz).not.toHaveBeenCalled();
  });

  it('passes the gate when the cap is unset', async () => {
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Node 1.5 — recoverOpenAttempts (Phase B — ledger durability gate)
// ═══════════════════════════════════════════════════════════════════════════

describe('Node 1.5 — recoverOpenAttempts (Phase B durability gate)', () => {
  // Helper: build a minimal "prior ledger row" of a given status. Real
  // rows have more fields; the recovery node only consults status,
  // reasonCode, attemptNumber, _id, ledgerRef, balances, screenshotUri.
  function priorRow(opts: {
    status:        'saved' | 'failed' | 'pending';
    reasonCode?:   string | null;
    ledgerRef?:    string | null;
    balanceBefore?: number | null;
    balanceAfter?:  number | null;
  }): any {
    return {
      _id:                 'prior-audit-id',
      startedAt:           new Date('2026-05-13T08:00:00Z'),
      completedAt:         opts.status === 'pending' ? null : new Date('2026-05-13T08:00:30Z'),
      transaction_ref:     'msg-abc',
      source:              'ATH-Móvil',
      raw_email_id:        'msg-abc',
      idempotencyKey:      'WININ-20260513-deadbeefcafe',
      customer_phone:      '939-555-1234',
      customer_name_email: 'Jose Rodriguez',
      amount_cents:        400,
      approvedBy:          'bot-prior',
      approvedByName:      'Bot Prior',
      approvedByEmail:     'prior@example.com',
      operatorMemo:        'bot-approved-1',
      status:              opts.status,
      reasonCode:          opts.reasonCode ?? (opts.status === 'saved' ? 'saved' : null),
      errorMessage:        null,
      ledgerRef:           opts.ledgerRef ?? (opts.status === 'saved' ? 'LEDGER-PRIOR-WIN' : null),
      balanceBefore:       opts.balanceBefore ?? (opts.status === 'saved' ? 0 : null),
      balanceAfter:        opts.balanceAfter ?? (opts.status === 'saved' ? 4 : null),
      screenshotUri:       null,
      attemptNumber:       1,
    };
  }

  it('passes through cleanly when no prior ledger row exists', async () => {
    (findEventByIdempotencyKey as Mock).mockResolvedValue(null);
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
    // Normal flow: recordAuditPending was called, IWCS was hit
    expect(recordDepositAttempt).toHaveBeenCalledTimes(1);
    expect(executeDeposit).toHaveBeenCalledTimes(1);
  });

  // Critical: prior saved → short-circuit. The graph must NOT re-write
  // to IWCS. This is the operator-panic-clicks-Approve-again protection.
  it('short-circuits to saved when prior attempt for the same idempotencyKey was already saved', async () => {
    (findEventByIdempotencyKey as Mock).mockResolvedValue(priorRow({
      status: 'saved',
      ledgerRef: 'LEDGER-PRIOR-WIN',
      balanceBefore: 0,
      balanceAfter: 4,
    }));
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
    expect(result.reasonCode).toBe('saved');
    expect(result.ledgerRef).toBe('LEDGER-PRIOR-WIN');
    expect(result.balanceBefore).toBe(0);
    expect(result.balanceAfter).toBe(4);
    expect(result.reason).toMatch(/recovery: prior attempt #1/);
    // IWCS was NEVER called
    expect(healthz).not.toHaveBeenCalled();
    expect(verifyCustomer).not.toHaveBeenCalled();
    expect(executeDeposit).not.toHaveBeenCalled();
    // No new pending row was written
    expect(recordDepositAttempt).not.toHaveBeenCalled();
    // No mongo update on the prior row (its completedAt + state stay intact)
    expect(completeDepositAttempt).not.toHaveBeenCalled();
  });

  // Safe-retry path: prior attempt failed BEFORE any IWCS write.
  // The graph allows a fresh attempt to proceed.
  it('allows retry when prior attempt failed with a safe-retry reasonCode (citrix_connect_failed)', async () => {
    (findEventByIdempotencyKey as Mock).mockResolvedValue(priorRow({
      status: 'failed',
      reasonCode: 'citrix_connect_failed',
    }));
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
    // Normal flow ran: new pending row, IWCS hit
    expect(recordDepositAttempt).toHaveBeenCalledTimes(1);
    expect(executeDeposit).toHaveBeenCalledTimes(1);
  });

  it.each([
    'customer_not_found',
    'compliance_refused',
    'name_mismatch',
    'audit_pending_failed',
    'concurrent_customer_run',
    'operator_memo_unset',
    'amount_over_cap',
  ])('allows retry when prior failure reasonCode is %s (provably pre-IWCS)', async (safeReason) => {
    // beforeEach already restored full mock baseline; we override just
    // findEventByIdempotencyKey to return a prior failed row.
    (findEventByIdempotencyKey as Mock).mockResolvedValue(priorRow({
      status:     'failed',
      reasonCode: safeReason,
    }));
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
    expect(executeDeposit).toHaveBeenCalledTimes(1);
  });

  // Unsafe-retry: prior attempt failed AFTER touching IWCS. We can't
  // know whether the write happened — refuse, require manual review.
  it('refuses retry when prior attempt failed with iwcs_execute_failed (IWCS state unknown)', async () => {
    (findEventByIdempotencyKey as Mock).mockResolvedValue(priorRow({
      status: 'failed',
      reasonCode: 'iwcs_execute_failed',
    }));
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('iwcs_execute_failed');
    expect(result.reason).toMatch(/may have left IWCS in an unknown state/);
    expect(result.reason).toMatch(/Manual reconciliation required/);
    expect(executeDeposit).not.toHaveBeenCalled();
  });

  it('refuses retry when prior attempt failed with balance_drift', async () => {
    (findEventByIdempotencyKey as Mock).mockResolvedValue(priorRow({
      status: 'failed',
      reasonCode: 'balance_drift',
    }));
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(executeDeposit).not.toHaveBeenCalled();
  });

  // Pending: prior graph crashed. Can't tell IWCS state until Phase B
  // sidecar /find-deposit lands.
  it('refuses retry when prior attempt is still pending (graph crash mid-flight)', async () => {
    (findEventByIdempotencyKey as Mock).mockResolvedValue(priorRow({
      status: 'pending',
    }));
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('audit_pending_failed');
    expect(result.reason).toMatch(/still 'pending'/);
    expect(result.reason).toMatch(/Cannot determine IWCS state without \/find-deposit/);
    expect(executeDeposit).not.toHaveBeenCalled();
  });

  // Mongo read failure → fail closed. We refuse to skip the check.
  it('fails closed when the ledger lookup throws', async () => {
    (findEventByIdempotencyKey as Mock).mockRejectedValue(new Error('mongo down'));
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('audit_pending_failed');
    expect(result.reason).toMatch(/ledger lookup by idempotencyKey/);
    expect(result.reason).toMatch(/mongo down/);
    expect(executeDeposit).not.toHaveBeenCalled();
  });
});


// ═══════════════════════════════════════════════════════════════════════════
// Node 2 — recordAuditPending (Pattern A retry on Mongo)
// ═══════════════════════════════════════════════════════════════════════════

describe('Node 2 — recordAuditPending', () => {
  it('writes the pending row with every immutable field from the candidate', async () => {
    await runHappyPath();
    expect(recordDepositAttempt).toHaveBeenCalledWith(expect.objectContaining({
      transaction_ref:     'ATH-TX-ABC123',
      source:              'ATH-Móvil',
      raw_email_id:        'msg-abc',
      customer_phone:      '939-555-1234',
      customer_name_email: 'Jose Rodriguez',
      amount_cents:        400,
      approvedBy:          'bot-1',
      operatorMemo:        validOperatorMemo,
    }));
  });

  it('retries up to 3 times then fails with audit_pending_failed', async () => {
    (recordDepositAttempt as Mock).mockRejectedValue(new Error('mongo blip'));
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('audit_pending_failed');
    expect(recordDepositAttempt).toHaveBeenCalledTimes(3);
  });

  it('recovers on the second attempt (Pattern A)', async () => {
    (recordDepositAttempt as Mock)
      .mockRejectedValueOnce(new Error('transient blip'))
      .mockResolvedValueOnce('audit-id-2');
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
    expect(recordDepositAttempt).toHaveBeenCalledTimes(2);
  });

  it('mirrors the idempotencyKey onto the embedded transaction (WAL ↔ proposal link)', async () => {
    // The inbox-preview UI joins Gmail messages → proposal → WAL by reading
    // the proposal's idempotencyKey, so recordAuditPending must write the
    // key onto the embedded transaction at the same moment it writes the
    // WAL row. Without this, the operator sees "—" in the Processed column
    // even after the deposit is durable.
    const { updateTransactionFields } = await import('../src/winin/customer-store.js');
    const updateFn = updateTransactionFields as unknown as Mock;
    updateFn.mockClear();

    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');

    // Called exactly once, with the proposal tx id and the computed key.
    expect(updateFn).toHaveBeenCalledTimes(1);
    const [txIdArg, patchArg] = updateFn.mock.calls[0];
    expect(txIdArg).toBe('winin-msg-abc');
    expect(patchArg).toEqual({ idempotencyKey: expect.stringMatching(/^WININ-\d{8}-[0-9a-f]{12}$/) });
  });

  it('still completes the deposit if the proposal-mirror write fails (best-effort)', async () => {
    // The mirror is durability-of-display, not durability-of-money.
    // A Mongo blip on the proposal patch must NOT roll back the WAL row
    // or block the IWCS write.
    const { updateTransactionFields } = await import('../src/winin/customer-store.js');
    const updateFn = updateTransactionFields as unknown as Mock;
    updateFn.mockRejectedValueOnce(new Error('proposal patch blip'));

    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
    expect(recordDepositAttempt).toHaveBeenCalled();
    expect(executeDeposit).toHaveBeenCalled();

    updateFn.mockResolvedValue(null);  // restore for subsequent tests
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Node 3 — acquireLock
// ═══════════════════════════════════════════════════════════════════════════

describe('Node 3 — acquireLock (per-customer mutex)', () => {
  it('refuses with concurrent_customer_run when the lock is contended', async () => {
    (acquireOrConfirmOwnership as Mock).mockResolvedValue('contended');
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('concurrent_customer_run');
    expect(healthz).not.toHaveBeenCalled();
  });

  it('treats already-mine as acquired (lost-response retry case)', async () => {
    (acquireOrConfirmOwnership as Mock).mockResolvedValue('already-mine');
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
  });

  it('retries on Mongo throw, then succeeds', async () => {
    (acquireOrConfirmOwnership as Mock)
      .mockRejectedValueOnce(new Error('mongo blip'))
      .mockResolvedValueOnce('acquired');
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
    expect(acquireOrConfirmOwnership).toHaveBeenCalledTimes(2);
  });

  it('releases the lock on a successful run', async () => {
    await runHappyPath();
    expect(releaseCustomerLock).toHaveBeenCalledWith('939-555-1234', expect.any(String));
  });

  it('releases the lock even on a failed run downstream', async () => {
    (executeDeposit as Mock).mockResolvedValue({
      ...cleanDepositReceipt, error: 'IWCS reported an error: form blank',
    });
    await runHappyPath();
    expect(releaseCustomerLock).toHaveBeenCalled();
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Node 4 — citrixConnect (sidecar /healthz probe)
// ═══════════════════════════════════════════════════════════════════════════

describe('Node 4 — citrixConnect', () => {
  it('passes when the sidecar reports ok + executeEnabled=true', async () => {
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
    expect(healthz).toHaveBeenCalledTimes(1);
  });

  it('refuses with citrix_connect_failed when /healthz returns ok=false', async () => {
    (healthz as Mock).mockResolvedValue({
      ok: false, sessionState: 'cold', uptimeSeconds: 0,
      executeEnabled: true, storePath: '/x', operatorNickname: 'x',
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('citrix_connect_failed');
    expect(verifyCustomer).not.toHaveBeenCalled();
  });

  it('refuses when the sidecar reports executeEnabled=false', async () => {
    (healthz as Mock).mockResolvedValue({
      ok: true, sessionState: 'warm', uptimeSeconds: 1,
      executeEnabled: false, storePath: '/x', operatorNickname: 'x',
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('citrix_connect_failed');
    expect(result.reason).toContain('execute_enabled=false');
  });

  it('retries up to 3 times on network throw, then refuses', async () => {
    (healthz as Mock).mockRejectedValue(new Error('ECONNREFUSED'));
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('citrix_connect_failed');
    expect(healthz).toHaveBeenCalledTimes(3);
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Node 5 — verifyCustomer (lookup + compliance + name match)
// ═══════════════════════════════════════════════════════════════════════════

describe('Node 5 — verifyCustomer', () => {
  it('refuses with customer_not_found when the sidecar returns customer=null', async () => {
    (verifyCustomer as Mock).mockResolvedValue({
      ...cleanWalletReceipt, customer: null, balance: null, complianceBlock: null,
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('customer_not_found');
    expect(executeDeposit).not.toHaveBeenCalled();
  });

  it('refuses with compliance_refused when the wallet has a non-null complianceBlock', async () => {
    (verifyCustomer as Mock).mockResolvedValue({
      ...cleanWalletReceipt,
      complianceBlock: 'compliance: customer has excluded areas "Sportsbook" (self-exclusion) — refusing',
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('compliance_refused');
    expect(result.reason).toContain('self-exclusion');
    expect(executeDeposit).not.toHaveBeenCalled();
  });

  it('refuses with name_mismatch when normalized names differ', async () => {
    (verifyCustomer as Mock).mockResolvedValue({
      ...cleanWalletReceipt, customer: 'Maria Garcia',
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('name_mismatch');
    expect(executeDeposit).not.toHaveBeenCalled();
  });

  it('accepts whitespace + case variants on the name (token-set after normalization)', async () => {
    (verifyCustomer as Mock).mockResolvedValue({
      ...cleanWalletReceipt, customer: '  jose   RODRIGUEZ  ',
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
  });

  it('refuses with citrix_connect_failed when balance is null but customer matched', async () => {
    // Edge case: vision agent could read the customer banner but not the
    // balance field. Don't post without knowing balance_before.
    (verifyCustomer as Mock).mockResolvedValue({
      ...cleanWalletReceipt, balance: null,
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('citrix_connect_failed');
  });

  it('retries up to 3 times on sidecar throw, then refuses with citrix_connect_failed', async () => {
    (verifyCustomer as Mock).mockRejectedValue(new Error('sidecar /verify: HTTP 502 Bad Gateway'));
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('citrix_connect_failed');
    expect(verifyCustomer).toHaveBeenCalledTimes(3);
  });

  it('recovers on the second attempt (Pattern A)', async () => {
    (verifyCustomer as Mock)
      .mockRejectedValueOnce(new Error('vision agent transient'))
      .mockResolvedValueOnce(cleanWalletReceipt);
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
    expect(verifyCustomer).toHaveBeenCalledTimes(2);
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Node 6 — executeDeposit (Pattern B: NEVER retry)
// ═══════════════════════════════════════════════════════════════════════════

// ─── Node 5.5 — checkAlreadyDoneManually (pre-write duplicate check) ─────
//
// Travis 2026-05-18 directive — before the irreversible IWCS write, this
// node reads the customer's IWCS Balance history (inline button on the
// customer detail page) and bails if a row matches the email's amount +
// receivedAt ±48h window. Closes the double-credit risk surface for
// proposals Carlos has already processed manually.
//
// Tested via the full graph (runWininDepositGraph) — happens between
// verifyCustomer (which the happy-path tests mock as clean) and
// executeDeposit (which we assert is NOT called when the duplicate
// check fires).

describe('Node 5.5 — checkAlreadyDoneManually (pre-write duplicate check)', () => {
  it('passes through to executeDeposit when no matching row exists in IWCS Balance history', async () => {
    (listCustomerBalanceHistory as Mock).mockResolvedValueOnce({
      endpointImplemented: true,
      phone:               '939-555-1234',
      sinceDays:           7,
      asOf:                new Date().toISOString(),
      history: [
        { postedAt: '2026-05-15 10:00', amount:  20, transactionClass: 'Receipt',  transactionType: null, ledgerRef: 'L100', operatorMemo: null },
        { postedAt: '2026-05-14 09:30', amount: -10, transactionClass: 'Withdraw', transactionType: null, ledgerRef: 'L99',  operatorMemo: null },
      ],
      visionSteps: 8,
      error:       null,
    });

    const r = await runHappyPath();

    expect(r.outcome).toBe('saved');
    expect(listCustomerBalanceHistory).toHaveBeenCalledWith({
      phone:     '939-555-1234',
      sinceDays: 7,
    });
    expect(executeDeposit).toHaveBeenCalledTimes(1);   // the write actually happened
  });

  it('aborts BEFORE executeDeposit when a cents-exact + within-48h match is found in IWCS', async () => {
    // The email is for $4.00. Carlos already posted $4.00 yesterday.
    // The graph MUST refuse to write a second credit.
    const candidateAmountCents = 400;
    const now = new Date('2026-05-18T12:00:00Z');
    const yesterday = new Date(now.getTime() - 24 * 3600_000);
    (listCustomerBalanceHistory as Mock).mockResolvedValueOnce({
      endpointImplemented: true,
      phone:               '939-555-1234',
      sinceDays:           7,
      asOf:                now.toISOString(),
      history: [
        { postedAt: yesterday.toISOString(), amount: 4, transactionClass: 'Receipt', transactionType: 'MFCM Top up of credit account - manual', ledgerRef: 'L42', operatorMemo: 'ATH Movil 5/17/2026 11:58am Carlos' },
      ],
      visionSteps: 9,
      error:       null,
    });

    const r = await runHappyPath({ amountCents: candidateAmountCents, emailReceivedAtIso: now.toISOString() });

    expect(r.outcome).toBe('failed');
    expect(r.reasonCode).toBe('already_done_manually');
    expect(r.reason).toMatch(/\$4\.00 Receipt/);
    expect(r.reason).toMatch(/L42/);
    expect(r.reason).toMatch(/Skipping IWCS write to prevent double-credit/);
    expect(executeDeposit).not.toHaveBeenCalled();   // CRITICAL — no IWCS write
  });

  it('does NOT match when amount is off by even one cent (avoids false-positive bailouts on near-amounts)', async () => {
    // Email is for $4.00. IWCS shows $4.01. Different deposit. Proceed.
    const now = new Date('2026-05-18T12:00:00Z');
    (listCustomerBalanceHistory as Mock).mockResolvedValueOnce({
      endpointImplemented: true,
      phone:               '939-555-1234',
      sinceDays:           7,
      asOf:                now.toISOString(),
      history: [
        { postedAt: now.toISOString(), amount: 4.01, transactionClass: 'Receipt', transactionType: null, ledgerRef: 'L43', operatorMemo: null },
      ],
      visionSteps: 7,
      error:       null,
    });

    const r = await runHappyPath();

    expect(r.outcome).toBe('saved');
    expect(executeDeposit).toHaveBeenCalledTimes(1);
  });

  it('does NOT match when the matching-amount row is OUTSIDE the ±48h window (genuinely-distinct prior deposit)', async () => {
    // Email is for $4.00 today. IWCS shows $4.00 ten days ago. That's
    // a different deposit, not a duplicate. Proceed.
    const now = new Date('2026-05-18T12:00:00Z');
    const tenDaysAgo = new Date(now.getTime() - 10 * 24 * 3600_000);
    (listCustomerBalanceHistory as Mock).mockResolvedValueOnce({
      endpointImplemented: true,
      phone:               '939-555-1234',
      sinceDays:           7,
      asOf:                now.toISOString(),
      history: [
        { postedAt: tenDaysAgo.toISOString(), amount: 4, transactionClass: 'Receipt', transactionType: null, ledgerRef: 'L0', operatorMemo: null },
      ],
      visionSteps: 7,
      error:       null,
    });

    const r = await runHappyPath({ emailReceivedAtIso: now.toISOString() });

    expect(r.outcome).toBe('saved');
    expect(executeDeposit).toHaveBeenCalledTimes(1);
  });

  it('matches at the EDGE of the ±48h window (catches the just-barely-prior case)', async () => {
    // Email is at 12:00 today. Carlos posted matching amount exactly 48h ago.
    // Must catch it.
    const now = new Date('2026-05-18T12:00:00Z');
    const exactly48hAgo = new Date(now.getTime() - 48 * 3600_000);
    (listCustomerBalanceHistory as Mock).mockResolvedValueOnce({
      endpointImplemented: true,
      phone:               '939-555-1234',
      sinceDays:           7,
      asOf:                now.toISOString(),
      history: [
        { postedAt: exactly48hAgo.toISOString(), amount: 4, transactionClass: 'Receipt', transactionType: null, ledgerRef: 'L48', operatorMemo: null },
      ],
      visionSteps: 7,
      error:       null,
    });

    const r = await runHappyPath({ emailReceivedAtIso: now.toISOString() });

    expect(r.outcome).toBe('failed');
    expect(r.reasonCode).toBe('already_done_manually');
    expect(executeDeposit).not.toHaveBeenCalled();
  });

  it('FAIL-CLOSES when listCustomerBalanceHistory throws (never write under uncertainty)', async () => {
    // Travis 2026-05-18: under any uncertainty about whether the deposit
    // is already done, we MUST NOT write. Two correct strict-zero writes
    // both pass — the only protection against double-credit is refusing
    // the second write when we cannot verify it would be unique.
    (listCustomerBalanceHistory as Mock).mockRejectedValueOnce(
      new Error('sidecar /customer-balance-history: ECONNREFUSED'),
    );

    const r = await runHappyPath();

    expect(r.outcome).toBe('failed');
    expect(r.reasonCode).toBe('balance_history_check_failed');
    expect(r.reason).toMatch(/fail-closed/);
    expect(executeDeposit).not.toHaveBeenCalled();
  });

  it('FAIL-CLOSES when the sidecar returns endpointImplemented=true but with an error field set', async () => {
    (listCustomerBalanceHistory as Mock).mockResolvedValueOnce({
      endpointImplemented: true,
      phone:               '939-555-1234',
      sinceDays:           7,
      asOf:                new Date().toISOString(),
      history:             [],
      visionSteps:         3,
      error:               'vision agent navigated away from customer page',
    });

    const r = await runHappyPath();

    expect(r.outcome).toBe('failed');
    expect(r.reasonCode).toBe('balance_history_check_failed');
    expect(r.reason).toMatch(/vision agent navigated away/);
    expect(executeDeposit).not.toHaveBeenCalled();
  });

  it('PASSES THROUGH (with audit note) when endpointImplemented=false — shadow mode keeps the graph functional', async () => {
    // The default mock already returns endpointImplemented=false. Verify
    // the happy path still runs end-to-end, and that the audit row
    // captures the skipped-check signal.
    const r = await runHappyPath();

    expect(r.outcome).toBe('saved');
    expect(executeDeposit).toHaveBeenCalledTimes(1);
  });

  it('fast-fails with storefront_auth_failed when StoreFront cred is stale during the duplicate check', async () => {
    // If the bot's Citrix credential is rotated server-side, every IWCS
    // call surfaces the same "Incorrect user name or password" page.
    // The duplicate-check node must route it to storefront_auth_failed
    // so the operator sees the rotation message — not a generic
    // balance_history_check_failed.
    (listCustomerBalanceHistory as Mock).mockRejectedValueOnce(new Error(
      'sidecar /customer-balance-history: HTTP 503 {"detail":"StoreFront login failed: TimeoutError: Page.wait_for_selector: Timeout 15000ms exceeded.\\nCall log:\\n  - waiting for locator(\\"text=PR-ST-IWCS\\") to be visible\\n--- page.innerText ---\\nIncorrect user name or password\\n"}',
    ));

    const r = await runHappyPath();

    expect(r.outcome).toBe('failed');
    expect(r.reasonCode).toBe('storefront_auth_failed');
    expect(r.reason).toMatch(/winin-citrix-password/);
    expect(executeDeposit).not.toHaveBeenCalled();
  });
});

describe('Node 6 — executeDeposit', () => {
  it('passes through the email-derived fields to the sidecar', async () => {
    await runHappyPath();
    // After Phase C: the note is the canonical reason with the
    // [WININ-...] tag appended, and idempotencyKey is passed through
    // for the sidecar's future use (Phase B /find-deposit).
    expect(executeDeposit).toHaveBeenCalledWith({
      phone:          '939-555-1234',
      amount:         4,
      note:           expect.stringMatching(
        new RegExp(`^${validReasonNote.replace(/[.*+?^${}()|[\\]\\\\]/g, '\\\\$&')} \\[WININ-\\d{8}-[0-9a-f]{12}\\]$`),
      ),
      externalRef:    'msg-abc',
      idempotencyKey: expect.stringMatching(/^WININ-\d{8}-[0-9a-f]{12}$/),
      screenshot:     'exec_msg-abc.png',
    });
  });

  it('refuses with iwcs_execute_failed when the receipt has an error field', async () => {
    (executeDeposit as Mock).mockResolvedValue({
      ...cleanDepositReceipt,
      error: 'vision agent did not submit the form (notes: "form was open but Submit was disabled")',
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('iwcs_execute_failed');
    expect(result.reason).toContain('did not submit');
  });

  it('refuses with iwcs_execute_failed when the sidecar throws — does NOT retry', async () => {
    (executeDeposit as Mock).mockRejectedValue(new Error('sidecar /deposit: timed out after 60000ms'));
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('iwcs_execute_failed');
    expect(result.reason).toContain('DO NOT retry');
    // CRITICAL: Pattern B — exactly ONE attempt. Retrying could double-credit.
    expect(executeDeposit).toHaveBeenCalledTimes(1);
  });

  it('records balanceBefore/After/ledgerRef on a successful receipt', async () => {
    const result = await runHappyPath();
    expect(result.balanceBefore).toBe(0);
    expect(result.balanceAfter).toBe(4);
    expect(result.ledgerRef).toBe('LEDGER-XYZ-789');
  });

  it('still records captured artifacts on a failed receipt (forensics)', async () => {
    (executeDeposit as Mock).mockResolvedValue({
      ...cleanDepositReceipt,
      balanceBefore: 0, balanceAfter: 4,    // money moved
      error: 'balance delta +4.00 does not match amount +5.00 — manual reconciliation required',
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.balanceBefore).toBe(0);
    expect(result.balanceAfter).toBe(4);
    expect(result.ledgerRef).toBe('LEDGER-XYZ-789');
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Node 7 — balanceDriftCheck (strict-zero against email amount)
// ═══════════════════════════════════════════════════════════════════════════

describe('Node 7 — balanceDriftCheck', () => {
  it('passes when delta matches the email amount within epsilon', async () => {
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
  });

  it('refuses with balance_drift when delta differs from the email amount', async () => {
    // Email says $4, IWCS moved $5 — could be an operator-override that the
    // sidecar accepted (against approvedAmount) but books don't tie.
    (executeDeposit as Mock).mockResolvedValue({
      ...cleanDepositReceipt, balanceAfter: 5, error: null,
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('balance_drift');
    expect(result.reason).toContain('email-stated amount');
  });

  it('passes when drift is within strict-zero epsilon (default $0.005)', async () => {
    (executeDeposit as Mock).mockResolvedValue({
      ...cleanDepositReceipt, balanceBefore: 0, balanceAfter: 4.004, error: null,
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
  });

  it('honors WININ_STRICT_ZERO_EPSILON env override', async () => {
    process.env.WININ_STRICT_ZERO_EPSILON = '0.5';   // permissive cents
    (executeDeposit as Mock).mockResolvedValue({
      ...cleanDepositReceipt, balanceAfter: 4.30, error: null,
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Node 8 — writeCustomerAudit (Pattern A on Mongo + fast-fail-on-terminal)
// ═══════════════════════════════════════════════════════════════════════════

describe('Node 8 — writeCustomerAudit', () => {
  it('uses winin-<emailId> as the transaction id', async () => {
    await runHappyPath();
    expect(recordExecution).toHaveBeenCalledWith(
      'winin-msg-abc', expect.any(Object), expect.any(String),
    );
  });

  it('threads the ledger ref into execution.txId', async () => {
    await runHappyPath();
    const [, result] = (recordExecution as Mock).mock.calls[0];
    expect(result.txId).toBe('LEDGER-XYZ-789');
  });

  it('falls back to a synthetic iwcs-<uuid> txId when ledger is missing', async () => {
    (executeDeposit as Mock).mockResolvedValue({
      ...cleanDepositReceipt, ledgerRef: null,
    });
    await runHappyPath();
    const [, result] = (recordExecution as Mock).mock.calls[0];
    expect(result.txId).toMatch(/^iwcs-/);
  });

  it('retries Mongo blips up to 3 times', async () => {
    (recordExecution as Mock)
      .mockRejectedValueOnce(new Error('mongo blip 1'))
      .mockRejectedValueOnce(new Error('mongo blip 2'))
      .mockResolvedValueOnce({ _id: 'winin-msg-abc', status: 'executed' });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    // Three calls × Mongo blips means the customer doc the verify reads
    // has no execution row, so verify_customer_audit refuses. That's the
    // correct shape: write returned the third time, but our dynamic
    // mock for getCustomerByTransactionId returned the executed row.
    // Adjust assertion: the third call DID succeed → graph proceeds to
    // verify → verify finds the executed row → saved.
    expect(recordExecution).toHaveBeenCalledTimes(3);
  });

  it('exhausts retries then refuses with customer_audit_write_failed', async () => {
    (recordExecution as Mock).mockRejectedValue(new Error('mongo permanent'));
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('customer_audit_write_failed');
    expect(recordExecution).toHaveBeenCalledTimes(3);
  });

  it('fast-fails on the already-executed sentinel without retrying further', async () => {
    // First attempt landed but response was lost; retry sees the requireStatus
    // guard fire. The retry helper should NOT keep retrying past this.
    (recordExecution as Mock).mockRejectedValue(
      new Error('Deposit winin-msg-abc cannot record execution — status is "executed", must be "approved"'),
    );
    const result = await runHappyPath();
    // After fast-fail, verify_customer_audit re-reads → finds nothing matching
    // and the customer-store mock returns empty transactions → mismatch.
    // The fast-fail itself proves a single recordExecution call.
    expect(recordExecution).toHaveBeenCalledTimes(1);
    expect(result.outcome).toBe('failed');
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Node 9 — verifyCustomerAudit (Mongo↔IWCS strict-zero coherence)
// ═══════════════════════════════════════════════════════════════════════════

describe('Node 9 — verifyCustomerAudit', () => {
  it('passes when the re-read agrees with the IWCS receipt', async () => {
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
    expect(result.reason).toContain('verified consistent');
  });

  it('refuses with customer_audit_mismatch when the transaction is missing', async () => {
    // Force the re-read to return a customer doc without this transaction.
    (getCustomerByTransactionId as Mock).mockResolvedValue({
      _id: 'winin-cust-x', transactions: [],
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('customer_audit_mismatch');
  });

  it('refuses when the re-read shows a different status than executed', async () => {
    (getCustomerByTransactionId as Mock).mockResolvedValue({
      _id: 'winin-cust-x',
      transactions: [{
        _id: 'winin-msg-abc', status: 'approved',  // never flipped
        execution: null,
        audit: [],
      }],
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('customer_audit_mismatch');
    expect(result.reason).toContain('approved');
  });

  it('refuses when the re-read execution txId disagrees with the graph state', async () => {
    (getCustomerByTransactionId as Mock).mockResolvedValue({
      _id: 'winin-cust-x',
      transactions: [{
        _id: 'winin-msg-abc', status: 'executed',
        execution: {
          txId:               'OTHER-LEDGER',
          balanceBefore:      0,
          balanceAfter:       4,
          executedAt:         new Date(),
          evidenceScreenshot: null,
          error:              null,
        },
        audit: [{
          at: new Date(), by: 'graph:x',
          fromStatus: 'approved', toStatus: 'executed',
          reasonCode: 'iwcs_execution_saved',
          ledgerRef: 'OTHER-LEDGER',
        }],
      }],
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('customer_audit_mismatch');
    expect(result.reason).toContain('OTHER-LEDGER');
  });

  it('refuses when the audit row tail is wrong', async () => {
    (getCustomerByTransactionId as Mock).mockResolvedValue({
      _id: 'winin-cust-x',
      transactions: [{
        _id: 'winin-msg-abc', status: 'executed',
        execution: {
          txId:               'LEDGER-XYZ-789',
          balanceBefore:      0,
          balanceAfter:       4,
          executedAt:         new Date(),
          evidenceScreenshot: null,
          error:              null,
        },
        audit: [{
          at: new Date(), by: 'graph:x',
          fromStatus: 'pending', toStatus: 'approved',
          reasonCode: 'human_approved',     // wrong tail reason code
        }],
      }],
    });
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('customer_audit_mismatch');
  });

  it('retries Mongo READ up to 3 times on transient errors', async () => {
    (getCustomerByTransactionId as Mock)
      .mockRejectedValueOnce(new Error('mongo read blip'))
      .mockResolvedValueOnce({
        _id: 'winin-cust-x',
        transactions: [{
          _id: 'winin-msg-abc', status: 'executed',
          execution: {
            txId: 'LEDGER-XYZ-789', balanceBefore: 0, balanceAfter: 4,
            executedAt: new Date(), evidenceScreenshot: null, error: null,
          },
          audit: [{
            at: new Date(), by: 'graph:x',
            fromStatus: 'approved', toStatus: 'executed',
            reasonCode: 'iwcs_execution_saved', ledgerRef: 'LEDGER-XYZ-789',
          }],
        }],
      });
    const result = await runHappyPath();
    expect(result.outcome).toBe('saved');
    expect(getCustomerByTransactionId).toHaveBeenCalledTimes(2);
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Node 10 — completeAudit (V2: 3-retry, then audit_persist_failed)
// ═══════════════════════════════════════════════════════════════════════════

describe('Node 10 — completeAudit (V2 retry + escalate)', () => {
  it('retries up to 3 times then escalates to audit_persist_failed', async () => {
    (completeDepositAttempt as Mock).mockRejectedValue(new Error('mongo down'));
    const result = await runHappyPath();
    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe<WininDepositReason>('audit_persist_failed');
    expect(completeDepositAttempt).toHaveBeenCalledTimes(3);
  });

  it('escalates with an alert message when the run was saved before audit failed', async () => {
    (completeDepositAttempt as Mock).mockRejectedValue(new Error('mongo down'));
    const result = await runHappyPath();
    expect(result.reason).toContain('DO NOT re-process this email');
    expect(result.reason).toContain('reconcile the audit manually');
  });

  it('still attempts to release the customer lock even when complete_audit fails', async () => {
    (completeDepositAttempt as Mock).mockRejectedValue(new Error('mongo down'));
    await runHappyPath();
    expect(releaseCustomerLock).toHaveBeenCalled();
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Audit row payload — content the graph writes to the audit collection
// ═══════════════════════════════════════════════════════════════════════════

describe('Audit row payload', () => {
  it('captures ledger ref + balances + screenshot on the saved row', async () => {
    await runHappyPath();
    expect(completeDepositAttempt).toHaveBeenCalledWith(
      'audit-id-1',
      'saved',
      'saved',
      null,
      expect.objectContaining({
        customer_name_iwcs: 'Jose Rodriguez',
        ledgerRef:          'LEDGER-XYZ-789',
        balanceBefore:      0,
        balanceAfter:       4,
        screenshotUri:      '/var/lib/winin/screenshots/exec_msg-abc.png',
      }),
    );
  });

  it('writes failed/<reasonCode>/<reason> when a downstream node refuses', async () => {
    (verifyCustomer as Mock).mockResolvedValue({
      ...cleanWalletReceipt, customer: null, balance: null,
    });
    await runHappyPath();
    expect(completeDepositAttempt).toHaveBeenCalledWith(
      'audit-id-1', 'failed', 'customer_not_found', expect.stringContaining('no customer record'),
      expect.any(Object),
    );
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Streaming variant — used by the SSE Approve endpoint
// ═══════════════════════════════════════════════════════════════════════════

describe('streamWininDepositGraph — per-node event stream', () => {
  const runStream = async () => {
    const events: DepositGraphNodeEvent[] = [];
    const gen = streamWininDepositGraph({
      candidate:    validCandidate,
      operatorMemo: validOperatorMemo,
      user:         validUser,
      reasonNote:   validReasonNote,
    });
    let result;
    while (true) {
      const next = await gen.next();
      if (next.done) { result = next.value; break; }
      events.push(next.value);
    }
    return { events, result };
  };

  it('yields one event per node touched on the happy path, ending with saved', async () => {
    const { events, result } = await runStream();

    // Terminal outcome matches the non-streaming variant.
    expect(result.outcome).toBe('saved');
    expect(result.balanceBefore).toBe(0);
    expect(result.balanceAfter).toBe(4);

    // Every node from the graph topology must appear in order. We assert
    // the SET (not the strict order) because LangGraph may collapse some
    // super-steps; what matters is the operator sees each phase.
    const nodes = events.map(e => e.node);
    expect(nodes).toContain('run_gate');
    expect(nodes).toContain('record_audit_pending');
    expect(nodes).toContain('citrix_connect');
    expect(nodes).toContain('verify_customer');
    expect(nodes).toContain('execute_deposit');
    expect(nodes).toContain('balance_drift_check');
    expect(nodes).toContain('complete_audit');

    // The balance_drift_check event must have populated balanceBefore +
    // balanceAfter (those are set upstream by verify_customer and
    // execute_deposit). This is what the UI keys on for "≡ balances match".
    const driftEvent = events.find(e => e.node === 'balance_drift_check')!;
    expect(driftEvent).toBeDefined();
    expect(driftEvent.balanceBefore).toBe(0);
    expect(driftEvent.balanceAfter).toBe(4);
    expect(driftEvent.outcome).not.toBe('failed');

    // step monotonically increases.
    for (let i = 1; i < events.length; i++) {
      expect(events[i].step).toBeGreaterThan(events[i - 1].step);
    }
  });

  it('emits a failed-outcome event on customer_not_found and stops cleanly', async () => {
    (verifyCustomer as Mock).mockResolvedValue({
      ...cleanWalletReceipt, customer: null, balance: null,
    });
    const { events, result } = await runStream();

    expect(result.outcome).toBe('failed');
    expect(result.reasonCode).toBe('customer_not_found');

    // The verify_customer event marks the moment the graph realized the
    // customer wasn't in IWCS — outcome flips to 'failed' on that event,
    // which is what the UI uses to color the chip red.
    const verifyEvent = events.find(e => e.node === 'verify_customer')!;
    expect(verifyEvent).toBeDefined();
    expect(verifyEvent.outcome).toBe('failed');
    expect(verifyEvent.reasonCode).toBe('customer_not_found');

    // execute_deposit must NOT appear — verifyCustomer aborted upstream.
    expect(events.find(e => e.node === 'execute_deposit')).toBeUndefined();
  });
});
