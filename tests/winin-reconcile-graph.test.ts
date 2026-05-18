// Winin reconcile LangGraph — IWCS-truth backlog spec.
//
// Travis 2026-05-14: "Backlog implies that it is not processed. The workflow
// should be pulling what is there already and comparing that to what is in
// the ledger, the gap is the backlog. You can't assume that emails equal
// backlog."
//
// This file is the spec for src/winin/reconcile-graph.ts. Three layers
// under test:
//   • findHardMatch — idempotencyKey in operatorMemo
//   • findSoftMatch — strict (phone exact + amount cents-exact + ±2hr)
//   • runReconcileGraph — full pipeline: pull IWCS, pull local, match,
//                          write, summarize

import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { WininDepositDoc } from '../src/winin/store.js';
import type { IwcsDepositRecord } from '../src/winin/iwcs-driver.js';

// ─── Mocks ──────────────────────────────────────────────────────────────────

vi.mock('../src/winin/iwcs-driver.js', () => ({
  listRecentDeposits:          vi.fn(),
  isAuthLatchTrippedSignature: (err: any) => String(err?.message ?? err).includes('auth_failure_latch_tripped'),
  isStorefrontAuthFailedSignature: (err: any) => {
    const m = String(err?.message ?? err);
    return /Incorrect user name or password/.test(m) && /text=PR-ST-IWCS/.test(m);
  },
}));

vi.mock('../src/winin/store.js', () => ({
  listProposals: vi.fn(),
}));

vi.mock('../src/winin/customer-store.js', () => ({
  updateTransactionFields:      vi.fn().mockResolvedValue(null),
  getCustomerByTransactionId:   vi.fn(),
  pluckTransaction: (customer: any, txId: string) =>
    customer?.transactions?.find((t: any) => t._id === txId) ?? null,
}));

import {
  findHardMatch,
  findSoftMatch,
  runReconcileGraph,
} from '../src/winin/reconcile-graph.js';
import { listRecentDeposits } from '../src/winin/iwcs-driver.js';
import { listProposals } from '../src/winin/store.js';
import { updateTransactionFields, getCustomerByTransactionId } from '../src/winin/customer-store.js';

// ─── Fixtures ───────────────────────────────────────────────────────────────

const t = (iso: string) => new Date(iso);

const proposalPending = (over: Partial<WininDepositDoc> = {}): WininDepositDoc => ({
  _id:              'winin-msg-1',
  emailId:          'msg-1',
  emailFrom:        'info@notifications.evertecinc.com',
  emailSubject:     '$50.00 deposit',
  receivedAt:       t('2026-05-13T18:00:00Z'),
  extracted:        { customerName: 'Pedro Ithier', phone: '7875551234', amount: 50, isFirstDeposit: false, rawMessage: '', promoCode: null },
  wallet:           { phone: '7875551234', customer: null, balance: null, lookedUpAt: t('2026-05-13T18:00:00Z') },
  match:            { overall: 'unverified', nameMatch: false, phoneFound: false, notes: null },
  status:           'pending',
  createdAt:        t('2026-05-13T18:00:00Z'),
  updatedAt:        t('2026-05-13T18:00:00Z'),
  approvedAt:       null, approvedBy: null, approvedAmount: null, approvedNote: null,
  rejectedAt:       null, rejectedBy: null, rejectionReason: null,
  execution:        null,
  evidenceScreenshots: [],
  ...over,
} as any);

const iwcsRow = (over: Partial<IwcsDepositRecord> = {}): IwcsDepositRecord => ({
  postedAt:       '2026-05-13T18:30:00Z',
  phone:          '7875551234',
  amount:         50,
  ledgerRef:      'LEDGER-001',
  operatorMemo:   null,
  idempotencyKey: null,
  ...over,
});

// ─── Pure match logic ───────────────────────────────────────────────────────

describe('findHardMatch — idempotencyKey in operatorMemo', () => {
  it('matches when the proposal idempotencyKey equals an IWCS row idempotencyKey (pre-extracted)', () => {
    const p = proposalPending({ idempotencyKey: 'WININ-20260513-deadbeef1234' } as any);
    const rows = [iwcsRow({ idempotencyKey: 'WININ-20260513-deadbeef1234' })];
    expect(findHardMatch(p, rows)).toEqual(rows[0]);
  });

  it('matches via operatorMemo substring when the sidecar did not pre-extract', () => {
    const p = proposalPending({ idempotencyKey: 'WININ-20260513-deadbeef1234' } as any);
    const rows = [iwcsRow({
      idempotencyKey: null,
      operatorMemo:   'ATH Movil 5/13/2026 200pm Dev [WININ-20260513-deadbeef1234]',
    })];
    expect(findHardMatch(p, rows)).toEqual(rows[0]);
  });

  it('returns null when the proposal has no idempotencyKey', () => {
    const p = proposalPending();  // no idempotencyKey
    const rows = [iwcsRow({ operatorMemo: 'WININ-20260513-deadbeef1234' })];
    expect(findHardMatch(p, rows)).toBeNull();
  });

  it('returns null when no IWCS row carries the key', () => {
    const p = proposalPending({ idempotencyKey: 'WININ-20260513-deadbeef1234' } as any);
    const rows = [iwcsRow({ operatorMemo: 'WININ-20260513-NOTMATCHING0' })];
    expect(findHardMatch(p, rows)).toBeNull();
  });
});

describe('findSoftMatch — strict (phone exact + amount cents-exact + ±2hr)', () => {
  it('matches when phone digit-equal, amount cents-equal, time within ±2hr', () => {
    const p = proposalPending({ receivedAt: t('2026-05-13T18:00:00Z') });
    const rows = [iwcsRow({ postedAt: '2026-05-13T19:30:00Z' })];   // +1.5hr
    expect(findSoftMatch(p, rows)?.postedAt).toBe('2026-05-13T19:30:00Z');
  });

  it('matches the edge of ±2hr window', () => {
    const p = proposalPending({ receivedAt: t('2026-05-13T18:00:00Z') });
    const rows = [iwcsRow({ postedAt: '2026-05-13T19:59:00Z' })];   // +1h59m
    expect(findSoftMatch(p, rows)).not.toBeNull();
  });

  it('rejects beyond ±2hr window', () => {
    const p = proposalPending({ receivedAt: t('2026-05-13T18:00:00Z') });
    const rows = [iwcsRow({ postedAt: '2026-05-13T20:01:00Z' })];   // +2h1m
    expect(findSoftMatch(p, rows)).toBeNull();
  });

  it('rejects phone mismatch (one digit off)', () => {
    const p = proposalPending();
    const rows = [iwcsRow({ phone: '7875551235' })];   // off by 1
    expect(findSoftMatch(p, rows)).toBeNull();
  });

  it('rejects amount cents-mismatch (off by 1 cent)', () => {
    const p = proposalPending();   // $50.00
    const rows = [iwcsRow({ amount: 50.01 })];
    expect(findSoftMatch(p, rows)).toBeNull();
  });

  it('rejects amount mismatch (off by a dollar)', () => {
    const p = proposalPending();
    const rows = [iwcsRow({ amount: 51 })];
    expect(findSoftMatch(p, rows)).toBeNull();
  });

  it('on multiple candidates within window, picks the EARLIEST IWCS posted timestamp (deterministic)', () => {
    const p = proposalPending({ receivedAt: t('2026-05-13T18:00:00Z') });
    const rows = [
      iwcsRow({ postedAt: '2026-05-13T19:00:00Z', ledgerRef: 'B' }),
      iwcsRow({ postedAt: '2026-05-13T18:30:00Z', ledgerRef: 'A' }),
    ];
    expect(findSoftMatch(p, rows)?.ledgerRef).toBe('A');
  });

  it('returns null when proposal has no extracted phone or amount', () => {
    const p = proposalPending({ extracted: { customerName: 'x', phone: '', amount: 0 } as any });
    expect(findSoftMatch(p, [iwcsRow()])).toBeNull();
  });
});

// ─── End-to-end runReconcileGraph ───────────────────────────────────────────

beforeEach(() => {
  vi.mocked(listRecentDeposits).mockReset();
  vi.mocked(listProposals).mockReset();
  vi.mocked(updateTransactionFields).mockReset().mockResolvedValue(null as any);
  vi.mocked(getCustomerByTransactionId).mockReset();
});

describe('runReconcileGraph — no IWCS data (endpoint not implemented)', () => {
  it('returns a clean summary with zero matches and surfaces endpointImplemented=false', async () => {
    vi.mocked(listRecentDeposits).mockResolvedValue({
      endpointImplemented: false,
      sinceDays:           30,
      asOf:                '2026-05-14T00:00:00Z',
      deposits:            [],
      visionSteps:         0,
      error:               'NotImplementedDriver — sidecar /list-recent-deposits not wired',
    });
    // Two local pending rows that won't get matched (since IWCS data is empty).
    vi.mocked(listProposals).mockResolvedValue([proposalPending(), proposalPending({ _id: 'winin-msg-2' })] as any);

    const r = await runReconcileGraph(30);

    expect(r.endpointImplemented).toBe(false);
    expect(r.iwcsDepositsFetched).toBe(0);
    expect(r.matches).toEqual([]);
    expect(r.sidecarError).toMatch(/NotImplemented/);
    expect(updateTransactionFields).not.toHaveBeenCalled();
  });
});

describe('runReconcileGraph — hard match → executed with recoverySource=cron_reconcile', () => {
  it('matches by idempotencyKey and flips proposal to executed', async () => {
    const proposal = proposalPending({
      _id:              'winin-msg-hard',
      idempotencyKey:   'WININ-20260513-deadbeef1234',
    } as any);

    vi.mocked(listRecentDeposits).mockResolvedValue({
      endpointImplemented: true,
      sinceDays:           30,
      asOf:                '2026-05-14T00:00:00Z',
      deposits: [iwcsRow({
        idempotencyKey: 'WININ-20260513-deadbeef1234',
        ledgerRef:      'IWCS-LED-99',
        operatorMemo:   'ATH Movil 5/13/2026 200pm Dev [WININ-20260513-deadbeef1234]',
      })],
      visionSteps: 12,
      error:       null,
    });
    vi.mocked(listProposals)
      .mockResolvedValueOnce([proposal] as any)        // first read = candidates
      .mockResolvedValueOnce([] as any);               // second read = remaining backlog
    vi.mocked(getCustomerByTransactionId).mockResolvedValue({
      _id: 'winin-cust-7875551234',
      transactions: [proposal],
    } as any);

    const r = await runReconcileGraph(30);

    expect(r.matches).toHaveLength(1);
    expect(r.matches[0].matchType).toBe('hard');
    expect(r.matches[0].recoverySource).toBe('cron_reconcile');
    expect(r.matches[0].iwcsLedgerRef).toBe('IWCS-LED-99');

    expect(updateTransactionFields).toHaveBeenCalledTimes(1);
    const [txId, patch, opts] = vi.mocked(updateTransactionFields).mock.calls[0];
    expect(txId).toBe('winin-msg-hard');
    expect((patch as any).status).toBe('executed');
    expect((patch as any).execution.ledgerRef).toBeUndefined();  // synthetic — IWCS ledger ref lives on the match audit
    expect((patch as any).execution.txId).toContain('RECON-cron_reconcile');
    expect((opts as any).audit.reasonCode).toBe('reconciled_iwcs_truth');
    expect((opts as any).audit.note).toContain('cron_reconcile');
  });
});

describe('runReconcileGraph — soft match → executed with recoverySource=carlos_manual', () => {
  it('matches by (phone, amount, ±2hr) for a manual-posted deposit and flips proposal', async () => {
    const proposal = proposalPending({
      _id:        'winin-msg-soft',
      receivedAt: t('2026-05-13T18:00:00Z'),
    });

    vi.mocked(listRecentDeposits).mockResolvedValue({
      endpointImplemented: true,
      sinceDays:           30,
      asOf:                '2026-05-14T00:00:00Z',
      deposits: [iwcsRow({
        postedAt:     '2026-05-13T19:00:00Z',
        operatorMemo: 'manual cash carry — no idempotency key',
        ledgerRef:    'IWCS-LED-MANUAL-1',
      })],
      visionSteps: 8,
      error:       null,
    });
    vi.mocked(listProposals)
      .mockResolvedValueOnce([proposal] as any)
      .mockResolvedValueOnce([] as any);
    vi.mocked(getCustomerByTransactionId).mockResolvedValue({
      _id: 'winin-cust-7875551234',
      transactions: [proposal],
    } as any);

    const r = await runReconcileGraph(30);

    expect(r.matches).toHaveLength(1);
    expect(r.matches[0].matchType).toBe('soft');
    expect(r.matches[0].recoverySource).toBe('carlos_manual');
    expect((vi.mocked(updateTransactionFields).mock.calls[0][1] as any).execution.txId).toContain('RECON-carlos_manual');
  });
});

describe('runReconcileGraph — idempotency', () => {
  it('does not re-write an already-executed proposal', async () => {
    // Read proposes a pending row, but a second observer (getCustomerByTransactionId)
    // sees the row is already executed — autonomous race / repeated tick.
    const pendingFromList = proposalPending();
    const alreadyExecuted = { ...pendingFromList, status: 'executed' };

    vi.mocked(listRecentDeposits).mockResolvedValue({
      endpointImplemented: true,
      sinceDays:           30,
      asOf:                '2026-05-14T00:00:00Z',
      deposits: [iwcsRow({ postedAt: '2026-05-13T18:30:00Z' })],
      visionSteps: 5,
      error:       null,
    });
    vi.mocked(listProposals)
      .mockResolvedValueOnce([pendingFromList] as any)
      .mockResolvedValueOnce([] as any);
    vi.mocked(getCustomerByTransactionId).mockResolvedValue({
      _id: 'winin-cust-7875551234',
      transactions: [alreadyExecuted],
    } as any);

    const r = await runReconcileGraph(30);

    // Match was found, but the row was already executed so we skip the write.
    expect(r.matches).toHaveLength(1);
    expect(updateTransactionFields).not.toHaveBeenCalled();
  });
});

describe('runReconcileGraph — surfaces sidecar errors cleanly', () => {
  it('treats a thrown sidecar call as no-data (no matches, error stashed)', async () => {
    vi.mocked(listRecentDeposits).mockRejectedValue(new Error('sidecar 503'));
    vi.mocked(listProposals).mockResolvedValue([] as any);

    const r = await runReconcileGraph(30);

    expect(r.endpointImplemented).toBe(false);
    expect(r.matches).toEqual([]);
    expect(r.sidecarError).toMatch(/sidecar 503/);
    expect(updateTransactionFields).not.toHaveBeenCalled();
  });

  it('tags AUTH_LATCH_TRIPPED prefix on the sidecar-error so the dashboard can show "restart sidecar"', async () => {
    vi.mocked(listRecentDeposits).mockRejectedValue(new Error(
      'sidecar /list-recent-deposits: HTTP 503 {"detail":"auth_failure_latch_tripped at 2026-05-18T18:00:00Z: iwcs-full-login: ..."}',
    ));
    vi.mocked(listProposals).mockResolvedValue([] as any);

    const r = await runReconcileGraph(30);

    expect(r.sidecarError).toMatch(/^\[AUTH_LATCH_TRIPPED\] /);
    expect(r.matches).toEqual([]);
  });

  it('tags STOREFRONT_AUTH_FAILED prefix on the sidecar-error so the dashboard can show "rotate Secret Manager winin-citrix-password"', async () => {
    // Travis 2026-05-18: when the bot's Citrix StoreFront cred is stale,
    // the reconcile poller must surface a distinct error from a generic
    // sidecar failure — otherwise ops chases the wrong fix. Mirrors the
    // [STOREFRONT_AUTH_FAILED] tag already in deposit-ingest-graph.
    vi.mocked(listRecentDeposits).mockRejectedValue(new Error(
      'sidecar /list-recent-deposits: HTTP 503 {"detail":"StoreFront login failed: TimeoutError: Page.wait_for_selector: Timeout 15000ms exceeded.\\nCall log:\\n  - waiting for locator(\\"text=PR-ST-IWCS\\") to be visible\\n--- page.innerText ---\\nIncorrect user name or password\\n"}',
    ));
    vi.mocked(listProposals).mockResolvedValue([] as any);

    const r = await runReconcileGraph(30);

    expect(r.sidecarError).toMatch(/^\[STOREFRONT_AUTH_FAILED\] /);
    expect(r.matches).toEqual([]);
    expect(updateTransactionFields).not.toHaveBeenCalled();
  });
});
