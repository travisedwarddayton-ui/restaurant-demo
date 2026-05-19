// Citrix sidecar HTTP driver — the production implementation of IwcsDriver.
//
// Talks to the Python sidecar that runs on the always-on VPN VM
// (`workers/winin-citrix/src/winin_worker/http_server.py`). The sidecar
// owns the warm Citrix session; this client is stateless, just a bearer-
// token-authenticated HTTP shim that marshals JSON in both directions.
//
// Why HTTP rather than RPC / shared library:
//   1. Python owns Playwright + the vision agent. Calling Python from TS
//      via a native binding would force a single-process deployment that
//      ties the TS Cloud Run service to a long-lived browser session.
//   2. The sidecar's mutex serializes Citrix ops process-wide. An HTTP
//      seam makes that mutex visible (it's just a queue of in-flight
//      requests) and lets ops scale the sidecar independently if needed.
//   3. Cloud Run TS service scales to zero; the sidecar must NOT — its
//      session is expensive to rebuild. HTTP between them lets each
//      component live in the right runtime.
//
// Wire format: the sidecar uses snake_case in JSON (Python convention);
// this client normalizes to camelCase on receive and back to snake_case
// on send. The transformation lives entirely in this file — graph code
// only sees camelCase TypeScript types.

import type {
  IwcsDriver,
  WalletReceipt,
  DepositReceipt,
  VoucherReceipt,
  RoleCheckReceipt,
  SidecarHealth,
  IwcsFullLoginReceipt,
  ListRecentDepositsReceipt,
  CustomerBalanceHistoryReceipt,
  ExecuteDepositArgs,
  IssueVoucherArgs,
} from './iwcs-driver.js';

// ─── Configuration ───────────────────────────────────────────────────────
//
// Env vars are read once at construction. A misconfiguration produces a
// loud sync throw rather than a hidden runtime failure on the first deposit.

function envInt(name: string, fallback: number): number {
  const v = Number(process.env[name]);
  return Number.isFinite(v) && v > 0 ? v : fallback;
}

export interface CitrixSidecarOptions {
  /** Base URL of the Python sidecar (no trailing slash).
   *  E.g. `http://10.128.0.5:8080` for the VPN VM private IP. */
  baseUrl?:        string;
  /** Bearer token. Must match the sidecar's WININ_SIDECAR_TOKEN env. */
  token?:          string;
  /** Per-call timeout in milliseconds. /deposit and /voucher can take
   *  20–40 s on cold sessions; default 60 s leaves headroom. */
  timeoutMs?:      number;
  /** Override fetch (tests). Defaults to global fetch. */
  fetchImpl?:      typeof fetch;
}

// ─── Wire-format helpers ─────────────────────────────────────────────────
//
// snake_case → camelCase normalization is shallow on purpose — every field
// the sidecar returns is a scalar or null, so a per-key rename is enough
// and avoids the surprise of a deep transform mangling a future
// string-valued ID that happens to contain underscores.

function snakeToCamel(s: string): string {
  return s.replace(/_([a-z])/g, (_m, c) => c.toUpperCase());
}

function normalizeKeys<T = unknown>(obj: Record<string, unknown>): T {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(obj)) out[snakeToCamel(k)] = v;
  return out as T;
}

function camelToSnake(s: string): string {
  return s.replace(/[A-Z]/g, (m) => '_' + m.toLowerCase());
}

function denormalizeKeys(obj: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(obj)) {
    if (v === undefined) continue;  // don't send absent fields
    out[camelToSnake(k)] = v;
  }
  return out;
}

// ─── Errors ──────────────────────────────────────────────────────────────

export class SidecarTransportError extends Error {
  constructor(
    public readonly endpoint: string,
    public readonly cause:    unknown,
  ) {
    super(`sidecar ${endpoint}: ${String((cause as Error)?.message ?? cause)}`);
  }
}

export class SidecarHttpError extends Error {
  constructor(
    public readonly endpoint:   string,
    public readonly status:     number,
    public readonly bodyText:   string,
  ) {
    super(`sidecar ${endpoint}: HTTP ${status} ${bodyText.slice(0, 200)}`);
  }
}

// ─── The driver ──────────────────────────────────────────────────────────

export class CitrixSidecarDriver implements IwcsDriver {
  private readonly baseUrl:   string;
  private readonly token:     string;
  private readonly timeoutMs: number;
  private readonly fetchImpl: typeof fetch;

  constructor(opts: CitrixSidecarOptions = {}) {
    const baseUrl = opts.baseUrl ?? process.env.WININ_SIDECAR_URL;
    if (!baseUrl) {
      throw new Error(
        'CitrixSidecarDriver: WININ_SIDECAR_URL env var is not set. ' +
        'Point this at the Python sidecar on the VPN VM (e.g. http://10.x.x.x:8080).',
      );
    }
    const token = opts.token ?? process.env.WININ_SIDECAR_TOKEN;
    if (!token) {
      throw new Error(
        'CitrixSidecarDriver: WININ_SIDECAR_TOKEN env var is not set. ' +
        'Must match the value on the sidecar. Refusing to start without auth.',
      );
    }
    this.baseUrl   = baseUrl.replace(/\/+$/, '');
    this.token     = token;
    this.timeoutMs = opts.timeoutMs ?? envInt('WININ_SIDECAR_TIMEOUT_MS', 60_000);
    this.fetchImpl = opts.fetchImpl ?? fetch;
  }

  // ── transport ──────────────────────────────────────────────────────────

  private async request<T>(
    method:   'GET' | 'POST',
    path:     string,
    body?:    Record<string, unknown>,
    auth:     boolean = true,
  ): Promise<T> {
    const url = `${this.baseUrl}${path}`;
    const headers: Record<string, string> = { Accept: 'application/json' };
    if (auth) headers.Authorization = `Bearer ${this.token}`;
    if (body !== undefined) headers['Content-Type'] = 'application/json';

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      const resp = await this.fetchImpl(url, {
        method,
        headers,
        body: body !== undefined ? JSON.stringify(denormalizeKeys(body)) : undefined,
        signal: controller.signal,
      });
      const text = await resp.text();
      if (!resp.ok) {
        throw new SidecarHttpError(path, resp.status, text);
      }
      // Parse JSON only after the OK check so 5xx with HTML doesn't blow up
      // before we have the chance to surface the HTTP error.
      let parsed: Record<string, unknown>;
      try {
        parsed = JSON.parse(text) as Record<string, unknown>;
      } catch (jsonErr) {
        throw new SidecarTransportError(path,
          new Error(`response was not JSON (status ${resp.status}): ${text.slice(0, 200)}`));
      }
      return normalizeKeys<T>(parsed);
    } catch (err) {
      if (err instanceof SidecarHttpError) throw err;
      if (err instanceof SidecarTransportError) throw err;
      throw new SidecarTransportError(path, err);
    } finally {
      clearTimeout(timer);
    }
  }

  // ── interface implementation ───────────────────────────────────────────

  async healthz(): Promise<SidecarHealth> {
    // GET /healthz is unauthenticated on the sidecar (it reveals only
    // structural state), but we send the bearer anyway so the network
    // log shows uniform auth across all calls.
    return this.request<SidecarHealth>('GET', '/healthz');
  }

  async verifyCustomer(phone: string): Promise<WalletReceipt> {
    // Travis 2026-05-19: dedicated per-call timeout matching the pattern
    // used by listCustomerBalanceHistory + executeDeposit. /verify can
    // legitimately take 60-180s when the vision agent has to navigate
    // back to the Customer Search page first; the generic 60s
    // WININ_SIDECAR_TIMEOUT_MS aborts mid-flight and triggers the
    // graph's retry loop (which then aborts again, eating ~3 min total).
    // 300s ceiling matches the longest observed clean /verify run; well
    // under Cloud Run's 3600s request envelope.
    const url = `${this.baseUrl}/verify`;
    const headers: Record<string, string> = {
      Accept:        'application/json',
      'Content-Type':'application/json',
      Authorization: `Bearer ${this.token}`,
    };
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 300_000);
    try {
      const resp = await this.fetchImpl(url, {
        method:  'POST',
        headers,
        body:    JSON.stringify(denormalizeKeys({ phone })),
        signal:  controller.signal,
      });
      const text = await resp.text();
      if (!resp.ok) throw new SidecarHttpError('/verify', resp.status, text);
      const parsed = JSON.parse(text) as Record<string, unknown>;
      return normalizeKeys(parsed) as unknown as WalletReceipt;
    } catch (err: unknown) {
      if (err instanceof SidecarHttpError) throw err;
      if (err instanceof SidecarTransportError) throw err;
      throw new SidecarTransportError('/verify', err);
    } finally {
      clearTimeout(timer);
    }
  }

  async executeDeposit(args: ExecuteDepositArgs): Promise<DepositReceipt> {
    // Travis 2026-05-19: bump the per-call timeout beyond the generic
    // WININ_SIDECAR_TIMEOUT_MS default so the vision agent has runway
    // to navigate IWCS hover-dropdowns + recover from any single-step
    // misfires. The Xvfb /deposit path can legitimately take 5-9 min
    // (verify → adjust-balance click → form fill → submit → balance
    // re-read), so a 60-180s default truncates the agent right when
    // it's about to converge. 600s is well under Cloud Run's request
    // timeout (3600s) and matches the cap pattern used by
    // listCustomerBalanceHistory and iwcsFullLogin.
    const url = `${this.baseUrl}/deposit`;
    const headers: Record<string, string> = {
      Accept:        'application/json',
      'Content-Type':'application/json',
      Authorization: `Bearer ${this.token}`,
    };
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 600_000);
    try {
      const body = denormalizeKeys({
        phone:            args.phone,
        amount:           args.amount,
        note:             args.note,
        externalRef:      args.externalRef,
        // Cross-system idempotency key — currently informational on the
        // sidecar side (TS embeds it in `note` for the human-readable
        // tag). The sidecar will start consuming it once Phase B lands
        // /find-deposit / /list-recent-deposits, which need to look up
        // IWCS rows by this exact key.
        idempotency_key:  args.idempotencyKey,
        maxAmount:        args.maxAmount,
        screenshot:       args.screenshot,
      });
      const resp = await this.fetchImpl(url, {
        method:  'POST',
        headers,
        body:    JSON.stringify(body),
        signal:  controller.signal,
      });
      const text = await resp.text();
      if (!resp.ok) throw new SidecarHttpError('/deposit', resp.status, text);
      const parsed = JSON.parse(text) as Record<string, unknown>;
      return normalizeKeys(parsed) as unknown as DepositReceipt;
    } catch (err: unknown) {
      if (err instanceof SidecarHttpError) throw err;
      if (err instanceof SidecarTransportError) throw err;
      throw new SidecarTransportError('/deposit', err);
    } finally {
      clearTimeout(timer);
    }
  }

  async issueVoucher(args: IssueVoucherArgs): Promise<VoucherReceipt> {
    return this.request<VoucherReceipt>('POST', '/voucher', {
      phone:        args.phone,
      voucherType:  args.voucherType,
      amount:       args.amount,
      description:  args.description ?? '',
      note:         args.note ?? null,
      screenshot:   args.screenshot,
    });
  }

  async roleCheck(testPhone: string): Promise<RoleCheckReceipt> {
    return this.request<RoleCheckReceipt>('POST', '/role-check', { testPhone });
  }

  async listRecentDeposits(opts: { sinceDays: number }): Promise<ListRecentDepositsReceipt> {
    // Bigger timeout: scraping the IWCS deposit history list via vision
    // agent involves navigation + table extraction, typically 15-45s.
    const url = `${this.baseUrl}/list-recent-deposits`;
    const headers: Record<string, string> = {
      Accept:        'application/json',
      'Content-Type':'application/json',
      Authorization: `Bearer ${this.token}`,
    };
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 120_000);
    try {
      const resp = await this.fetchImpl(url, {
        method: 'POST',
        headers,
        body: JSON.stringify({ since_days: opts.sinceDays }),
        signal: controller.signal,
      });
      const text = await resp.text();
      if (!resp.ok) throw new SidecarHttpError('/list-recent-deposits', resp.status, text);
      let parsed: Record<string, unknown>;
      try {
        parsed = JSON.parse(text) as Record<string, unknown>;
      } catch (jsonErr) {
        throw new SidecarTransportError('/list-recent-deposits',
          new Error(`response was not JSON (status ${resp.status}): ${text.slice(0, 200)}`));
      }
      // Normalize the top-level keys, but the embedded `deposits[]` items
      // come from the sidecar already in the right shape (the Python side
      // builds them with snake_case keys mapped one-by-one).
      const norm = normalizeKeys<ListRecentDepositsReceipt>(parsed);
      // Deposits array members also need snake → camel.
      const deposits = Array.isArray((norm as any).deposits)
        ? (norm as any).deposits.map((d: any) => normalizeKeys(d))
        : [];
      return { ...norm, deposits } as ListRecentDepositsReceipt;
    } catch (err) {
      if (err instanceof SidecarHttpError) throw err;
      if (err instanceof SidecarTransportError) throw err;
      throw new SidecarTransportError('/list-recent-deposits', err);
    } finally {
      clearTimeout(timer);
    }
  }

  async listCustomerBalanceHistory(args: { phone: string; sinceDays: number }): Promise<CustomerBalanceHistoryReceipt> {
    // Bigger timeout for the per-customer scrape: vision-agent has to
    // click the inline "Balance history" button on the customer detail
    // page, set the filter, click Search, then read the result rows.
    // Original estimate was 15-45s; reality on 2026-05-19 was 5.5 min
    // end-to-end on opus once Anthropic 529-retries kick in (warm-session
    // navigation + retry backoff). Ceiling raised 120s → 480s so the
    // duplicate check can complete without the TS side aborting mid-run.
    // Cloud Run request timeout on both services is 3600s, so 480s is
    // safely under the envelope. Travis 2026-05-18: critical for the
    // commit graph's pre-write duplicate check — without it, the bot
    // risks double-crediting customers Carlos has processed manually.
    const url = `${this.baseUrl}/customer-balance-history`;
    const headers: Record<string, string> = {
      Accept:        'application/json',
      'Content-Type':'application/json',
      Authorization: `Bearer ${this.token}`,
    };
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 480_000);
    try {
      const resp = await this.fetchImpl(url, {
        method: 'POST',
        headers,
        body: JSON.stringify({ phone: args.phone, since_days: args.sinceDays }),
        signal: controller.signal,
      });
      const text = await resp.text();
      if (!resp.ok) throw new SidecarHttpError('/customer-balance-history', resp.status, text);
      let parsed: Record<string, unknown>;
      try {
        parsed = JSON.parse(text) as Record<string, unknown>;
      } catch (jsonErr) {
        throw new SidecarTransportError('/customer-balance-history',
          new Error(`response was not JSON (status ${resp.status}): ${text.slice(0, 200)}`));
      }
      // Top-level keys: snake → camel via normalizeKeys. The embedded
      // history[] rows are also snake-keyed by the Python side, so we
      // re-normalize each one.
      const norm = normalizeKeys<CustomerBalanceHistoryReceipt>(parsed);
      const history = Array.isArray((norm as any).history)
        ? (norm as any).history.map((r: any) => normalizeKeys(r))
        : [];
      return { ...norm, history } as CustomerBalanceHistoryReceipt;
    } catch (err) {
      if (err instanceof SidecarHttpError) throw err;
      if (err instanceof SidecarTransportError) throw err;
      throw new SidecarTransportError('/customer-balance-history', err);
    } finally {
      clearTimeout(timer);
    }
  }

  async iwcsFullLogin(): Promise<IwcsFullLoginReceipt> {
    // Re-login can take 60-120 seconds (Playwright + Citrix Workspace
    // launch + vision-agent IWCS login). Bump the per-call timeout for
    // this method specifically so the default 60s doesn't truncate a
    // legitimate slow re-login.
    const url = `${this.baseUrl}/iwcs-full-login`;
    const headers: Record<string, string> = {
      Accept:        'application/json',
      Authorization: `Bearer ${this.token}`,
    };
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 180_000);  // 3 min hard cap
    try {
      const resp = await this.fetchImpl(url, { method: 'POST', headers, signal: controller.signal });
      const text = await resp.text();
      if (!resp.ok) {
        throw new SidecarHttpError('/iwcs-full-login', resp.status, text);
      }
      let parsed: Record<string, unknown>;
      try {
        parsed = JSON.parse(text) as Record<string, unknown>;
      } catch (jsonErr) {
        throw new SidecarTransportError('/iwcs-full-login',
          new Error(`response was not JSON (status ${resp.status}): ${text.slice(0, 200)}`));
      }
      return normalizeKeys<IwcsFullLoginReceipt>(parsed);
    } catch (err) {
      if (err instanceof SidecarHttpError) throw err;
      if (err instanceof SidecarTransportError) throw err;
      throw new SidecarTransportError('/iwcs-full-login', err);
    } finally {
      clearTimeout(timer);
    }
  }
}
