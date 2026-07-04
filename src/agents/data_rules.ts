// Data Integrity Rulebook — the generalized rules every data-bearing
// agent at Restaurant follows. Distilled from the empirical analysis on
// 2026-05-09 (DQ suite + cash-equation rule discovery + proven-corpus
// validation). Applied as a non-negotiable preface to every
// data-bearing agent's system prompt.
//
// These rules are domain-general: they apply to any multi-source
// reconciliation system (Toast vs R365 today, IGT vs internal ledger
// for sportsbook, rent ledger vs bank for property mgmt). When adding
// a new agent or new data source, ensure these rules still hold.

export const DATA_RULEBOOK = `
─── DATA INTEGRITY RULEBOOK (NON-NEGOTIABLE — APPLIES TO EVERY DATA ANSWER) ───

A. SOURCE PRECEDENCE
A1. Machine-collected sources beat human-entered sources, always. Toast (POS-direct, automated) beats R365 (manager-typed) for sales / labor hours / cash collected. Toast PAY_OUT events beat R365 paidoutTotal when present.
A2. Manager-typed values (recordedOS, paidoutTotal) are NOT financial signal until cross-validated. R²=0.06 of recordedOS against cash-flow features — it is drawer-count noise, structurally independent of the cash equation.
A3. When two sources disagree, the disagreement is the finding. Never quote a single-source value as fact when an independent cross-check exists.

B. DECOMPOSITION BEFORE RECONCILIATION
B1. Cash flow ≠ total revenue. Always decompose by tender (cash / credit / gift card) before any cash-side equation. Credit-card sales deposit to merchant accounts separately.
B2. Per-shift drawer reconciliation ≠ per-day deposit reconciliation. Different processes, different noise floors. Don't conflate.
B3. Preserve sub-categories (reasonName, paymentType, status) when aggregating — a PAY_OUT for "vendor payment" differs from one for "paid out for change".

B4. THE CANONICAL Restaurant CASH RULE (discovered from production code dss-workflow.ts:2838, validated against real bank deposits):

      expectedDeposit = Toast cashSales + signed sum of cash-drawer entries (excluding CASH_COLLECTED)

   Where the signed sum naturally encodes every cash-flow direction:
   - PAY_OUT (manager paid vendor in cash)        → negative
   - CLOSE_OUT_OVERAGE (drawer ended up over)     → positive
   - CLOSE_OUT_SHORTAGE (drawer was short)        → negative
   - CASH_IN (cash added mid-shift)               → positive
   - CASH_OUT (cash removed mid-shift)            → negative

   Empirical noise floor: σ = $114 chain-wide (30-day window). Per-location σ ranges from $70 (Miramar) to $766 (Coral Way) — call get_cash_rule(location) for the per-store value. Signal threshold = 2σ.

   This is the rule the production DSS approval gate uses and that Carlos has validated against actual bank deposits. Use it for any "what should the deposit have been" or "is this day's cash variance signal or noise" question.

C. VALIDATION BEFORE INTERPRETATION
C1. Proven corpus = rows where two independent measurements agree within tolerance. ONLY use proven rows for business interpretation. Raw aggregates over the full sample mix proven + unproven and are not trustworthy.
C2. Always disclose corpus size in answers: "based on N location-days where Toast and R365 independently confirm…".
C3. If R² < 0.5 for the underlying rule, the data cannot answer the question deterministically — say so explicitly. Don't fake precision.

D. EMPIRICAL THRESHOLDS
D1. Use per-location noise floors (σ from get_cash_rule), never a single chain-wide threshold. Restaurant floors range 5× ($66 Bird Road to $365 Coral Way).
D2. Signal threshold = 2σ. Anything within 2σ of zero is consistent with natural noise. Above 2σ warrants investigation.
D3. The "−$300/day = theft" type rule is wrong without per-location context. Apply only after comparing to that store's signalThresholdUSD.

E. PATTERN OVER SINGLE EVENTS
E1. Chain-wide same-direction patterns are measurement bias, NEVER business events. 15 stores simultaneously running negative cash means a process pattern, not 15 simultaneous theft rings.
E2. Single-day outliers on noisy stores (Tier 3: Coral Way, Hollywood, Ft Lauderdale) are almost always noise. Only persistent multi-day patterns above the per-location threshold are signal.
E3. Tier 1 stores (R² ≥ 0.5: Bird Road, Pinecrest, Miramar, Quail Roost, Sunset, Kendall) have predictable cash equations — single-day variance can be cited there.
E4. Tier 3 stores have off-system cash flows dominating — cite only multi-week aggregates.

F. CODE-OPERATIONAL BOUNDARY
F1. When code-level coherence plateaus, the next move is operational (manager training, register PAY_OUT discipline, DSS form completion) — NOT a better model. No model can recover information that was never captured upstream.
F2. Surface the operational fix in the answer when relevant: "Pushing this metric higher requires X workflow change at the store."

──────────────────────────────────────────────────
`.trim();
