// Prescriptive Insights engine.
//
// Each rule: rule-based detection (auditable, deterministic) + LLM-generated
// recommendation (fluent, specific). Hybrid keeps numbers exact and prose
// natural — pure rules read like a spreadsheet, pure LLM hallucinates numbers.
//
// 5 rules wired today: labor alert, cash anomaly, revenue dip, OT risk, SPLH
// opportunity. Each emits zero or more InsightCards. Top-N by severity is
// returned to the caller.
//
// Cost model: each card = one Haiku 4.5 call. Cap at ~3 cards/category, cache
// the full response for 30 min. Worst case ~15 LLM calls every 30 min ⇒ ~240
// /day ⇒ pennies on Haiku.

import Anthropic from '@anthropic-ai/sdk';
import { eachBakeryLocation, sumLaborByDay }    from '../bakery/labor_store.js';
import { cashCol }                              from '../bakery/cash_store.js';
import { employeesCol }                         from '../bakery/employees_store.js';
import { laborCol }                             from '../bakery/labor_store.js';
import { getR365ForLocation }                   from '../bakery/r365_store.js';
import { getLocationRanking }                   from '../toast/schema.js';
import { todayBusinessDate, dateToBusinessDate } from '../toast/ingest.js';

const RECOMMEND_MODEL = 'claude-haiku-4-5-20251001';

let _client: Anthropic | null = null;
function client(): Anthropic { return _client ??= new Anthropic(); }

// ─── Card shape ──────────────────────────────────────────────────────────────

export type InsightSeverity = 'critical' | 'warning' | 'info';
export type InsightKind =
  | 'labor_alert'
  | 'cash_flag'
  | 'revenue_anomaly'
  | 'ot_risk'
  | 'splh_opportunity';

export interface InsightCard {
  kind:           InsightKind;
  severity:       InsightSeverity;
  location:       string | null;       // null when chain-wide
  title:          string;              // e.g. "Hallandale labor at 28%"
  recommendation: string;              // 1-2 sentences from the LLM, with specific numbers
  /** Audit data — raw numbers the rule detected and used in the recommendation. */
  supportingData: Record<string, any>;
  generatedAt:    string;              // ISO
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

function bdToYMD(bd: number): string {
  const s = String(bd);
  return `${s.slice(0, 4)}-${s.slice(4, 6)}-${s.slice(6, 8)}`;
}

/** Last N days as YYYYMMDD inclusive, today first. */
function lastNBusinessDates(n: number): number[] {
  const out: number[] = [];
  for (let i = 0; i < n; i++) {
    const d = new Date(); d.setDate(d.getDate() - i);
    out.push(dateToBusinessDate(d));
  }
  return out;
}

const SEV_RANK: Record<InsightSeverity, number> = { critical: 0, warning: 1, info: 2 };

const SYSTEM_PROMPT = `You are the Prescriptive Insights writer for Restaurant Bakery & Cafe — a 15-location Cuban-American bakery operator. Your job: turn a detected operational issue + supporting data into one short, specific, actionable recommendation a bakery manager can execute today.

Rules:
- Maximum 2 sentences. Lead with the action verb (Cut / Audit / Investigate / Cap / Re-staff / Spot-check).
- Use specific numbers from the supporting data. Don't invent numbers.
- Quote the dollar / hour / percent magnitude of the action's impact when the data supports it.
- No hedging language ("you might consider", "perhaps"). The manager wants a directive, not advice.
- No restating the problem — the card title already says what's wrong. Jump to what to do.

Examples of the tone:
- "Cut 2 staff from the Saturday 6–10am shift at Hallandale — saves ~$420/wk and lands labor at 25%."
- "Audit Quail Roost drawer counts for the next 3 days; over-short of $76, $54, $61 across mgr-X shifts is a pattern, not noise."
- "Cap John Smith at 8h Friday — projected 50h at $14.50/hr means $112 OT premium otherwise."

Respond with raw text only — no markdown, no quotes around the recommendation, no preamble.`;

async function llmRecommend(prompt: string): Promise<string> {
  const resp = await client().messages.create({
    model: RECOMMEND_MODEL,
    max_tokens: 220,
    system: [{ type: 'text', text: SYSTEM_PROMPT, cache_control: { type: 'ephemeral' } }],
    messages: [{ role: 'user', content: prompt }],
  });
  const block = resp.content.find(b => b.type === 'text');
  return block && block.type === 'text' ? block.text.trim() : '(no recommendation)';
}

// ─── Rule 1: LABOR ALERT ─────────────────────────────────────────────────────
// Detect: per-bakery MTD labor% > 25% (warning) or > 30% (critical).
// Enrich: surface the worst day in the window so the LLM has something to act on.

async function ruleLaborAlert(): Promise<InsightCard[]> {
  const today  = todayBusinessDate();
  const monthStart = (() => {
    const d = new Date(); d.setDate(1);
    return dateToBusinessDate(d);
  })();
  const ranking = await getLocationRanking(monthStart, today).catch(() => []);
  const revByLoc: Record<string, number> = {};
  for (const r of ranking as any[]) revByLoc[r.location] = Number(r.totalRevenue || 0);

  const cards: InsightCard[] = [];
  for (const b of eachBakeryLocation()) {
    const days = await sumLaborByDay(b.name, String(monthStart), String(today));
    const totalLabor = days.reduce((s, d) => s + d.laborCost, 0);
    const totalHours = days.reduce((s, d) => s + d.regularHours + d.overtimeHours, 0);
    const revenue   = revByLoc[b.name] ?? 0;
    if (revenue <= 0 || totalLabor <= 0) continue;
    const laborPct = (totalLabor / revenue) * 100;
    if (laborPct < 25) continue;

    // Worst day in the window
    const worst = [...days].sort((a, b2) => b2.laborCost - a.laborCost)[0];
    const severity: InsightSeverity = laborPct >= 30 ? 'critical' : 'warning';

    const supportingData = {
      labor_pct:   Math.round(laborPct * 10) / 10,
      labor_cost:  Math.round(totalLabor * 100) / 100,
      revenue:     Math.round(revenue * 100) / 100,
      labor_hours: Math.round(totalHours * 10) / 10,
      coverage_days: days.length,
      worst_day:   worst ? { date: worst.businessDate, cost: worst.laborCost, hours: worst.regularHours + worst.overtimeHours, shifts: worst.shiftCount } : null,
    };

    const recommendation = await llmRecommend(
      `LABOR ALERT — ${b.name}\n` +
      `MTD labor: $${supportingData.labor_cost.toLocaleString()} (${supportingData.labor_hours} hrs across ${days.length} days)\n` +
      `MTD revenue: $${supportingData.revenue.toLocaleString()}\n` +
      `Labor%: ${supportingData.labor_pct}% (target <25%)\n` +
      (worst ? `Worst day: ${worst.businessDate} — $${worst.laborCost.toFixed(2)} across ${worst.shiftCount} shifts\n` : '') +
      `\nRecommend a specific action. Identify the day or daypart that's driving the issue. Quote the dollar/percent impact of the fix.`,
    ).catch(() => `Reduce ${b.name} labor — currently at ${supportingData.labor_pct}% MTD vs 25% target.`);

    cards.push({
      kind: 'labor_alert', severity, location: b.name,
      title: `${b.name} labor at ${supportingData.labor_pct}% MTD`,
      recommendation, supportingData,
      generatedAt: new Date().toISOString(),
    });
  }
  return cards;
}

// ─── Rule 2: CASH-CONTROL FLAG ───────────────────────────────────────────────

async function ruleCashFlags(): Promise<InsightCard[]> {
  const last7 = lastNBusinessDates(7).map(String).sort();
  const from = last7[0], to = last7[last7.length - 1];

  const cards: InsightCard[] = [];
  for (const b of eachBakeryLocation()) {
    const col = await cashCol(b.name);
    const entries = await col.find({
      businessDate: { $gte: from, $lte: to },
      $or: [
        { type: { $in: ['CLOSE_OUT_OVERAGE', 'CLOSE_OUT_SHORTAGE'] }, amount: { $lte: -50 } },
        { type: 'PAID_OUT', amount: { $gte: 100 } },
      ],
    }).toArray();
    if (entries.length === 0) continue;

    const totalShort  = entries.filter(e => e.type === 'CLOSE_OUT_SHORTAGE' || (e.type === 'CLOSE_OUT_OVERAGE' && e.amount < 0))
                                .reduce((s, e) => s + e.amount, 0);
    const totalPaidOut = entries.filter(e => e.type === 'PAID_OUT').reduce((s, e) => s + e.amount, 0);
    const severity: InsightSeverity = (Math.abs(totalShort) > 200 || totalPaidOut > 500) ? 'critical' : 'warning';

    const supportingData = {
      incident_count: entries.length,
      total_shortage: Math.round(totalShort * 100) / 100,
      total_paid_out: Math.round(totalPaidOut * 100) / 100,
      worst_3: entries.sort((a, b2) => Math.abs(b2.amount) - Math.abs(a.amount)).slice(0, 3).map(e => ({
        date: e.businessDate, type: e.type, amount: e.amount, reason: e.reasonName,
      })),
    };

    const recommendation = await llmRecommend(
      `CASH-CONTROL FLAG — ${b.name}\n` +
      `Last 7 days: ${entries.length} flagged cash events\n` +
      `Total shortages: $${supportingData.total_shortage}\n` +
      `Total paid-outs: $${supportingData.total_paid_out}\n` +
      `Worst 3: ${supportingData.worst_3.map(w => `${w.date} ${w.type} $${w.amount} (${w.reason ?? '-'})`).join('; ')}\n` +
      `\nRecommend an audit action.`,
    ).catch(() => `Audit ${b.name} cash control — ${entries.length} flagged events in 7 days.`);

    cards.push({
      kind: 'cash_flag', severity, location: b.name,
      title: `${b.name}: ${entries.length} cash flag${entries.length === 1 ? '' : 's'} (7d)`,
      recommendation, supportingData,
      generatedAt: new Date().toISOString(),
    });
  }
  return cards;
}

// ─── Rule 3: REVENUE ANOMALY ─────────────────────────────────────────────────
// Today < 80% of trailing 4-week same-day-of-week avg.

async function ruleRevenueAnomaly(): Promise<InsightCard[]> {
  const today = new Date();
  const isoToday = today.toISOString().slice(0, 10);
  const fourWeeksAgo = new Date(today); fourWeeksAgo.setDate(today.getDate() - 28);
  const isoStart = fourWeeksAgo.toISOString().slice(0, 10);
  const dow = today.getDay();

  const cards: InsightCard[] = [];
  for (const b of eachBakeryLocation()) {
    const rows = await getR365ForLocation(b.name, isoStart, isoToday).catch(() => []);
    const todayRow = rows.find(r => r.date === isoToday);
    if (!todayRow || (todayRow.netSales ?? 0) === 0) continue;
    const sameDoW = rows.filter(r => r.date !== isoToday && new Date(r.date).getDay() === dow && (r.netSales ?? 0) > 0);
    if (sameDoW.length < 2) continue;
    const baseline = sameDoW.reduce((s, r) => s + r.netSales, 0) / sameDoW.length;
    const ratio = todayRow.netSales / baseline;
    if (ratio >= 0.80) continue;

    const gap = baseline - todayRow.netSales;
    const severity: InsightSeverity = ratio < 0.65 ? 'critical' : 'warning';
    const supportingData = {
      today_net:        Math.round(todayRow.netSales * 100) / 100,
      baseline_net:     Math.round(baseline * 100) / 100,
      pct_of_baseline:  Math.round(ratio * 1000) / 10,
      gap:              Math.round(gap * 100) / 100,
      sample_size:      sameDoW.length,
      same_dow_history: sameDoW.slice(0, 4).map(r => ({ date: r.date, net: r.netSales })),
    };

    const recommendation = await llmRecommend(
      `REVENUE ANOMALY — ${b.name}\n` +
      `Today (${isoToday}, ${['Sun','Mon','Tue','Wed','Thu','Fri','Sat'][dow]}): $${supportingData.today_net}\n` +
      `Trailing 4-${['Sun','Mon','Tue','Wed','Thu','Fri','Sat'][dow]} baseline: $${supportingData.baseline_net} (n=${sameDoW.length})\n` +
      `Today is ${supportingData.pct_of_baseline}% of baseline — gap $${supportingData.gap}\n` +
      `\nRecommend a spot-check action.`,
    ).catch(() => `Investigate ${b.name} — today running ${supportingData.pct_of_baseline}% of trailing same-DoW baseline.`);

    cards.push({
      kind: 'revenue_anomaly', severity, location: b.name,
      title: `${b.name} today at ${supportingData.pct_of_baseline}% of baseline`,
      recommendation, supportingData,
      generatedAt: new Date().toISOString(),
    });
  }
  return cards;
}

// ─── Rule 4: OT RISK ─────────────────────────────────────────────────────────
// Any employee with >32h regular hours so far this week (Mon-Sun) and >0 days remaining.

async function ruleOTRisk(): Promise<InsightCard[]> {
  const today = new Date();
  const dow = today.getDay();
  const daysToMon = dow === 0 ? 6 : dow - 1;
  const weekStartD = new Date(today); weekStartD.setDate(today.getDate() - daysToMon);
  const weekStartBD = dateToBusinessDate(weekStartD);
  const todayBD = dateToBusinessDate(today);
  const daysRemaining = 6 - daysToMon;   // Sun is end of week here
  if (daysRemaining <= 0) return [];     // Sunday — no point flagging

  const cards: InsightCard[] = [];
  for (const b of eachBakeryLocation()) {
    const lcol = await laborCol(b.name);
    const ecol = await employeesCol(b.name);
    const shifts = await lcol.aggregate<{ _id: string; hours: number; cost: number; wage: number }>([
      { $match: { businessDate: { $gte: String(weekStartBD), $lte: String(todayBD) }, deleted: { $ne: true } } },
      { $group: { _id: '$employeeGuid', hours: { $sum: { $add: ['$regularHours', '$overtimeHours'] } }, cost: { $sum: '$laborCost' }, wage: { $max: '$hourlyWage' } } },
      { $match: { hours: { $gt: 32 } } },
      { $sort: { hours: -1 } },
      { $limit: 3 },
    ]).toArray();

    for (const s of shifts) {
      const emp = await ecol.findOne({ _id: s._id }).catch(() => null);
      const projected = s.hours + (s.hours / Math.max(1, daysToMon + 1)) * daysRemaining;
      if (projected < 40) continue;
      const otHours = projected - 40;
      const otPremium = otHours * s.wage * 0.5;   // OT premium = 0.5× wage on hours >40
      const severity: InsightSeverity = projected > 45 ? 'critical' : 'warning';

      const supportingData = {
        employee:        emp?.fullName ?? '(unknown)',
        hours_so_far:    Math.round(s.hours * 10) / 10,
        days_remaining:  daysRemaining,
        projected_hours: Math.round(projected * 10) / 10,
        wage:            s.wage,
        ot_premium_at_40: Math.round(otPremium * 100) / 100,
      };

      const recommendation = await llmRecommend(
        `OT RISK — ${b.name}\n` +
        `Employee: ${supportingData.employee}\n` +
        `Hours so far (Mon-${['Sun','Mon','Tue','Wed','Thu','Fri','Sat'][dow]}): ${supportingData.hours_so_far}\n` +
        `Days remaining in week: ${daysRemaining}\n` +
        `Projected weekly hours: ${supportingData.projected_hours}\n` +
        `Wage: $${supportingData.wage}/hr → OT premium if hits 40+: $${supportingData.ot_premium_at_40}\n` +
        `\nRecommend a cap action with specific hour and dollar magnitude.`,
      ).catch(() => `Cap ${supportingData.employee} hours — projected ${supportingData.projected_hours}h would cost $${supportingData.ot_premium_at_40} OT premium.`);

      cards.push({
        kind: 'ot_risk', severity, location: b.name,
        title: `OT risk: ${supportingData.employee} at ${supportingData.hours_so_far}h`,
        recommendation, supportingData,
        generatedAt: new Date().toISOString(),
      });
    }
  }
  return cards;
}

// ─── Rule 5: SPLH OPPORTUNITY ────────────────────────────────────────────────
// Sales-Per-Labor-Hour < $80 over last 7 days at any store.

async function ruleSPLHOpportunity(): Promise<InsightCard[]> {
  const dates  = lastNBusinessDates(7);
  const fromBD = dates[dates.length - 1];
  const toBD   = dates[0];
  const ranking = await getLocationRanking(fromBD, toBD).catch(() => []);
  const revByLoc: Record<string, number> = {};
  for (const r of ranking as any[]) revByLoc[r.location] = Number(r.totalRevenue || 0);

  const cards: InsightCard[] = [];
  for (const b of eachBakeryLocation()) {
    const days = await sumLaborByDay(b.name, String(fromBD), String(toBD));
    const hours = days.reduce((s, d) => s + d.regularHours + d.overtimeHours, 0);
    const revenue = revByLoc[b.name] ?? 0;
    if (hours <= 0 || revenue <= 0) continue;
    const splh = revenue / hours;
    if (splh >= 80) continue;
    const severity: InsightSeverity = splh < 60 ? 'critical' : 'warning';

    const supportingData = {
      revenue:     Math.round(revenue * 100) / 100,
      labor_hours: Math.round(hours * 10) / 10,
      splh:        Math.round(splh * 100) / 100,
      target:      80,
      hours_to_cut_for_target: Math.max(0, Math.round((hours - revenue / 80) * 10) / 10),
    };

    const recommendation = await llmRecommend(
      `SPLH OPPORTUNITY — ${b.name}\n` +
      `Last 7 days: $${supportingData.revenue} revenue / ${supportingData.labor_hours} hrs = $${supportingData.splh}/hr\n` +
      `Target: $80/hr (cafe norm $80-150)\n` +
      `Hours to cut at current revenue to hit $80/hr: ${supportingData.hours_to_cut_for_target}\n` +
      `\nRecommend a schedule action — identify a daypart or shift to trim.`,
    ).catch(() => `Trim ${supportingData.hours_to_cut_for_target}h from the ${b.name} schedule to bring SPLH from $${supportingData.splh} to $80/hr.`);

    cards.push({
      kind: 'splh_opportunity', severity, location: b.name,
      title: `${b.name} SPLH = $${supportingData.splh} (target $80)`,
      recommendation, supportingData,
      generatedAt: new Date().toISOString(),
    });
  }
  return cards;
}

// ─── Compose: run all rules, sort, cap ───────────────────────────────────────

export async function getPrescriptiveInsights(opts: { perKindLimit?: number } = {}): Promise<{ cards: InsightCard[]; generatedAt: string }> {
  const perKindLimit = opts.perKindLimit ?? 3;

  const [labor, cash, revenue, otRisk, splh] = await Promise.all([
    ruleLaborAlert().catch(e => { console.warn('[insights] labor failed:', e.message); return []; }),
    ruleCashFlags().catch(e => { console.warn('[insights] cash failed:', e.message); return []; }),
    ruleRevenueAnomaly().catch(e => { console.warn('[insights] revenue failed:', e.message); return []; }),
    ruleOTRisk().catch(e => { console.warn('[insights] ot failed:', e.message); return []; }),
    ruleSPLHOpportunity().catch(e => { console.warn('[insights] splh failed:', e.message); return []; }),
  ]);

  const groups: Record<InsightKind, InsightCard[]> = {
    labor_alert:       labor,
    cash_flag:         cash,
    revenue_anomaly:   revenue,
    ot_risk:           otRisk,
    splh_opportunity:  splh,
  };
  const cards: InsightCard[] = [];
  for (const k of Object.keys(groups) as InsightKind[]) {
    groups[k].sort((a, b) => SEV_RANK[a.severity] - SEV_RANK[b.severity]);
    cards.push(...groups[k].slice(0, perKindLimit));
  }
  // Final sort: critical first, then by kind grouping preserved within severity
  cards.sort((a, b) => SEV_RANK[a.severity] - SEV_RANK[b.severity]);
  return { cards, generatedAt: new Date().toISOString() };
}
