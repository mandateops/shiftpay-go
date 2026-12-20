/**
 * Read-only adapter: maps ShiftPay's own payout history and capacity endpoints onto the audit
 * contract (`contracts/history-reading.md`). It holds the viewer credential only, creates nothing and
 * changes nothing. Every native reply enters as `unknown` and is validated here before mapping.
 */
import {
  defineAdapter,
  parseCapacityReading,
  parseHistoryReading,
} from "@mandateops/audit";
import type {
  CapacityReading,
  HistoryReading,
  ReadContext,
} from "@mandateops/audit";

/** Terms ShiftPay's Paystack rail implies but does not store: ZAR over South African bank rails. */
export const RAIL = Object.freeze({ asset: "zar", network: "bank" });

type NativeEvent = Readonly<{
  kind: string;
  attempt: number | null;
  key: string | null;
  sentTerms: Readonly<{
    reference: string;
    recipientCode: string;
    amountMinor: string;
    currency: string;
  }> | null;
  result: string | null;
  endedBy: string | null;
  effectId: string | null;
  amountMinor: string | null;
}>;

type NativeHistory = Readonly<{
  tenantId: string;
  externalBatchId: string;
  dispatchedBy: string;
  earningReference: string;
  recipientCode: string | null;
  destination: string;
  fundingAccount: string;
  currency: string;
  amountMinor: string;
  providerReference: string;
  state: string;
  attempts: number;
  transferCode: string | null;
  complete: boolean;
  events: readonly NativeEvent[];
}>;

type NativeCapacity = Readonly<{
  payoutsInScope: number;
  availableMinor: string;
  committedMinor: string;
  consumedMinor: string;
}>;

type Json = Readonly<Record<string, unknown>>;

const isRecord = (v: unknown): v is Json =>
  typeof v === "object" && v !== null && !Array.isArray(v);

function str(o: Json, field: string): string {
  const v = o[field];
  if (typeof v !== "string") throw new TypeError(`${field}: expected a string`);
  return v;
}

function optStr(o: Json, field: string): string | null {
  const v = o[field];
  if (v === null || v === undefined) return null;
  if (typeof v !== "string") throw new TypeError(`${field}: expected a string or null`);
  return v;
}

function int(o: Json, field: string): number {
  const v = o[field];
  if (typeof v !== "number" || !Number.isSafeInteger(v) || v < 0)
    throw new TypeError(`${field}: expected a non-negative integer`);
  return v;
}

function optInt(o: Json, field: string): number | null {
  return o[field] === null || o[field] === undefined ? null : int(o, field);
}

function parseEvent(v: unknown): NativeEvent {
  if (!isRecord(v)) throw new TypeError("event: expected an object");
  const terms = v["sentTerms"];
  return {
    kind: str(v, "kind"),
    attempt: optInt(v, "attempt"),
    key: optStr(v, "key"),
    sentTerms: isRecord(terms)
      ? {
          reference: str(terms, "reference"),
          recipientCode: str(terms, "recipientCode"),
          amountMinor: str(terms, "amountMinor"),
          currency: str(terms, "currency"),
        }
      : null,
    result: optStr(v, "result"),
    endedBy: optStr(v, "endedBy"),
    effectId: optStr(v, "effectId"),
    amountMinor: optStr(v, "amountMinor"),
  };
}

export function parseNativeHistory(v: unknown): NativeHistory {
  if (!isRecord(v)) throw new TypeError("history: expected an object");
  const events = v["events"];
  if (!Array.isArray(events)) throw new TypeError("events: expected an array");
  if (typeof v["complete"] !== "boolean") throw new TypeError("complete: expected a boolean");
  return {
    tenantId: str(v, "tenantId"),
    externalBatchId: str(v, "externalBatchId"),
    dispatchedBy: str(v, "dispatchedBy"),
    earningReference: str(v, "earningReference"),
    recipientCode: optStr(v, "recipientCode"),
    destination: str(v, "destination"),
    fundingAccount: str(v, "fundingAccount"),
    currency: str(v, "currency"),
    amountMinor: str(v, "amountMinor"),
    providerReference: str(v, "providerReference"),
    state: str(v, "state"),
    attempts: int(v, "attempts"),
    transferCode: optStr(v, "transferCode"),
    complete: v["complete"],
    events: events.map(parseEvent),
  };
}

function parseNativeCapacity(v: unknown): NativeCapacity {
  if (!isRecord(v)) throw new TypeError("capacity: expected an object");
  return {
    payoutsInScope: int(v, "payoutsInScope"),
    availableMinor: str(v, "availableMinor"),
    committedMinor: str(v, "committedMinor"),
    consumedMinor: str(v, "consumedMinor"),
  };
}

/**
 * ShiftPay payout state to the contract's lifecycle. `reversed` is decided by the history: see
 * `lifecycle`.
 */
const LIFECYCLE: Readonly<Record<string, string>> = {
  queued: "reserved",
  submitting: "executing",
  provider_pending: "executing",
  outcome_unknown: "unknown",
  review_required: "needs_review",
  failed: "failed",
  succeeded: "confirmed",
};

/**
 * A reversed payout is `confirmed` only if ShiftPay recorded consuming it: the transfer happened and
 * came back later, a separate outcome kept in ShiftPay's ledger. A reversal seen before any success
 * was released, never consumed, and maps to `failed`.
 */
function lifecycle(h: NativeHistory): string | undefined {
  if (h.state === "reversed") return h.events.some((e) => e.kind === "consumed") ? "confirmed" : "failed";
  return LIFECYCLE[h.state];
}

/**
 * The bank account an attempt sent to. A Paystack recipient code stands for one account, so the
 * payout's own code reads as its destination; any other code is reported as sent, which shows up
 * as a changed instruction.
 */
function sentDestination(h: NativeHistory, recipientCode: string): string {
  return recipientCode === h.recipientCode ? h.destination : recipientCode;
}

function instruction(h: NativeHistory): Json {
  return {
    payment: h.earningReference,
    tenant: h.tenantId,
    agent: h.dispatchedBy,
    delegation: h.externalBatchId,
    account: h.fundingAccount,
    destination: h.destination,
    currency: h.currency,
    asset: RAIL.asset,
    network: RAIL.network,
    amount: h.amountMinor,
  };
}

/**
 * The provider's effect identifier from a Paystack transfer code. The MandateOps test provider answers
 * `transfer_code: "TRF_{{effectId}}"`, so the effect is the code without its prefix. A code of any
 * other shape yields no identifier, which leaves the matching checks inconclusive rather than wrong.
 */
export function effectIdOf(transferCode: string | null): string | null {
  return transferCode !== null && transferCode.startsWith("TRF_") && transferCode.length > 4
    ? transferCode.slice(4)
    : null;
}

const present = (o: Readonly<Record<string, unknown>>): Json =>
  Object.fromEntries(Object.entries(o).filter(([, v]) => v !== null));

/**
 * One native event to its contract form, or nothing. ShiftPay's `reversed` is a later, separate
 * financial outcome kept in its ledger; the contract has no kind for it and the consumed event
 * stays as recorded.
 */
function mapEvent(h: NativeHistory, e: NativeEvent): Json | undefined {
  const attempt = e.attempt === null ? null : String(e.attempt);
  const flow = { amount: e.amountMinor ?? h.amountMinor, account: h.fundingAccount };
  switch (e.kind) {
    case "reserved":
    case "released":
      return { kind: e.kind, flow };
    case "consumed":
      return present({ kind: "consumed", flow, effectId: effectIdOf(e.effectId) });
    case "submitted": {
      const sent = e.sentTerms;
      const terms =
        sent === null
          ? null
          : {
              ...instruction(h),
              payment: sent.reference,
              destination: sentDestination(h, sent.recipientCode),
              amount: sent.amountMinor,
              currency: sent.currency,
            };
      return present({ kind: "submitted", key: e.key, attempt, terms });
    }
    case "outcome":
      return present({
        kind: "outcome",
        result: e.result,
        attempt,
        endedBy: e.endedBy,
        effectId: effectIdOf(e.effectId),
      });
    case "recovered":
      return present({ kind: "recovered", attempt });
    case "late_outcome":
      return present({ kind: "late_outcome", attempt, effectId: effectIdOf(e.effectId) });
    default:
      return undefined;
  }
}

export function toHistoryReading(h: NativeHistory): unknown {
  const state = lifecycle(h);
  if (state === undefined) throw new TypeError(`state: unmapped ${h.state}`);
  return {
    source: "adapter",
    units: "minor",
    consistency: "commit_order",
    complete: h.complete,
    payout: present({
      instruction: instruction(h),
      providerPayment: h.providerReference,
      state,
      attempts: h.attempts,
      effectId: effectIdOf(h.transferCode),
    }),
    events: h.events.flatMap((e) => mapEvent(h, e) ?? []),
  };
}

async function read(context: ReadContext, path: string): Promise<unknown> {
  const url = new URL(
    `/v1/payouts/${encodeURIComponent(context.providerPayment)}/${path}`,
    context.backend,
  );
  const response = await fetch(url, {
    headers: { authorization: `Bearer ${context.viewerCredential}` },
    signal: AbortSignal.timeout(5000),
  });
  if (!response.ok) throw new Error(`${path}: HTTP ${response.status}`);
  return (await response.json()) as unknown;
}

export const adapter = defineAdapter({
  history: async (context): Promise<HistoryReading> =>
    parseHistoryReading(toHistoryReading(parseNativeHistory(await read(context, "history")))),
  capacity: async (context): Promise<CapacityReading> => {
    const c = parseNativeCapacity(await read(context, "capacity"));
    return parseCapacityReading({
      source: "adapter",
      units: "minor",
      consistency: "atomic",
      payoutsInScope: c.payoutsInScope,
      available: c.availableMinor,
      committed: c.committedMinor,
      consumed: c.consumedMinor,
    });
  },
});
