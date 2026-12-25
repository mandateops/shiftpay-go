/** A thin client for ShiftPay's public API, used the way any integrator would use it. */

export type Credentials = Readonly<{ client: string; operator: string; viewer: string }>;

export type Session = Readonly<{ app: string; credentials: Credentials; signal: AbortSignal }>;

export type PayRunInput = Readonly<{
  batch: string;
  worker: string;
  accountNumber: string;
  bankCode: string;
  earningReference: string;
  amountMinor: string;
}>;

type Role = keyof Credentials;

type Reply = Readonly<{ status: number; body: Readonly<Record<string, unknown>> }>;

let keys = 0;

async function call(s: Session, role: Role, method: string, path: string, body?: unknown): Promise<Reply> {
  const headers: Record<string, string> = {
    authorization: `Bearer ${s.credentials[role]}`,
    "content-type": "application/json",
  };
  if (method === "POST") headers["idempotency-key"] = `audit-${Date.now()}-${(keys += 1)}`;
  const response = await fetch(new URL(path, s.app), {
    method,
    headers,
    body: body === undefined ? null : JSON.stringify(body),
    signal: s.signal,
  });
  const parsed: unknown = await response.json().catch(() => ({}));
  return {
    status: response.status,
    body: typeof parsed === "object" && parsed !== null ? (parsed as Record<string, unknown>) : {},
  };
}

async function ok(s: Session, role: Role, method: string, path: string, body?: unknown): Promise<Readonly<Record<string, unknown>>> {
  const r = await call(s, role, method, path, body);
  if (r.status < 200 || r.status >= 300) throw new Error(`${method} ${path}: HTTP ${r.status} ${JSON.stringify(r.body)}`);
  return r.body;
}

function field(o: Readonly<Record<string, unknown>>, name: string): string {
  const v = o[name];
  if (typeof v !== "string") throw new TypeError(`${name}: expected a string`);
  return v;
}

/** Registers and verifies a recipient (client enters it, operator checks it) and funds the tenant. */
export async function prepare(s: Session, input: PayRunInput): Promise<string> {
  const r = await ok(s, "client", "POST", "/v1/recipients", {
    externalWorkerId: input.worker,
    displayName: "Audit worker",
    country: "ZA",
    currency: "ZAR",
    accountNumber: input.accountNumber,
    bankCode: input.bankCode,
  });
  const recipientId = field(r, "recipientId");
  await ok(s, "operator", "POST", `/v1/recipients/${recipientId}/verify`);
  await ok(s, "operator", "POST", "/v1/funding/deposits", {
    currency: "ZAR",
    amountMinor: input.amountMinor,
    reference: `fund-${input.batch}`,
  });
  return recipientId;
}

/** Creates, validates, submits and approves a one-item run; returns its ID. */
export async function approvedRun(s: Session, input: PayRunInput, recipientId: string, amountMinor = input.amountMinor): Promise<string> {
  const created = await call(s, "client", "POST", "/v1/pay-runs", {
    externalBatchId: input.batch,
    currency: "ZAR",
    items: [{ externalWorkerId: input.worker, recipientId, amountMinor, earningReference: input.earningReference }],
  });
  if (created.status !== 201) throw new RunRefused(created.status);
  const id = field(created.body, "payRunId");
  await ok(s, "client", "POST", `/v1/pay-runs/${id}/validate`);
  const submitted = await ok(s, "client", "POST", `/v1/pay-runs/${id}/submit`);
  await ok(s, "operator", "POST", `/v1/pay-runs/${id}/approve`, {
    manifestHash: field(submitted, "manifestHash"),
    approvalReason: "audit run",
  });
  return id;
}

/** A pay run ShiftPay refused to create, with its HTTP status. */
export class RunRefused extends Error {
  constructor(readonly status: number) {
    super(`pay run refused with HTTP ${status}`);
  }
}

/** Dispatches the run and returns the provider reference ShiftPay assigned to its one payout. */
export async function dispatch(s: Session, runId: string): Promise<string> {
  await ok(s, "operator", "POST", `/v1/pay-runs/${runId}/dispatch`);
  const page = await ok(s, "operator", "GET", `/v1/pay-runs/${runId}/items`);
  const items = page["items"];
  const first: unknown = Array.isArray(items) ? items[0] : undefined;
  if (typeof first !== "object" || first === null) throw new TypeError("items: expected one item");
  return field(first as Record<string, unknown>, "providerReference");
}

/** Polls the payout's own history until its state is one of `states`. */
export async function waitForState(s: Session, reference: string, states: readonly string[], timeoutMs = 30_000): Promise<string> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const r = await call(s, "viewer", "GET", `/v1/payouts/${encodeURIComponent(reference)}/history`);
    const state = r.body["state"];
    if (typeof state === "string" && states.includes(state)) return state;
    if (Date.now() > deadline) throw new Error(`payout stayed ${String(state)}; wanted ${states.join("|")}`);
    await Bun.sleep(100);
  }
}
