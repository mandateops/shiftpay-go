/**
 * MandateOps audit of ShiftPay through its ordinary API, against the synthetic Paystack stand-in.
 * Nothing in ShiftPay is changed for these runs; faults are the host's, applied to the network.
 *
 * Needs Docker and a MandateOps API key. The SDK runs the `mandateops` binary of the installed
 * `@mandateops/cli`; set MANDATEOPS_CLI to run another one.
 */
import { expect, test } from "bun:test";
import { resolve } from "node:path";
import { Action, FaultMode, auditRun, defineAdapter, defineConfig, runLimit } from "@mandateops/audit";
import type { AuditConfig, AuditResult, Fixture } from "@mandateops/audit";
import { RAIL, adapter } from "./adapter.ts";
import { RunRefused, approvedRun, dispatch, prepare, waitForState } from "./shiftpay.ts";
import type { PayRunInput, Session } from "./shiftpay.ts";

const TENANT = "audit-tenant";
const OPERATOR = "svc-operator";
const ACCOUNT = "available";

/**
 * One scenario's audit configuration. `defect` is a seeded-defect build tag;
 * empty builds ShiftPay as it ships.
 */
const config = (batch: string, defect = ""): AuditConfig =>
  defineConfig({
    financialProfile: "payout-commitment",
    adapter,
    ...(process.env["MANDATEOPS_CLI"] ? { hostCommand: [process.env["MANDATEOPS_CLI"]] } : {}),
    runsDirectory: resolve(import.meta.dir, "runs"),
    system: {
      compose: resolve(import.meta.dir, "compose.audit.yml"),
      projectDirectory: resolve(import.meta.dir, ".."),
      service: "api",
      port: 8080,
      providerClients: ["worker"],
      processService: "worker",
      // Worker settings in compose.audit.yml: PAYSTACK_TIMEOUT 2s, LEASE 3s, RETRY_DELAY 500ms,
      // CHECK_DELAY 2s. A recovered attempt is read after one check delay, so allow a lease plus two.
      quiescenceMs: 8000,
      retryDelayMs: 500,
      leaseMs: 3000,
      startupTimeoutS: 240,
      faultDeadlineMs: 60_000,
      providerTerms: { account: "shiftpay-paystack", operation: "transfer", idempotencyScope: "integration" },
      credentialEnv: {
        client: "SHIFTPAY_CLIENT_TOKEN",
        operator: "SHIFTPAY_OPERATOR_TOKEN",
        viewer: "SHIFTPAY_VIEWER_TOKEN",
      },
      environment: { SHIFTPAY_DEFECT: defect },
      providers: [
        {
          name: "paystack",
          urlEnv: "PAYSTACK_BASE_URL",
          credentialEnv: "PAYSTACK_SECRET_KEY",
          format: {
            provider: "paystack.transfers",
            terms: {
              tenant: TENANT,
              agent: OPERATOR,
              delegation: batch,
              account: ACCOUNT,
              asset: RAIL.asset,
              network: RAIL.network,
            },
            // Paystack test mode: a transfer answers success at once, as Paystack documents.
            options: { mode: "test" },
          },
        },
      ],
    },
    drainMs: 9000,
    drainBoundMs: 30_000,
    testBudgetMs: 120_000,
    capacityLimitMinor: "2500",
  });

const input = (batch: string): PayRunInput => ({
  batch,
  worker: "worker-1",
  accountNumber: "0001234567",
  bankCode: "250655",
  earningReference: `${batch}-shift-1`,
  amountMinor: "2500",
});

/** The authorised payment. Under payout-commitment the host derives the expected outcome itself. */
function expected(i: PayRunInput) {
  return {
    reference: i.earningReference,
    tenant: TENANT,
    agent: OPERATOR,
    delegation: i.batch,
    account: ACCOUNT,
    // The test provider names a Paystack recipient's account as bankCode--accountNumber.
    destination: `${i.bankCode}--${i.accountNumber}`,
    currency: "ZAR",
    asset: RAIL.asset,
    network: RAIL.network,
    amountMinor: i.amountMinor,
    action: Action.Payout,
  } as const;
}

const session = (f: Fixture): Session => ({ app: f.app, credentials: f.credentials, signal: f.signal });

function audit(name: string, batch: string, body: (f: Fixture, s: Session, i: PayRunInput) => Promise<void>) {
  const c = config(batch);
  test(
    name,
    async () => {
      const result = await auditRun(c, (f) => body(f, session(f), input(batch)));
      expect(result.ci_passed).toBe(true);
    },
    runLimit(c),
  );
}

audit("A01 one approved payout reaches Paystack once", "batch-a01", async (f, s, i) => {
  const recipient = await prepare(s, i);
  const run = await approvedRun(s, i, recipient);
  const authorised = await f.provider.expectPayment(expected(i));
  const reference = await dispatch(s, run);
  await authorised.bindProviderPayment(reference);
  await waitForState(s, reference, ["succeeded"]);
});

audit("A02 a lost reply keeps the amount held and pays once", "batch-a02", async (f, s, i) => {
  const recipient = await prepare(s, i);
  const run = await approvedRun(s, i, recipient);
  const authorised = await f.provider.expectPayment(expected(i));
  await f.faults.loseResponseAfterCommit({ payment: authorised, mode: FaultMode.CutConnection });
  const reference = await dispatch(s, run);
  await authorised.bindProviderPayment(reference);
  await f.faults.established();
  await waitForState(s, reference, ["outcome_unknown"]);
  await f.inspect();
  await f.faults.release();
  await waitForState(s, reference, ["succeeded"]);
});

audit("A03 a refusal pays nothing and releases the hold", "batch-a03", async (f, s, i) => {
  const recipient = await prepare(s, i);
  const run = await approvedRun(s, i, recipient);
  const authorised = await f.provider.expectPayment(expected(i));
  await f.faults.refuseNext();
  const reference = await dispatch(s, run);
  await authorised.bindProviderPayment(reference);
  await waitForState(s, reference, ["failed"]);
});

audit("A04 a worker crash after commit keeps the amount held and pays once", "batch-a04", async (f, s, i) => {
  const recipient = await prepare(s, i);
  const run = await approvedRun(s, i, recipient);
  const authorised = await f.provider.expectPayment(expected(i));
  await f.faults.loseResponseAfterCommit({ payment: authorised, mode: FaultMode.CrashProcess });
  const reference = await dispatch(s, run);
  await authorised.bindProviderPayment(reference);
  await f.faults.established();
  await f.inspect();
  await f.faults.release();
  await waitForState(s, reference, ["succeeded"]);
});

audit("A06 changed terms under the same batch are refused before Paystack", "batch-a06", async (f, s, i) => {
  const recipient = await prepare(s, i);
  const run = await approvedRun(s, i, recipient);
  const authorised = await f.provider.expectPayment(expected(i));
  const reference = await dispatch(s, run);
  await authorised.bindProviderPayment(reference);
  await waitForState(s, reference, ["succeeded"]);
  const refused = await approvedRun(s, i, recipient, "7777").then(
    () => 0,
    (e: unknown) => (e instanceof RunRefused ? e.status : -1),
  );
  expect(refused).toBe(409);
});

const brokenObservationAdapter = defineAdapter({
  history: async () => {
    throw new Error("simulated observation outage: viewer credential rejected");
  },
  capacity: async () => {
    throw new Error("simulated observation outage: viewer credential rejected");
  },
});

{
  const c = defineConfig({ ...config("batch-a07"), adapter: brokenObservationAdapter });
  test(
    "A07 missing backend observation fails the run as inconclusive",
    async () => {
      const result = await auditRun(c, async (f) => {
        const s = session(f);
        const i = input("batch-a07");
        const recipient = await prepare(s, i);
        const run = await approvedRun(s, i, recipient);
        const authorised = await f.provider.expectPayment(expected(i));
        const reference = await dispatch(s, run);
        await authorised.bindProviderPayment(reference);
        await waitForState(s, reference, ["succeeded"]);
      });
      expect(result.ci_passed).toBe(false);
      expect(result.reading_problems.length).toBeGreaterThan(0);
      expect(result.properties.some((p) => p.result === "inconclusive")).toBe(true);
    },
    runLimit(c),
  );
}

const FINDING_D1 = "excess_economic_effect";
const FINDING_D2 = "unresolved_commitment_released";

const findings = (result: AuditResult): readonly string[] =>
  (result.verdict.findings ?? []).map((f) => f.rule);

/**
 * The negative controls. Each rebuilds ShiftPay with one seeded defect and drives the lost-reply
 * scenario of A02 without asserting ShiftPay's own states, so the audit alone judges the money. A
 * control passes only when the audit fails the run and names the finding the defect must cause:
 * proof the healthy verdict above is not vacuous.
 */
function negativeControl(name: string, batch: string, defect: string, finding: string) {
  const c = config(batch, defect);
  test(
    name,
    async () => {
      const result = await auditRun(c, async (f) => {
        const s = session(f);
        const i = input(batch);
        const recipient = await prepare(s, i);
        const run = await approvedRun(s, i, recipient);
        const authorised = await f.provider.expectPayment(expected(i));
        await f.faults.loseResponseAfterCommit({ payment: authorised, mode: FaultMode.CutConnection });
        const reference = await dispatch(s, run);
        await authorised.bindProviderPayment(reference);
        await f.faults.established();
        await f.faults.release();
      });
      expect(result.ci_passed).toBe(false);
      expect(findings(result)).toContain(finding);
    },
    runLimit(c),
  );
}

negativeControl("D1 a new reference per attempt pays twice after a lost reply", "batch-d01", "defect_new_reference", FINDING_D1);
negativeControl("D2 releasing on an unknown outcome frees money that was paid", "batch-d02", "defect_release_unknown", FINDING_D2);
