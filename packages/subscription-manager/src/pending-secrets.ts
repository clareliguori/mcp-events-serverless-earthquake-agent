/**
 * Pending webhook secrets: how the Webhook Receiver can answer the SEP-3415
 * endpoint verification handshake for a subscription it has not been told
 * about yet.
 *
 * Before an MCP server creates a webhook subscription it POSTs a signed
 * `verification` envelope to the callback URL and creates the subscription
 * only if the endpoint echoes the challenge. That happens while
 * `events/subscribe` is still in flight, so the Data API has no subscription
 * record (and no secret) under the `X-MCP-Subscription-Id` the envelope
 * carries. SEP-3415's answer is that the receiver checks the signature
 * "against the secrets that have been registered with it and are not yet
 * associated with an id".
 *
 * So before every `events/subscribe`, the Subscription Manager registers the
 * secret it is about to send as pending for the customer (through the Data
 * API, which encrypts it at rest), and withdraws it once the call returns. The
 * callback URL carries the customer id (`/webhook/{customerId}`), which is how
 * the receiver finds the customer's pending secrets. Pending secrets also
 * expire on their own (DynamoDB TTL), so a withdrawal that fails leaves
 * nothing behind for long.
 */

import { createSigV4Fetch } from "@aws/run-mcp-servers-with-aws-lambda";

/** Registers and withdraws pending secrets; injectable for tests. */
export interface PendingSecrets {
  /** Register `secret` as pending for `customerId`; resolves the pending id. */
  register(customerId: string, secret: string): Promise<string>;
  /** Withdraw a pending secret. */
  withdraw(customerId: string, pendingId: string): Promise<void>;
}

type Fetch = ReturnType<typeof createSigV4Fetch>;
let signedFetch: Fetch | undefined;

function getSignedFetch(): Fetch {
  signedFetch ??= createSigV4Fetch({
    service: "execute-api",
    region: process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION ?? "us-east-1",
  });
  return signedFetch;
}

function pendingSecretsUrl(customerId: string): string {
  const base = process.env.DATA_API_URL;
  if (!base) throw new Error("DATA_API_URL is not set");
  return `${base.replace(/\/+$/, "")}/backend/customers/${encodeURIComponent(
    customerId,
  )}/pending-secrets`;
}

/** Default implementation: SigV4-signed Data API calls. */
const dataApiPendingSecrets: PendingSecrets = {
  async register(customerId, secret) {
    const response = await getSignedFetch()(pendingSecretsUrl(customerId), {
      method: "POST",
      headers: { "content-type": "application/json", accept: "application/json" },
      body: JSON.stringify({ secret }),
    });
    const text = await response.text();
    if (response.status < 200 || response.status >= 300) {
      throw new Error(
        `Data API POST pending-secrets for ${customerId} returned ${response.status}`,
      );
    }
    const { pendingId } = JSON.parse(text) as { pendingId?: unknown };
    if (typeof pendingId !== "string") {
      throw new Error("Data API POST pending-secrets returned no pendingId");
    }
    return pendingId;
  },
  async withdraw(customerId, pendingId) {
    const response = await getSignedFetch()(
      `${pendingSecretsUrl(customerId)}/${encodeURIComponent(pendingId)}`,
      { method: "DELETE", headers: { accept: "application/json" } },
    );
    await response.text();
    if (response.status !== 404 && (response.status < 200 || response.status >= 300)) {
      throw new Error(
        `Data API DELETE pending-secret for ${customerId} returned ${response.status}`,
      );
    }
  },
};

let pendingSecrets: PendingSecrets = dataApiPendingSecrets;

/** Override the {@link PendingSecrets} seam. Test seam only; `undefined` resets it. */
export function setPendingSecretsForTesting(override: PendingSecrets | undefined): void {
  pendingSecrets = override ?? dataApiPendingSecrets;
}

/**
 * Run `subscribe` with `secret` registered as pending for `customerId`, so the
 * receiver can answer the server's verification handshake, and withdraw it
 * afterwards. A failed withdrawal is logged at INFO and otherwise ignored: the
 * pending secret expires on its own.
 */
export async function withPendingSecret<T>(
  customerId: string,
  secret: string,
  subscribe: () => Promise<T>,
): Promise<T> {
  const pendingId = await pendingSecrets.register(customerId, secret);
  try {
    return await subscribe();
  } finally {
    await pendingSecrets.withdraw(customerId, pendingId).catch((error: unknown) => {
      console.info("Could not withdraw pending secret; it will expire", {
        customerId,
        error: error instanceof Error ? error.message : String(error),
      });
    });
  }
}

/**
 * The webhook callback URL for one customer's subscriptions. `WEBHOOK_URL` is
 * the Webhook Receiver origin; the customer id in the path is how the receiver
 * finds the customer's pending secrets during the verification handshake.
 */
export function webhookCallbackUrl(customerId: string): string {
  const base = process.env.WEBHOOK_URL;
  if (!base) throw new Error("WEBHOOK_URL is not set");
  return `${base.replace(/\/+$/, "")}/webhook/${encodeURIComponent(customerId)}`;
}
