/**
 * Webhook Receiver Lambda handler (task 5.4).
 *
 * This API Gateway proxy Lambda is the webhook callback endpoint both MCP
 * servers deliver to: the receiving side of the MCP Events extension's webhook
 * delivery mode (SEP-3415). Deliveries arrive at `POST /webhook/{customerId}`,
 * the per-customer callback URL the Subscription Manager subscribes with
 * (`POST /webhook`, without a customer, is still accepted for events).
 *
 * Every POST carries the Standard Webhooks headers and `X-MCP-Subscription-Id`.
 * A body with a top-level `type` is a control envelope; any other body is an
 * event occurrence.
 *
 * **Events, `gap` and `terminated` envelopes.** The receiver:
 *
 * 1. Resolves the subscription's signing secret and owning customer from the
 *    Data API (`GET /subscriptions/{subscriptionId}`, IAM SigV4). The Data API
 *    returns the plaintext `whsec_` (it decrypts at its storage boundary), so
 *    the receiver performs no KMS operations (Requirements 17.9, 3.1).
 * 2. Verifies the HMAC-SHA256 signature over the raw body and rejects stale
 *    timestamps (Requirements 3.1, 3.2, 3.3), and checks that the subscription
 *    belongs to the customer in the callback path.
 * 3. Enqueues the raw body to the FIFO event queue with the `subscriptionId`
 *    as a message attribute, then returns 200 (Requirements 3.4, 3.5, 19.2).
 *    `gap` and `terminated` envelopes are forwarded the same way, as SEP-3415
 *    requires; the agent recognizes and logs them.
 *
 * `MessageGroupId` is the `customerId`, so SQS serializes every event for one
 * customer while different customers proceed concurrently, which is what the
 * agent's per-customer session lock needs. `MessageDeduplicationId` is the
 * `webhook-id` header: SEP-3415 makes it unique per message (one event on one
 * subscription) and stable across the server's retries of that message, so a
 * retried delivery is enqueued once. (The `eventId` would be wrong here: it is
 * shared by every subscription the event matches.)
 *
 * **`verification` envelopes.** Before an MCP server creates a subscription it
 * POSTs a signed challenge and creates the subscription only if it is echoed
 * back (`{"challenge": ...}` in a 2xx body). This arrives while the
 * Subscription Manager's `events/subscribe` is in flight, so the Data API
 * usually has no record for the id yet. The receiver echoes the challenge only
 * if the signature verifies with the id's stored secret (a subscription
 * re-created after it lapsed) or with one of the customer's pending secrets,
 * which the Subscription Manager registers before subscribing (SEP-3415
 * "Endpoint verification"). Verification envelopes are never enqueued.
 *
 * HTTP status mapping:
 *
 * - missing `X-MCP-Subscription-Id`, missing/garbled Standard Webhooks
 *   headers, or a callback path that is not `/webhook[/{customerId}]` -> 400
 * - stale timestamp, bad signature, subscription with no usable secret, or a
 *   subscription that belongs to another customer than the path names -> 401
 * - unknown subscription id on an event or control envelope -> 503, so the
 *   server retries: the subscribe response may not have reached the Data API
 *   yet (SEP-3415 "Subscribe and delivery race")
 * - verification envelope no secret verifies -> 401 (the subscribe fails)
 * - verified -> 200
 * - unexpected internal failure (Data API or SQS unavailable) -> 500, so the
 *   server retries rather than losing the event
 */

import { Sha256 } from "@aws-crypto/sha256-js";
import { SQSClient, SendMessageCommand } from "@aws-sdk/client-sqs";
import { defaultProvider } from "@aws-sdk/credential-provider-node";
import { SignatureV4 } from "@smithy/signature-v4";
import type { HttpRequest } from "@smithy/types";
import type { APIGatewayProxyEvent, APIGatewayProxyResult } from "aws-lambda";

import { customerIdSchema, webhookControlBodySchema } from "@mcp-events/shared";

import { getSubscriptionId, verifyWebhook } from "./signature.js";

/** Message attribute name carrying the subscription id on the SQS message. */
export const SUBSCRIPTION_ID_ATTRIBUTE = "subscriptionId";

/**
 * Maximum length SQS allows for `MessageDeduplicationId` (and `MessageGroupId`).
 * An id longer than this would make `SendMessage` fail, so an oversized
 * `webhook-id` is ignored in favour of the queue's content-based deduplication.
 */
const MAX_DEDUPLICATION_ID_LENGTH = 128;

/**
 * The outcome of a Data API subscription lookup: the downstream HTTP status and
 * raw response body. A 200 body is expected to be the Data API's
 * `SubscriptionResponse` JSON, which carries the decrypted plaintext `secret`.
 */
export interface SubscriptionLookupResult {
  /** Downstream HTTP status code from the Data API. */
  statusCode: number;
  /** Raw response body text (may be empty). */
  body: string;
}

/**
 * Resolves a subscription's secret from the Data API. The production
 * implementation SigV4-signs `GET /subscriptions/{id}` and delivers it with
 * `fetch`; tests override it via {@link setSubscriptionLookupForTesting} so they
 * never sign or hit the network.
 */
export type SubscriptionLookup = (
  subscriptionId: string,
) => Promise<SubscriptionLookupResult>;

/**
 * Lists a customer's pending secrets (registered by the Subscription Manager
 * around each `events/subscribe`) from the Data API. Tests override it via
 * {@link setPendingSecretsLookupForTesting}.
 */
export type PendingSecretsLookup = (customerId: string) => Promise<string[]>;

/**
 * SigV4-sign a `GET` for the `execute-api` service and deliver it with the
 * global `fetch` (Node 20+). Credentials come from the Lambda execution role
 * via the default provider chain.
 */
async function signedGet(target: string): Promise<SubscriptionLookupResult> {
  const url = new URL(target);
  const signer = new SignatureV4({
    service: "execute-api",
    region:
      process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION ?? "us-east-1",
    credentials: defaultProvider(),
    sha256: Sha256,
  });
  const toSign: HttpRequest = {
    method: "GET",
    protocol: url.protocol,
    hostname: url.hostname,
    path: url.pathname,
    // SigV4 sets the `host` header during signing; provide it explicitly too.
    headers: { host: url.host, accept: "application/json" },
    body: undefined,
  };
  const signed = await signer.sign(toSign);
  const response = await fetch(target, { method: "GET", headers: signed.headers });
  return { statusCode: response.status, body: await response.text() };
}

/**
 * `GET {DATA_API_URL}/subscriptions/{id}`. The Data API returns the plaintext
 * `whsec_` in the `secret` field (Requirement 17.9).
 */
const defaultLookup: SubscriptionLookup = (subscriptionId) =>
  signedGet(
    `${dataApiUrl().replace(/\/+$/, "")}/subscriptions/${encodeURIComponent(subscriptionId)}`,
  );

/** `GET {DATA_API_URL}/backend/customers/{id}/pending-secrets`: the plaintext secrets. */
const defaultPendingSecretsLookup: PendingSecretsLookup = async (customerId) => {
  const result = await signedGet(
    `${dataApiUrl().replace(/\/+$/, "")}/backend/customers/${encodeURIComponent(
      customerId,
    )}/pending-secrets`,
  );
  if (result.statusCode < 200 || result.statusCode >= 300) {
    throw new Error(`Data API pending-secrets lookup returned ${result.statusCode}`);
  }
  const parsed = JSON.parse(result.body) as { secrets?: { secret?: unknown }[] };
  return (parsed.secrets ?? [])
    .map((entry) => entry.secret)
    .filter((secret): secret is string => typeof secret === "string" && secret.length > 0);
};

/** Module-level lookup singletons (test seams). */
let lookup: SubscriptionLookup = defaultLookup;
let pendingSecretsLookup: PendingSecretsLookup = defaultPendingSecretsLookup;

/**
 * Override the Data API {@link SubscriptionLookup}. Test seam only — production
 * code never calls this. Pass `undefined` to reset back to the default SigV4
 * implementation.
 */
export function setSubscriptionLookupForTesting(
  override: SubscriptionLookup | undefined,
): void {
  lookup = override ?? defaultLookup;
}

/**
 * Override the Data API {@link PendingSecretsLookup}. Test seam only. Pass
 * `undefined` to reset back to the default SigV4 implementation.
 */
export function setPendingSecretsLookupForTesting(
  override: PendingSecretsLookup | undefined,
): void {
  pendingSecretsLookup = override ?? defaultPendingSecretsLookup;
}

/** Lazily-created SQS client, reused across warm invocations. */
let sqsClient: SQSClient | undefined;

/** Return the shared {@link SQSClient}, creating it on first use. */
function getSqsClient(): SQSClient {
  if (!sqsClient) {
    sqsClient = new SQSClient({});
  }
  return sqsClient;
}

/** Resolve the SQS event queue URL from the environment. */
function eventQueueUrl(): string {
  const url = process.env.EVENT_QUEUE_URL;
  if (!url) {
    // Misconfiguration — surfaces as a 500 via the handler's catch-all.
    throw new Error("EVENT_QUEUE_URL is not set");
  }
  return url;
}

/** Resolve the Data API base URL from the environment. */
function dataApiUrl(): string {
  const url = process.env.DATA_API_URL;
  if (!url) {
    // Misconfiguration — surfaces as a 500 via the handler's catch-all.
    throw new Error("DATA_API_URL is not set");
  }
  return url;
}

/** Build an API Gateway proxy response with a JSON body. */
function jsonResponse(
  statusCode: number,
  body: unknown,
): APIGatewayProxyResult {
  return {
    statusCode,
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  };
}

/**
 * Read the raw request body exactly as received so the bytes match what the MCP
 * server signed. API Gateway base64-encodes binary bodies; decode those back to
 * the original payload before verifying the signature or enqueueing.
 */
function readRawBody(event: APIGatewayProxyEvent): string {
  if (event.body === null || event.body === undefined) {
    return "";
  }
  if (event.isBase64Encoded) {
    return Buffer.from(event.body, "base64").toString("utf8");
  }
  return event.body;
}

/**
 * The fields this handler needs from a Data API
 * `GET /subscriptions/{id}` response: the plaintext `whsec_` used to verify the
 * signature, and the `customerId` used as the SQS FIFO `MessageGroupId`.
 */
interface ResolvedSubscription {
  secret: string;
  customerId: string;
}

/**
 * Extract the plaintext `secret` (`whsec_`) and the owning `customerId` from a
 * Data API `GET /subscriptions/{id}` response body. Returns `undefined` when the
 * body is absent, not JSON, or is missing either field.
 */
function extractSubscription(body: string): ResolvedSubscription | undefined {
  if (body.length === 0) {
    return undefined;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(body);
  } catch {
    return undefined;
  }
  if (typeof parsed !== "object" || parsed === null) {
    return undefined;
  }
  const { secret, customerId } = parsed as {
    secret?: unknown;
    customerId?: unknown;
  };
  if (typeof secret !== "string" || typeof customerId !== "string") {
    return undefined;
  }
  if (secret.length === 0 || customerId.length === 0) {
    return undefined;
  }
  return { secret, customerId };
}

/**
 * The callback path's customer: `undefined` for `/webhook`, the customer id for
 * `/webhook/{customerId}`, and `null` for any other path.
 */
export function callbackCustomerId(path: string | undefined): string | undefined | null {
  const segments = (path ?? "").split("/").filter((s) => s.length > 0);
  if (segments.length === 1 && segments[0] === "webhook") return undefined;
  if (segments.length === 2 && segments[0] === "webhook") {
    const parsed = customerIdSchema.safeParse(decodeURIComponent(segments[1]));
    return parsed.success ? parsed.data : null;
  }
  return null;
}

/** The body's top-level `type`, when it is a JSON object with one (a control envelope). */
function controlTypeOf(payload: string): string | undefined {
  try {
    const parsed = JSON.parse(payload) as unknown;
    if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
      const { type } = parsed as { type?: unknown };
      return typeof type === "string" ? type : undefined;
    }
  } catch {
    // Not JSON: treated as an event, which the agent rejects to the DLQ.
  }
  return undefined;
}

/**
 * The SQS FIFO `MessageDeduplicationId`: the `webhook-id` header, unique per
 * delivered message and stable across the server's retries of it (SEP-3415).
 * `undefined` when absent or too long, in which case the queue's content-based
 * deduplication applies instead.
 */
function deduplicationIdOf(
  headers: Record<string, string | undefined>,
): string | undefined {
  const entry = Object.entries(headers).find(
    ([name]) => name.toLowerCase() === "webhook-id",
  );
  const id = entry?.[1];
  if (!id || id.length > MAX_DEDUPLICATION_ID_LENGTH) return undefined;
  return id;
}

/**
 * Answer a `verification` envelope: echo its challenge when the signature
 * verifies with the subscription id's stored secret (a subscription re-created
 * after it lapsed) or one of the path customer's pending secrets.
 */
async function handleVerification(
  payload: string,
  headers: Record<string, string | undefined>,
  subscriptionId: string,
  pathCustomerId: string | undefined,
): Promise<APIGatewayProxyResult> {
  const parsed = webhookControlBodySchema.safeParse(JSON.parse(payload));
  if (!parsed.success || parsed.data.type !== "verification") {
    return jsonResponse(400, { error: "Invalid verification body" });
  }
  const { challenge } = parsed.data;

  const known = await lookup(subscriptionId);
  if (known.statusCode >= 200 && known.statusCode < 300) {
    const resolved = extractSubscription(known.body);
    if (
      resolved !== undefined &&
      (pathCustomerId === undefined || resolved.customerId === pathCustomerId) &&
      verifyWebhook(payload, headers, resolved.secret).valid
    ) {
      console.log("Answered webhook verification", { subscriptionId, with: "subscription" });
      return jsonResponse(200, { challenge });
    }
  } else if (known.statusCode !== 404) {
    throw new Error(`Data API subscription lookup returned ${known.statusCode}`);
  }

  if (pathCustomerId !== undefined) {
    for (const secret of await pendingSecretsLookup(pathCustomerId)) {
      if (verifyWebhook(payload, headers, secret).valid) {
        console.log("Answered webhook verification", {
          subscriptionId,
          customerId: pathCustomerId,
          with: "pending",
        });
        return jsonResponse(200, { challenge });
      }
    }
  }

  // Not WARN: an unsolicited challenge (someone subscribing this URL with a
  // secret of their own) is exactly what verification exists to refuse.
  console.log("Refused webhook verification", { subscriptionId, customerId: pathCustomerId });
  return jsonResponse(401, { error: "Verification refused" });
}

/**
 * API Gateway proxy Lambda entry point for incoming webhook deliveries.
 *
 * See the module docblock for the full status-code mapping. The function is
 * intentionally linear and side-effect-light so it stays well within the
 * 100 ms validate-and-enqueue budget (Requirement 19.2).
 */
export async function handler(
  event: APIGatewayProxyEvent,
): Promise<APIGatewayProxyResult> {
  try {
    // 1. Routing header — selects which subscription's secret to verify.
    const headers = event.headers ?? {};
    const subscriptionId = getSubscriptionId(headers);
    if (!subscriptionId) {
      return jsonResponse(400, {
        error: "Missing X-MCP-Subscription-Id header",
      });
    }
    const pathCustomerId = callbackCustomerId(event.path);
    if (pathCustomerId === null) {
      return jsonResponse(400, { error: "Unknown callback path" });
    }

    const payload = readRawBody(event);
    const controlType = controlTypeOf(payload);

    // 2. A verification envelope is answered here and never enqueued.
    if (controlType === "verification") {
      return await handleVerification(payload, headers, subscriptionId, pathCustomerId);
    }

    // 3. Resolve the per-subscription secret and owning customer via the Data
    //    API (plaintext whsec_; the receiver performs no KMS operations —
    //    Requirement 17.9).
    const lookupResult = await lookup(subscriptionId);
    if (lookupResult.statusCode === 404) {
      // The subscribe response may not have reached the Data API yet, so answer
      // with a retryable status (SEP-3415 "Subscribe and delivery race"). INFO,
      // not WARN: the server retries, and only a delivery it finally abandons
      // is a failure, which the MCP server reports.
      console.log("Unknown subscription for delivery; asking for a retry", {
        subscriptionId,
      });
      return jsonResponse(503, { error: "Unknown subscription" });
    }
    if (lookupResult.statusCode < 200 || lookupResult.statusCode >= 300) {
      // Transient/upstream failure — do NOT 200 (nothing was enqueued). A 5xx
      // lets the MCP server retry rather than lose the event.
      throw new Error(
        `Data API subscription lookup returned ${lookupResult.statusCode}`,
      );
    }

    const resolved = extractSubscription(lookupResult.body);
    if (resolved === undefined) {
      // The subscription exists but carries no usable secret / customerId — the
      // delivery cannot be verified, and without a customerId there is no
      // correct FIFO message group to enqueue it under.
      console.warn("Subscription has no usable secret", { subscriptionId });
      return jsonResponse(401, { error: "Subscription secret unavailable" });
    }
    const { secret, customerId } = resolved;

    // 4. Verify the Standard Webhooks signature against the per-subscription
    //    secret (Requirements 3.1, 3.2, 3.3).
    const verification = verifyWebhook(payload, headers, secret);
    if (!verification.valid) {
      switch (verification.reason) {
        case "missing_headers":
        case "invalid_timestamp":
          // Structurally malformed delivery — client error (Requirement 3.1).
          return jsonResponse(400, {
            error: `Invalid webhook request: ${verification.reason}`,
          });
        case "timestamp_out_of_tolerance":
        case "invalid_signature":
        case "invalid_secret":
          // Replayed/expired or inauthentic — discard (Requirements 3.2, 3.3).
          console.warn("Rejected webhook delivery", {
            subscriptionId,
            reason: verification.reason,
          });
          return jsonResponse(401, {
            error: `Webhook signature rejected: ${verification.reason}`,
          });
      }
    }

    // 5. The callback path names the customer the subscription was made for.
    if (pathCustomerId !== undefined && pathCustomerId !== customerId) {
      console.warn("Delivery for another customer's subscription", {
        subscriptionId,
        pathCustomerId,
      });
      return jsonResponse(401, { error: "Subscription does not match callback URL" });
    }

    if (controlType !== undefined) {
      const control = webhookControlBodySchema.safeParse(JSON.parse(payload));
      if (!control.success) {
        return jsonResponse(400, { error: `Invalid ${controlType} envelope` });
      }
      console.log("Received webhook control envelope", {
        subscriptionId,
        customerId,
        type: control.data.type,
      });
    }

    // 6. Enqueue the event (or the gap / terminated envelope) with the
    //    subscriptionId attribute so the agent can resolve it to a customer
    //    (Requirement 3.4). See the module docblock for the FIFO group and
    //    deduplication ids.
    const deduplicationId = deduplicationIdOf(headers);
    await getSqsClient().send(
      new SendMessageCommand({
        QueueUrl: eventQueueUrl(),
        MessageBody: payload,
        MessageGroupId: customerId,
        ...(deduplicationId !== undefined
          ? { MessageDeduplicationId: deduplicationId }
          : {}),
        MessageAttributes: {
          [SUBSCRIPTION_ID_ATTRIBUTE]: {
            DataType: "String",
            StringValue: subscriptionId,
          },
        },
      }),
    );

    // 7. Return 200 quickly to avoid webhook timeout/retry (Requirements 3.5,
    //    19.2).
    return jsonResponse(200, { enqueued: true });
  } catch (error) {
    // Avoid leaking internal detail; log for diagnostics. A 500 prompts the MCP
    // server to retry rather than silently dropping the event.
    console.error("Unhandled Webhook Receiver error", error);
    return jsonResponse(500, { error: "Internal Server Error" });
  }
}
