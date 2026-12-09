/**
 * The Subscription Manager's MCP client: one-shot SEP-3415 `events/subscribe`
 * and `events/unsubscribe` calls against the two MCP servers.
 *
 * The Subscription Manager runs on Lambda and owns every webhook subscription
 * itself (it keeps them in the Data API and refreshes them from an EventBridge
 * schedule), so it does not use the SDK's `EventsClientExtension.subscribe()`,
 * which runs the refresh loop and the webhook receiver in its own process. It
 * sends the raw requests through the SDK `Client` instead, on protocol revision
 * 2026-07-28, which Events requires. The client still lists the
 * `EventsClientExtension`, so it declares the extension in its capabilities,
 * and the SDK's Streamable HTTP transport sets the `Mcp-Name` routing header
 * that SEP-3415 requires on `events/*` requests.
 *
 * Every request is SigV4-signed for `execute-api`: the servers' API Gateway
 * methods use IAM auth, and the caller's IAM role is the webhook principal.
 */

import { Client, StreamableHTTPClientTransport } from "@modelcontextprotocol/client";
import type { FetchLike } from "@modelcontextprotocol/client";
import {
  EVENTS_SUBSCRIBE_METHOD,
  EVENTS_UNSUBSCRIBE_METHOD,
  EventsClientExtension,
} from "@modelcontextprotocol/client/ext/events";
import type { SubscribeEventsResult } from "@modelcontextprotocol/client/ext/events";
import type { SubscribeResult } from "@mcp-events/shared";
import {
  SubscribeEventsResultSchema,
  UnsubscribeEventsResultSchema,
} from "@modelcontextprotocol/core/ext/events";

/** The protocol revision Events is defined for. */
export const EVENTS_PROTOCOL_VERSION = "2026-07-28";

/** SEP-3415 `NotFound`: on `events/unsubscribe`, no subscription matches the key. */
export const NOT_FOUND_CODE = -32023;

/** One webhook subscription as `events/subscribe` addresses it. */
export interface WebhookSubscribeRequest {
  /** Event type name. */
  name: string;
  /** Subscription arguments, valid against the event type's `inputSchema`. */
  arguments: Record<string, unknown>;
  /** Callback URL the server POSTs deliveries to. */
  url: string;
  /** Client-generated Standard Webhooks `whsec_` signing secret. */
  secret: string;
  /** Suggested TTL in milliseconds; the server's `refreshBefore` is authoritative. */
  ttlMs?: number;
  /** Last persisted cursor, or `null`/absent to start from now. */
  cursor?: string | null;
}

/** The key `events/unsubscribe` resolves: `(principal, delivery.url, name, arguments)`. */
export type WebhookUnsubscribeRequest = Pick<
  WebhookSubscribeRequest,
  "name" | "arguments" | "url"
>;

/**
 * Run `fn` with an SDK client connected to `serverUrl` on 2026-07-28, closing
 * it afterwards. `fetchImpl` signs (and, in tests, routes) every request.
 */
export async function withEventsClient<T>(
  serverUrl: string,
  fetchImpl: FetchLike,
  fn: (client: Client) => Promise<T>,
): Promise<T> {
  const client = new Client(
    { name: "subscription-manager", version: "1.0.0" },
    {
      versionNegotiation: { mode: { pin: EVENTS_PROTOCOL_VERSION } },
      extensions: [new EventsClientExtension()],
    },
  );
  await client.connect(
    new StreamableHTTPClientTransport(new URL(serverUrl), { fetch: fetchImpl }),
  );
  try {
    return await fn(client);
  } finally {
    await client.close();
  }
}

/** Create or refresh a webhook subscription (`events/subscribe` is an idempotent upsert). */
export function subscribeWebhook(
  serverUrl: string,
  request: WebhookSubscribeRequest,
  fetchImpl: FetchLike,
): Promise<SubscribeEventsResult> {
  return withEventsClient(serverUrl, fetchImpl, (client) =>
    client.request(
      {
        method: EVENTS_SUBSCRIBE_METHOD,
        params: {
          name: request.name,
          arguments: request.arguments,
          delivery: { mode: "webhook", url: request.url, secret: request.secret },
          cursor: request.cursor ?? null,
          ...(request.ttlMs !== undefined ? { ttlMs: request.ttlMs } : {}),
        },
      },
      SubscribeEventsResultSchema,
    ),
  );
}

/**
 * End a webhook subscription. Resolves `"not-found"` when the server has no
 * subscription under that key (already gone, or never created).
 */
export async function unsubscribeWebhook(
  serverUrl: string,
  request: WebhookUnsubscribeRequest,
  fetchImpl: FetchLike,
): Promise<"unsubscribed" | "not-found"> {
  try {
    await withEventsClient(serverUrl, fetchImpl, (client) =>
      client.request(
        {
          method: EVENTS_UNSUBSCRIBE_METHOD,
          params: {
            name: request.name,
            arguments: request.arguments,
            delivery: { url: request.url },
          },
        },
        UnsubscribeEventsResultSchema,
      ),
    );
    return "unsubscribed";
  } catch (error) {
    if ((error as { code?: unknown }).code === NOT_FOUND_CODE) return "not-found";
    throw error;
  }
}

/**
 * Map an SEP-3415 subscribe result to the stored shape. This client always
 * suggests a finite TTL, and a server MUST NOT grant no expiry (`null`) to a
 * finite suggestion, so a `null` grant is a protocol violation.
 */
export function toSubscribeResult(result: {
  id: string;
  refreshBefore: string | null;
}): SubscribeResult {
  if (result.refreshBefore === null) {
    throw new Error(
      `events/subscribe granted no expiry to subscription ${result.id} although a finite TTL was suggested`,
    );
  }
  return { subscriptionId: result.id, expiresAt: result.refreshBefore };
}
