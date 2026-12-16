/**
 * In-process SEP-3415 wire test: the Subscription Manager's MCP client, both
 * MCP servers, and the Webhook Receiver, talking to each other through their
 * real Lambda handlers with only the network and the AWS services faked.
 *
 * - The client's `fetch` turns each request into an API Gateway proxy event
 *   (with an IAM caller identity, as the IAM authorizer would supply) and
 *   hands it to the server's handler.
 * - Each server's webhook sender hands each POST to the Webhook Receiver's
 *   handler, so the endpoint verification handshake, signing and delivery are
 *   the real ones on both ends.
 * - The Data API is a pair of in-memory maps behind the receiver's lookup
 *   seams and the Subscription Manager's pending-secret seam; SQS is mocked.
 *
 * Unit tests on each side mock the other, so they cannot catch a wire-format
 * mismatch between the SDK client and server, or between the server's
 * deliveries and the receiver. This test can, without a deployed stack.
 */

import { SQSClient, SendMessageCommand } from "@aws-sdk/client-sqs";
import type { EarthquakeDetectedData } from "@mcp-events/shared";
import {
  DeliveryRecorder,
  InMemoryAppSubscriptionStore,
} from "@mcp-events/mcp-server-core";
import { createSchedulerServer } from "@mcp-events/scheduler-server";
import { createUsgsServer } from "@mcp-events/usgs-server";
import {
  handler as webhookReceiver,
  setPendingSecretsLookupForTesting,
  setSubscriptionLookupForTesting,
} from "@mcp-events/webhook-receiver";
import type { FetchLike } from "@modelcontextprotocol/client";
import { ListEventsResultSchema } from "@modelcontextprotocol/core/ext/events";
import type { WebhookSendRequest } from "@modelcontextprotocol/server/ext/events";
import type { APIGatewayProxyEvent, APIGatewayProxyResult } from "aws-lambda";
import { mockClient } from "aws-sdk-client-mock";
import { afterAll, afterEach, beforeEach, describe, expect, it } from "vitest";

import {
  NOT_FOUND_CODE,
  subscribeWebhook,
  unsubscribeWebhook,
  withEventsClient,
} from "./mcp-client.js";
import { setPendingSecretsForTesting, withPendingSecret } from "./pending-secrets.js";
import { generateWebhookSecret } from "./secret.js";

const CUSTOMER_ID = "11111111-1111-4111-8111-111111111111";
const OTHER_CUSTOMER_ID = "22222222-2222-4222-8222-222222222222";
const USGS_URL = "https://usgs.earthquake-agent.example.com/mcp";
const SCHEDULER_URL = "https://scheduler.earthquake-agent.example.com/mcp";
const WEBHOOK_ORIGIN = "https://webhook.earthquake-agent.example.com";
const CALLER_ARN =
  "arn:aws:sts::123456789012:assumed-role/SubscriptionManagerRole/subscription-manager";
const TTL_MS = 2 * 60 * 60 * 1000;

const sqsMock = mockClient(SQSClient);

/** The Data API, as the receiver and the Subscription Manager see it. */
const subscriptions = new Map<string, { customerId: string; secret: string }>();
const pending = new Map<string, { customerId: string; secret: string }>();
let nextPendingId = 0;

/** Every webhook POST a server sent, with the receiver's answer. */
const posts: { body: Record<string, unknown>; status: number }[] = [];

/** A webhook sender that delivers to the Webhook Receiver's handler in-process. */
async function toReceiver(request: WebhookSendRequest) {
  const url = new URL(request.url);
  const result = (await webhookReceiver({
    httpMethod: "POST",
    path: url.pathname,
    headers: { ...request.headers },
    body: request.body,
    isBase64Encoded: false,
  } as unknown as APIGatewayProxyEvent));
  posts.push({ body: JSON.parse(request.body) as Record<string, unknown>, status: result.statusCode });
  return { status: result.statusCode, body: result.body };
}

const usgs = createUsgsServer({
  store: new InMemoryAppSubscriptionStore(),
  recorder: new DeliveryRecorder(toReceiver),
});
/** Async self-invocations the scheduler's manual-trigger route queued. */
const queuedInvocations: unknown[] = [];
const scheduler = createSchedulerServer({
  store: new InMemoryAppSubscriptionStore(),
  recorder: new DeliveryRecorder(toReceiver),
  invokeAsync: async (payload) => {
    queuedInvocations.push(payload);
  },
});

/** The client's fetch: an API Gateway proxy event for the server the URL names. */
const toServers: FetchLike = async (input, init) => {
  const request = new Request(input, init);
  const url = new URL(request.url);
  const server = url.host.startsWith("usgs.") ? usgs : scheduler;
  const headers: Record<string, string> = { host: url.host };
  request.headers.forEach((value, key) => {
    headers[key] = value;
  });
  const result = (await server.handler({
    httpMethod: request.method,
    path: url.pathname,
    headers,
    body: request.method === "GET" ? null : await request.text(),
    isBase64Encoded: false,
    requestContext: { identity: { userArn: CALLER_ARN } },
  })) as APIGatewayProxyResult;
  return new Response(result.statusCode === 202 || result.statusCode === 204 ? null : result.body, {
    status: result.statusCode,
    headers: result.headers as Record<string, string>,
  });
};

function callbackUrl(customerId: string): string {
  return `${WEBHOOK_ORIGIN}/webhook/${customerId}`;
}

/** Subscribe as the Subscription Manager does, and store the record as it then would. */
async function subscribe(
  serverUrl: string,
  name: string,
  args: Record<string, unknown>,
  customerId = CUSTOMER_ID,
  secret = generateWebhookSecret(),
) {
  const result = await withPendingSecret(customerId, secret, () =>
    subscribeWebhook(
      serverUrl,
      { name, arguments: { ...args, customerId }, url: callbackUrl(customerId), secret, ttlMs: TTL_MS },
      toServers,
    ),
  );
  subscriptions.set(result.id, { customerId, secret });
  return { result, secret };
}

function quake(overrides: Partial<EarthquakeDetectedData> = {}): EarthquakeDetectedData {
  return {
    earthquakeId: `us7000${Math.random().toString(36).slice(2, 8)}`,
    magnitude: 5.4,
    place: "10 km W of Somewhere",
    coordinates: { longitude: 140, latitude: 35, depth: 12 },
    time: new Date().toISOString(),
    tsunami: false,
    felt: null,
    alert: null,
    url: "https://earthquake.usgs.gov/earthquakes/eventpage/test",
    ...overrides,
  };
}

async function emitTestQuake(earthquake: EarthquakeDetectedData) {
  const result = (await usgs.handler({
    httpMethod: "POST",
    path: "/emit-test-event",
    headers: {},
    body: JSON.stringify({ earthquake }),
  })) as APIGatewayProxyResult;
  return JSON.parse(result.body) as { delivered: boolean; count: number };
}

function enqueued(): { body: Record<string, unknown>; group?: string; dedup?: string }[] {
  return sqsMock.commandCalls(SendMessageCommand).map((call) => ({
    body: JSON.parse(call.args[0].input.MessageBody ?? "{}") as Record<string, unknown>,
    group: call.args[0].input.MessageGroupId,
    dedup: call.args[0].input.MessageDeduplicationId,
  }));
}

beforeEach(() => {
  process.env.EVENT_QUEUE_URL = "https://sqs.us-west-2.amazonaws.com/123456789012/events.fifo";
  process.env.DATA_API_URL = "https://api.earthquake-agent.example.com";
  sqsMock.reset();
  sqsMock.on(SendMessageCommand).resolves({ MessageId: "m-1" });
  posts.length = 0;
  setSubscriptionLookupForTesting(async (id) => {
    const found = subscriptions.get(id);
    return found === undefined
      ? { statusCode: 404, body: "{}" }
      : { statusCode: 200, body: JSON.stringify({ subscriptionId: id, ...found }) };
  });
  setPendingSecretsLookupForTesting(async (customerId) =>
    [...pending.values()].filter((p) => p.customerId === customerId).map((p) => p.secret),
  );
  setPendingSecretsForTesting({
    register: async (customerId, secret) => {
      const id = `pending-${nextPendingId++}`;
      pending.set(id, { customerId, secret });
      return id;
    },
    withdraw: async (_customerId, id) => {
      pending.delete(id);
    },
  });
});

afterEach(() => {
  setSubscriptionLookupForTesting(undefined);
  setPendingSecretsLookupForTesting(undefined);
  setPendingSecretsForTesting(undefined);
});

afterAll(() => {
  sqsMock.restore();
});

describe("SEP-3415 over the real handlers", () => {
  it("lists each event type as webhook-only with its payload schema, on 2026-07-28", async () => {
    const listed = await withEventsClient(USGS_URL, toServers, async (client) => {
      expect(client.getProtocolEra()).toBe("modern");
      return client.request({ method: "events/list", params: {} }, ListEventsResultSchema);
    });
    expect(listed.events.map((e) => [e.name, e.delivery])).toEqual([
      ["earthquake.detected", ["webhook"]],
    ]);
    expect(listed.events[0].payloadSchema).toMatchObject({ type: "object" });
  });

  it("verifies the endpoint with the pending secret, then delivers a matching earthquake to the queue", async () => {
    const { result } = await subscribe(USGS_URL, "earthquake.detected", { minMagnitude: 5 });

    expect(result.id).toMatch(/^sub_/);
    expect(Date.parse(result.refreshBefore!)).toBeGreaterThan(Date.now() + TTL_MS - 60_000);
    // The verification POST was answered, and nothing was enqueued for it.
    expect(posts).toEqual([{ body: expect.objectContaining({ type: "verification" }), status: 200 }]);
    expect(pending.size).toBe(0);
    expect(enqueued()).toHaveLength(0);

    const matching = quake({ magnitude: 5.5 });
    expect(await emitTestQuake(matching)).toEqual({ delivered: true, count: 1 });
    expect(await emitTestQuake(quake({ magnitude: 4.0 }))).toEqual({ delivered: false, count: 0 });

    // Exactly the one event: with replay off, no cursor and no gap envelope.
    expect(enqueued()).toHaveLength(1);
    const [message] = enqueued();
    expect(message.body).not.toHaveProperty("type");
    expect(message.body.cursor ?? null).toBeNull();
    expect(message.group).toBe(CUSTOMER_ID);
    expect(message.dedup).toMatch(/^[\w-]+$/);
    expect(message.dedup).not.toBe(matching.earthquakeId);
    expect(message.body).toMatchObject({
      eventId: matching.earthquakeId,
      name: "earthquake.detected",
      timestamp: matching.time,
      data: matching,
    });

    await unsubscribeWebhook(
      USGS_URL,
      { name: "earthquake.detected", arguments: { minMagnitude: 5, customerId: CUSTOMER_ID }, url: callbackUrl(CUSTOMER_ID) },
      toServers,
    );
  });

  it("refreshes in place without verifying again, and unsubscribes by the same key", async () => {
    const args = { region: "pacific" };
    const first = await subscribe(USGS_URL, "earthquake.detected", args);
    posts.length = 0;
    const again = await subscribe(USGS_URL, "earthquake.detected", args, CUSTOMER_ID, first.secret);

    expect(again.result.id).toBe(first.result.id);
    expect(posts).toHaveLength(0);

    const key = {
      name: "earthquake.detected",
      arguments: { ...args, customerId: CUSTOMER_ID },
      url: callbackUrl(CUSTOMER_ID),
    };
    expect(await unsubscribeWebhook(USGS_URL, key, toServers)).toBe("unsubscribed");
    expect(await unsubscribeWebhook(USGS_URL, key, toServers)).toBe("not-found");
  });

  it("fails the subscribe when the receiver cannot verify the challenge", async () => {
    // Subscribing without registering the secret as pending: the receiver has
    // no secret that verifies the challenge, so the server refuses.
    const error = await subscribeWebhook(
      USGS_URL,
      {
        name: "earthquake.detected",
        arguments: { customerId: OTHER_CUSTOMER_ID },
        url: callbackUrl(OTHER_CUSTOMER_ID),
        secret: generateWebhookSecret(),
        ttlMs: TTL_MS,
      },
      toServers,
    ).catch((e: unknown) => e);

    expect((error as { code?: number }).code).toBe(-32027);
    expect((error as { data?: { reason?: string } }).data?.reason).toBe("challenge_failed");
    expect(NOT_FOUND_CODE).toBe(-32023);
  });

  it("delivers a briefing trigger on schedule only to the customer it is for, and records the delivery", async () => {
    const mine = await subscribe(SCHEDULER_URL, "briefing.trigger", { intervalHours: 1 });
    await subscribe(SCHEDULER_URL, "briefing.trigger", { intervalHours: 24 }, OTHER_CUSTOMER_ID);
    sqsMock.resetHistory();

    const now = new Date();
    // Both are due on the first check (no delivery recorded yet).
    expect(await scheduler.runScheduleCheck(now)).toMatchObject({ due: 2, delivered: 2, failed: 0 });
    const groups = enqueued().map((m) => [m.group, (m.body.data as { customerId: string }).customerId]);
    expect(groups.sort()).toEqual(
      [
        [CUSTOMER_ID, CUSTOMER_ID],
        [OTHER_CUSTOMER_ID, OTHER_CUSTOMER_ID],
      ].sort(),
    );

    // 30 minutes later neither is due; 61 minutes later only the hourly one.
    sqsMock.resetHistory();
    expect(await scheduler.runScheduleCheck(new Date(now.getTime() + 30 * 60_000))).toMatchObject({ due: 0 });
    expect(await scheduler.runScheduleCheck(new Date(now.getTime() + 61 * 60_000))).toMatchObject({
      due: 1,
      delivered: 1,
    });
    expect(enqueued().map((m) => m.group)).toEqual([CUSTOMER_ID]);
    expect(mine.result.id).toMatch(/^sub_/);

    // The manual-trigger route answers 202 and queues an async invocation...
    sqsMock.resetHistory();
    const route = (await scheduler.handler({
      httpMethod: "POST",
      path: `/trigger-briefing/${OTHER_CUSTOMER_ID}`,
      pathParameters: { customerId: OTHER_CUSTOMER_ID },
      headers: {},
      body: JSON.stringify({ reason: "test" }),
    })) as APIGatewayProxyResult;
    expect(route.statusCode).toBe(202);
    const { eventId } = JSON.parse(route.body) as { eventId: string };
    expect(enqueued()).toHaveLength(0);
    expect(queuedInvocations).toEqual([
      expect.objectContaining({ kind: "manual-briefing", customerId: OTHER_CUSTOMER_ID, eventId, reason: "test" }),
    ]);

    // ...which delivers the trigger to only the named customer.
    await scheduler.handler(queuedInvocations[0]);
    expect(enqueued().map((m) => [m.group, m.body.eventId, (m.body.data as { triggerType: string }).triggerType])).toEqual([
      [OTHER_CUSTOMER_ID, eventId, "manual"],
    ]);
  });
});
