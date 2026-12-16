/**
 * MCP Server 1 (USGS Earthquake Feed) Lambda handler, built on the MCP SDK's
 * Events extension (SEP-3415).
 *
 * `earthquake.detected` is an emit-only event type offered for webhook
 * delivery only. The SDK serves `events/list`, `events/subscribe` (including
 * the endpoint verification handshake) and `events/unsubscribe`, keeps webhook
 * subscriptions in the DynamoDB store, and signs and delivers each emitted
 * earthquake to every subscription whose arguments `match` it.
 *
 * Dual-triggered:
 * 1. EventBridge (every 5 min): poll USGS, detect new earthquakes, `emit()`
 *    each one, commit the dedup cursor, then wait for the deliveries to settle
 *    (the SDK's full retry schedule, about 8 minutes at worst) before
 *    returning.
 * 2. API Gateway: the MCP protocol (via the SDK's HTTP handler), plus the
 *    `POST /emit-test-event` route the integration tests use.
 */

import type { EarthquakeDetectedData, SubscriptionParams } from "@mcp-events/shared";
import {
  EVENT_NAME_EARTHQUAKE_DETECTED,
  earthquakeDetectedDataSchema,
  regionSchema,
} from "@mcp-events/shared";
import type { AppSubscriptionStore } from "@mcp-events/mcp-server-core";
import {
  DeliveryRecorder,
  DynamoDBWebhookSubscriptionStore,
  REQUEST_SETTLE_DEADLINE_MS,
  createMcpLambdaHandler,
  getFetchImpl,
  logEventsError,
  principalOf,
  settleDeliveries,
} from "@mcp-events/mcp-server-core";
import { McpServer } from "@modelcontextprotocol/server";
import type { EmitOnlyEventHandle } from "@modelcontextprotocol/server/ext/events";
import { EventsExtension } from "@modelcontextprotocol/server/ext/events";
import type { APIGatewayProxyEvent, APIGatewayProxyResult } from "aws-lambda";
import * as z from "zod";

import { matchesFilter } from "./filter.js";
import { commitCursor, detectNewEarthquakes } from "./poller.js";

/** How long a granted webhook subscription lives without a refresh. */
export const WEBHOOK_TTL_MS = 2 * 60 * 60 * 1000;

/**
 * Subscription arguments for `earthquake.detected`. The filters narrow what a
 * subscription receives; `customerId` identifies the subscribing customer, as
 * the single IAM principal (the Subscription Manager) subscribes on behalf of
 * every customer. Optional fields evolve additively (SEP-3415 schema evolution).
 */
export const earthquakeArgumentsSchema = z.object({
  minMagnitude: z.number().optional().describe("Only deliver earthquakes >= this magnitude"),
  region: regionSchema.optional().describe("Geographic region filter"),
  maxDepthKm: z.number().optional().describe("Only deliver earthquakes shallower than this depth (km)"),
  customerId: z.string().optional().describe("Customer the subscription delivers for"),
});

export interface PollSummary {
  newEarthquakes: number;
  deliveries: number;
  delivered: number;
  failed: number;
}

/** What one USGS server instance exposes: its Lambda entry point and the two paths it runs. */
export interface UsgsServer {
  events: EventsExtension;
  handler: (event: unknown) => Promise<APIGatewayProxyResult | void>;
  runPollCycle(now?: Date): Promise<PollSummary>;
}

/** Wire the server around a store and a delivery recorder (injectable for tests). */
export function createUsgsServer(
  options: {
    store?: AppSubscriptionStore;
    recorder?: DeliveryRecorder;
  } = {},
): UsgsServer {
  const store = options.store ?? new DynamoDBWebhookSubscriptionStore();
  const recorder = options.recorder ?? new DeliveryRecorder();

  const events = new EventsExtension({
    webhookTtlMs: WEBHOOK_TTL_MS,
    webhookSender: recorder.sender,
    webhookStore: store,
    getPrincipal: principalOf,
    onerror: logEventsError,
  });

  const earthquakes: EmitOnlyEventHandle<EarthquakeDetectedData> = events.registerEvent(
    EVENT_NAME_EARTHQUAKE_DETECTED,
    {
      description:
        "Emitted when a new earthquake is detected matching subscription filters",
      emitOnly: true,
      inputSchema: earthquakeArgumentsSchema,
      payloadSchema: earthquakeDetectedDataSchema,
      // Poll would read a per-instance buffer and push needs a held-open stream;
      // neither works on Lambda behind API Gateway, so webhook is the only mode.
      delivery: { poll: false, push: false },
      // Subscribers never resume from a cursor, and each Lambda instance has its
      // own emit buffer, so there is nothing to replay. Without this, every cold
      // instance follows its first delivery to an older subscription with a gap.
      replay: false,
      match: (_ctx, event, args) =>
        matchesFilter(event.data, args as SubscriptionParams),
    },
  );

  const mcpHandler = createMcpLambdaHandler(
    () =>
      new McpServer(
        { name: "usgs-earthquake-feed", version: "1.0.0" },
        { extensions: [events] },
      ),
  );

  /** Hand each earthquake to the SDK, which delivers it in the background. */
  async function emitAll(quakes: EarthquakeDetectedData[]): Promise<void> {
    for (const quake of quakes) {
      await earthquakes.emit({
        // The USGS id is the upstream's stable id (SEP-3415: use it as eventId).
        eventId: quake.earthquakeId,
        timestamp: quake.time,
        data: quake,
      });
    }
  }

  /** Wait for the emitted earthquakes' deliveries to settle, and count the outcomes. */
  async function settleAndCount(
    quakes: EarthquakeDetectedData[],
    deadlineMs?: number,
  ): Promise<Omit<PollSummary, "newEarthquakes">> {
    await settleDeliveries(events, deadlineMs);
    let deliveries = 0;
    let delivered = 0;
    for (const quake of quakes) {
      const attempted = recorder.attempted(quake.earthquakeId).size;
      const acknowledged = recorder.acknowledged(quake.earthquakeId).size;
      deliveries += attempted;
      delivered += acknowledged;
      if (attempted > 0) {
        console.log("Delivered earthquake", {
          earthquakeId: quake.earthquakeId,
          subscriptions: attempted,
          acknowledged,
        });
      }
    }
    recorder.forget(quakes.map((q) => q.earthquakeId));
    return { deliveries, delivered, failed: deliveries - delivered };
  }

  async function runPollCycle(now: Date = new Date()): Promise<PollSummary> {
    const detection = await detectNewEarthquakes({
      fetchImpl: getFetchImpl(),
    });
    await emitAll(detection.newEarthquakes);
    // Commit the dedup cursor once the SDK holds the events, before waiting on
    // delivery: retries can take about 8 minutes, and the next poll (5 minutes
    // later, on another instance) would otherwise emit them again. Delivery is
    // the SDK's job from here; an earthquake it abandons is not polled again.
    await commitCursor({
      previous: detection.cursor,
      newlySeenIds: detection.newEarthquakes.map((q) => q.earthquakeId),
      pollAt: now.toISOString(),
    });
    const counts = await settleAndCount(detection.newEarthquakes);
    console.log("Poll cycle", {
      newEarthquakes: detection.newEarthquakes.length,
      ...counts,
    });
    return { newEarthquakes: detection.newEarthquakes.length, ...counts };
  }

  async function handleEmitTest(
    event: APIGatewayProxyEvent,
  ): Promise<APIGatewayProxyResult> {
    if (event.httpMethod.toUpperCase() !== "POST") {
      return json(405, { error: "POST only" });
    }
    let body: { earthquake?: unknown };
    try {
      body = JSON.parse(event.body ?? "{}") as { earthquake?: unknown };
    } catch {
      return json(400, { error: "body must be JSON" });
    }
    const parsed = earthquakeDetectedDataSchema.safeParse(body.earthquake);
    if (!parsed.success) {
      return json(400, { error: "earthquake required" });
    }
    // Test-only and synchronous, so it waits only as long as API Gateway allows.
    await emitAll([parsed.data]);
    const counts = await settleAndCount([parsed.data], REQUEST_SETTLE_DEADLINE_MS);
    return json(200, { delivered: counts.delivered > 0, count: counts.delivered });
  }

  const handler = async (
    event: unknown,
  ): Promise<APIGatewayProxyResult | void> => {
    if (isApiGatewayEvent(event)) {
      if ((event.path || "").includes("/emit-test-event")) {
        return handleEmitTest(event);
      }
      return mcpHandler(event);
    }
    // EventBridge scheduled tick: run the poll cycle.
    await runPollCycle();
  };

  return { events, handler, runPollCycle };
}

const JSON_HEADERS = { "Content-Type": "application/json" } as const;

function json(statusCode: number, body: unknown): APIGatewayProxyResult {
  return { statusCode, headers: JSON_HEADERS, body: JSON.stringify(body) };
}

function isApiGatewayEvent(event: unknown): event is APIGatewayProxyEvent {
  return (
    typeof event === "object" &&
    event !== null &&
    "httpMethod" in event &&
    typeof (event as APIGatewayProxyEvent).httpMethod === "string"
  );
}

/** The Lambda instance's server, created lazily so importing this module has no side effects. */
let instance: UsgsServer | undefined;

/** Lambda entry point (dual trigger). */
export const handler = async (
  event: unknown,
): Promise<APIGatewayProxyResult | void> => {
  instance ??= createUsgsServer();
  return instance.handler(event);
};
