/**
 * MCP Server 2 (Message Scheduler) Lambda handler, built on the MCP SDK's
 * Events extension (SEP-3415).
 *
 * `briefing.trigger` is an emit-only event type offered for webhook delivery
 * only. The SDK serves `events/list`, `events/subscribe` (including the
 * endpoint verification handshake) and `events/unsubscribe`, keeps webhook
 * subscriptions in the DynamoDB store, and signs and delivers each emitted
 * trigger. Each trigger is for one customer: `match` routes it to the
 * subscriptions whose `customerId` argument names that customer.
 *
 * Dual-triggered:
 * 1. EventBridge: the schedule check. It reads the stored subscriptions, finds
 *    the customers whose `intervalHours` has elapsed since their last
 *    acknowledged delivery, emits one trigger per due customer, waits for the
 *    deliveries to settle, and records `lastDeliveredAt` on each subscription
 *    that acknowledged.
 * 2. API Gateway: the MCP protocol (via the SDK's HTTP handler), the manual
 *    trigger route (`POST /trigger-briefing/{customerId}`) and the
 *    `POST /emit-test-event` route the integration tests use.
 * 3. Async self-invocation (`{ kind: "manual-briefing", ... }`): the manual
 *    trigger route answers 202 at once and hands the emit to this path, which
 *    can wait out the SDK's full retry schedule (about 8 minutes). API Gateway
 *    would cut the request at 29 s, and a delivery still retrying when the
 *    handler returns is lost once Lambda freezes the instance.
 */

import { randomUUID } from "node:crypto";

import { InvokeCommand, LambdaClient } from "@aws-sdk/client-lambda";

import type { BriefingTriggerData } from "@mcp-events/shared";
import {
  EVENT_NAME_BRIEFING_TRIGGER,
  briefingTriggerDataSchema,
  customerIdSchema,
} from "@mcp-events/shared";
import type { AppSubscriptionStore } from "@mcp-events/mcp-server-core";
import {
  DeliveryRecorder,
  DynamoDBWebhookSubscriptionStore,
  REQUEST_SETTLE_DEADLINE_MS,
  createMcpLambdaHandler,
  logEventsError,
  principalOf,
  settleDeliveries,
} from "@mcp-events/mcp-server-core";
import { McpServer } from "@modelcontextprotocol/server";
import type { EmitOnlyEventHandle } from "@modelcontextprotocol/server/ext/events";
import { EventsExtension } from "@modelcontextprotocol/server/ext/events";
import type { APIGatewayProxyEvent, APIGatewayProxyResult } from "aws-lambda";
import * as z from "zod";

/** How long a granted webhook subscription lives without a refresh. */
export const WEBHOOK_TTL_MS = 2 * 60 * 60 * 1000;

/**
 * Subscription arguments for `briefing.trigger`: the briefing interval, and the
 * customer the subscription delivers for (the single IAM principal, the
 * Subscription Manager, subscribes on behalf of every customer).
 */
export const briefingArgumentsSchema = z.object({
  intervalHours: z.number().int().min(1).optional().describe("Briefing interval in hours"),
  customerId: z.string().optional().describe("Customer the subscription delivers for"),
});

export interface ScheduleCheckSummary {
  activeSubscriptions: number;
  due: number;
  delivered: number;
  failed: number;
}

export interface ManualTriggerResult {
  eventId: string;
  delivered: boolean;
}

/** The async self-invocation payload that carries a manual trigger. */
export interface ManualBriefingInvocation {
  kind: "manual-briefing";
  eventId: string;
  customerId: string;
  scheduledTime: string;
  reason?: string;
}

/** Starts an async invocation of this function with `payload`. */
export type InvokeSelfAsync = (payload: ManualBriefingInvocation) => Promise<void>;

/** Default {@link InvokeSelfAsync}: `InvocationType: Event` on this function's own name. */
const invokeSelfAsync: InvokeSelfAsync = async (payload) => {
  const functionName = process.env.AWS_LAMBDA_FUNCTION_NAME;
  if (!functionName) throw new Error("AWS_LAMBDA_FUNCTION_NAME is not set");
  lambdaClient ??= new LambdaClient({});
  await lambdaClient.send(
    new InvokeCommand({
      FunctionName: functionName,
      InvocationType: "Event",
      Payload: new TextEncoder().encode(JSON.stringify(payload)),
    }),
  );
};
let lambdaClient: LambdaClient | undefined;

function isManualBriefingInvocation(event: unknown): event is ManualBriefingInvocation {
  return (
    typeof event === "object" &&
    event !== null &&
    (event as { kind?: unknown }).kind === "manual-briefing"
  );
}

/** What one scheduler instance exposes: its Lambda entry point and the paths it runs. */
export interface SchedulerServer {
  events: EventsExtension;
  handler: (event: unknown) => Promise<APIGatewayProxyResult | void>;
  runScheduleCheck(now?: Date): Promise<ScheduleCheckSummary>;
  triggerBriefingForCustomer(
    customerId: string,
    reason: string | undefined,
    options?: { now?: Date; eventId?: string; deadlineMs?: number },
  ): Promise<ManualTriggerResult>;
}

/** Wire the server around a store and a delivery recorder (injectable for tests). */
export function createSchedulerServer(
  options: {
    store?: AppSubscriptionStore;
    recorder?: DeliveryRecorder;
    invokeAsync?: InvokeSelfAsync;
  } = {},
): SchedulerServer {
  const invokeAsync = options.invokeAsync ?? invokeSelfAsync;
  const store = options.store ?? new DynamoDBWebhookSubscriptionStore();
  const recorder = options.recorder ?? new DeliveryRecorder();

  const events = new EventsExtension({
    webhookTtlMs: WEBHOOK_TTL_MS,
    webhookSender: recorder.sender,
    webhookStore: store,
    getPrincipal: principalOf,
    onerror: logEventsError,
  });

  const triggers: EmitOnlyEventHandle<BriefingTriggerData> = events.registerEvent(
    EVENT_NAME_BRIEFING_TRIGGER,
    {
      description:
        "Emitted per customer schedule to trigger earthquake briefing generation",
      emitOnly: true,
      inputSchema: briefingArgumentsSchema,
      payloadSchema: briefingTriggerDataSchema,
      // Poll would read a per-instance buffer and push needs a held-open stream;
      // neither works on Lambda behind API Gateway, so webhook is the only mode.
      delivery: { poll: false, push: false },
      // Subscribers never resume from a cursor, and each Lambda instance has its
      // own emit buffer, so there is nothing to replay. Without this, every cold
      // instance follows its first delivery to an older subscription with a gap.
      replay: false,
      // A trigger is for one customer.
      match: (_ctx, event, args) => args.customerId === event.data.customerId,
    },
  );

  const mcpHandler = createMcpLambdaHandler(
    () =>
      new McpServer(
        { name: "scheduler-briefing", version: "1.0.0" },
        { extensions: [events] },
      ),
  );

  /** Emit one trigger per entry, wait for delivery, and return who acknowledged each. */
  async function emitTriggers(
    triggersToSend: { eventId: string; data: BriefingTriggerData }[],
    deadlineMs?: number,
  ): Promise<Map<string, ReadonlySet<string>>> {
    for (const { eventId, data } of triggersToSend) {
      await triggers.emit({ eventId, timestamp: data.scheduledTime, data });
    }
    await settleDeliveries(events, deadlineMs);
    const acknowledged = new Map<string, ReadonlySet<string>>();
    for (const { eventId } of triggersToSend) {
      acknowledged.set(eventId, new Set(recorder.acknowledged(eventId)));
    }
    recorder.forget(acknowledged.keys());
    return acknowledged;
  }

  async function runScheduleCheck(
    now: Date = new Date(),
  ): Promise<ScheduleCheckSummary> {
    const nowMs = now.getTime();
    const scheduledTime = now.toISOString();
    let active = 0;
    // Due subscriptions, grouped by customer: one trigger per customer.
    const dueByCustomer = new Map<string, string[]>();

    for await (const { record, lastDeliveredAt } of store.list(
      EVENT_NAME_BRIEFING_TRIGGER,
    )) {
      if (record.expiresAt <= nowMs) continue;
      active += 1;
      const args = briefingArgumentsSchema.safeParse(record.arguments);
      if (!args.success || args.data.intervalHours === undefined) continue;
      const { intervalHours, customerId } = args.data;
      if (lastDeliveredAt !== undefined) {
        const elapsed = nowMs - Date.parse(lastDeliveredAt);
        if (elapsed < intervalHours * 60 * 60 * 1000) continue;
      }
      if (customerId === undefined) {
        console.warn("Skipping due subscription with no customerId", {
          subscriptionId: record.id,
        });
        continue;
      }
      const ids = dueByCustomer.get(customerId) ?? [];
      ids.push(record.id);
      dueByCustomer.set(customerId, ids);
    }

    const due = [...dueByCustomer.values()].reduce((n, ids) => n + ids.length, 0);
    console.log("Schedule check", { activeSubscriptions: active, due });
    if (dueByCustomer.size === 0) {
      return { activeSubscriptions: active, due: 0, delivered: 0, failed: 0 };
    }

    const sends = [...dueByCustomer.keys()].map((customerId) => ({
      customerId,
      eventId: `${customerId}:${scheduledTime}`,
      data: {
        triggerType: "scheduled" as const,
        customerId,
        scheduledTime,
      },
    }));
    const acknowledged = await emitTriggers(sends);

    let delivered = 0;
    let failed = 0;
    for (const { customerId, eventId } of sends) {
      const acked = acknowledged.get(eventId) ?? new Set<string>();
      for (const id of dueByCustomer.get(customerId) ?? []) {
        if (acked.has(id) && (await store.markDelivered(id, scheduledTime))) {
          delivered += 1;
          console.log("Delivered briefing trigger", { customerId, subscriptionId: id });
        } else {
          failed += 1;
          console.error("Failed to deliver briefing trigger", {
            customerId,
            subscriptionId: id,
          });
        }
      }
    }
    console.log("Schedule check complete", { due, delivered, failed });
    return { activeSubscriptions: active, due, delivered, failed };
  }

  async function triggerBriefingForCustomer(
    customerId: string,
    reason: string | undefined,
    {
      now = new Date(),
      eventId = randomUUID(),
      deadlineMs,
    }: { now?: Date; eventId?: string; deadlineMs?: number } = {},
  ): Promise<ManualTriggerResult> {
    const data: BriefingTriggerData = {
      triggerType: "manual",
      customerId,
      scheduledTime: now.toISOString(),
      ...(reason !== undefined ? { reason } : {}),
    };
    const acknowledged = await emitTriggers([{ eventId, data }], deadlineMs);
    const delivered = (acknowledged.get(eventId)?.size ?? 0) > 0;
    if (!delivered) {
      console.warn("Manual trigger was not delivered to any subscription", {
        customerId,
      });
    }
    return { eventId, delivered };
  }

  async function handleManualTrigger(
    event: APIGatewayProxyEvent,
  ): Promise<APIGatewayProxyResult> {
    if (event.httpMethod.toUpperCase() !== "POST") {
      return json(405, { error: "trigger-briefing accepts POST only" });
    }
    const parsed = customerIdSchema.safeParse(triggerCustomerId(event));
    if (!parsed.success) {
      return json(400, { error: "customerId must be a valid UUID" });
    }
    const rawBody = event.body
      ? event.isBase64Encoded
        ? Buffer.from(event.body, "base64").toString("utf8")
        : event.body
      : "";
    let bodyJson: unknown;
    try {
      bodyJson = rawBody ? JSON.parse(rawBody) : undefined;
    } catch {
      bodyJson = undefined;
    }
    // Answer at once and deliver from an async invocation, which can wait out
    // the full retry schedule; see the module docblock.
    const reason = extractReason(bodyJson);
    const invocation: ManualBriefingInvocation = {
      kind: "manual-briefing",
      eventId: randomUUID(),
      customerId: parsed.data,
      scheduledTime: new Date().toISOString(),
      ...(reason !== undefined ? { reason } : {}),
    };
    await invokeAsync(invocation);
    console.log("Queued manual briefing trigger", {
      customerId: invocation.customerId,
      eventId: invocation.eventId,
    });
    return json(202, { eventId: invocation.eventId, queued: true });
  }

  async function handleEmitTest(
    event: APIGatewayProxyEvent,
  ): Promise<APIGatewayProxyResult> {
    if (event.httpMethod.toUpperCase() !== "POST") {
      return json(405, { error: "POST only" });
    }
    let body: { customerId?: unknown; reason?: unknown };
    try {
      body = JSON.parse(event.body ?? "{}") as typeof body;
    } catch {
      return json(400, { error: "body must be JSON" });
    }
    const customerId = customerIdSchema.safeParse(body.customerId);
    if (!customerId.success) {
      return json(400, { error: "customerId required" });
    }
    // Test-only and synchronous, so it waits only as long as API Gateway allows.
    const result = await triggerBriefingForCustomer(
      customerId.data,
      typeof body.reason === "string" ? body.reason : undefined,
      { deadlineMs: REQUEST_SETTLE_DEADLINE_MS },
    );
    return json(200, { delivered: result.delivered, count: result.delivered ? 1 : 0 });
  }

  const handler = async (
    event: unknown,
  ): Promise<APIGatewayProxyResult | void> => {
    if (isApiGatewayEvent(event)) {
      const path = event.path || "";
      if (path.includes("/emit-test-event")) {
        return handleEmitTest(event);
      }
      if (path.includes("/trigger-briefing/")) {
        try {
          return await handleManualTrigger(event);
        } catch (error) {
          console.error("Unhandled manual trigger error", error);
          return json(500, { error: "Internal Server Error" });
        }
      }
      // MCP protocol (events/list, events/subscribe, events/unsubscribe).
      return mcpHandler(event);
    }
    if (isManualBriefingInvocation(event)) {
      await triggerBriefingForCustomer(event.customerId, event.reason, {
        now: new Date(event.scheduledTime),
        eventId: event.eventId,
      });
      return;
    }
    // EventBridge scheduled tick: run the schedule check.
    await runScheduleCheck();
  };

  return { events, handler, runScheduleCheck, triggerBriefingForCustomer };
}

const JSON_HEADERS = { "Content-Type": "application/json" } as const;

function json(statusCode: number, body: unknown): APIGatewayProxyResult {
  return { statusCode, headers: JSON_HEADERS, body: JSON.stringify(body) };
}

function triggerCustomerId(event: APIGatewayProxyEvent): string | undefined {
  const fromParams = event.pathParameters?.customerId;
  if (fromParams) return fromParams;
  const match = /\/trigger-briefing\/([^/]+)/.exec(event.path ?? "");
  return match ? decodeURIComponent(match[1]) : undefined;
}

function extractReason(body: unknown): string | undefined {
  if (typeof body === "object" && body !== null && "reason" in body) {
    const reason = (body as { reason?: unknown }).reason;
    if (typeof reason === "string") return reason;
  }
  return undefined;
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
let instance: SchedulerServer | undefined;

/** Lambda entry point (dual trigger). */
export const handler = async (
  event: unknown,
): Promise<APIGatewayProxyResult | void> => {
  instance ??= createSchedulerServer();
  return instance.handler(event);
};
