/**
 * Unit tests for the Subscription Manager customer registration logic
 * (task 10.1).
 *
 * Every side effect is replaced via the module's `setXForTesting` seams — the
 * MCP `events/subscribe` call, the Data API subscription store, the Data API
 * existing-subscriptions loader, and `sleep` — so these tests exercise the real
 * registration logic (DynamoDB Stream parsing, per-subscription `whsec_` secret
 * generation, target construction, partial-failure retry, idempotency) without
 * SigV4 signing, networking, AWS access, or real timers.
 *
 * Covered (Requirements 8.1, 8.3, 14.6):
 * - registers a new customer on BOTH MCP servers with the right event names,
 *   filter params / schedule, a freshly generated per-subscription `whsec_`
 *   secret in delivery.secret, and stores the records (with plaintext secret)
 *   via the Data API,
 * - the two servers get DIFFERENT generated secrets,
 * - partial failure: when MCP Server 2's subscribe fails, Server 1 is still
 *   created and the failure is retried (then surfaced) without re-doing Server
 *   1,
 * - a transient Data API store failure is retried then succeeds,
 * - idempotency: a customer that already has active subscriptions is skipped,
 * - stream parsing: non-INSERT, missing image, invalid, and inactive records
 *   are ignored; a valid INSERT is registered; a failed registration is
 *   reported as a batch item failure.
 * - deregistration: a REMOVE (or deactivation) unsubscribes each active
 *   subscription from its MCP server using the exact key it was subscribed
 *   with, marks the record expired, tolerates an already-gone subscription,
 *   and reports a failure for redrive rather than swallowing it.
 */

import type { CustomerConfig, SubscribeResult } from "@mcp-events/shared";
import { whsecSecretSchema } from "@mcp-events/shared";
import type { DynamoDBStreamEvent } from "aws-lambda";
import { marshall } from "@aws-sdk/util-dynamodb";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  type DataApiResult,
  type ExistingSubscription,
  type McpSubscribeParams,
  type McpUnsubscribeParams,
  type SubscriptionCreateBody,
  deregisterCustomer,
  handleRegistrationStream,
  parseStreamRecord,
  registerCustomer,
  setExistingSubscriptionsLoaderForTesting,
  setMcpSubscriberForTesting,
  setMcpUnsubscriberForTesting,
  setSleepForTesting,
  setSubscriptionStatusUpdaterForTesting,
  setSubscriptionStoreForTesting,
} from "./register.js";

const CUSTOMER_ID = "11111111-1111-4111-8111-111111111111";
const USGS_MCP_URL = "https://usgs-mcp.earthquake-agent.example.com/mcp";
const SCHEDULER_MCP_URL =
  "https://scheduler-mcp.earthquake-agent.example.com/mcp";
const WEBHOOK_URL = "https://webhook.earthquake-agent.example.com";
const DATA_API_URL = "https://api.earthquake-agent.example.com";

const NOW = new Date("2024-02-02T00:00:00.000Z");

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

function makeConfig(overrides: Partial<CustomerConfig> = {}): CustomerConfig {
  return {
    customerId: CUSTOMER_ID,
    displayName: "Test Customer",
    subscriptionParams: { minMagnitude: 4.5, region: "pacific" },
    briefingPrompt: "Summarize the day's seismic activity.",
    briefingSchedule: 24,
    active: true,
    createdAt: "2024-02-01T00:00:00.000Z",
    updatedAt: "2024-02-01T00:00:00.000Z",
    ...overrides,
  };
}

/** Record subscribe calls + the params they were issued with. */
interface SubscribeCall {
  serverUrl: string;
  params: McpSubscribeParams;
}

/** Record store calls + the bodies they were issued with. */
interface StoreCall {
  customerId: string;
  body: SubscriptionCreateBody;
}

/** Record unsubscribe calls + the key params they were issued with. */
interface UnsubscribeCall {
  serverUrl: string;
  params: McpUnsubscribeParams;
}

let subscribeCalls: SubscribeCall[];
let storeCalls: StoreCall[];
let unsubscribeCalls: UnsubscribeCall[];
let statusUpdates: { subscriptionId: string; status: string }[];
let sleeps: number[];

beforeEach(() => {
  subscribeCalls = [];
  storeCalls = [];
  unsubscribeCalls = [];
  statusUpdates = [];
  sleeps = [];

  process.env.DATA_API_URL = DATA_API_URL;
  process.env.USGS_MCP_URL = USGS_MCP_URL;
  process.env.SCHEDULER_MCP_URL = SCHEDULER_MCP_URL;
  process.env.WEBHOOK_URL = WEBHOOK_URL;

  // Default seams: every subscribe succeeds with a deterministic id derived
  // from the event, every store returns 201, no existing subscriptions, and
  // sleep is a no-op recorder so retries never wait on real timers.
  setMcpSubscriberForTesting((serverUrl, params) => {
    subscribeCalls.push({ serverUrl, params });
    const result: SubscribeResult = {
      subscriptionId:
        params.event === "earthquake.detected"
          ? "22222222-2222-4222-8222-222222222222"
          : "33333333-3333-4333-8333-333333333333",
      expiresAt: "2024-02-02T00:30:00.000Z",
    };
    return Promise.resolve(result);
  });
  setSubscriptionStoreForTesting((customerId, body) => {
    storeCalls.push({ customerId, body });
    const result: DataApiResult = { statusCode: 201, body: "" };
    return Promise.resolve(result);
  });
  setExistingSubscriptionsLoaderForTesting(() => Promise.resolve([]));
  setMcpUnsubscriberForTesting((serverUrl, params) => {
    unsubscribeCalls.push({ serverUrl, params });
    return Promise.resolve("unsubscribed");
  });
  setSubscriptionStatusUpdaterForTesting((subscriptionId, status) => {
    statusUpdates.push({ subscriptionId, status });
    return Promise.resolve({ statusCode: 200, body: "" });
  });
  setSleepForTesting(async (ms) => {
    sleeps.push(ms);
  });
});

afterEach(() => {
  setMcpSubscriberForTesting(undefined);
  setSubscriptionStoreForTesting(undefined);
  setExistingSubscriptionsLoaderForTesting(undefined);
  setMcpUnsubscriberForTesting(undefined);
  setSubscriptionStatusUpdaterForTesting(undefined);
  setSleepForTesting(undefined);
  delete process.env.DATA_API_URL;
  delete process.env.USGS_MCP_URL;
  delete process.env.SCHEDULER_MCP_URL;
  delete process.env.WEBHOOK_URL;
});

// ---------------------------------------------------------------------------
// registerCustomer — happy path
// ---------------------------------------------------------------------------

describe("registerCustomer", () => {
  it("subscribes on both MCP servers with the right params and stores both records", async () => {
    const result = await registerCustomer(makeConfig(), NOW);

    expect(result.success).toBe(true);
    expect(result.customerId).toBe(CUSTOMER_ID);
    expect(result.outcomes.map((o) => o.status)).toEqual([
      "created",
      "created",
    ]);

    // Both servers were subscribed, in order: USGS then Scheduler.
    expect(subscribeCalls).toHaveLength(2);
    const [usgs, scheduler] = subscribeCalls;

    expect(usgs.serverUrl).toBe(USGS_MCP_URL);
    expect(usgs.params.event).toBe("earthquake.detected");
    expect(usgs.params.customerId).toBe(CUSTOMER_ID);
    expect(usgs.params.delivery.url).toBe(`${WEBHOOK_URL}/webhook/${CUSTOMER_ID}`);
    expect(usgs.params.inputSchema).toEqual({
      minMagnitude: 4.5,
      region: "pacific",
    });
    // The supplied secret is a valid, freshly generated whsec_ value.
    expect(
      whsecSecretSchema.safeParse(usgs.params.delivery.secret).success,
    ).toBe(true);

    expect(scheduler.serverUrl).toBe(SCHEDULER_MCP_URL);
    expect(scheduler.params.event).toBe("briefing.trigger");
    expect(scheduler.params.inputSchema).toEqual({ intervalHours: 24 });
    expect(
      whsecSecretSchema.safeParse(scheduler.params.delivery.secret).success,
    ).toBe(true);

    // Both records were stored with the PLAINTEXT secret (the Data API encrypts
    // at its storage boundary) and the server-returned subscriptionId/expiresAt.
    expect(storeCalls).toHaveLength(2);
    const usgsStore = storeCalls.find(
      (c) => c.body.eventName === "earthquake.detected",
    )!;
    expect(usgsStore.customerId).toBe(CUSTOMER_ID);
    expect(usgsStore.body.subscriptionId).toBe(
      "22222222-2222-4222-8222-222222222222",
    );
    expect(usgsStore.body.serverEndpoint).toBe(USGS_MCP_URL);
    expect(usgsStore.body.callbackUrl).toBe(`${WEBHOOK_URL}/webhook/${CUSTOMER_ID}`);
    expect(usgsStore.body.filterParams).toEqual({
      minMagnitude: 4.5,
      region: "pacific",
    });
    expect(usgsStore.body.status).toBe("active");
    expect(usgsStore.body.expiresAt).toBe("2024-02-02T00:30:00.000Z");
    expect(usgsStore.body.createdAt).toBe(NOW.toISOString());
    // The stored body carries plaintext secret, never encryptedSecret.
    expect(usgsStore.body).toHaveProperty("secret");
    expect(usgsStore.body).not.toHaveProperty("encryptedSecret");
    expect(usgsStore.body.secret).toBe(usgs.params.delivery.secret);

    const schedulerStore = storeCalls.find(
      (c) => c.body.eventName === "briefing.trigger",
    )!;
    expect(schedulerStore.body.schedule).toBe(24);
    expect(schedulerStore.body.secret).toBe(scheduler.params.delivery.secret);
  });

  it("generates a distinct per-subscription secret for each server", async () => {
    await registerCustomer(makeConfig(), NOW);

    const [usgs, scheduler] = subscribeCalls;
    expect(usgs.params.delivery.secret).not.toBe(
      scheduler.params.delivery.secret,
    );
  });

  it("omits unset filter params from the USGS inputSchema (deliver-all)", async () => {
    await registerCustomer(makeConfig({ subscriptionParams: {} }), NOW);

    const usgs = subscribeCalls.find(
      (c) => c.params.event === "earthquake.detected",
    )!;
    expect(usgs.params.inputSchema).toEqual({});
  });
});

// ---------------------------------------------------------------------------
// Partial failure + retry
// ---------------------------------------------------------------------------

describe("registerCustomer partial failure", () => {
  it("creates Server 1 but reports Server 2 failed after retries, without re-doing Server 1", async () => {
    setMcpSubscriberForTesting((serverUrl, params) => {
      subscribeCalls.push({ serverUrl, params });
      if (params.event === "briefing.trigger") {
        return Promise.reject(new Error("scheduler unavailable"));
      }
      return Promise.resolve({
        subscriptionId: "22222222-2222-4222-8222-222222222222",
        expiresAt: "2024-02-02T00:30:00.000Z",
      });
    });

    const result = await registerCustomer(makeConfig(), NOW);

    expect(result.success).toBe(false);
    const usgsOutcome = result.outcomes.find((o) => o.server === "usgs")!;
    const schedulerOutcome = result.outcomes.find(
      (o) => o.server === "scheduler",
    )!;
    expect(usgsOutcome.status).toBe("created");
    expect(schedulerOutcome.status).toBe("failed");
    expect(schedulerOutcome.error).toMatch(/scheduler unavailable/);

    // USGS subscribed exactly once (not re-done); scheduler subscribe was
    // attempted 3 times (1 + 2 retries) with 1s/5s backoff.
    const usgsAttempts = subscribeCalls.filter(
      (c) => c.params.event === "earthquake.detected",
    );
    const schedulerAttempts = subscribeCalls.filter(
      (c) => c.params.event === "briefing.trigger",
    );
    expect(usgsAttempts).toHaveLength(1);
    expect(schedulerAttempts).toHaveLength(3);
    expect(sleeps).toEqual([1000, 5000]);

    // Only the USGS record was stored.
    expect(storeCalls).toHaveLength(1);
    expect(storeCalls[0].body.eventName).toBe("earthquake.detected");
  });

  it("retries a transient Data API store failure then succeeds", async () => {
    let usgsStoreAttempts = 0;
    setSubscriptionStoreForTesting((customerId, body) => {
      storeCalls.push({ customerId, body });
      if (body.eventName === "earthquake.detected") {
        usgsStoreAttempts += 1;
        if (usgsStoreAttempts === 1) {
          return Promise.resolve({ statusCode: 500, body: "boom" });
        }
      }
      return Promise.resolve({ statusCode: 201, body: "" });
    });

    const result = await registerCustomer(makeConfig(), NOW);

    expect(result.success).toBe(true);
    // The USGS subscribe happened once; the store was retried (2 attempts).
    const usgsSubscribes = subscribeCalls.filter(
      (c) => c.params.event === "earthquake.detected",
    );
    expect(usgsSubscribes).toHaveLength(1);
    expect(usgsStoreAttempts).toBe(2);
    // Both stores carried the SAME subscriptionId across the retry (no orphan).
    const usgsStores = storeCalls.filter(
      (c) => c.body.eventName === "earthquake.detected",
    );
    expect(usgsStores).toHaveLength(2);
    expect(usgsStores[0].body.subscriptionId).toBe(
      usgsStores[1].body.subscriptionId,
    );
  });
});

// ---------------------------------------------------------------------------
// Idempotency
// ---------------------------------------------------------------------------

describe("registerCustomer idempotency", () => {
  it("skips a server that already has an active subscription", async () => {
    const existing: ExistingSubscription[] = [
      { eventName: "earthquake.detected", status: "active" },
    ];
    setExistingSubscriptionsLoaderForTesting(() => Promise.resolve(existing));

    const result = await registerCustomer(makeConfig(), NOW);

    expect(result.success).toBe(true);
    const usgsOutcome = result.outcomes.find((o) => o.server === "usgs")!;
    const schedulerOutcome = result.outcomes.find(
      (o) => o.server === "scheduler",
    )!;
    expect(usgsOutcome.status).toBe("skipped-existing");
    expect(schedulerOutcome.status).toBe("created");

    // Only the scheduler was subscribed/stored.
    expect(subscribeCalls).toHaveLength(1);
    expect(subscribeCalls[0].params.event).toBe("briefing.trigger");
    expect(storeCalls).toHaveLength(1);
  });

  it("still creates when the existing-subscriptions read fails", async () => {
    setExistingSubscriptionsLoaderForTesting(() =>
      Promise.reject(new Error("data api down")),
    );

    const result = await registerCustomer(makeConfig(), NOW);

    expect(result.success).toBe(true);
    expect(subscribeCalls).toHaveLength(2);
  });
});

// ---------------------------------------------------------------------------
// parseStreamRecord
// ---------------------------------------------------------------------------

describe("parseStreamRecord", () => {
  function streamRecord(
    config: CustomerConfig,
    eventName: "INSERT" | "MODIFY" | "REMOVE" = "INSERT",
  ): DynamoDBStreamEvent["Records"][number] {
    return {
      eventName,
      dynamodb: {
        SequenceNumber: "seq-1",
        NewImage: marshall(config) as never,
      },
    } as DynamoDBStreamEvent["Records"][number];
  }

  it("parses a valid active INSERT into a register action", () => {
    const config = makeConfig();
    const parsed = parseStreamRecord(streamRecord(config));
    expect(parsed).toEqual({ action: "register", config });
  });

  it("parses a MODIFY with active config into a register action", () => {
    const config = makeConfig();
    expect(
      parseStreamRecord(streamRecord(config, "MODIFY")),
    ).toEqual({ action: "register", config });
  });

  it("parses a REMOVE into a deregister action", () => {
    const config = makeConfig();
    const record = {
      eventName: "REMOVE",
      dynamodb: {
        SequenceNumber: "seq-1",
        OldImage: marshall(config) as never,
      },
    } as DynamoDBStreamEvent["Records"][number];
    expect(parseStreamRecord(record)).toEqual({ action: "deregister", customerId: config.customerId });
  });

  it("skips a record with no NewImage", () => {
    const record = {
      eventName: "INSERT",
      dynamodb: { SequenceNumber: "seq-1" },
    } as DynamoDBStreamEvent["Records"][number];
    expect(parseStreamRecord(record)).toEqual({ action: "skip" });
  });

  it("parses an inactive (soft-deleted) customer as deregister", () => {
    const config = makeConfig({ active: false });
    expect(
      parseStreamRecord(streamRecord(config)),
    ).toEqual({ action: "deregister", customerId: config.customerId });
  });

  it("skips a structurally invalid image", () => {
    const record = {
      eventName: "INSERT",
      dynamodb: {
        SequenceNumber: "seq-1",
        NewImage: marshall({ customerId: "not-a-uuid" }) as never,
      },
    } as DynamoDBStreamEvent["Records"][number];
    expect(parseStreamRecord(record)).toEqual({ action: "skip" });
  });
});

// ---------------------------------------------------------------------------
// handleRegistrationStream
// ---------------------------------------------------------------------------

describe("handleRegistrationStream", () => {
  function insertEvent(config: CustomerConfig): DynamoDBStreamEvent {
    return {
      Records: [
        {
          eventName: "INSERT",
          dynamodb: {
            SequenceNumber: "seq-1",
            NewImage: marshall(config) as never,
          },
        },
      ],
    } as DynamoDBStreamEvent;
  }

  it("registers a new customer and reports no batch item failures on success", async () => {
    const result = await handleRegistrationStream(
      insertEvent(makeConfig()),
      NOW,
    );
    expect(result.batchItemFailures).toEqual([]);
    expect(subscribeCalls).toHaveLength(2);
  });

  it("reports a batch item failure when registration fails", async () => {
    setMcpSubscriberForTesting(() =>
      Promise.reject(new Error("server unavailable")),
    );

    const result = await handleRegistrationStream(
      insertEvent(makeConfig()),
      NOW,
    );
    expect(result.batchItemFailures).toEqual([{ itemIdentifier: "seq-1" }]);
  });

  it("skips non-applicable records without failing the batch", async () => {
    const event = {
      Records: [
        {
          eventName: "INSERT",
          dynamodb: {
            SequenceNumber: "seq-2",
            NewImage: marshall({ customerId: "not-a-uuid" }) as never,
          },
        },
      ],
    } as DynamoDBStreamEvent;

    const result = await handleRegistrationStream(event, NOW);
    expect(result.batchItemFailures).toEqual([]);
    expect(subscribeCalls).toHaveLength(0);
  });
});

// ---------------------------------------------------------------------------
// deregisterCustomer
// ---------------------------------------------------------------------------

describe("deregisterCustomer", () => {
  const CALLBACK = `${WEBHOOK_URL}/webhook`;
  const USGS_SUB = "sub_usgs000000000001";
  const SCHED_SUB = "sub_sched00000000001";

  /** Records shaped like the Data API returns them for a registered customer. */
  function activeRecords(): ExistingSubscription[] {
    return [
      {
        subscriptionId: USGS_SUB,
        eventName: "earthquake.detected",
        status: "active",
        callbackUrl: CALLBACK,
        // maxDepthKm is absent: it must not appear in the reproduced key.
        filterParams: { minMagnitude: 4.5, region: "pacific" },
      },
      {
        subscriptionId: SCHED_SUB,
        eventName: "briefing.trigger",
        status: "active",
        callbackUrl: CALLBACK,
        schedule: 4,
      },
    ];
  }

  it("unsubscribes each active subscription with its exact key and marks it expired", async () => {
    setExistingSubscriptionsLoaderForTesting(() => Promise.resolve(activeRecords()));

    const result = await deregisterCustomer(CUSTOMER_ID);

    expect(result.success).toBe(true);
    // The server keys a subscription on (principal, delivery.url, name,
    // params), so each call must reproduce what events/subscribe sent.
    expect(unsubscribeCalls).toEqual([
      {
        serverUrl: USGS_MCP_URL,
        params: {
          event: "earthquake.detected",
          deliveryUrl: CALLBACK,
          inputSchema: { minMagnitude: 4.5, region: "pacific" },
          customerId: CUSTOMER_ID,
        },
      },
      {
        serverUrl: SCHEDULER_MCP_URL,
        params: {
          event: "briefing.trigger",
          deliveryUrl: CALLBACK,
          inputSchema: { intervalHours: 4 },
          customerId: CUSTOMER_ID,
        },
      },
    ]);
    expect(statusUpdates).toEqual([
      { subscriptionId: USGS_SUB, status: "expired" },
      { subscriptionId: SCHED_SUB, status: "expired" },
    ]);
  });

  it("reproduces the same key registration subscribed with", async () => {
    // Register, then deregister from the records registration stored. If the
    // two paths disagree on the params, unsubscribe misses the subscription
    // and it keeps delivering until TTL — the bug this guards against.
    const config = makeConfig();
    await registerCustomer(config, NOW);
    const stored: ExistingSubscription[] = storeCalls.map((c) => ({
      subscriptionId: c.body.subscriptionId,
      eventName: c.body.eventName,
      status: c.body.status,
      callbackUrl: c.body.callbackUrl,
      filterParams: c.body.filterParams,
      schedule: c.body.schedule,
    }));
    setExistingSubscriptionsLoaderForTesting(() => Promise.resolve(stored));

    await deregisterCustomer(config.customerId);

    expect(unsubscribeCalls).toHaveLength(2);
    for (const call of unsubscribeCalls) {
      const subscribed = subscribeCalls.find((c) => c.params.event === call.params.event);
      expect(subscribed).toBeDefined();
      expect(call.serverUrl).toBe(subscribed?.serverUrl);
      expect(call.params.deliveryUrl).toBe(subscribed?.params.delivery.url);
      expect(call.params.inputSchema).toEqual(subscribed?.params.inputSchema);
      expect(call.params.customerId).toBe(subscribed?.params.customerId);
    }
  });

  it("ignores records that are not active", async () => {
    const records = activeRecords().map((r) => ({ ...r, status: "expired" }));
    setExistingSubscriptionsLoaderForTesting(() => Promise.resolve(records));

    const result = await deregisterCustomer(CUSTOMER_ID);

    expect(result.success).toBe(true);
    expect(unsubscribeCalls).toHaveLength(0);
    expect(statusUpdates).toHaveLength(0);
  });

  it("treats a subscription the server no longer has as success", async () => {
    setExistingSubscriptionsLoaderForTesting(() => Promise.resolve(activeRecords()));
    setMcpUnsubscriberForTesting(() => Promise.resolve("not-found"));

    const result = await deregisterCustomer(CUSTOMER_ID);

    expect(result.success).toBe(true);
    expect(result.outcomes.map((o) => o.status)).toEqual(["already-gone", "already-gone"]);
    // Still marked expired, so the record reflects reality.
    expect(statusUpdates).toHaveLength(2);
  });

  it("skips a record that lacks the params to rebuild its key", async () => {
    const [usgs, sched] = activeRecords();
    const { schedule: _schedule, ...schedWithoutSchedule } = sched;
    setExistingSubscriptionsLoaderForTesting(() =>
      Promise.resolve([usgs, schedWithoutSchedule]),
    );
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const info = vi.spyOn(console, "info").mockImplementation(() => undefined);

    const result = await deregisterCustomer(CUSTOMER_ID);

    expect(result.success).toBe(true);
    expect(result.outcomes.map((o) => o.status)).toEqual(["unsubscribed", "skipped"]);
    expect(unsubscribeCalls).toHaveLength(1);
    // Benign (TTL still cleans it up), so it must not trip the log-error alarm.
    expect(warn).not.toHaveBeenCalled();
    expect(info).toHaveBeenCalledWith(
      expect.stringContaining("Cannot reproduce subscription key"),
      expect.anything(),
    );
    warn.mockRestore();
    info.mockRestore();
  });

  it("retries a transient unsubscribe failure without logging a warning", async () => {
    setExistingSubscriptionsLoaderForTesting(() => Promise.resolve([activeRecords()[1]]));
    let attempts = 0;
    setMcpUnsubscriberForTesting(() => {
      attempts += 1;
      return attempts === 1
        ? Promise.reject(new Error("server unavailable"))
        : Promise.resolve("unsubscribed");
    });
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const info = vi.spyOn(console, "info").mockImplementation(() => undefined);

    const result = await deregisterCustomer(CUSTOMER_ID);

    expect(result.success).toBe(true);
    expect(attempts).toBe(2);
    // A recovered retry must not trip the log-error alarm (WARN/ERROR).
    expect(warn).not.toHaveBeenCalled();
    expect(info).toHaveBeenCalledWith(
      expect.stringContaining("failed; retrying"),
      expect.objectContaining({ attempt: 1 }),
    );
    warn.mockRestore();
    info.mockRestore();
  });

  it("reports failure when unsubscribe keeps failing", async () => {
    setExistingSubscriptionsLoaderForTesting(() => Promise.resolve(activeRecords()));
    setMcpUnsubscriberForTesting(() => Promise.reject(new Error("server unavailable")));
    const error = vi.spyOn(console, "error").mockImplementation(() => undefined);

    const result = await deregisterCustomer(CUSTOMER_ID);

    expect(result.success).toBe(false);
    expect(result.outcomes.map((o) => o.status)).toEqual(["failed", "failed"]);
    // Not marked expired: the subscription is still live on the server.
    expect(statusUpdates).toHaveLength(0);
    expect(error).toHaveBeenCalled();
    error.mockRestore();
  });
});

describe("handleRegistrationStream deregistration", () => {
  function removeEvent(config: CustomerConfig): DynamoDBStreamEvent {
    return {
      Records: [
        {
          eventName: "REMOVE",
          dynamodb: { SequenceNumber: "seq-9", OldImage: marshall(config) as never },
        },
      ],
    };
  }

  it("unsubscribes a removed customer and reports no failures", async () => {
    setExistingSubscriptionsLoaderForTesting(() =>
      Promise.resolve([
        {
          subscriptionId: "sub_sched00000000001",
          eventName: "briefing.trigger",
          status: "active",
          callbackUrl: `${WEBHOOK_URL}/webhook`,
          schedule: 24,
        },
      ]),
    );

    const result = await handleRegistrationStream(removeEvent(makeConfig()), NOW);

    expect(result.batchItemFailures).toEqual([]);
    expect(unsubscribeCalls).toHaveLength(1);
  });

  it("redrives the record when a subscription could not be torn down", async () => {
    setExistingSubscriptionsLoaderForTesting(() =>
      Promise.resolve([
        {
          subscriptionId: "sub_sched00000000001",
          eventName: "briefing.trigger",
          status: "active",
          schedule: 24,
        },
      ]),
    );
    setMcpUnsubscriberForTesting(() => Promise.reject(new Error("server unavailable")));
    const error = vi.spyOn(console, "error").mockImplementation(() => undefined);

    const result = await handleRegistrationStream(removeEvent(makeConfig()), NOW);

    expect(result.batchItemFailures).toEqual([{ itemIdentifier: "seq-9" }]);
    error.mockRestore();
  });

  it("redrives the record when the customer's subscriptions cannot be listed", async () => {
    // Proceeding with an empty list would silently leave every subscription
    // delivering, so a read failure must not be swallowed here.
    setExistingSubscriptionsLoaderForTesting(() =>
      Promise.reject(new Error("Data API GET subscriptions returned 503")),
    );
    const error = vi.spyOn(console, "error").mockImplementation(() => undefined);

    const result = await handleRegistrationStream(removeEvent(makeConfig()), NOW);

    expect(result.batchItemFailures).toEqual([{ itemIdentifier: "seq-9" }]);
    expect(unsubscribeCalls).toHaveLength(0);
    error.mockRestore();
  });
});
