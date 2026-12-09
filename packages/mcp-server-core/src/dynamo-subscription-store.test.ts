/**
 * Unit tests for the DynamoDB `WebhookSubscriptionStore`. DynamoDB and KMS are
 * mocked with `aws-sdk-client-mock`; KMS "encrypts" by base64-wrapping, so a
 * record round-trips through `put` and `get` without AWS.
 */

import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DecryptCommand, EncryptCommand, KMSClient } from "@aws-sdk/client-kms";
import {
  DeleteCommand,
  DynamoDBDocumentClient,
  GetCommand,
  QueryCommand,
  UpdateCommand,
} from "@aws-sdk/lib-dynamodb";
import type { WebhookSubscriptionRecord } from "@modelcontextprotocol/server/ext/events";
import { mockClient } from "aws-sdk-client-mock";
import { afterAll, afterEach, beforeEach, describe, expect, it } from "vitest";

import { setDocumentClientForTesting, setKmsClientForTesting } from "./clients.js";
import { DynamoDBWebhookSubscriptionStore } from "./dynamo-subscription-store.js";

const ddbMock = mockClient(DynamoDBDocumentClient);
const kmsMock = mockClient(KMSClient);

const RECORD: WebhookSubscriptionRecord = {
  id: "sub_abcdefghijklmnopqrstuv",
  principal: "arn:aws:sts::123456789012:assumed-role/SubscriptionManagerRole",
  name: "earthquake.detected",
  arguments: { minMagnitude: 4.5, customerId: "11111111-1111-4111-8111-111111111111" },
  url: "https://webhook.example.com/webhook/11111111-1111-4111-8111-111111111111",
  secret: `whsec_${Buffer.alloc(32, 1).toString("base64")}`,
  previousSecret: { secret: `whsec_${Buffer.alloc(32, 2).toString("base64")}`, expiresAt: 1_700_000_100_000 },
  expiresAt: 1_700_007_200_000,
  createdAt: 1_700_000_000_000,
};

/** The item `put` would have written for `RECORD`, as DynamoDB returns it. */
function storedItem(extra: Record<string, unknown> = {}): Record<string, unknown> {
  const update = ddbMock.commandCalls(UpdateCommand)[0].args[0].input;
  const values = update.ExpressionAttributeValues!;
  return {
    subscriptionId: RECORD.id,
    principal: values[":principal"],
    eventName: values[":eventName"],
    arguments: values[":arguments"],
    callbackUrl: values[":url"],
    encryptedSecret: values[":secret"],
    expiresAt: values[":expiresAt"],
    createdAt: values[":createdAt"],
    ttl: values[":ttl"],
    ...extra,
  };
}

beforeEach(() => {
  ddbMock.reset();
  kmsMock.reset();
  setDocumentClientForTesting(DynamoDBDocumentClient.from(new DynamoDBClient({})));
  setKmsClientForTesting(new KMSClient({}));
  process.env.SUBSCRIPTIONS_TABLE_NAME = "subs";
  process.env.SUBSCRIPTION_SECRET_KEY_ID = "arn:aws:kms:us-west-2:123456789012:key/k";
  kmsMock.on(EncryptCommand).callsFake((input: { Plaintext: Uint8Array }) => ({
    CiphertextBlob: Buffer.from(Buffer.from(input.Plaintext).toString("base64")),
  }));
  kmsMock.on(DecryptCommand).callsFake((input: { CiphertextBlob: Uint8Array }) => ({
    Plaintext: Buffer.from(Buffer.from(input.CiphertextBlob).toString(), "base64"),
  }));
});

afterEach(() => {
  setDocumentClientForTesting(undefined);
  setKmsClientForTesting(undefined);
});

afterAll(() => {
  ddbMock.restore();
  kmsMock.restore();
});

describe("DynamoDBWebhookSubscriptionStore", () => {
  it("writes with UpdateItem, so app attributes on the item survive, and never stores a plaintext secret", async () => {
    ddbMock.on(UpdateCommand).resolves({});
    await new DynamoDBWebhookSubscriptionStore().put(RECORD);

    const input = ddbMock.commandCalls(UpdateCommand)[0].args[0].input;
    expect(input.Key).toEqual({ subscriptionId: RECORD.id });
    expect(input.UpdateExpression).not.toContain("lastDeliveredAt");
    expect(JSON.stringify(input)).not.toContain(RECORD.secret);
    expect(input.ExpressionAttributeValues![":ttl"]).toBe(Math.floor(RECORD.expiresAt / 1000) + 3600);
    expect(kmsMock.commandCalls(EncryptCommand)[0].args[0].input.EncryptionContext).toEqual({
      subscriptionId: RECORD.id,
    });
  });

  it("round-trips a record, previous secret included, through put and get", async () => {
    ddbMock.on(UpdateCommand).resolves({});
    const store = new DynamoDBWebhookSubscriptionStore();
    await store.put(RECORD);
    ddbMock.on(GetCommand).resolves({ Item: storedItem() });

    expect(await store.get(RECORD.id)).toEqual(RECORD);
  });

  it("lists every page by event name, with the app's lastDeliveredAt, skipping pre-SEP items", async () => {
    ddbMock.on(UpdateCommand).resolves({});
    const store = new DynamoDBWebhookSubscriptionStore();
    await store.put(RECORD);
    const legacy = { subscriptionId: "legacy\u0000key", id: "sub_old", eventName: "earthquake.detected", params: "{}" };
    ddbMock
      .on(QueryCommand)
      .resolvesOnce({ Items: [storedItem({ lastDeliveredAt: "2026-01-01T00:00:00.000Z" }), legacy], LastEvaluatedKey: { k: 1 } })
      .resolvesOnce({ Items: [storedItem()] });

    const listed = [];
    for await (const stored of store.list("earthquake.detected")) listed.push(stored);

    expect(listed).toEqual([
      { record: RECORD, lastDeliveredAt: "2026-01-01T00:00:00.000Z" },
      { record: RECORD },
    ]);
    const queries = ddbMock.commandCalls(QueryCommand).map((c) => c.args[0].input);
    expect(queries.map((q) => q.ExclusiveStartKey)).toEqual([undefined, { k: 1 }]);
    expect(queries[0].IndexName).toBe("eventName-index");
  });

  it("reports whether delete removed a record", async () => {
    const store = new DynamoDBWebhookSubscriptionStore();
    ddbMock.on(DeleteCommand).resolvesOnce({ Attributes: { subscriptionId: RECORD.id } }).resolvesOnce({});
    expect(await store.delete(RECORD.id)).toBe(true);
    expect(await store.delete(RECORD.id)).toBe(false);
  });

  it("records a delivery only on an item that still exists", async () => {
    const store = new DynamoDBWebhookSubscriptionStore();
    const conditional = Object.assign(new Error("gone"), { name: "ConditionalCheckFailedException" });
    ddbMock.on(UpdateCommand).resolvesOnce({}).rejectsOnce(conditional);

    expect(await store.markDelivered(RECORD.id, "2026-01-01T00:00:00.000Z")).toBe(true);
    expect(await store.markDelivered(RECORD.id, "2026-01-01T00:00:00.000Z")).toBe(false);
    expect(ddbMock.commandCalls(UpdateCommand)[0].args[0].input.ConditionExpression).toBe(
      "attribute_exists(subscriptionId)",
    );
  });
});
