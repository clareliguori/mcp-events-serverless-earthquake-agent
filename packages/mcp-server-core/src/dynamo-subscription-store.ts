/**
 * DynamoDB-backed `WebhookSubscriptionStore` for the MCP SDK's Events
 * extension (SEP-3415).
 *
 * The SDK keeps webhook subscriptions in this store, so they survive across
 * Lambda invocations and are shared by every concurrent instance: a subscribe
 * handled by one instance is delivered to by whichever instance runs the next
 * poll. Each record is one item keyed by its SDK-derived id (`sub_...`) in the
 * `subscriptionId` partition key; the `eventName-index` GSI serves
 * `listByName`, which the SDK calls once per emit to fan the event out.
 *
 * The webhook secret (and the previous secret during a rotation's grace window)
 * is stored KMS-encrypted with the per-stack key, bound to the subscription id
 * through the encryption context.
 *
 * `put` writes with `UpdateItem` rather than `PutItem`, so attributes the SDK
 * does not own survive its writes. The scheduler keeps `lastDeliveredAt` on the
 * item that way ({@link DynamoDBWebhookSubscriptionStore.markDelivered}), and a
 * refresh (which `put`s the record again) does not reset it.
 *
 * Items written by the pre-SEP SDK (no `principal`, `params` in place of
 * `arguments`) are skipped on read: they have ids the current SDK never
 * derives, so nothing addresses them, and DynamoDB TTL removes them.
 */

import {
  DeleteCommand,
  GetCommand,
  QueryCommand,
  UpdateCommand,
} from "@aws-sdk/lib-dynamodb";
import type {
  WebhookSubscriptionRecord,
  WebhookSubscriptionStore,
} from "@modelcontextprotocol/server/ext/events";

import {
  decryptSubscriptionSecret,
  encryptSubscriptionSecret,
} from "@mcp-events/shared";

import { getDocumentClient, getKmsClient } from "./clients.js";
import { secretKeyId, subscriptionsTableName } from "./env.js";

/** The GSI the SDK's `listByName` queries. */
const EVENT_NAME_INDEX = "eventName-index";

/**
 * How long DynamoDB keeps an item past its `expiresAt`. The SDK deletes an
 * expired record itself when it next reads it (and runs `onUnsubscribe`); TTL
 * is only the backstop for records nothing reads again, so it waits a while.
 */
const TTL_GRACE_SECONDS = 60 * 60;

/** The secrets as one encrypted blob: the current one and, while rotating, the previous one. */
interface StoredSecrets {
  secret: string;
  previousSecret?: { secret: string; expiresAt: number };
}

/** One stored subscription with the app-owned state kept on the same item. */
export interface StoredSubscription {
  record: WebhookSubscriptionRecord;
  /** ISO 8601 time of the last acknowledged delivery the app recorded, if any. */
  lastDeliveredAt?: string;
}

/**
 * The SDK's store plus the reads and writes the servers make beside it: a
 * listing that carries the app state, and recording an acknowledged delivery.
 */
export interface AppSubscriptionStore extends WebhookSubscriptionStore {
  list(name: string): AsyncIterable<StoredSubscription>;
  markDelivered(id: string, at: string): Promise<boolean>;
}

/**
 * An in-memory {@link AppSubscriptionStore}, for tests and local runs. Like the
 * DynamoDB store, `put` keeps the app state of a record it replaces.
 */
export class InMemoryAppSubscriptionStore implements AppSubscriptionStore {
  readonly #items = new Map<string, StoredSubscription>();

  get(id: string): Promise<WebhookSubscriptionRecord | undefined> {
    return Promise.resolve(this.#items.get(id)?.record);
  }

  put(record: WebhookSubscriptionRecord): Promise<void> {
    const existing = this.#items.get(record.id);
    this.#items.set(record.id, { ...existing, record });
    return Promise.resolve();
  }

  delete(id: string): Promise<boolean> {
    return Promise.resolve(this.#items.delete(id));
  }

  async *listByName(name: string): AsyncIterable<WebhookSubscriptionRecord> {
    for await (const stored of this.list(name)) yield stored.record;
  }

  async *list(name: string): AsyncIterable<StoredSubscription> {
    for (const stored of [...this.#items.values()]) {
      if (stored.record.name === name) yield await Promise.resolve(stored);
    }
  }

  markDelivered(id: string, at: string): Promise<boolean> {
    const existing = this.#items.get(id);
    if (existing === undefined) return Promise.resolve(false);
    this.#items.set(id, { ...existing, lastDeliveredAt: at });
    return Promise.resolve(true);
  }
}

export class DynamoDBWebhookSubscriptionStore implements AppSubscriptionStore {
  async get(id: string): Promise<WebhookSubscriptionRecord | undefined> {
    const result = await getDocumentClient().send(
      new GetCommand({
        TableName: subscriptionsTableName(),
        Key: { subscriptionId: id },
        ConsistentRead: true,
      }),
    );
    if (!result.Item) return undefined;
    return (await this.deserialize(result.Item))?.record;
  }

  async put(record: WebhookSubscriptionRecord): Promise<void> {
    const secrets: StoredSecrets = {
      secret: record.secret,
      ...(record.previousSecret !== undefined
        ? { previousSecret: record.previousSecret }
        : {}),
    };
    const encryptedSecret = await encryptSubscriptionSecret(
      getKmsClient(),
      secretKeyId(),
      record.id,
      JSON.stringify(secrets),
    );
    await getDocumentClient().send(
      new UpdateCommand({
        TableName: subscriptionsTableName(),
        Key: { subscriptionId: record.id },
        UpdateExpression:
          "SET principal = :principal, eventName = :eventName, #arguments = :arguments, " +
          "callbackUrl = :url, encryptedSecret = :secret, expiresAt = :expiresAt, " +
          "createdAt = :createdAt, #ttl = :ttl",
        ExpressionAttributeNames: { "#arguments": "arguments", "#ttl": "ttl" },
        ExpressionAttributeValues: {
          ":principal": record.principal,
          ":eventName": record.name,
          // Kept as the client sent it (JSON); the SDK parses it with the event type's inputSchema.
          ":arguments": JSON.stringify(record.arguments),
          ":url": record.url,
          ":secret": encryptedSecret,
          ":expiresAt": record.expiresAt,
          ":createdAt": record.createdAt,
          ":ttl": Math.floor(record.expiresAt / 1000) + TTL_GRACE_SECONDS,
        },
      }),
    );
  }

  async delete(id: string): Promise<boolean> {
    const result = await getDocumentClient().send(
      new DeleteCommand({
        TableName: subscriptionsTableName(),
        Key: { subscriptionId: id },
        ReturnValues: "ALL_OLD",
      }),
    );
    return result.Attributes !== undefined;
  }

  async *listByName(name: string): AsyncIterable<WebhookSubscriptionRecord> {
    for await (const stored of this.list(name)) yield stored.record;
  }

  /**
   * Every stored subscription to `name` with the app state kept beside it,
   * across all pages of the GSI query. Expired records are included, as
   * `listByName` includes them; callers filter on `record.expiresAt`.
   */
  async *list(name: string): AsyncIterable<StoredSubscription> {
    let exclusiveStartKey: Record<string, unknown> | undefined;
    do {
      const page = await getDocumentClient().send(
        new QueryCommand({
          TableName: subscriptionsTableName(),
          IndexName: EVENT_NAME_INDEX,
          KeyConditionExpression: "eventName = :en",
          ExpressionAttributeValues: { ":en": name },
          ExclusiveStartKey: exclusiveStartKey,
        }),
      );
      for (const item of page.Items ?? []) {
        const stored = await this.deserialize(item);
        if (stored !== undefined) yield stored;
      }
      exclusiveStartKey = page.LastEvaluatedKey;
    } while (exclusiveStartKey !== undefined);
  }

  /**
   * Record an acknowledged delivery on the subscription's item. Conditional on
   * the item existing, so a subscription that ended meanwhile is not recreated
   * as a stub; that case resolves `false`.
   */
  async markDelivered(id: string, at: string): Promise<boolean> {
    try {
      await getDocumentClient().send(
        new UpdateCommand({
          TableName: subscriptionsTableName(),
          Key: { subscriptionId: id },
          UpdateExpression: "SET lastDeliveredAt = :at",
          ConditionExpression: "attribute_exists(subscriptionId)",
          ExpressionAttributeValues: { ":at": at },
        }),
      );
      return true;
    } catch (error) {
      if ((error as { name?: string }).name === "ConditionalCheckFailedException") {
        return false;
      }
      throw error;
    }
  }

  private async deserialize(
    item: Record<string, unknown>,
  ): Promise<StoredSubscription | undefined> {
    const id = item.subscriptionId;
    const { principal, eventName, callbackUrl, encryptedSecret } = item;
    const args = item.arguments;
    if (
      typeof id !== "string" ||
      typeof principal !== "string" ||
      typeof eventName !== "string" ||
      typeof args !== "string" ||
      typeof callbackUrl !== "string" ||
      typeof encryptedSecret !== "string" ||
      typeof item.expiresAt !== "number" ||
      typeof item.createdAt !== "number"
    ) {
      // A pre-SEP item, or one only the app has written to.
      return undefined;
    }
    const secrets = JSON.parse(
      await decryptSubscriptionSecret(getKmsClient(), id, encryptedSecret),
    ) as StoredSecrets;
    const record: WebhookSubscriptionRecord = {
      id,
      principal,
      name: eventName,
      arguments: JSON.parse(args) as Record<string, unknown>,
      url: callbackUrl,
      secret: secrets.secret,
      ...(secrets.previousSecret !== undefined
        ? { previousSecret: secrets.previousSecret }
        : {}),
      expiresAt: item.expiresAt,
      createdAt: item.createdAt,
    };
    return typeof item.lastDeliveredAt === "string"
      ? { record, lastDeliveredAt: item.lastDeliveredAt }
      : { record };
  }
}
