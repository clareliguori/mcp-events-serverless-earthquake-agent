/**
 * Pending webhook secret routes (backend / IAM).
 *
 * Routes:
 * - POST   /backend/customers/:customerId/pending-secrets             register
 * - GET    /backend/customers/:customerId/pending-secrets             list unexpired
 * - DELETE /backend/customers/:customerId/pending-secrets/:pendingId  withdraw
 *
 * A pending secret is one the Subscription Manager is about to send on
 * `events/subscribe`, registered before the call so the Webhook Receiver can
 * answer the MCP server's SEP-3415 endpoint verification handshake. That
 * handshake arrives while the subscribe is still in flight, so no subscription
 * record holds the secret yet: the receiver lists the customer's pending
 * secrets and echoes the challenge only if one of them verifies the
 * signature. The Subscription Manager withdraws the secret once the subscribe
 * returns, and every pending secret also expires on its own (DynamoDB TTL,
 * {@link PENDING_SECRET_TTL_SECONDS}); the list route filters out expired ones
 * that TTL has not removed yet.
 *
 * Like subscription secrets, the plaintext `whsec_` is client-side encrypted
 * with the Data API's KMS key before it is written, bound to the pending id
 * through the encryption context, and only this Lambda decrypts it
 * (Requirements 17.5, 17.9).
 */

import { randomUUID } from "node:crypto";

import {
  DeleteCommand,
  PutCommand,
  QueryCommand,
} from "@aws-sdk/lib-dynamodb";
import {
  customerIdSchema,
  decryptSubscriptionSecret,
  encryptSubscriptionSecret,
  whsecSecretSchema,
} from "@mcp-events/shared";
import { z } from "zod";

import { badRequest, notFound } from "../http.js";
import type { ApiResult, RouteContext } from "../types.js";
import { getDocumentClient, getKmsClient, secretKeyId } from "./subscriptions.js";

/** How long a pending secret lives: well past one `events/subscribe` call. */
export const PENDING_SECRET_TTL_SECONDS = 10 * 60;

const registerBodySchema = z.object({ secret: whsecSecretSchema });

/** The stored shape of one pending secret. */
interface PendingSecretItem {
  customerId: string;
  pendingId: string;
  encryptedSecret: string;
  createdAt: string;
  /** Epoch seconds; the table's TTL attribute. */
  ttl: number;
}

function tableName(): string {
  const name = process.env.PENDING_SECRETS_TABLE_NAME;
  if (!name) {
    throw new Error("PENDING_SECRETS_TABLE_NAME is not set");
  }
  return name;
}

function requireCustomerId(ctx: RouteContext): string {
  const result = customerIdSchema.safeParse(ctx.pathParameters.customerId);
  if (!result.success) {
    throw badRequest("customerId must be a valid UUID");
  }
  return result.data;
}

/** The KMS encryption context id: distinct from any subscription id. */
function contextIdOf(pendingId: string): string {
  return `pending:${pendingId}`;
}

/** POST /backend/customers/:customerId/pending-secrets — register a pending secret. */
export async function createPendingSecret(ctx: RouteContext): Promise<ApiResult> {
  const customerId = requireCustomerId(ctx);
  const parsed = registerBodySchema.safeParse(ctx.body);
  if (!parsed.success) {
    throw badRequest("body must be { secret: whsec_... }");
  }
  const pendingId = randomUUID();
  const now = new Date();
  const item: PendingSecretItem = {
    customerId,
    pendingId,
    encryptedSecret: await encryptSubscriptionSecret(
      getKmsClient(),
      secretKeyId(),
      contextIdOf(pendingId),
      parsed.data.secret,
    ),
    createdAt: now.toISOString(),
    ttl: Math.floor(now.getTime() / 1000) + PENDING_SECRET_TTL_SECONDS,
  };
  await getDocumentClient().send(
    new PutCommand({ TableName: tableName(), Item: item }),
  );
  return { statusCode: 201, body: { pendingId } };
}

/** GET /backend/customers/:customerId/pending-secrets — the customer's unexpired pending secrets. */
export async function listPendingSecrets(ctx: RouteContext): Promise<ApiResult> {
  const customerId = requireCustomerId(ctx);
  const result = await getDocumentClient().send(
    new QueryCommand({
      TableName: tableName(),
      KeyConditionExpression: "customerId = :customerId",
      // TTL deletes lazily, so expired items can still be returned.
      FilterExpression: "#ttl > :now",
      ExpressionAttributeNames: { "#ttl": "ttl" },
      ExpressionAttributeValues: {
        ":customerId": customerId,
        ":now": Math.floor(Date.now() / 1000),
      },
    }),
  );
  const items = (result.Items ?? []) as PendingSecretItem[];
  const secrets = await Promise.all(
    items.map(async (item) => ({
      pendingId: item.pendingId,
      secret: await decryptSubscriptionSecret(
        getKmsClient(),
        contextIdOf(item.pendingId),
        item.encryptedSecret,
      ),
    })),
  );
  return { statusCode: 200, body: { secrets } };
}

/** DELETE /backend/customers/:customerId/pending-secrets/:pendingId — withdraw a pending secret. */
export async function deletePendingSecret(ctx: RouteContext): Promise<ApiResult> {
  const customerId = requireCustomerId(ctx);
  const pendingId = ctx.pathParameters.pendingId;
  if (!pendingId) {
    throw badRequest("pendingId is required");
  }
  const result = await getDocumentClient().send(
    new DeleteCommand({
      TableName: tableName(),
      Key: { customerId, pendingId },
      ReturnValues: "ALL_OLD",
    }),
  );
  if (!result.Attributes) {
    throw notFound(`No pending secret ${pendingId}`);
  }
  return { statusCode: 204 };
}
