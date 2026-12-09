/**
 * Unit tests for the pending webhook secret routes. DynamoDB and KMS are
 * mocked with `aws-sdk-client-mock`. Covered: registration encrypts before
 * PutItem (never stores plaintext) with a TTL and a pending-id encryption
 * context; listing decrypts and filters expired items; withdrawal deletes by
 * key and 404s when absent; validation 400s.
 */

import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DecryptCommand, EncryptCommand, KMSClient } from "@aws-sdk/client-kms";
import {
  DeleteCommand,
  DynamoDBDocumentClient,
  PutCommand,
  QueryCommand,
} from "@aws-sdk/lib-dynamodb";
import { mockClient } from "aws-sdk-client-mock";
import { afterAll, afterEach, beforeEach, describe, expect, it } from "vitest";

import { HttpError } from "../http.js";
import type { RouteContext } from "../types.js";
import {
  PENDING_SECRET_TTL_SECONDS,
  createPendingSecret,
  deletePendingSecret,
  listPendingSecrets,
} from "./pending-secrets.js";
import { setDocumentClientForTesting, setKmsClientForTesting } from "./subscriptions.js";

const TABLE_NAME = "test-pending-secrets";
const KEY_ID = "arn:aws:kms:us-east-1:111122223333:key/test-key";
const CUSTOMER_ID = "11111111-1111-4111-8111-111111111111";
const SECRET = `whsec_${Buffer.alloc(32, 7).toString("base64")}`;

const ddbMock = mockClient(DynamoDBDocumentClient);
const kmsMock = mockClient(KMSClient);

function makeContext(opts: {
  method: string;
  customerId?: string;
  pendingId?: string;
  body?: unknown;
}): RouteContext {
  const pathParameters: Record<string, string> = {};
  if (opts.customerId !== undefined) pathParameters.customerId = opts.customerId;
  if (opts.pendingId !== undefined) pathParameters.pendingId = opts.pendingId;
  return {
    event: {} as RouteContext["event"],
    method: opts.method,
    pathParameters,
    query: {},
    body: opts.body,
    auth: { authType: "iam", iamArn: "arn:aws:iam::x:role/y" },
  };
}

beforeEach(() => {
  ddbMock.reset();
  kmsMock.reset();
  setDocumentClientForTesting(DynamoDBDocumentClient.from(new DynamoDBClient({})));
  setKmsClientForTesting(new KMSClient({}));
  process.env.PENDING_SECRETS_TABLE_NAME = TABLE_NAME;
  process.env.SUBSCRIPTION_SECRET_KEY_ID = KEY_ID;
  kmsMock.on(EncryptCommand).resolves({ CiphertextBlob: new TextEncoder().encode("ciphertext") });
  kmsMock.on(DecryptCommand).resolves({ Plaintext: new TextEncoder().encode(SECRET) });
});

afterEach(() => {
  setDocumentClientForTesting(undefined);
  setKmsClientForTesting(undefined);
  delete process.env.PENDING_SECRETS_TABLE_NAME;
  delete process.env.SUBSCRIPTION_SECRET_KEY_ID;
});

afterAll(() => {
  ddbMock.restore();
  kmsMock.restore();
});

describe("createPendingSecret", () => {
  it("encrypts the secret, bound to the pending id, and stores it with a TTL", async () => {
    ddbMock.on(PutCommand).resolves({});
    const before = Math.floor(Date.now() / 1000);

    const result = await createPendingSecret(
      makeContext({ method: "POST", customerId: CUSTOMER_ID, body: { secret: SECRET } }),
    );

    expect(result.statusCode).toBe(201);
    const { pendingId } = result.body as { pendingId: string };
    const item = ddbMock.commandCalls(PutCommand)[0].args[0].input.Item!;
    expect(item).toMatchObject({ customerId: CUSTOMER_ID, pendingId });
    expect(JSON.stringify(item)).not.toContain(SECRET);
    expect(item.ttl).toBeGreaterThanOrEqual(before + PENDING_SECRET_TTL_SECONDS);
    const encrypt = kmsMock.commandCalls(EncryptCommand)[0].args[0].input;
    expect(encrypt.EncryptionContext).toEqual({ subscriptionId: `pending:${pendingId}` });
  });

  it("rejects a body without a valid whsec_ secret", async () => {
    await expect(
      createPendingSecret(
        makeContext({ method: "POST", customerId: CUSTOMER_ID, body: { secret: "nope" } }),
      ),
    ).rejects.toMatchObject({ statusCode: 400 });
    await expect(
      createPendingSecret(makeContext({ method: "POST", customerId: "x", body: { secret: SECRET } })),
    ).rejects.toBeInstanceOf(HttpError);
  });
});

describe("listPendingSecrets", () => {
  it("queries the customer's unexpired secrets and returns them decrypted", async () => {
    ddbMock.on(QueryCommand).resolves({
      Items: [{ customerId: CUSTOMER_ID, pendingId: "p1", encryptedSecret: "Y2lwaGVy", ttl: 9e9 }],
    });

    const result = await listPendingSecrets(makeContext({ method: "GET", customerId: CUSTOMER_ID }));

    expect(result).toEqual({ statusCode: 200, body: { secrets: [{ pendingId: "p1", secret: SECRET }] } });
    const query = ddbMock.commandCalls(QueryCommand)[0].args[0].input;
    expect(query.TableName).toBe(TABLE_NAME);
    expect(query.FilterExpression).toBe("#ttl > :now");
    expect(query.ExpressionAttributeValues?.[":customerId"]).toBe(CUSTOMER_ID);
    expect(kmsMock.commandCalls(DecryptCommand)[0].args[0].input.EncryptionContext).toEqual({
      subscriptionId: "pending:p1",
    });
  });
});

describe("deletePendingSecret", () => {
  it("deletes by customer and pending id", async () => {
    ddbMock.on(DeleteCommand).resolves({ Attributes: { pendingId: "p1" } });

    const result = await deletePendingSecret(
      makeContext({ method: "DELETE", customerId: CUSTOMER_ID, pendingId: "p1" }),
    );

    expect(result.statusCode).toBe(204);
    expect(ddbMock.commandCalls(DeleteCommand)[0].args[0].input.Key).toEqual({
      customerId: CUSTOMER_ID,
      pendingId: "p1",
    });
  });

  it("404s when nothing was deleted", async () => {
    ddbMock.on(DeleteCommand).resolves({});
    await expect(
      deletePendingSecret(makeContext({ method: "DELETE", customerId: CUSTOMER_ID, pendingId: "p1" })),
    ).rejects.toMatchObject({ statusCode: 404 });
  });
});
