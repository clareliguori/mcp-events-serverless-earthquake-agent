/**
 * Briefing report route handlers (task 4.4).
 *
 * Routes:
 * - GET  /customers/:customerId/reports            (supports ?latest=true)
 * - GET  /customers/:customerId/reports/:reportId
 * - POST /customers/:customerId/reports
 *
 * Reports are stored as JSON in S3 at `reports/{customerId}/{reportId}.json`
 * (Requirement 9.6), with a {@link ReportSummary} for each in the DynamoDB
 * reports index (partition `customerId`, sort `sortKey` =
 * `{generatedAt}#{reportId}`), which is what the list route reads. S3 keys are
 * random report ids, so listing S3 cannot return the newest reports without
 * reading every report; the index can. The bucket and table names come from
 * the `REPORTS_BUCKET_NAME` and `REPORTS_TABLE_NAME` environment variables.
 *
 * Reports are kept for {@link REPORT_RETENTION_DAYS} days: an S3 lifecycle
 * rule expires the objects, and the index row carries a matching DynamoDB TTL.
 *
 * Behavior (Requirements 9.6, 9.7):
 * - GET list   — one page of summaries from the index, newest first:
 *                `?limit=` (default {@link DEFAULT_PAGE_SIZE}, at most
 *                {@link MAX_PAGE_SIZE}) and `?cursor=` (the previous page's
 *                `nextCursor`). `?latest=true` returns only the most recent
 *                report.
 * - GET by id  — read and return the full {@link BriefingReport}; 404 when the
 *                object is absent.
 * - POST       — validate the body (400 on failure), generating a `reportId`
 *                when the caller does not supply one, write the report JSON and
 *                its index row, and return `{ reportId }`.
 *
 * Authorization (Cognito `sub` == `customerId`, or an IAM backend caller) is
 * enforced by the handler before dispatch, so these handlers focus on
 * validation and persistence. `customerId` is still validated as a UUID v4
 * here (Requirement 16.1).
 */

import { randomUUID } from "node:crypto";

import {
  GetObjectCommand,
  NoSuchKey,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import type { BriefingReport, ReportSummary } from "@mcp-events/shared";
import {
  briefingReportSchema,
  customerIdSchema,
  uuidV4Schema,
} from "@mcp-events/shared";
import { PutCommand, QueryCommand } from "@aws-sdk/lib-dynamodb";
import { z } from "zod";

import { badRequest, notFound } from "../http.js";
import type { ApiResult, RouteContext } from "../types.js";
import { getDocumentClient } from "./subscriptions.js";

/**
 * How long reports are kept. The reports bucket's lifecycle rule in
 * `DataApiStack` uses the same number; change both together.
 */
export const REPORT_RETENTION_DAYS = 90;

/** Summaries per page when the caller gives no `limit`. */
export const DEFAULT_PAGE_SIZE = 20;

/** The largest `limit` accepted. */
export const MAX_PAGE_SIZE = 100;

/** First N characters of a report summary kept in a {@link ReportSummary}. */
const SUMMARY_PREVIEW_LENGTH = 200;

/**
 * Lazily-created S3 client (module-level singleton so the Lambda reuses one
 * client across warm invocations).
 */
let s3Client: S3Client | undefined;

/** Return the shared {@link S3Client}, creating it on first use. */
function getS3Client(): S3Client {
  if (!s3Client) {
    s3Client = new S3Client({});
  }
  return s3Client;
}

/**
 * Override the S3 client. Test seam only — production code never calls this.
 * Pass `undefined` to reset to the lazily-created client.
 */
export function setS3ClientForTesting(client: S3Client | undefined): void {
  s3Client = client;
}

/** Resolve the reports bucket name from the environment. */
function bucketName(): string {
  const name = process.env.REPORTS_BUCKET_NAME;
  if (!name) {
    throw new Error("REPORTS_BUCKET_NAME is not set");
  }
  return name;
}

/** Resolve the reports index table name from the environment. */
function tableName(): string {
  const name = process.env.REPORTS_TABLE_NAME;
  if (!name) {
    throw new Error("REPORTS_TABLE_NAME is not set");
  }
  return name;
}

/** One row of the reports index: a summary, keyed for newest-first queries. */
export interface ReportIndexItem extends ReportSummary {
  customerId: string;
  /** `{generatedAt as ISO 8601 UTC}#{reportId}`: sorts by time, unique per report. */
  sortKey: string;
  /** Epoch seconds when the row expires (DynamoDB TTL). */
  ttl: number;
}

/** Build the index row for a report written at `writtenAt`. */
export function toIndexItem(report: BriefingReport, writtenAt: Date): ReportIndexItem {
  const generatedAt = new Date(report.generatedAt).toISOString();
  return {
    customerId: report.customerId,
    sortKey: `${generatedAt}#${report.reportId}`,
    ...toSummary(report),
    ttl: Math.floor(writtenAt.getTime() / 1000) + REPORT_RETENTION_DAYS * 24 * 60 * 60,
  };
}

/** Encode a DynamoDB `LastEvaluatedKey` as an opaque page cursor. */
function encodeCursor(key: Record<string, unknown>): string {
  return Buffer.from(JSON.stringify(key)).toString("base64url");
}

/**
 * Decode a page cursor, which must be one this route issued for the same
 * customer; anything else is a 400.
 */
function decodeCursor(cursor: string, customerId: string): Record<string, string> {
  try {
    const key = JSON.parse(Buffer.from(cursor, "base64url").toString("utf8")) as unknown;
    if (
      typeof key === "object" &&
      key !== null &&
      (key as { customerId?: unknown }).customerId === customerId &&
      typeof (key as { sortKey?: unknown }).sortKey === "string" &&
      Object.keys(key).length === 2
    ) {
      return key as Record<string, string>;
    }
  } catch {
    // Fall through to the 400.
  }
  throw badRequest("cursor is not valid");
}

/** Parse `?limit=`, defaulting to {@link DEFAULT_PAGE_SIZE}. */
function pageSize(raw: string | undefined): number {
  if (raw === undefined) return DEFAULT_PAGE_SIZE;
  const limit = Number(raw);
  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_PAGE_SIZE) {
    throw badRequest(`limit must be an integer from 1 to ${MAX_PAGE_SIZE}`);
  }
  return limit;
}

/** S3 key for a customer's report. */
function reportKey(customerId: string, reportId: string): string {
  return `reports/${customerId}/${reportId}.json`;
}

/** Flatten a {@link z.ZodError} into a single human-readable message. */
function formatZodError(error: z.ZodError): string {
  return error.issues
    .map((issue) => {
      const path = issue.path.join(".");
      return path ? `${path}: ${issue.message}` : issue.message;
    })
    .join("; ");
}

/**
 * Validate and return the `customerId` path parameter.
 *
 * @throws HttpError 400 when it is missing or not a UUID (Requirement 16.1).
 */
function requireCustomerId(ctx: RouteContext): string {
  const result = customerIdSchema.safeParse(ctx.pathParameters.customerId);
  if (!result.success) {
    throw badRequest("customerId must be a valid UUID");
  }
  return result.data;
}

/**
 * Validate and return the `reportId` path parameter.
 *
 * @throws HttpError 400 when it is missing or not a UUID v4.
 */
function requireReportId(ctx: RouteContext): string {
  const result = uuidV4Schema.safeParse(ctx.pathParameters.reportId);
  if (!result.success) {
    throw badRequest("reportId must be a valid UUID v4");
  }
  return result.data;
}

/** Project a full report to its lightweight list representation. */
export function toSummary(report: BriefingReport): ReportSummary {
  return {
    reportId: report.reportId,
    generatedAt: report.generatedAt,
    periodStart: report.periodStart,
    periodEnd: report.periodEnd,
    totalEarthquakes: report.totalEarthquakes,
    summary: report.summary.slice(0, SUMMARY_PREVIEW_LENGTH),
  };
}

/** Read and JSON-parse a single report object; returns `undefined` when absent. */
async function readReport(
  customerId: string,
  reportId: string,
): Promise<BriefingReport | undefined> {
  try {
    const result = await getS3Client().send(
      new GetObjectCommand({
        Bucket: bucketName(),
        Key: reportKey(customerId, reportId),
      }),
    );
    const text = (await result.Body?.transformToString()) ?? "";
    return JSON.parse(text) as BriefingReport;
  } catch (error) {
    if (isNotFound(error)) {
      return undefined;
    }
    throw error;
  }
}

/** Whether an S3 error represents a missing object. */
function isNotFound(error: unknown): boolean {
  if (error instanceof NoSuchKey) {
    return true;
  }
  if (error instanceof Error && error.name === "NoSuchKey") {
    return true;
  }
  const status = (error as { $metadata?: { httpStatusCode?: number } })
    ?.$metadata?.httpStatusCode;
  return status === 404;
}

/**
 * GET /customers/:customerId/reports — one page of a customer's report
 * summaries, newest first, from the reports index. Responds
 * `{ reports, nextCursor? }`; `nextCursor` is present when more reports are
 * waiting. `?latest=true` returns only the most recent report.
 */
export async function listReports(ctx: RouteContext): Promise<ApiResult> {
  const customerId = requireCustomerId(ctx);
  const latestOnly = ctx.query.latest === "true";
  const limit = latestOnly ? 1 : pageSize(ctx.query.limit);
  const cursor = ctx.query.cursor;

  const result = await getDocumentClient().send(
    new QueryCommand({
      TableName: tableName(),
      KeyConditionExpression: "customerId = :customerId",
      // TTL deletes lazily, so rows past their expiry can still be returned.
      FilterExpression: "#ttl > :now",
      ExpressionAttributeNames: { "#ttl": "ttl" },
      ExpressionAttributeValues: {
        ":customerId": customerId,
        ":now": Math.floor(Date.now() / 1000),
      },
      ScanIndexForward: false,
      Limit: limit,
      ...(cursor && !latestOnly
        ? { ExclusiveStartKey: decodeCursor(cursor, customerId) }
        : {}),
    }),
  );

  const reports: ReportSummary[] = ((result.Items ?? []) as ReportIndexItem[]).map(
    ({ reportId, generatedAt, periodStart, periodEnd, totalEarthquakes, summary }) => ({
      reportId,
      generatedAt,
      periodStart,
      periodEnd,
      totalEarthquakes,
      summary,
    }),
  );
  const nextCursor =
    !latestOnly && result.LastEvaluatedKey !== undefined
      ? encodeCursor(result.LastEvaluatedKey)
      : undefined;

  return {
    statusCode: 200,
    body: nextCursor === undefined ? { reports } : { reports, nextCursor },
  };
}

/**
 * GET /customers/:customerId/reports/:reportId — read a full report.
 *
 * Returns the {@link BriefingReport} JSON; 404 when the object does not exist.
 */
export async function getReport(ctx: RouteContext): Promise<ApiResult> {
  const customerId = requireCustomerId(ctx);
  const reportId = requireReportId(ctx);

  const report = await readReport(customerId, reportId);
  if (!report) {
    throw notFound(`No report ${reportId} for customer ${customerId}`);
  }

  return { statusCode: 200, body: report };
}

/**
 * POST /customers/:customerId/reports — write a report to S3.
 *
 * Generates a `reportId` when the caller omits one, validates the resulting
 * report (400 on failure), enforces that the body `customerId` matches the
 * path, writes the JSON to `reports/{customerId}/{reportId}.json`, and returns
 * `{ reportId }`.
 */
export async function createReport(ctx: RouteContext): Promise<ApiResult> {
  const customerId = requireCustomerId(ctx);

  if (typeof ctx.body !== "object" || ctx.body === null) {
    throw badRequest("request body must be a JSON object");
  }

  // Fill in a reportId when the caller did not supply one, then validate the
  // full report against the shared schema.
  const candidate = ctx.body as Record<string, unknown>;
  const reportId =
    typeof candidate.reportId === "string" && candidate.reportId.length > 0
      ? candidate.reportId
      : randomUUID();

  const parsed = briefingReportSchema.safeParse({ ...candidate, reportId });
  if (!parsed.success) {
    throw badRequest(formatZodError(parsed.error));
  }
  const report = parsed.data;

  if (report.customerId !== customerId) {
    throw badRequest("body customerId does not match path customerId");
  }

  await getS3Client().send(
    new PutObjectCommand({
      Bucket: bucketName(),
      Key: reportKey(customerId, report.reportId),
      Body: JSON.stringify(report),
      ContentType: "application/json",
    }),
  );
  // Written after the object, so a listed report can always be opened.
  await getDocumentClient().send(
    new PutCommand({ TableName: tableName(), Item: toIndexItem(report, new Date()) }),
  );

  return { statusCode: 201, body: { reportId: report.reportId } };
}
