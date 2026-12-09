/**
 * Zod validation schemas for the shared data models.
 *
 * These schemas back the Data API's request validation (Requirement 16) and
 * are also used by the MCP servers and the Subscription Manager when
 * accepting external input. Each schema mirrors the `interface` declared
 * in `models.ts`.
 */

import { z } from "zod";

import {
  BRIEFING_PROMPT_MAX_LENGTH,
  BRIEFING_PROMPT_MIN_LENGTH,
  EVENT_NAME_BRIEFING_TRIGGER,
  EVENT_NAME_EARTHQUAKE_DETECTED,
  MAX_MAGNITUDE,
  MIN_MAGNITUDE,
  REGIONS,
  UUID_REGEX,
  UUID_V4_REGEX,
  WHSEC_SECRET_MAX_BYTES,
  WHSEC_SECRET_MIN_BYTES,
  WHSEC_SECRET_PREFIX,
  WHSEC_SECRET_REGEX,
} from "./constants.js";

// ---------------------------------------------------------------------------
// Primitive helpers
// ---------------------------------------------------------------------------

/** Strict UUID v4. Used for internally-generated ids (eventId, subscriptionId,
 * reportId), which are created with `crypto.randomUUID()`. Validates
 * Requirement 16.1. */
export const uuidV4Schema = z
  .string()
  .regex(UUID_V4_REGEX, "must be a valid UUID v4");

/**
 * Customer identifier schema. `customerId` equals the Cognito User Pool `sub`,
 * which is a UUID but NOT guaranteed to be version 4, so it is validated
 * against the general UUID regex rather than {@link uuidV4Schema} (which would
 * reject legitimate Cognito users). Validates Requirement 16.1.
 */
export const customerIdSchema = z
  .string()
  .regex(UUID_REGEX, "must be a valid UUID");

/** ISO 8601 datetime string. */
export const isoDateTimeSchema = z
  .string()
  .refine((s) => !Number.isNaN(Date.parse(s)), {
    message: "must be a valid ISO 8601 datetime",
  });

/** Briefing interval in hours. Must be a positive integer. */
export const briefingIntervalSchema = z
  .number()
  .int()
  .min(1, "interval must be at least 1 hour")
  .max(168, "interval must be at most 168 hours (1 week)");

/** Region enum. Validates Requirement 16.3. */
export const regionSchema = z.enum(REGIONS);

/**
 * Per-subscription Standard Webhooks signing secret. Validates Requirement
 * 16.6: the literal prefix `whsec_` followed by base64 of 24-64 random bytes.
 * The regex checks the structural shape; the refinement decodes the base64 body
 * and enforces the 24-64 byte length bound.
 */
export const whsecSecretSchema = z
  .string()
  .regex(WHSEC_SECRET_REGEX, "must be a Standard Webhooks whsec_ secret")
  .refine(
    (s) => {
      const body = s.slice(WHSEC_SECRET_PREFIX.length);
      let byteLength: number;
      try {
        byteLength = Buffer.from(body, "base64").length;
      } catch {
        return false;
      }
      return (
        byteLength >= WHSEC_SECRET_MIN_BYTES &&
        byteLength <= WHSEC_SECRET_MAX_BYTES
      );
    },
    {
      message: `whsec_ secret must decode to ${WHSEC_SECRET_MIN_BYTES}-${WHSEC_SECRET_MAX_BYTES} bytes`,
    },
  );

// ---------------------------------------------------------------------------
// Customer configuration
// ---------------------------------------------------------------------------

/** Per-customer earthquake feed filter parameters. */
export const subscriptionParamsSchema = z.object({
  /** Validates Requirement 16.2. */
  minMagnitude: z.number().min(MIN_MAGNITUDE).max(MAX_MAGNITUDE).optional(),
  /** Validates Requirement 16.3. */
  region: regionSchema.optional(),
  maxDepthKm: z.number().positive().optional(),
});

/**
 * Input schema for `PUT /customers/:customerId/config`. Does not include
 * `customerId`, `active`, `createdAt`, or `updatedAt` — those are managed
 * by the Data API.
 *
 * Validates Requirements 16.2, 16.3, 16.4, 16.5.
 */
export const customerConfigInputSchema = z.object({
  displayName: z.string().min(1).max(200),
  subscriptionParams: subscriptionParamsSchema,
  /** Validates Requirement 16.4. */
  briefingPrompt: z
    .string()
    .min(BRIEFING_PROMPT_MIN_LENGTH)
    .max(BRIEFING_PROMPT_MAX_LENGTH),
  briefingSchedule: z.number().int().min(1).max(168),
});

/** Full CustomerConfig as stored in DynamoDB. */
export const customerConfigSchema = customerConfigInputSchema.extend({
  /** Validates Requirement 16.1. */
  customerId: customerIdSchema,
  active: z.boolean(),
  createdAt: isoDateTimeSchema,
  updatedAt: isoDateTimeSchema,
});

// ---------------------------------------------------------------------------
// MCP event payloads
// ---------------------------------------------------------------------------

export const earthquakeDetectedDataSchema = z.object({
  earthquakeId: z.string().min(1),
  magnitude: z.number(),
  place: z.string(),
  coordinates: z.object({
    longitude: z.number(),
    latitude: z.number(),
    depth: z.number(),
  }),
  time: isoDateTimeSchema,
  tsunami: z.boolean(),
  felt: z.number().int().nonnegative().nullable(),
  alert: z.enum(["green", "yellow", "orange", "red"]).nullable(),
  url: z.string().url(),
});

export const briefingTriggerDataSchema = z.object({
  triggerType: z.enum(["scheduled", "manual"]),
  customerId: customerIdSchema,
  reason: z.string().optional(),
  scheduledTime: isoDateTimeSchema,
});

export const earthquakeDetectedEventSchema = z.object({
  eventId: z.string().min(1),
  name: z.literal(EVENT_NAME_EARTHQUAKE_DETECTED),
  timestamp: isoDateTimeSchema,
  data: earthquakeDetectedDataSchema,
  // Absent means null (SEP-3415 Cursor Lifecycle).
  cursor: z.string().nullable().optional(),
  _meta: z.record(z.string(), z.unknown()).optional(),
});

export const briefingTriggerEventSchema = z.object({
  eventId: z.string().min(1),
  name: z.literal(EVENT_NAME_BRIEFING_TRIGGER),
  timestamp: isoDateTimeSchema,
  data: briefingTriggerDataSchema,
  cursor: z.string().nullable().optional(),
  _meta: z.record(z.string(), z.unknown()).optional(),
});

/** Discriminated union of MCP event payloads. */
export const mcpEventPayloadSchema = z.discriminatedUnion("name", [
  earthquakeDetectedEventSchema,
  briefingTriggerEventSchema,
]);

/**
 * SEP-3415 webhook control envelopes: a webhook body with a top-level `type`
 * is one of these, and a body without one is an event occurrence. `gap` and
 * `terminated` are forwarded to the consumer; `verification` is answered by the
 * endpoint itself, by echoing `challenge` in a 2xx body.
 */
export const webhookGapBodySchema = z.object({
  type: z.literal("gap"),
  cursor: z.string().nullable().optional(),
});

export const webhookTerminatedBodySchema = z.object({
  type: z.literal("terminated"),
  error: z.object({
    code: z.number().int(),
    message: z.string(),
    data: z.unknown().optional(),
  }),
});

export const webhookVerificationBodySchema = z.object({
  type: z.literal("verification"),
  challenge: z.string().min(1),
});

export const webhookControlBodySchema = z.discriminatedUnion("type", [
  webhookGapBodySchema,
  webhookTerminatedBodySchema,
  webhookVerificationBodySchema,
]);

// ---------------------------------------------------------------------------
// MCP `events/subscribe`
// ---------------------------------------------------------------------------

export const subscribeInputSchema = z.object({
  minMagnitude: z.number().min(MIN_MAGNITUDE).max(MAX_MAGNITUDE).optional(),
  region: regionSchema.optional(),
  maxDepthKm: z.number().positive().optional(),
  schedule: z.number().int().min(1).optional(),
});

export const subscribeParamsSchema = z.object({
  event: z.enum([EVENT_NAME_EARTHQUAKE_DETECTED, EVENT_NAME_BRIEFING_TRIGGER]),
  delivery: z.object({
    mode: z.literal("webhook"),
    url: z
      .string()
      .url()
      .refine((u) => u.startsWith("https://"), {
        message: "callback URL must use HTTPS",
      }),
    secret: whsecSecretSchema,
  }),
  inputSchema: subscribeInputSchema.optional(),
  ttl: z.number().int().positive().optional(),
});

export const subscribeResultSchema = z.object({
  id: z.string(),
  refreshBefore: isoDateTimeSchema,
}).transform((val) => ({
  subscriptionId: val.id,
  expiresAt: val.refreshBefore,
}));

// ---------------------------------------------------------------------------
// Persisted records (for completeness — used by internal handlers)
// ---------------------------------------------------------------------------

export const webhookSubscriptionSchema = z.object({
  subscriptionId: z.string().min(1),
  customerId: customerIdSchema,
  serverEndpoint: z.string().url(),
  eventName: z.enum([
    EVENT_NAME_EARTHQUAKE_DETECTED,
    EVENT_NAME_BRIEFING_TRIGGER,
  ]),
  callbackUrl: z.string().url(),
  /**
   * KMS ciphertext of the per-subscription secret, base64-encoded. The plaintext
   * `whsec_` is validated on the in-transit `delivery.secret` (see
   * {@link subscribeParamsSchema}); at rest only opaque ciphertext is stored.
   */
  encryptedSecret: z.string().min(1),
  filterParams: subscriptionParamsSchema.optional(),
  schedule: z.number().int().min(1).optional(),
  createdAt: isoDateTimeSchema,
  expiresAt: isoDateTimeSchema,
  lastRefreshedAt: isoDateTimeSchema,
  status: z.enum(["active", "expired", "failed"]),
});

export const customerSessionLockSchema = z.object({
  lockKey: z.string().regex(/^lock#/, "lockKey must start with 'lock#'"),
  ownerId: z.string().min(1),
  acquiredAt: isoDateTimeSchema,
  expiresAt: z.number().int().positive(),
  ttlSeconds: z.number().int().positive(),
});

export const usgsCursorStateSchema = z.object({
  cursorId: z.string().min(1),
  lastSeenIds: z.array(z.string()),
  lastPollAt: isoDateTimeSchema,
  lastEmittedAt: isoDateTimeSchema,
  totalEmitted: z.number().int().nonnegative(),
});

export const notableQuakeSchema = z.object({
  earthquakeId: z.string().min(1),
  magnitude: z.number(),
  place: z.string(),
  reason: z.string(),
});

export const briefingReportSchema = z
  .object({
    reportId: uuidV4Schema,
    customerId: customerIdSchema,
    customerDisplayName: z.string(),
    briefingPrompt: z
      .string()
      .min(BRIEFING_PROMPT_MIN_LENGTH)
      .max(BRIEFING_PROMPT_MAX_LENGTH),
    generatedAt: isoDateTimeSchema,
    periodStart: isoDateTimeSchema,
    periodEnd: isoDateTimeSchema,
    summary: z.string(),
    totalEarthquakes: z.number().int().nonnegative(),
    notableQuakes: z.array(notableQuakeSchema),
    geographicPatterns: z.string(),
    comparisonToPrevious: z.string(),
  })
  .refine((r) => Date.parse(r.periodStart) < Date.parse(r.periodEnd), {
    message: "periodStart must be before periodEnd",
    path: ["periodStart"],
  });

export const reportSummarySchema = z.object({
  reportId: uuidV4Schema,
  generatedAt: isoDateTimeSchema,
  periodStart: isoDateTimeSchema,
  periodEnd: isoDateTimeSchema,
  totalEarthquakes: z.number().int().nonnegative(),
  summary: z.string(),
});

// ---------------------------------------------------------------------------
// Inferred types — handy for handler code
// ---------------------------------------------------------------------------

export type CustomerConfigInput = z.infer<typeof customerConfigInputSchema>;
export type WebhookControlBody = z.infer<typeof webhookControlBodySchema>;
export type SubscribeParamsInput = z.infer<typeof subscribeParamsSchema>;
export type SubscribeResult = z.output<typeof subscribeResultSchema>;
export type McpEventPayloadInput = z.infer<typeof mcpEventPayloadSchema>;
