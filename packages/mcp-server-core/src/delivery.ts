/**
 * Webhook delivery plumbing for running the SDK's Events extension on Lambda.
 *
 * The SDK delivers webhooks itself: `emit()` fans an event out to every
 * matching stored subscription and the SDK signs and POSTs it, retrying on
 * failure. It does that off the caller's path, though, and a Lambda instance is
 * frozen as soon as the handler returns. So every path that emits awaits
 * {@link settleDeliveries} before returning, which waits on the SDK's
 * `settled()` (bounded by a deadline), and the retry delays are kept short
 * ({@link WEBHOOK_RETRY_DELAYS_MS}) so a retried delivery still finishes inside
 * the invocation.
 *
 * The SDK reports only failures. {@link DeliveryRecorder} wraps the
 * `WebhookSender` to see every outcome, so the handlers can report what was
 * delivered and the scheduler can advance a subscription's `lastDeliveredAt`
 * only for an acknowledged delivery.
 */

import type { EventsExtension } from "@modelcontextprotocol/server/ext/events";
import type {
  WebhookSender,
  WebhookSendOutcome,
  WebhookSendRequest,
} from "@modelcontextprotocol/server/ext/events";
import { WEBHOOK_SUBSCRIPTION_ID_HEADER } from "@modelcontextprotocol/server/ext/events";
import { nodeWebhookSender } from "@modelcontextprotocol/server/ext/events/node";

/**
 * Waits between the attempts of one webhook message: three attempts over
 * about 3 s, plus the sender's 5 s timeout per attempt, which fits the MCP
 * servers' 60 s Lambda timeout.
 */
export const WEBHOOK_RETRY_DELAYS_MS: readonly number[] = [1000, 2000];

/** The longest a handler waits for deliveries to settle before returning anyway. */
export const SETTLE_DEADLINE_MS = 40_000;

/** What became of the attempts to deliver one event to one subscription. */
interface EventDeliveries {
  /** Subscriptions that acknowledged the event with a 2xx. */
  acknowledged: Set<string>;
  /** Subscriptions an attempt was made to. */
  attempted: Set<string>;
}

/** The parsed parts of a webhook body this recorder cares about. */
function eventIdOf(body: string): string | undefined {
  try {
    const parsed = JSON.parse(body) as { eventId?: unknown; type?: unknown };
    // A control envelope (gap, terminated, verification) carries `type` and no eventId.
    return typeof parsed.eventId === "string" && parsed.type === undefined
      ? parsed.eventId
      : undefined;
  } catch {
    return undefined;
  }
}

function describe(outcome: WebhookSendOutcome): string {
  return "status" in outcome ? String(outcome.status) : outcome.error;
}

/**
 * A `WebhookSender` that delegates to the SDK's SSRF-hardened Node sender and
 * records the outcome of every event POST, keyed by `eventId` and subscription
 * id. Attempts are logged at INFO, including failed ones: a failure the SDK
 * gives up on is reported through its `onerror` (see {@link logEventsError}),
 * and only that reaches WARN/ERROR, so a retried-and-recovered delivery does not
 * page.
 */
export class DeliveryRecorder {
  readonly #base: WebhookSender;
  readonly #byEvent = new Map<string, EventDeliveries>();

  constructor(base: WebhookSender = nodeWebhookSender()) {
    this.#base = base;
  }

  /** The sender to hand to `EventsExtension`. */
  readonly sender: WebhookSender = async (request: WebhookSendRequest) => {
    const outcome = await this.#base(request);
    const subscriptionId = request.headers[WEBHOOK_SUBSCRIPTION_ID_HEADER] ?? "";
    const eventId = eventIdOf(request.body);
    const acknowledged =
      "status" in outcome && outcome.status >= 200 && outcome.status < 300;
    console.log("Webhook attempt", {
      subscriptionId,
      webhookId: request.headers["webhook-id"],
      ...(eventId !== undefined ? { eventId } : { control: true }),
      outcome: describe(outcome),
    });
    if (eventId !== undefined) {
      const entry = this.#byEvent.get(eventId) ?? {
        acknowledged: new Set<string>(),
        attempted: new Set<string>(),
      };
      entry.attempted.add(subscriptionId);
      if (acknowledged) entry.acknowledged.add(subscriptionId);
      this.#byEvent.set(eventId, entry);
    }
    return outcome;
  };

  /** Subscription ids that acknowledged `eventId`. */
  acknowledged(eventId: string): ReadonlySet<string> {
    return this.#byEvent.get(eventId)?.acknowledged ?? new Set();
  }

  /** Subscription ids an attempt to deliver `eventId` was made to. */
  attempted(eventId: string): ReadonlySet<string> {
    return this.#byEvent.get(eventId)?.attempted ?? new Set();
  }

  /** Forget what was recorded for these events, once a handler has read it. */
  forget(eventIds: Iterable<string>): void {
    for (const eventId of eventIds) this.#byEvent.delete(eventId);
  }
}

/**
 * The extension's `onerror`. The SDK reports only what nothing else can (an
 * abandoned delivery, a failed store read, a dropped payload), so these are real
 * failures and log at ERROR.
 */
export function logEventsError(error: Error): void {
  console.error("MCP Events SDK error", { error: error.message });
}

/**
 * Wait for the extension's webhook work to finish (see the module docblock),
 * or for `deadlineMs`, whichever comes first. Resolves `true` when everything
 * settled; on the deadline it logs and resolves `false`, leaving the rest to
 * the SDK should the instance be reused.
 */
export async function settleDeliveries(
  events: Pick<EventsExtension, "settled">,
  deadlineMs: number = SETTLE_DEADLINE_MS,
): Promise<boolean> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = new Promise<false>((resolve) => {
    timer = setTimeout(() => resolve(false), deadlineMs);
  });
  try {
    const settled = await Promise.race([
      events.settled().then(() => true as const),
      deadline,
    ]);
    if (!settled) {
      console.error("Webhook deliveries did not settle before the deadline", {
        deadlineMs,
      });
    }
    return settled;
  } finally {
    clearTimeout(timer);
  }
}
