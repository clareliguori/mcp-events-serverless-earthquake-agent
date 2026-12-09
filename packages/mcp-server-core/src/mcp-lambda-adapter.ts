/**
 * Lambda adapter for the MCP SDK's `createMcpHandler`.
 *
 * Bridges API Gateway proxy events to the SDK's web-standard handler, which
 * serves the stateless 2026-07-28 protocol revision that the Events extension
 * (SEP-3415) requires. Every request gets a fresh `McpServer` from the factory;
 * the `EventsExtension` the factory installs is a module singleton, so its
 * registered event types and its webhook store outlive any one request.
 *
 * The API Gateway methods use IAM auth, so the caller is already authenticated
 * when the request arrives. Its identity becomes the request's `authInfo`, from
 * which the extension's `getPrincipal` ({@link principalOf}) reads the webhook
 * principal (SEP-3415 requires an authenticated principal for `events/subscribe`
 * and `events/unsubscribe`, and the principal is part of the subscription key).
 */

import type { AuthInfo, McpServer, ServerContext } from "@modelcontextprotocol/server";
import { createMcpHandler } from "@modelcontextprotocol/server";
import type { APIGatewayProxyEvent, APIGatewayProxyResult } from "aws-lambda";

/**
 * The stable principal for an IAM caller: its role, without the session name.
 *
 * API Gateway reports an assumed-role caller as
 * `arn:aws:sts::<account>:assumed-role/<role>/<session>`. The session name is
 * not stable across a role's sessions, and the principal is part of every
 * webhook subscription's key, so the principal is the role ARN
 * (`arn:aws:sts::<account>:assumed-role/<role>`). Any other caller ARN (an IAM
 * user, say) is used as is. Returns `undefined` when API Gateway supplied no
 * caller identity.
 */
export function iamPrincipalOf(event: APIGatewayProxyEvent): string | undefined {
  const arn = event.requestContext?.identity?.userArn;
  if (typeof arn !== "string" || arn.length === 0) return undefined;
  const assumed = /^(arn:[^:]+:sts::\d+:assumed-role\/[^/]+)\/.+$/.exec(arn);
  return assumed?.[1] ?? arn;
}

/** The `getPrincipal` for `EventsExtension`: the IAM principal the adapter put in `authInfo`. */
export function principalOf(ctx: ServerContext): string | null {
  const principal = ctx.http?.authInfo?.extra?.principal;
  return typeof principal === "string" && principal.length > 0 ? principal : null;
}

/** Convert an API Gateway proxy event to a web-standard Request. */
function toWebRequest(event: APIGatewayProxyEvent): Request {
  const protocol = event.headers?.["X-Forwarded-Proto"] ?? "https";
  const host = event.headers?.Host ?? event.headers?.host ?? "localhost";
  const path = event.path ?? "/";
  const url = `${protocol}://${host}${path}`;

  const headers = new Headers();
  if (event.headers) {
    for (const [key, value] of Object.entries(event.headers)) {
      if (value) headers.set(key, value);
    }
  }

  const body =
    event.body !== null && event.body !== undefined
      ? event.isBase64Encoded
        ? Buffer.from(event.body, "base64").toString("utf8")
        : event.body
      : undefined;

  return new Request(url, {
    method: event.httpMethod,
    headers,
    body: body ?? null,
  });
}

/** Convert a web-standard Response to an API Gateway proxy result. */
async function toApiGatewayResult(
  response: Response,
): Promise<APIGatewayProxyResult> {
  const headers: Record<string, string> = {};
  response.headers.forEach((value, key) => {
    headers[key] = value;
  });
  const body = await response.text();
  return { statusCode: response.status, headers, body };
}

/**
 * Create an API Gateway Lambda handler that serves MCP through the SDK's
 * `createMcpHandler`. Responses are always single JSON bodies, since API
 * Gateway REST APIs buffer the response anyway; the event types these servers
 * register offer webhook delivery only, so nothing needs a stream. Pre-2026
 * (legacy) requests are rejected: Events is served on 2026-07-28 only.
 */
export function createMcpLambdaHandler(
  factory: () => McpServer,
): (event: APIGatewayProxyEvent) => Promise<APIGatewayProxyResult> {
  const handler = createMcpHandler(factory, {
    legacy: "reject",
    responseMode: "json",
    // SDK diagnostics go to INFO: the log-error alarms match WARN, and the SDK
    // warns once per handler about responseMode 'json', which is deliberate here
    // (so on every cold start). Real failures still arrive through onerror.
    logger: {
      warn: (...args: unknown[]) => {
        console.info("MCP SDK diagnostic", ...args);
      },
    },
    onerror: (error) => {
      console.error("MCP handler error", { error: error.message });
    },
  });

  return async (event: APIGatewayProxyEvent): Promise<APIGatewayProxyResult> => {
    const principal = iamPrincipalOf(event);
    const authInfo: AuthInfo | undefined =
      principal === undefined
        ? undefined
        : {
            // API Gateway verified the SigV4 signature; there is no bearer token.
            token: "",
            clientId: principal,
            scopes: [],
            extra: { principal },
          };
    const response = await handler.fetch(
      toWebRequest(event),
      authInfo === undefined ? undefined : { authInfo },
    );
    return toApiGatewayResult(response);
  };
}
