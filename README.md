# MCP Events Serverless Agent — Earthquake Monitoring

A sample that demonstrates the webhook delivery mode of the [MCP Events extension (SEP-3415)](https://modelcontextprotocol.io/seps/3415-events-extension.md),
by using MCP events to wake a serverless [Strands](https://strandsagents.com)
agent. The MCP servers and client are built on the official TypeScript SDK's SEP-3415
support ([typescript-sdk#3209](https://github.com/modelcontextprotocol/typescript-sdk/pull/3209)),
vendored from its merge commit until a release includes it.

![Screenshot of sample app home page.](/screenshots/Screenshot-Home-Page.png)

This sample app provides multi-customer earthquake monitoring. Each user
configures their own filters (minimum magnitude, geographic region, max depth)
and briefing schedule. The agent accumulates earthquake observations in its
conversation history and periodically synthesizes them into a briefing report
for the user.

![Screenshot of agent conversation.](/screenshots/Screenshot-Agent-Conversation.png)

![Screenshot of briefing reports.](/screenshots/Screenshot-Briefing-Reports.png)

*This is sample/demo code intended to illustrate the MCP Events extension and a wake/sleep serverless agent pattern. It is not production-hardened.*

## Architecture

The system consists of:

- **MCP Servers** — declare event types, manage webhook subscriptions, deliver signed events to webhook targets
- **MCP Client/Host application** — subscribes to events, receives and processes them, manages customer state
- **External systems** — [USGS Real-time Feed](https://earthquake.usgs.gov/earthquakes/feed/), Amazon Bedrock

At a high-level, there are three major components:

1. **MCP Server 1 — USGS Earthquake Feed** polls the [USGS GeoJSON feed](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php) every 5 minutes,
  detects new earthquakes with cursor-based deduplication, and delivers each one as an
  `earthquake.detected` event to every subscription whose filter matches.
1. **MCP Server 2 — Message Scheduler** fires a `briefing.trigger` event per
  customer on that customer's configured interval (or on demand).
1. The **Strands agent** wakes on each event. Its conversation history accumulates the
  earthquake events for the customer: each earthquake becomes a user message plus an LLM analysis
  response. Each briefing trigger event asks the LLM to synthesize the whole
  conversation into a report via a `save_report` tool.

The system is entirely serverless: The agent has zero running compute until an event arrives:
webhook events wake the Lambda-hosted Strands agent just long enough to process the event and persist its state.
Likewise, both MCP servers run as Lambda functions, triggered on EventBridge schedules.
They have no long-running processes — they wake, check for work, deliver webhooks, and
exit.

The two MCP servers (top and bottom) deliver events to the client application (middle) via
signed webhooks (solid orange arrows).
Inside the client application, events flow through a Webhook
Receiver → SQS queue → Strands Agent pipeline, with the agent invoking Bedrock
for LLM analysis and persisting conversation state to S3.

<img src="diagrams/1-overview.png" alt="High-level overview" width="900">

### Event delivery

Each delivery is a signed HTTP POST (Standard Webhooks HMAC-SHA256) with an
`X-MCP-Subscription-Id` header that the receiver uses to look up the correct
per-subscription secret and route the event to the right customer. The MCP
SDK does the signing and delivery: each server registers its event type as
emit-only, calls `emit()` for each event, and waits for the SDK to finish
delivering before its Lambda invocation returns. Besides events, the servers
POST `gap` and `terminated` control envelopes, which the receiver forwards to
the agent like events.

When the Strands agent handler is invoked with a webhook event, it goes through the following steps:
1. It translates the MCP server's subscription ID in the event to the application's customer ID.
1. It acquires a lock on the customer ID, so that multiple agent invocations don't overwrite each other.
1. It looks up any existing agent session data (including previous conversation history)
   associated with that customer in S3, and loads it into the Strands agent.
1. It adds the event as a user message in the conversation history. This could be an earthquake event
   or a briefing event.
1. It runs the agent. For earthquake events, the LLM responds with an analysis of the most
   recent earthquake. For briefing events, the LLM calls an agent tool that stores a briefing report.
1. It stores the agent's session data back to S3. For briefing events, the session data is cleared,
   so that future reports don't contain duplicate earthquake data.
1. It releases the lock on the customer ID.

<img src="diagrams/2-event-delivery.png" alt="Event delivery flow" width="1000">

### Subscription management

The Subscription Manager is the MCP client's subscription lifecycle owner. It
calls `events/subscribe` on both servers per customer — supplying filter
arguments (magnitude, region, depth) for the earthquake feed, an interval
for the briefing trigger, a per-customer callback URL, and a client-generated
`whsec_` signing secret for each subscription.

Before a server creates a subscription it verifies that the callback endpoint
wants the deliveries: it POSTs a signed challenge, and the endpoint must echo
it back. That challenge arrives while `events/subscribe` is still in flight,
before the Subscription Manager has stored the new subscription. So the
Subscription Manager first registers the secret as pending for the customer
in the Data API, and the Webhook Receiver echoes the challenge only if one of
the customer's pending secrets verifies its signature.

The MCP servers' subscriptions also require periodic refreshing or they expire
(using TTLs on subscription records in DynamODB). The client's Subscription Manager
maintains those subscriptions by periodically calling `events/subscribe` on each
server.

<img src="diagrams/3-subscriptions.png" alt="Subscription management" width="550">

### Customer webapp

Customers can self-service manage their configuration and view reports through a SvelteKit
SPA served via CloudFront. The webapp authenticates with Cognito and calls the
Data API with a JWT to manage config, read reports, and view the agent's
conversation history.

The distribution is not anonymously reachable. A CloudFront viewer-request
Lambda@Edge function gates every request — including the landing page and the JS
bundle — on a valid Cognito session, redirecting to the Hosted UI when there
isn't one. The SPA keeps its own in-memory PKCE flow for its Data API calls, so
signing in is the Hosted UI form followed by the SPA's own "Sign in" button,
which completes with no second password prompt.

> **Note on the demo's access model.** A real public version of this app would be
> open in two places where this sample is deliberately closed:
>
> - **The CloudFront distribution would be public**, serving the marketing landing
>   page to anyone, with authentication starting only when a visitor signs in.
>   Here the edge gate fronts the entire distribution instead, so the landing page
>   never reaches an anonymous viewer. (The SPA still renders that page, but only
>   after the gate has already let you through — or locally under `npm run dev`.)
> - **You would be able to create an account from the website.** The Cognito user
>   pool has self sign-up disabled, so the "Create account" button on the landing
>   page cannot work; an administrator provisions users out of band instead (see
>   [DEVELOPMENT.md](DEVELOPMENT.md)).
>
> Both restrictions exist because this is a demo of MCP Events rather than a
> service accepting real customers: there is no reason to expose it to the
> internet or to let strangers create sessions in it. Neither is a constraint of
> the architecture — opening them up means removing the edge gate from
> `WebappStack` and enabling `selfSignUpEnabled` in `AuthStack`.

<img src="diagrams/4-webapp.png" alt="Customer webapp" width="600">

## Getting started

See [DEVELOPMENT.md](DEVELOPMENT.md) for prerequisites, install, build, lint,
test, deploy, and usage instructions.

## MCP Events coverage

See [MCP-EVENTS-COVERAGE.md](MCP-EVENTS-COVERAGE.md) for a detailed breakdown
of which parts of
[SEP-3415](https://modelcontextprotocol.io/seps/3415-events-extension.md)
are implemented in this project.

## License

Apache-2.0.
