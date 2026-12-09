/**
 * Public surface of the @mcp-events/mcp-server-core package.
 *
 * The machinery the two MCP servers (USGS / MCP Server 1 and Scheduler / MCP
 * Server 2) share for running the MCP SDK's Events extension (SEP-3415) on
 * Lambda: the side-effecting client singletons + test seams, environment
 * lookups, the DynamoDB webhook subscription store, webhook delivery plumbing
 * (outcome recording and settling before the invocation returns), and the API
 * Gateway adapter for the SDK's HTTP handler. Each server keeps only its own
 * domain logic and wires it together with these primitives.
 *
 * Consumers should import from this barrel rather than reaching into individual
 * modules so the internal layout can be refactored freely.
 */

export * from "./clients.js";
export * from "./delivery.js";
export * from "./dynamo-subscription-store.js";
export * from "./env.js";
export * from "./mcp-lambda-adapter.js";
