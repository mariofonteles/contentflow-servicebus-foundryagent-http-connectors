import { createLucideIcon } from "lucide-react";

type IconNode = Parameters<typeof createLucideIcon>[1];

/*
 * Icons for the event-driven executors, drawn on Lucide's 24x24 grid (stroke 2, round caps and joins, no fill,
 * 1px padding) and created with lucide-react, so they render exactly like the library icons that other catalog
 * entries name. Each icon is a base glyph with a modifier in the bottom-right corner, as in Lucide's own
 * modifier icons: an arrow down receives, an arrow up sends, a two-way arrow calls and reads the response.
 */

// Two queued messages; the front one leaves its bottom-right corner to the modifier
const queuedMessages: IconNode = [
  ["path", { d: "M17 12.5V10a2 2 0 0 0-2-2H4a2 2 0 0 0-2 2v7a2 2 0 0 0 2 2h8.5", key: "front" }],
  ["path", { d: "M17 10.5 10.6 14.6a1.9 1.9 0 0 1-2.2 0L2 10.5", key: "flap" }],
  ["path", { d: "M6 4h13a2 2 0 0 1 2 2v6", key: "queued" }],
];

// Globe of radius 8 centred at (10, 10), open in the bottom-right quadrant for the modifier
const globe: IconNode = [
  ["path", { d: "M12.07 17.73A8 8 0 1 1 17.99 10.42", key: "outline" }],
  ["path", { d: "M10 2a11.6 11.6 0 0 0 0 16 11.6 11.6 0 0 0 0-16", key: "meridian" }],
  ["path", { d: "M2 10h16", key: "equator" }],
];

const arrowDown: IconNode = [
  ["path", { d: "M19 16v6", key: "down-shaft" }],
  ["path", { d: "m16 19 3 3 3-3", key: "down-head" }],
];

const arrowUp: IconNode = [
  ["path", { d: "M19 22v-6", key: "up-shaft" }],
  ["path", { d: "m16 19 3-3 3 3", key: "up-head" }],
];

const requestResponse: IconNode = [
  ["path", { d: "M16 15h6", key: "request" }],
  ["path", { d: "m20 13 2 2-2 2", key: "request-head" }],
  ["path", { d: "M22 20h-6", key: "response" }],
  ["path", { d: "m18 18-2 2 2 2", key: "response-head" }],
];

/** `azure_service_bus_input`: receive queued messages. */
export const ServiceBusInput = createLucideIcon("ServiceBusInput", [...queuedMessages, ...arrowDown]);

/** `azure_service_bus_output`: send messages to a queue or topic. */
export const ServiceBusOutput = createLucideIcon("ServiceBusOutput", [...queuedMessages, ...arrowUp]);

/** `foundry_agent`: an agent head whose antenna ends in a spark. */
export const FoundryAgent = createLucideIcon("FoundryAgent", [
  ["rect", { x: "4", y: "10", width: "16", height: "11", rx: "2", key: "head" }],
  ["path", { d: "M9 14.5v2", key: "left-eye" }],
  ["path", { d: "M15 14.5v2", key: "right-eye" }],
  ["path", { d: "M2 15.5h2", key: "left-ear" }],
  ["path", { d: "M20 15.5h2", key: "right-ear" }],
  ["path", { d: "M12 10V8", key: "antenna" }],
  ["path", { d: "M12 2c.3 1.6 1.4 2.7 3 3-1.6.3-2.7 1.4-3 3-.3-1.6-1.4-2.7-3-3 1.6-.3 2.7-1.4 3-3z", key: "spark" }],
]);

/** `http_request`: call an endpoint and read its response. */
export const HttpRequest = createLucideIcon("HttpRequest", [...globe, ...requestResponse]);

/** `http_output`: deliver the result to an endpoint. */
export const HttpOutput = createLucideIcon("HttpOutput", [...globe, ...arrowUp]);
