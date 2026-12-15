import { createLucideIcon } from "lucide-react";

type IconNode = Parameters<typeof createLucideIcon>[1];

/*
 * Drawn on Lucide's 24x24 grid (stroke 2, round caps and joins, no fill, 1px padding) and created with
 * lucide-react, so it renders exactly like the library icons that other catalog entries name. A modifier in
 * the bottom-right corner, as in Lucide's own modifier icons: an arrow down receives, an arrow up sends, a
 * two-way arrow calls and reads the response.
 */

// Globe of radius 8 centred at (10, 10), open in the bottom-right quadrant for the modifier
const globe: IconNode = [
  ["path", { d: "M12.07 17.73A8 8 0 1 1 17.99 10.42", key: "outline" }],
  ["path", { d: "M10 2a11.6 11.6 0 0 0 0 16 11.6 11.6 0 0 0 0-16", key: "meridian" }],
  ["path", { d: "M2 10h16", key: "equator" }],
];

const requestResponse: IconNode = [
  ["path", { d: "M16 15h6", key: "request" }],
  ["path", { d: "m20 13 2 2-2 2", key: "request-head" }],
  ["path", { d: "M22 20h-6", key: "response" }],
  ["path", { d: "m18 18-2 2 2 2", key: "response-head" }],
];

const arrowUp: IconNode = [
  ["path", { d: "M19 22v-6", key: "up-shaft" }],
  ["path", { d: "m16 19 3-3 3 3", key: "up-head" }],
];

/** `http_request`: call an endpoint and read its response. */
export const HttpRequest = createLucideIcon("HttpRequest", [...globe, ...requestResponse]);

/** `http_output`: deliver the result to an endpoint. */
export const HttpOutput = createLucideIcon("HttpOutput", [...globe, ...arrowUp]);
