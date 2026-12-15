import { createLucideIcon } from "lucide-react";

type IconNode = Parameters<typeof createLucideIcon>[1];

/*
 * Drawn on Lucide's 24x24 grid (stroke 2, round caps and joins, no fill, 1px padding) and created with
 * lucide-react, so it renders exactly like the library icons that other catalog entries name. A modifier in
 * the bottom-right corner, as in Lucide's own modifier icons: an arrow down receives, an arrow up sends, a
 * two-way arrow calls and reads the response.
 */

// Two queued messages; the front one leaves its bottom-right corner to the modifier
const queuedMessages: IconNode = [
  ["path", { d: "M17 12.5V10a2 2 0 0 0-2-2H4a2 2 0 0 0-2 2v7a2 2 0 0 0 2 2h8.5", key: "front" }],
  ["path", { d: "M17 10.5 10.6 14.6a1.9 1.9 0 0 1-2.2 0L2 10.5", key: "flap" }],
  ["path", { d: "M6 4h13a2 2 0 0 1 2 2v6", key: "queued" }],
];

const arrowDown: IconNode = [
  ["path", { d: "M19 16v6", key: "down-shaft" }],
  ["path", { d: "m16 19 3 3 3-3", key: "down-head" }],
];

const arrowUp: IconNode = [
  ["path", { d: "M19 22v-6", key: "up-shaft" }],
  ["path", { d: "m16 19 3-3 3 3", key: "up-head" }],
];

/** `azure_service_bus_input`: receive queued messages. */
export const ServiceBusInput = createLucideIcon("ServiceBusInput", [...queuedMessages, ...arrowDown]);

/** `azure_service_bus_output`: send messages to a queue or topic. */
export const ServiceBusOutput = createLucideIcon("ServiceBusOutput", [...queuedMessages, ...arrowUp]);
