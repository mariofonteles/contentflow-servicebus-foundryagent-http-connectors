import { createLucideIcon } from "lucide-react";

type IconNode = Parameters<typeof createLucideIcon>[1];

/*
 * Drawn on Lucide's 24x24 grid (stroke 2, round caps and joins, no fill, 1px padding) and created with
 * lucide-react, so it renders exactly like the library icons that other catalog entries name.
 */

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
