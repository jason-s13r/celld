// Smoke test for the node:process patch: the module is the global process.
// Fedify builds its User-Agent from `${process.versions.node}`.
import process from "node:process";
import { env, versions, nextTick } from "node:process";
import * as namespace from "node:process";

const expectEqual = (name, got, want) => ({ name, ok: JSON.stringify(got) === JSON.stringify(want), got });

export default {
  async fetch() {
    const checks = [
      expectEqual("default is the global", process === globalThis.process, true),
      expectEqual("versions.node in a template", `Node.js/${process.versions.node}`, `Node.js/${globalThis.process.versions.node}`),
      expectEqual("named env", env === globalThis.process.env, true),
      expectEqual("named versions", versions.node, globalThis.process.versions.node),
      expectEqual("nextTick runs", await new Promise((resolve) => nextTick(resolve, "ticked")), "ticked"),
      expectEqual("namespace platform", namespace.platform, globalThis.process.platform),
      expectEqual("dynamic import", (await import("node:process")).default === globalThis.process, true),
    ];
    const failed = checks.filter((c) => !c.ok);
    return Response.json({ ok: failed.length === 0, failed, checks }, { status: failed.length ? 500 : 200 });
  },
};
