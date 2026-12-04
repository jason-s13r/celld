// Smoke test for the version_metadata binding: Cloudflare's frozen
// { id, tag, timestamp } with the values the config set.
const expectEqual = (name, got, want) => ({ name, ok: JSON.stringify(got) === JSON.stringify(want), got });

export default {
  async fetch(request, env) {
    const vm = env.CF_VERSION_METADATA;
    const checks = [
      expectEqual("is an object", typeof vm, "object"),
      expectEqual("fields", { ...vm }, { id: "7b2f4b49-9d0a-4d0e-8a2b-1f3c5d6e7f80", tag: "v1.2.3", timestamp: "2026-12-05T08:00:00.000Z" }),
      expectEqual("frozen", Object.isFrozen(vm), true),
      expectEqual("timestamp parses", new Date(vm.timestamp).toISOString(), vm.timestamp),
    ];
    const failed = checks.filter((c) => !c.ok);
    return Response.json({ ok: failed.length === 0, failed, checks }, { status: failed.length ? 500 : 200 });
  },
};
