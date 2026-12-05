// Smoke test for the ratelimit binding: limit({ key }) → { success }, counted
// per namespace id and key.
const expectEqual = (name, got, want) => ({ name, ok: JSON.stringify(got) === JSON.stringify(want), got });

export default {
  async fetch(request, env) {
    const key = crypto.randomUUID();
    const checks = [
      expectEqual("first", await env.TWO.limit({ key }), { success: true }),
      expectEqual("second, through the shared namespace", await env.TWO_AGAIN.limit({ key }), { success: true }),
      expectEqual("third is limited", await env.TWO.limit({ key }), { success: false }),
      expectEqual("another key", await env.TWO.limit({ key: key + "-b" }), { success: true }),
      expectEqual("another namespace", await env.OTHER.limit({ key }), { success: true }),
    ];
    let threw = null;
    try { await env.TWO.limit({}); } catch (e) { threw = e.constructor.name; }
    checks.push(expectEqual("no key throws", threw, "TypeError"));
    const failed = checks.filter((c) => !c.ok);
    return Response.json({ ok: failed.length === 0, failed, checks }, { status: failed.length ? 500 : 200 });
  },
};
