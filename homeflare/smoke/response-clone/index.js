// Smoke test for Response.clone() on a streaming body. GET / answers a JSON
// report; GET /served returns a streamed response after handing a clone to
// cache.put() in waitUntil (palm's media proxy), checked by run.sh's
// paths.txt.
const streamOf = (...parts) => {
  const encoder = new TextEncoder();
  return new ReadableStream({
    async pull(controller) {
      const next = parts.shift();
      if (next === undefined) controller.close();
      else controller.enqueue(encoder.encode(next));
    },
  });
};

const expectEqual = (name, got, want) => ({
  name,
  ok: JSON.stringify(got) === JSON.stringify(want),
  got,
});

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/served") {
      const response = new Response(streamOf("streamed ", "through ", "the host"), {
        headers: { "content-type": "text/plain", "x-smoke": "1" },
      });
      ctx.waitUntil(caches.default.put(new Request("https://smoke.invalid/served"), response.clone()));
      return response;
    }

    const checks = [];
    const original = new Response(streamOf("a", "b", "c"), { status: 201, headers: { "x-k": "v" } });
    const copy = original.clone();
    checks.push(expectEqual("original not used by clone", original.bodyUsed, false));
    checks.push(expectEqual("clone keeps status", copy.status, 201));
    checks.push(expectEqual("clone keeps headers", copy.headers.get("x-k"), "v"));
    checks.push(expectEqual("clone headers are separate", copy.headers === original.headers, false));
    // Read the clone first: a tee must buffer for the branch read later.
    checks.push(expectEqual("clone body", await copy.text(), "abc"));
    checks.push(expectEqual("original body", await original.text(), "abc"));

    const twice = new Response(streamOf("x", "y"));
    const first = twice.clone();
    const second = twice.clone();
    const texts = await Promise.all([twice.text(), first.text(), second.text()]);
    checks.push(expectEqual("clone of a clone", texts, ["xy", "xy", "xy"]));

    const used = new Response(streamOf("z"));
    await used.text();
    let threw = "";
    try { used.clone(); } catch (error) { threw = error.constructor.name; }
    checks.push(expectEqual("clone after use throws", threw, "TypeError"));

    checks.push(expectEqual("null body clone", new Response(null, { status: 204 }).clone().body, null));
    checks.push(expectEqual("bytes body clone", await new Response("bytes").clone().text(), "bytes"));

    const forCache = new Response(streamOf("cached ", "copy"));
    await caches.default.put(new Request("https://smoke.invalid/x"), forCache.clone());
    checks.push(expectEqual("original readable after cache.put(clone)", await forCache.text(), "cached copy"));

    const failed = checks.filter((c) => !c.ok);
    return Response.json({ ok: failed.length === 0, failed, checks }, { status: failed.length ? 500 : 200 });
  },
};
