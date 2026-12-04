// Smoke test for the media binding without a media service (CELLD_MEDIA_URL
// unset, as under run.sh): the API's shape, its argument checks, and the
// error a result gives. The transforms themselves are tested with
// Homeflare's homeflare-media.
const expectEqual = (name, got, want) => ({ name, ok: JSON.stringify(got) === JSON.stringify(want), got });
const stream = () => new Response("not really media").body;

export default {
  async fetch(request, env) {
    const checks = [
      expectEqual("binding has input()", typeof env.MEDIA?.input, "function"),
      expectEqual("chain has output()", typeof env.MEDIA.input(stream()).transform({ width: 100 }).output, "function"),
    ];
    const result = env.MEDIA.input(stream()).transform({ width: 100 }).output({ mode: "frame" });
    checks.push(expectEqual("result methods", [typeof result.response, typeof result.media, typeof result.contentType], ["function", "function", "function"]));
    try {
      await result.response();
      checks.push({ name: "no service rejects", ok: false, got: "resolved" });
    } catch (error) {
      checks.push(expectEqual("no service rejects with MediaError", [error.name, error.code, /CELLD_MEDIA_URL/.test(error.message)], ["MediaError", 9500, true]));
    }
    const input = env.MEDIA.input(stream());
    input.output({ mode: "frame" });
    let second = "";
    try { input.output({ mode: "frame" }); } catch (error) { second = error.constructor.name; }
    checks.push(expectEqual("an input is used once", second, "TypeError"));
    let bad = "";
    try { env.MEDIA.input("a string"); } catch (error) { bad = error.constructor.name; }
    checks.push(expectEqual("input takes a stream", bad, "TypeError"));
    const failed = checks.filter((c) => !c.ok);
    return Response.json({ ok: failed.length === 0, failed, checks }, { status: failed.length ? 500 : 200 });
  },
};
