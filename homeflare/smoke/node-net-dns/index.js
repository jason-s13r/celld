// Smoke test for the node:net and node:dns patch. Each import style is used
// once: named, default, namespace and dynamic. GET / answers a JSON report;
// every check is { name, ok, got }.
import { isIP, isIPv4, isIPv6 } from "node:net";
import dns from "node:dns/promises";
import * as dnsCallback from "node:dns";

const expectEqual = (name, got, want) => ({
  name,
  ok: JSON.stringify(got) === JSON.stringify(want),
  got,
});

const expectThrows = async (name, fn, code) => {
  try {
    await fn();
    return { name, ok: false, got: "no error" };
  } catch (error) {
    return { name, ok: code ? error.code === code : true, got: `${error.code ?? ""} ${error.message}` };
  }
};

export default {
  async fetch(request) {
    const checks = [
      // node:net, cases from Node's test-net-isip.js
      expectEqual("isIP 127.0.0.1", isIP("127.0.0.1"), 4),
      expectEqual("isIP x127.0.0.1", isIP("x127.0.0.1"), 0),
      expectEqual("isIP 0000:0000:0000:0000:0000:0000:0000:0000", isIP("0000:0000:0000:0000:0000:0000:0000:0000"), 6),
      expectEqual("isIP ::1", isIP("::1"), 6),
      expectEqual("isIP ::ffff:127.0.0.1", isIP("::ffff:127.0.0.1"), 6),
      expectEqual("isIP fe80::1%eth0", isIP("fe80::1%eth0"), 6),
      expectEqual("isIP 1050:0:0:0:5:600:300c:326b", isIP("1050:0:0:0:5:600:300c:326b"), 6),
      expectEqual("isIP 2001:252:0:1::2008:6", isIP("2001:252:0:1::2008:6"), 6),
      expectEqual("isIP 2001:dead:beef:1::2008:6", isIP("2001:dead:beef:1::2008:6"), 6),
      expectEqual("isIP 256.0.0.0", isIP("256.0.0.0"), 0),
      expectEqual("isIP 1:2:3::4:5:6:7:8:9", isIP("1:2:3::4:5:6:7:8:9"), 0),
      expectEqual("isIP 1.2.3.4.5", isIP("1.2.3.4.5"), 0),
      expectEqual("isIP example.com", isIP("example.com"), 0),
      expectEqual("isIP empty", isIP(""), 0),
      expectEqual("isIP null", isIP(null), 0),
      expectEqual("isIPv4 127.0.0.1", isIPv4("127.0.0.1"), true),
      expectEqual("isIPv4 ::1", isIPv4("::1"), false),
      expectEqual("isIPv6 ::1", isIPv6("::1"), true),
      expectEqual("isIPv6 127.0.0.1", isIPv6("127.0.0.1"), false),

      // node:dns/promises
      expectEqual("lookup literal v4", await dns.lookup("10.1.2.3"), { address: "10.1.2.3", family: 4 }),
      expectEqual("lookup literal v6 all", await dns.lookup("::1", { all: true }), [{ address: "::1", family: 6 }]),
      expectEqual("lookup localhost has 127.0.0.1",
        (await dns.lookup("localhost", { all: true })).some((r) => r.address === "127.0.0.1"), true),
      expectEqual("lookup localhost family 4",
        (await dns.lookup("localhost", 4)).family, 4),
      await expectThrows("lookup .invalid is ENOTFOUND",
        () => dns.lookup("does-not-exist.invalid"), "ENOTFOUND"),
      await expectThrows("lookup bad family", () => dns.lookup("localhost", 5), "ERR_INVALID_ARG_VALUE"),
      await expectThrows("resolve4 not implemented", () => dns.resolve4("localhost")),

      // node:dns callback style, through a namespace import
      expectEqual("callback lookup literal",
        await new Promise((resolve) =>
          dnsCallback.lookup("192.0.2.1", (error, address, family) => resolve([error, address, family]))),
        [null, "192.0.2.1", 4]),
      expectEqual("dns.promises is node:dns/promises", dnsCallback.promises.lookup === dns.lookup, true),
    ];

    // Dynamic import, which goes through the namespace path.
    const net = await import("node:net");
    checks.push(expectEqual("dynamic import isIP", net.isIP("::1"), 6));

    // Optional: a public name, when the node has DNS (GET /?public=example.com).
    const publicName = new URL(request.url).searchParams.get("public");
    if (publicName) {
      const found = await dns.lookup(publicName, { all: true });
      checks.push({ name: `lookup ${publicName}`, ok: found.length > 0 && found.every((r) => isIP(r.address) === r.family), got: found });
    }

    const failed = checks.filter((c) => !c.ok);
    return Response.json({ ok: failed.length === 0, failed, checks }, { status: failed.length ? 500 : 200 });
  },
};
