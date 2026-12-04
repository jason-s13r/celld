// Smoke test for the node:url patch. Expected values are Node's answers for
// the same calls. GET / answers a JSON report; every check is { name, ok, got }.
import { domainToASCII, domainToUnicode, fileURLToPath, pathToFileURL, urlToHttpOptions } from "node:url";
import url from "node:url";

const expectEqual = (name, got, want) => ({ name, ok: JSON.stringify(got) === JSON.stringify(want), got });
const expectThrows = (name, fn, code) => {
  try {
    fn();
    return { name, ok: false, got: "no error" };
  } catch (error) {
    return { name, ok: code ? error.code === code : true, got: `${error.code ?? ""} ${error.message}` };
  }
};

export default {
  async fetch() {
    const checks = [
      // Node's test-url-domain-ascii-unicode.js cases
      expectEqual("ascii español.com", domainToASCII("español.com"), "xn--espaol-zwa.com"),
      expectEqual("ascii 中文.com", domainToASCII("中文.com"), "xn--fiq228c.com"),
      expectEqual("ascii ïnhqgjv.com", domainToASCII("ïnhqgjv.com"), "xn--nhqgjv-cva.com"),
      expectEqual("ascii upper", domainToASCII("EXAMPLE.Com"), "example.com"),
      expectEqual("ascii invalid", domainToASCII("xn--iñvalid.com"), ""),
      expectEqual("ascii empty", domainToASCII(""), ""),
      expectEqual("ascii ipv4", domainToASCII("127.0.0.1"), "127.0.0.1"),
      expectEqual("ascii handle domain", domainToASCII("1j.nz"), "1j.nz"),
      expectEqual("unicode xn--espaol-zwa.com", domainToUnicode("xn--espaol-zwa.com"), "español.com"),
      expectEqual("unicode xn--fiq228c.com", domainToUnicode("xn--fiq228c.com"), "中文.com"),
      expectEqual("unicode ascii", domainToUnicode("example.com"), "example.com"),
      expectEqual("unicode invalid", domainToUnicode("xn--iñvalid.com"), ""),
      expectThrows("ascii missing arg", () => domainToASCII(), "ERR_MISSING_ARGS"),

      expectEqual("fileURLToPath", fileURLToPath("file:///a/b%20c.txt"), "/a/b c.txt"),
      expectThrows("fileURLToPath http", () => fileURLToPath("http://x/"), "ERR_INVALID_URL_SCHEME"),
      expectThrows("fileURLToPath host", () => fileURLToPath("file://host/a"), "ERR_INVALID_FILE_URL_HOST"),
      expectThrows("fileURLToPath %2F", () => fileURLToPath("file:///a%2Fb"), "ERR_INVALID_FILE_URL_PATH"),
      expectEqual("pathToFileURL", pathToFileURL("/a/b c?#%").href, "file:///a/b%20c%3F%23%25"),
      expectEqual("pathToFileURL relative", pathToFileURL("x/../y/").href, "file:///y/"),

      expectEqual("urlToHttpOptions", (() => {
        const o = urlToHttpOptions(new URL("https://u:p%40@[::1]:8443/p?q=1#h"));
        return [o.protocol, o.hostname, o.port, o.path, o.auth, o.hash];
      })(), ["https:", "::1", 8443, "/p?q=1", "u:p@", "#h"]),

      expectEqual("format URL", url.format(new URL("https://u:p@xn--espaol-zwa.com:8080/a?b#c")),
        "https://u:p@xn--espaol-zwa.com:8080/a?b#c"),
      expectEqual("format URL options", url.format(new URL("https://u:p@xn--espaol-zwa.com/a?b#c"),
        { auth: false, fragment: false, search: false, unicode: true }), "https://español.com/a"),
      expectEqual("format object", url.format({ protocol: "https", hostname: "example.com", pathname: "/a#b", query: { x: "1 2", y: ["a", "b"] } }),
        "https://example.com/a%23b?x=1%202&y=a&y=b"),
      expectEqual("format mailto", url.format({ protocol: "mailto", pathname: "a@b.c" }), "mailto:a@b.c"),
      expectThrows("parse not implemented", () => url.parse("http://x/")),

      expectEqual("URL is the global", url.URL === URL && url.URLSearchParams === URLSearchParams, true),
    ];
    const failed = checks.filter((c) => !c.ok);
    return Response.json({ ok: failed.length === 0, failed, checks }, { status: failed.length ? 500 : 200 });
  },
};
