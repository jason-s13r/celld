// node:net for celld (Homeflare patch).
//
// The address helpers only: isIP, isIPv4 and isIPv6. They're what libraries
// in Workers reach for, usually to check a URL's host before fetching it
// (Fedify's public-URL check, for one). Sockets and servers aren't here;
// calling one throws with the member's name, as the generic stub did.
//
// The patterns are Node's own (lib/internal/net.js, MIT), so the answers
// match Node and workerd for the same input, zone IDs included.
//
// Injected lazily, so an isolate that never imports node:net pays nothing.
(() => {
  "use strict";

  const v4Seg = "(?:25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9][0-9]|[0-9])";
  const v4Str = `(?:${v4Seg}\\.){3}${v4Seg}`;
  const IPv4Reg = new RegExp(`^${v4Str}$`);

  const v6Seg = "(?:[0-9a-fA-F]{1,4})";
  const IPv6Reg = new RegExp(
    "^(?:" +
      `(?:${v6Seg}:){7}(?:${v6Seg}|:)|` +
      `(?:${v6Seg}:){6}(?:${v4Str}|:${v6Seg}|:)|` +
      `(?:${v6Seg}:){5}(?::${v4Str}|(?::${v6Seg}){1,2}|:)|` +
      `(?:${v6Seg}:){4}(?:(?::${v6Seg}){0,1}:${v4Str}|(?::${v6Seg}){1,3}|:)|` +
      `(?:${v6Seg}:){3}(?:(?::${v6Seg}){0,2}:${v4Str}|(?::${v6Seg}){1,4}|:)|` +
      `(?:${v6Seg}:){2}(?:(?::${v6Seg}){0,3}:${v4Str}|(?::${v6Seg}){1,5}|:)|` +
      `(?:${v6Seg}:){1}(?:(?::${v6Seg}){0,4}:${v4Str}|(?::${v6Seg}){1,6}|:)|` +
      `(?::(?:(?::${v6Seg}){0,5}:${v4Str}|(?::${v6Seg}){1,7}|:))` +
      ")(?:%[0-9a-zA-Z-.:]{1,})?$",
  );

  // Node stringifies its argument, so isIP(null) is 0 rather than a throw.
  const isIPv4 = (input) => IPv4Reg.test(`${input}`);
  const isIPv6 = (input) => IPv6Reg.test(`${input}`);
  const isIP = (input) => {
    if (isIPv4(input)) return 4;
    if (isIPv6(input)) return 6;
    return 0;
  };

  const notImplemented = (name) => {
    const fn = function () {
      throw new Error(`node:net.${name} is not implemented in celld`);
    };
    Object.defineProperty(fn, "name", { value: name });
    return fn;
  };

  const net = {
    isIP,
    isIPv4,
    isIPv6,
    BlockList: notImplemented("BlockList"),
    connect: notImplemented("connect"),
    createConnection: notImplemented("createConnection"),
    createServer: notImplemented("createServer"),
    Server: notImplemented("Server"),
    Socket: notImplemented("Socket"),
    SocketAddress: notImplemented("SocketAddress"),
    Stream: notImplemented("Stream"),
  };
  __celld.__netModule = net;
})();
