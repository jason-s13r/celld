// node:url for celld (Homeflare patch).
//
// The WHATWG side of Node's url module: URL and URLSearchParams (the
// globals), domainToASCII and domainToUnicode (through the __domain_to_ascii
// and __domain_to_unicode host ops, which follow Node's own steps),
// fileURLToPath and pathToFileURL (POSIX, as in workerd), urlToHttpOptions,
// and format() for a URL or a legacy URL object. Fedify uses domainToASCII
// and domainToUnicode for WebFinger handles.
//
// The legacy parser (parse, resolve, resolveObject, Url) isn't here; calling
// one throws with its name, as the generic stub did.
//
// Injected lazily, so an isolate that never imports node:url pays nothing.
(() => {
  "use strict";

  const nodeError = (Type, code, message) => {
    const error = new Type(message);
    error.code = code;
    return error;
  };
  const invalidArgType = (name, expected, value) =>
    nodeError(
      TypeError,
      "ERR_INVALID_ARG_TYPE",
      `The "${name}" argument must be ${expected}. Received ${value === null ? "null" : typeof value}`,
    );

  // Node throws only when the argument is missing; undefined is "undefined".
  const domainToASCII = (...args) => {
    if (args.length < 1) {
      throw nodeError(TypeError, "ERR_MISSING_ARGS", 'The "domain" argument must be specified');
    }
    return __domain_to_ascii(`${args[0]}`);
  };
  const domainToUnicode = (...args) => {
    if (args.length < 1) {
      throw nodeError(TypeError, "ERR_MISSING_ARGS", 'The "domain" argument must be specified');
    }
    return __domain_to_unicode(`${args[0]}`);
  };

  const isURL = (value) =>
    value instanceof URL ||
    (value != null && typeof value.href === "string" && typeof value.protocol === "string" &&
      value.auth === undefined && value.path === undefined);

  // POSIX, as workerd: no drive letters, and a file URL's host must be empty.
  const fileURLToPath = (path) => {
    if (typeof path === "string") path = new URL(path);
    else if (!isURL(path)) throw invalidArgType("path", "of type string or an instance of URL", path);
    if (path.protocol !== "file:") {
      throw nodeError(TypeError, "ERR_INVALID_URL_SCHEME", "The URL must be of scheme file");
    }
    if (path.hostname !== "") {
      throw nodeError(TypeError, "ERR_INVALID_FILE_URL_HOST", 'File URL host must be "localhost" or empty on linux');
    }
    const pathname = path.pathname;
    for (let n = 0; n < pathname.length; n++) {
      if (pathname[n] === "%") {
        const third = pathname.codePointAt(n + 2) | 0x20;
        if (pathname[n + 1] === "2" && third === 102) {
          throw nodeError(TypeError, "ERR_INVALID_FILE_URL_PATH", "File URL path must not include encoded / characters");
        }
      }
    }
    return decodeURIComponent(pathname);
  };

  // path.posix.resolve against "/", the Workers working directory.
  const resolvePosix = (input) => {
    const parts = [];
    for (const segment of `/${input}`.split("/")) {
      if (segment === "" || segment === ".") continue;
      if (segment === "..") parts.pop();
      else parts.push(segment);
    }
    return `/${parts.join("/")}`;
  };
  const pathToFileURL = (filepath) => {
    if (typeof filepath !== "string") throw invalidArgType("path", "of type string", filepath);
    let resolved = resolvePosix(filepath);
    if (filepath.endsWith("/") && !resolved.endsWith("/")) resolved += "/";
    resolved = resolved
      .replace(/%/g, "%25")
      .replace(/\\/g, "%5C")
      .replace(/\n/g, "%0A")
      .replace(/\r/g, "%0D")
      .replace(/\t/g, "%09")
      .replace(/\?/g, "%3F")
      .replace(/#/g, "%23");
    return new URL(`file://${resolved}`);
  };

  const urlToHttpOptions = (url) => {
    const { hostname, pathname, port, username, password, search } = url;
    const options = {
      __proto__: null,
      ...url,
      protocol: url.protocol,
      hostname: hostname && hostname[0] === "[" ? hostname.slice(1, -1) : hostname,
      hash: url.hash,
      search,
      pathname,
      path: `${pathname || ""}${search || ""}`,
      href: url.href,
    };
    if (port !== "") options.port = Number(port);
    if (username || password) {
      options.auth = `${decodeURIComponent(username)}:${decodeURIComponent(password)}`;
    }
    return options;
  };

  // format(URL, { auth, fragment, search, unicode }).
  const formatURL = (url, options) => {
    const opts = options === undefined ? {} : options;
    if (opts === null || typeof opts !== "object") throw invalidArgType("options", "of type object", opts);
    const auth = opts.auth !== undefined ? Boolean(opts.auth) : true;
    const fragment = opts.fragment !== undefined ? Boolean(opts.fragment) : true;
    const search = opts.search !== undefined ? Boolean(opts.search) : true;
    const unicode = Boolean(opts.unicode);
    let out = url.protocol;
    if (url.href.startsWith(`${url.protocol}//`)) {
      out += "//";
      if (auth && (url.username || url.password)) {
        out += url.username;
        if (url.password) out += `:${url.password}`;
        out += "@";
      }
      out += unicode ? domainToUnicode(url.hostname) || url.hostname : url.hostname;
      if (url.port) out += `:${url.port}`;
    }
    out += url.pathname;
    if (search) out += url.search;
    if (fragment) out += url.hash;
    return out;
  };

  const slashedProtocols = new Set([
    "http", "http:", "https", "https:", "ftp", "ftp:", "gopher", "gopher:",
    "file", "file:", "ws", "ws:", "wss", "wss:",
  ]);
  const queryValue = (value) => {
    if (typeof value === "string") return value;
    if (typeof value === "number" && Number.isFinite(value)) return `${value}`;
    if (typeof value === "bigint" || typeof value === "boolean") return `${value}`;
    return "";
  };
  const stringifyQuery = (query) =>
    Object.keys(query)
      .map((key) => {
        const name = encodeURIComponent(key);
        const value = query[key];
        if (Array.isArray(value)) {
          return value.map((v) => `${name}=${encodeURIComponent(queryValue(v))}`).join("&");
        }
        return `${name}=${encodeURIComponent(queryValue(value))}`;
      })
      .filter(Boolean)
      .join("&");

  // Node's Url.prototype.format, for a legacy URL object.
  const formatObject = (object) => {
    let auth = object.auth || "";
    if (auth) auth = `${encodeURIComponent(auth).replace(/%3A/gi, ":")}@`;
    let protocol = object.protocol || "";
    let pathname = object.pathname || "";
    let hash = object.hash || "";
    let host = "";
    let query = "";
    if (object.host) {
      host = auth + object.host;
    } else if (object.hostname) {
      const hostname = object.hostname;
      host = auth + (hostname.includes(":") && hostname[0] !== "[" ? `[${hostname}]` : hostname);
      if (object.port) host += `:${object.port}`;
    }
    if (object.query !== null && typeof object.query === "object") query = stringifyQuery(object.query);
    let search = object.search || (query && `?${query}`) || "";
    if (protocol && !protocol.endsWith(":")) protocol += ":";
    pathname = pathname.replace(/[#?]/g, (c) => (c === "#" ? "%23" : "%3F"));
    if (object.slashes || slashedProtocols.has(protocol)) {
      if (object.slashes || host) {
        if (pathname && pathname[0] !== "/") pathname = `/${pathname}`;
        host = `//${host}`;
      } else if (protocol.startsWith("file")) {
        host = "//";
      }
    }
    search = search.replace(/#/g, "%23");
    if (hash && hash[0] !== "#") hash = `#${hash}`;
    if (search && search[0] !== "?") search = `?${search}`;
    return protocol + host + pathname + search + hash;
  };

  const notImplemented = (name) => {
    const fn = function () {
      throw new Error(`node:url.${name} is not implemented in celld`);
    };
    Object.defineProperty(fn, "name", { value: name });
    return fn;
  };

  const format = (urlObject, options) => {
    if (urlObject instanceof URL) return formatURL(urlObject, options);
    if (typeof urlObject === "string") {
      // Node runs a string through the legacy parser first.
      throw new Error("node:url.format(string) is not implemented in celld (it needs url.parse)");
    }
    if (urlObject === null || typeof urlObject !== "object") {
      throw invalidArgType("urlObject", "one of type object or string", urlObject);
    }
    return formatObject(urlObject);
  };

  __celld.__urlModule = {
    URL,
    URLSearchParams,
    domainToASCII,
    domainToUnicode,
    fileURLToPath,
    pathToFileURL,
    urlToHttpOptions,
    format,
    parse: notImplemented("parse"),
    resolve: notImplemented("resolve"),
    resolveObject: notImplemented("resolveObject"),
    Url: notImplemented("Url"),
  };
})();
