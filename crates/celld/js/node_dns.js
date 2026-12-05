// node:dns and node:dns/promises for celld (Homeflare patch).
//
// lookup() only, in both styles. It's what libraries call before fetching a
// URL they've been handed, to check where the name points (Fedify's
// public-URL check, for one). The answer comes from the node's resolver
// through the __dns_lookup host op, with Node's options and result shapes:
// family (0, 4, 6, "IPv4", "IPv6"), all, order and the older verbatim flag.
//
// The resolve*() family queries DNS servers directly in Node; those throw
// with the member's name, as the generic stub did.
//
// Injected lazily, so an isolate that never imports node:dns pays nothing.
// One source backs both specifiers: whichever runs first sets both globals.
(() => {
  "use strict";

  const nodeError = (Type, code, message) => {
    const error = new Type(message);
    error.code = code;
    return error;
  };

  // The same patterns as node:net, which may not be loaded.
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
  const ipFamily = (input) =>
    IPv4Reg.test(input) ? 4 : IPv6Reg.test(input) ? 6 : 0;

  const parseFamily = (family) => {
    if (family === undefined || family === null || family === 0) return 0;
    if (family === 4 || family === "IPv4") return 4;
    if (family === 6 || family === "IPv6") return 6;
    throw nodeError(
      TypeError,
      "ERR_INVALID_ARG_VALUE",
      `The argument 'family' must be one of: 0, 4, 6. Received ${String(family)}`,
    );
  };

  const parseOptions = (options) => {
    if (options === undefined || options === null) {
      return { family: 0, all: false, order: "verbatim" };
    }
    if (typeof options === "number") {
      return { family: parseFamily(options), all: false, order: "verbatim" };
    }
    if (typeof options !== "object") {
      throw nodeError(
        TypeError,
        "ERR_INVALID_ARG_TYPE",
        'The "options" argument must be of type object or number',
      );
    }
    let order = "verbatim";
    if (options.order !== undefined) {
      if (!["verbatim", "ipv4first", "ipv6first"].includes(options.order)) {
        throw nodeError(
          TypeError,
          "ERR_INVALID_ARG_VALUE",
          `The property 'options.order' must be one of: 'verbatim', 'ipv4first', 'ipv6first'. Received ${String(options.order)}`,
        );
      }
      order = options.order;
    } else if (options.verbatim === false) {
      order = "ipv4first";
    }
    return { family: parseFamily(options.family), all: options.all === true, order };
  };

  const lookupError = (code, hostname) => {
    const error = nodeError(Error, code, `getaddrinfo ${code} ${hostname}`);
    error.errno = code === "EAI_AGAIN" ? -3001 : -3008;
    error.syscall = "getaddrinfo";
    error.hostname = hostname;
    return error;
  };

  // Every address the resolver gave, filtered and ordered as asked.
  const resolveAll = async (hostname, { family, order }) => {
    const literal = ipFamily(hostname);
    let records;
    if (literal !== 0) {
      records = [{ address: hostname, family: literal }];
    } else {
      try {
        records = JSON.parse(await __dns_lookup(hostname));
      } catch (error) {
        const message = String(error?.message ?? error);
        if (message === "ENOTFOUND" || message === "EAI_AGAIN") {
          throw lookupError(message, hostname);
        }
        throw error;
      }
    }
    if (family !== 0) records = records.filter((r) => r.family === family);
    if (records.length === 0) throw lookupError("ENOTFOUND", hostname);
    if (order !== "verbatim") {
      const first = order === "ipv4first" ? 4 : 6;
      records = [
        ...records.filter((r) => r.family === first),
        ...records.filter((r) => r.family !== first),
      ];
    }
    return records;
  };

  const lookupPromise = async (hostname, options) => {
    if (typeof hostname !== "string") {
      throw nodeError(
        TypeError,
        "ERR_INVALID_ARG_TYPE",
        'The "hostname" argument must be of type string',
      );
    }
    const parsed = parseOptions(options);
    // Node answers an empty hostname without a lookup.
    if (hostname === "") {
      return parsed.all
        ? []
        : { address: null, family: parsed.family === 6 ? 6 : 4 };
    }
    const records = await resolveAll(hostname, parsed);
    return parsed.all ? records : records[0];
  };

  const lookup = (hostname, options, callback) => {
    if (typeof options === "function") {
      callback = options;
      options = undefined;
    }
    if (typeof callback !== "function") {
      throw nodeError(
        TypeError,
        "ERR_INVALID_ARG_TYPE",
        'The "callback" argument must be of type function',
      );
    }
    const all = options !== null && typeof options === "object" && options.all === true;
    lookupPromise(hostname, options).then(
      (result) => {
        if (all) callback(null, result);
        else callback(null, result.address, result.family);
      },
      (error) => callback(error),
    );
    return {};
  };

  const notImplemented = (name) => {
    const fn = function () {
      throw new Error(`node:dns.${name} is not implemented in celld`);
    };
    Object.defineProperty(fn, "name", { value: name });
    return fn;
  };
  const unsupported = [
    "lookupService",
    "resolve",
    "resolve4",
    "resolve6",
    "resolveAny",
    "resolveCaa",
    "resolveCname",
    "resolveMx",
    "resolveNaptr",
    "resolveNs",
    "resolvePtr",
    "resolveSoa",
    "resolveSrv",
    "resolveTxt",
    "reverse",
    "Resolver",
  ];

  const codes = {
    NODATA: "ENODATA",
    FORMERR: "EFORMERR",
    SERVFAIL: "ESERVFAIL",
    NOTFOUND: "ENOTFOUND",
    NOTIMP: "ENOTIMP",
    REFUSED: "EREFUSED",
    BADQUERY: "EBADQUERY",
    BADNAME: "EBADNAME",
    BADFAMILY: "EBADFAMILY",
    BADRESP: "EBADRESP",
    CONNREFUSED: "ECONNREFUSED",
    TIMEOUT: "ETIMEOUT",
    EOF: "EOF",
    FILE: "EFILE",
    NOMEM: "ENOMEM",
    DESTRUCTION: "EDESTRUCTION",
    BADSTR: "EBADSTR",
    BADFLAGS: "EBADFLAGS",
    NONAME: "ENONAME",
    BADHINTS: "EBADHINTS",
    NOTINITIALIZED: "ENOTINITIALIZED",
    LOADIPHLPAPI: "ELOADIPHLPAPI",
    ADDRGETNETWORKPARAMS: "EADDRGETNETWORKPARAMS",
    CANCELLED: "ECANCELLED",
  };

  let defaultOrder = "verbatim";
  const setDefaultResultOrder = (order) => {
    parseOptions({ order });
    defaultOrder = order;
  };
  const getDefaultResultOrder = () => defaultOrder;
  const withDefaultOrder = (options) => {
    if (defaultOrder === "verbatim") return options;
    if (options === undefined || options === null) return { order: defaultOrder };
    if (typeof options === "number") return { family: options, order: defaultOrder };
    if (typeof options === "object" && options.order === undefined && options.verbatim === undefined) {
      return { ...options, order: defaultOrder };
    }
    return options;
  };

  const promises = {
    ...codes,
    lookup: (hostname, options) => lookupPromise(hostname, withDefaultOrder(options)),
    setDefaultResultOrder,
    getDefaultResultOrder,
  };
  const dns = {
    ...codes,
    lookup: (hostname, options, callback) => {
      if (typeof options === "function") return lookup(hostname, withDefaultOrder(undefined), options);
      return lookup(hostname, withDefaultOrder(options), callback);
    },
    setDefaultResultOrder,
    getDefaultResultOrder,
    promises,
  };
  for (const name of unsupported) {
    dns[name] = notImplemented(name);
    promises[name] = notImplemented(`promises.${name}`);
  }

  __celld.__dnsModule = dns;
  __celld.__dnsPromisesModule = promises;
})();
