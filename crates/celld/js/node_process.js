// node:process for celld (Homeflare patch).
//
// The module is the global process object, as in Node and workerd: the
// harness builds it at startup with workerd's values, so `import process
// from "node:process"` and `globalThis.process` are the same object, and a
// named import reads the same field.
(() => {
  "use strict";
  __celld.__processModule = globalThis.process;
})();
