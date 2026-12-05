//! Host op for the `ratelimit` binding (Homeflare patch).
//!
//! Cloudflare's Rate Limiting binding counts in each location on its own and
//! is "permissive, eventually consistent"; this counts on each node, in
//! fixed windows of the binding's period, which a homelab's single node
//! makes exact. Counters are shared by every isolate on the node, keyed by
//! the binding's namespace id and the caller's key, so two bindings with
//! the same namespace id share counts as they do on Cloudflare.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};


/// Past this many keys, windows that have ended are dropped.
const PRUNE_AT: usize = 100_000;

struct Window {
    index: u64,
    count: u64,
}

fn counters() -> &'static Mutex<HashMap<String, Window>> {
    static COUNTERS: OnceLock<Mutex<HashMap<String, Window>>> = OnceLock::new();
    COUNTERS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Count one request for `key` and say whether it's within `limit` requests
/// per `period` seconds.
pub(crate) fn allow(key: &str, limit: u64, period: u64, now_ms: u64) -> bool {
    let index = now_ms / (period.max(1) * 1000);
    let mut map = counters().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if map.len() >= PRUNE_AT {
        map.retain(|_, window| window.index >= index);
    }
    let window = map.entry(key.to_string()).or_insert(Window { index, count: 0 });
    if window.index != index {
        window.index = index;
        window.count = 0;
    }
    if window.count >= limit {
        return false;
    }
    window.count += 1;
    true
}

/// `__ratelimit(key, limit, period)` → whether the request may go ahead.
pub(super) fn op_ratelimit(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let key = args.get(0).to_rust_string_lossy(scope);
    let limit = args.get(1).number_value(scope).unwrap_or(0.0).max(0.0) as u64;
    let period = args.get(2).number_value(scope).unwrap_or(60.0).max(1.0) as u64;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default();
    rv.set(v8::Boolean::new(scope, allow(&key, limit, period, now_ms)).into());
}

#[cfg(test)]
mod tests {
    use super::allow;

    #[test]
    fn counts_per_key_and_window() {
        let t = 1_700_000_000_000;
        assert!(allow("t1\0a", 2, 10, t));
        assert!(allow("t1\0a", 2, 10, t + 1));
        assert!(!allow("t1\0a", 2, 10, t + 2));
        assert!(allow("t1\0b", 2, 10, t + 2), "another key has its own count");
        assert!(allow("t1\0a", 2, 10, t + 10_000), "a new window starts over");
    }
}
