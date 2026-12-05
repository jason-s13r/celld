//! Host op for `node:dns` `lookup()` (Homeflare patch).
//!
//! `lookup()` is getaddrinfo, so it resolves through the node's own resolver:
//! the container's `/etc/resolv.conf` and hosts file. On a homelab that's the
//! LAN or Podman network DNS, which is what the node's other outbound
//! connections (`fetch`, `connect()`) already use, so a Worker sees the same
//! answers it will connect to.
//!
//! Egress rules match `connect()`: a Worker denied the internet can't look
//! names up either, and a `globalOutbound` Fetcher has no way to broker a
//! lookup, so one is refused rather than leaking the hostname around it.

use super::*;

pub(super) fn op_dns_lookup(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    match &actor_runtime_state(scope).egress {
        EgressPolicy::Allow => {}
        EgressPolicy::Deny => {
            return loader_throw(
                scope,
                "This worker is not permitted to access the internet via global functions.",
            );
        }
        EgressPolicy::Broker(_) => {
            return loader_throw(
                scope,
                "A globalOutbound Fetcher cannot broker dns.lookup() in celld.",
            );
        }
    }
    let hostname = args.get(0).to_rust_string_lossy(scope);
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Tcp);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let found = tokio::net::lookup_host((hostname.as_str(), 0))
            .await
            .map_err(|error| lookup_error_code(&error).to_string())?;
        // getaddrinfo can list an address once per socket type; keep the
        // resolver's order and drop the repeats.
        let mut addresses: Vec<std::net::IpAddr> = Vec::new();
        for address in found {
            let ip = address.ip();
            if !addresses.contains(&ip) {
                addresses.push(ip);
            }
        }
        if addresses.is_empty() {
            return Err("ENOTFOUND".to_string());
        }
        let records: Vec<serde_json::Value> = addresses
            .into_iter()
            .map(|ip| {
                serde_json::json!({
                    "address": ip.to_string(),
                    "family": if ip.is_ipv4() { 4 } else { 6 },
                })
            })
            .collect();
        Ok::<String, String>(serde_json::Value::Array(records).to_string())
    });
    rv.set(promise_for(scope, async_id));
}

/// Node's error code for a failed getaddrinfo. Rust keeps only the message
/// (`gai_strerror`), so the temporary failure is told apart by its text;
/// anything else is a name that doesn't resolve.
fn lookup_error_code(error: &std::io::Error) -> &'static str {
    let message = error.to_string();
    if message.contains("Temporary failure") || message.contains("try again") {
        "EAI_AGAIN"
    } else {
        "ENOTFOUND"
    }
}
