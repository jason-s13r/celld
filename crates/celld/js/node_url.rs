//! Host ops for `node:url` `domainToASCII()` and `domainToUnicode()`
//! (Homeflare patch).
//!
//! Node sets the input as the hostname of `ws://x` (a special scheme, so it
//! gets the WHATWG host parser with IDNA) and reads the hostname back, or
//! answers "" when the setter refuses it. The same steps run here through the
//! `url` crate's setter, so the answers match Node's: IPv4 addresses are
//! normalized and kept, and anything after a `/`, `?`, `#` or `:` is ignored.

/// The ASCII hostname Node's `domainToASCII` returns, or "" when the input
/// isn't a valid host.
fn ascii_hostname(input: &str) -> String {
    if input.is_empty() {
        return String::new();
    }
    let mut url = url::Url::parse("ws://x").expect("a valid base URL");
    if url::quirks::set_hostname(&mut url, input).is_err() {
        return String::new();
    }
    url::quirks::hostname(&url).to_string()
}

pub(super) fn op_domain_to_ascii(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let input = args.get(0).to_rust_string_lossy(scope);
    let out = v8::String::new(scope, &ascii_hostname(&input)).unwrap();
    rv.set(out.into());
}

pub(super) fn op_domain_to_unicode(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let input = args.get(0).to_rust_string_lossy(scope);
    let ascii = ascii_hostname(&input);
    // An IP address has no Unicode form; Node returns it as it is.
    let unicode = if ascii.is_empty()
        || ascii.starts_with('[')
        || ascii.parse::<std::net::Ipv4Addr>().is_ok()
    {
        ascii
    } else {
        url::quirks::domain_to_unicode(&ascii)
    };
    let out = v8::String::new(scope, &unicode).unwrap();
    rv.set(out.into());
}

#[cfg(test)]
mod tests {
    use super::ascii_hostname;

    #[test]
    fn matches_node() {
        assert_eq!(ascii_hostname("español.com"), "xn--espaol-zwa.com");
        assert_eq!(ascii_hostname("EXAMPLE.com"), "example.com");
        assert_eq!(ascii_hostname("中文.com"), "xn--fiq228c.com");
        assert_eq!(ascii_hostname("xn--iñvalid.com"), "");
        assert_eq!(ascii_hostname(""), "");
        assert_eq!(ascii_hostname("127.0.0.1"), "127.0.0.1");
        assert_eq!(ascii_hostname("example.com/path"), "example.com");
    }
}
