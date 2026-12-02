//! The address a process is known by (D5c, M1 G9): `--advertise`, or the
//! address it binds. Used for `MRC.INFO` and logs, and kept exactly as given.

use std::net::Ipv6Addr;

use tokio::net::lookup_host;

/// Check an `--advertise` value: `host:port`, with nothing that could break a
/// log line or an `MRC.INFO` line. Returned unchanged.
pub fn parse(value: &str) -> Result<String, String> {
    let valid = value.rsplit_once(':').is_some_and(|(host, port)| {
        let port_digits = !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit());
        !host.is_empty() && port_digits && port.parse::<u16>().is_ok_and(|port| port != 0)
    });
    if !valid || value.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("expected host:port, e.g. 192.168.1.5:7001".into());
    }
    Ok(value.to_owned())
}

/// The process's address: `advertise` if given, else `bind:port`.
pub fn address(advertise: Option<&str>, bind: &str, port: u16) -> String {
    match advertise {
        Some(address) => address.to_owned(),
        None if bind.parse::<Ipv6Addr>().is_ok() => format!("[{bind}]:{port}"),
        None => format!("{bind}:{port}"),
    }
}

/// Whether binding `bind` listens on every interface, so that `bind:port` is
/// no address anyone can connect to and `--advertise` is required.
pub async fn is_wildcard(bind: &str, port: u16) -> bool {
    match lookup_host((bind, port)).await {
        Ok(mut addrs) => addrs.any(|addr| addr.ip().is_unspecified()),
        // Binding will fail the same way and report it.
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_port_values_are_kept_exactly() {
        for value in [
            "127.0.0.1:7001",
            "node-1.local:1",
            "[::1]:65535",
            "Host:07001",
        ] {
            assert_eq!(parse(value), Ok(value.to_owned()));
        }
    }

    #[test]
    fn anything_else_is_refused() {
        for bad in [
            "",
            "host",
            ":7001",
            "host:",
            "host:0",
            "host:65536",
            "host:+1",
            "host:x",
            "ho st:1",
            "host:1 ",
            "host\r\nkeys:9:1",
        ] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_default_is_bind_and_port() {
        assert_eq!(address(None, "127.0.0.1", 7001), "127.0.0.1:7001");
        assert_eq!(address(None, "::1", 7001), "[::1]:7001");
        assert_eq!(address(Some("h:1"), "0.0.0.0", 7001), "h:1");
    }

    #[tokio::test]
    async fn wildcard_binds_are_recognized() {
        for bind in ["0.0.0.0", "::"] {
            assert!(is_wildcard(bind, 7001).await, "{bind}");
        }
        for bind in ["127.0.0.1", "::1"] {
            assert!(!is_wildcard(bind, 7001).await, "{bind}");
        }
    }
}
