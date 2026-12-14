//! Route book (7.1): where a paired phone can reach this host, sent inside the channel only.

use crate::mobile_web_auth::{discover_lan_addrs, is_tailscale_ip};
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, SocketAddr};

/// Route kinds, in the order the phone races them after its last winner.
pub const KIND_LAN: &str = "lan";
/// Tailscale address.
pub const KIND_TAILSCALE: &str = "tailscale";
/// Relay v2.
pub const KIND_RELAY: &str = "relay";

/// One way to reach the host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Route {
    /// `lan`, `tailscale` or `relay`.
    pub k: String,
    /// `ws://.../ws/c` or `wss://.../h/<hid>/ws/c`.
    pub url: String,
}

/// The ROUTES payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteBook {
    /// Schema version, 1.
    pub v: u32,
    /// Routes, direct ones first.
    pub routes: Vec<Route>,
}

impl Default for RouteBook {
    fn default() -> Self {
        Self {
            v: 1,
            routes: Vec::new(),
        }
    }
}

/// Which route kinds the user enabled (`routes` in `PUT /v1/remote/config`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteToggles {
    /// Same Wi-Fi.
    #[serde(default = "yes")]
    pub lan: bool,
    /// Tailscale.
    #[serde(default = "yes")]
    pub tailscale: bool,
    /// Anywhere, through the relay.
    #[serde(default = "yes")]
    pub relay: bool,
}

const fn yes() -> bool {
    true
}

impl Default for RouteToggles {
    fn default() -> Self {
        Self {
            lan: true,
            tailscale: true,
            relay: true,
        }
    }
}

impl RouteToggles {
    /// Whether routes of `kind` are enabled.
    pub fn allows(self, kind: &str) -> bool {
        match kind {
            KIND_LAN => self.lan,
            KIND_TAILSCALE => self.tailscale,
            KIND_RELAY => self.relay,
            _ => false,
        }
    }
}

/// Route kind of a direct peer or bound address. Loopback counts as `lan`.
pub fn kind_of(ip: IpAddr) -> &'static str {
    if is_tailscale_ip(ip) {
        KIND_TAILSCALE
    } else {
        KIND_LAN
    }
}

/// Direct `/ws/c` routes for a listener bound to `bound`.
pub fn direct_routes(bound: SocketAddr, toggles: RouteToggles) -> Vec<Route> {
    let ips: Vec<IpAddr> = if bound.ip().is_unspecified() {
        discover_lan_addrs()
    } else {
        vec![bound.ip()]
    };
    let mut routes: Vec<Route> = ips
        .into_iter()
        .filter(|ip| toggles.allows(kind_of(*ip)))
        .map(|ip| Route {
            k: kind_of(ip).to_owned(),
            url: format!("ws://{}/ws/c", SocketAddr::new(ip, bound.port())),
        })
        .collect();
    routes.sort_by_key(|r| r.k != KIND_LAN);
    routes
}

/// The book: direct routes, then the relay route when one is configured and enabled.
pub fn book(direct: Vec<Route>, relay_url: Option<&str>, toggles: RouteToggles) -> RouteBook {
    let mut routes = direct;
    if let Some(url) = relay_url.filter(|_| toggles.relay) {
        routes.push(Route {
            k: KIND_RELAY.to_owned(),
            url: url.to_owned(),
        });
    }
    RouteBook { v: 1, routes }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn book_shape_and_toggles() {
        let bound: SocketAddr = "100.101.2.3:48787".parse().expect("addr");
        let direct = direct_routes(bound, RouteToggles::default());
        assert_eq!(direct.len(), 1);
        let b = book(
            direct,
            Some("wss://relay.example.net/h/x/ws/c"),
            RouteToggles::default(),
        );
        let json = serde_json::to_value(&b).expect("json");
        assert_eq!(
            json,
            serde_json::json!({"v":1,"routes":[
                {"k":"tailscale","url":"ws://100.101.2.3:48787/ws/c"},
                {"k":"relay","url":"wss://relay.example.net/h/x/ws/c"}]})
        );
        let off = RouteToggles {
            tailscale: false,
            relay: false,
            ..RouteToggles::default()
        };
        assert_eq!(
            book(direct_routes(bound, off), Some("wss://r/ws/c"), off).routes,
            Vec::<Route>::new()
        );
    }
}
