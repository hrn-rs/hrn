//! Per-IP admission limits for phone sockets (section 5.4) and client IP extraction.

use http::HeaderMap;
use std::collections::HashMap;
use std::net::IpAddr;
use std::time::{Duration, Instant};

/// Phone-side limits. Host and pipe sockets have none: they hold the operator token.
#[derive(Clone, Debug)]
pub struct IpLimits {
    /// Sustained phone WebSocket upgrades per IP per minute.
    pub upgrades_per_min: u32,
    /// Upgrade burst per IP.
    pub upgrade_burst: u32,
    /// Concurrent phone sockets per IP.
    pub sockets_per_ip: usize,
    /// Rejected CHs per IP per minute before a ban.
    pub rejects_per_min: u32,
    /// Ban length after too many rejects.
    pub ban: Duration,
    /// IPs tracked (LRU).
    pub max_ips: usize,
}

impl Default for IpLimits {
    fn default() -> Self {
        Self {
            upgrades_per_min: 20,
            upgrade_burst: 10,
            sockets_per_ip: 8,
            rejects_per_min: 5,
            ban: Duration::from_mins(10),
            max_ips: 4096,
        }
    }
}

#[derive(Debug)]
struct IpEntry {
    tokens: f64,
    refilled: Instant,
    sockets: usize,
    strikes: Vec<Instant>,
    banned_until: Option<Instant>,
    touched: Instant,
}

/// Why an upgrade was refused (HTTP 429 either way).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// Banned after rejected CHs.
    Banned,
    /// Upgrade rate exceeded.
    Rate,
    /// Too many open sockets.
    Sockets,
}

/// Per-IP state, bounded by `max_ips` with least-recently-touched eviction.
#[derive(Debug)]
pub struct IpTable {
    limits: IpLimits,
    ips: HashMap<IpAddr, IpEntry>,
}

impl IpTable {
    /// Empty table.
    pub fn new(limits: IpLimits) -> Self {
        Self {
            limits,
            ips: HashMap::new(),
        }
    }

    fn entry(&mut self, ip: IpAddr, now: Instant) -> &mut IpEntry {
        if !self.ips.contains_key(&ip) && self.ips.len() >= self.limits.max_ips.max(1) {
            let victim = self
                .ips
                .iter()
                .filter(|(_, e)| e.sockets == 0)
                .min_by_key(|(_, e)| e.touched)
                .or_else(|| self.ips.iter().min_by_key(|(_, e)| e.touched))
                .map(|(k, _)| *k);
            if let Some(v) = victim {
                self.ips.remove(&v);
            }
        }
        let burst = f64::from(self.limits.upgrade_burst.max(1));
        let e = self.ips.entry(ip).or_insert(IpEntry {
            tokens: burst,
            refilled: now,
            sockets: 0,
            strikes: Vec::new(),
            banned_until: None,
            touched: now,
        });
        e.touched = now;
        e
    }

    /// Admits one phone upgrade and counts its socket; release it with [`Self::release`].
    pub fn admit(&mut self, ip: IpAddr, now: Instant) -> Result<(), Refusal> {
        let per_sec = f64::from(self.limits.upgrades_per_min) / 60.0;
        let burst = f64::from(self.limits.upgrade_burst.max(1));
        let max_sockets = self.limits.sockets_per_ip;
        let e = self.entry(ip, now);
        if e.banned_until.is_some_and(|t| now < t) {
            return Err(Refusal::Banned);
        }
        let elapsed = now.saturating_duration_since(e.refilled).as_secs_f64();
        e.tokens = (e.tokens + elapsed * per_sec).min(burst);
        e.refilled = now;
        if e.tokens < 1.0 {
            return Err(Refusal::Rate);
        }
        if e.sockets >= max_sockets {
            return Err(Refusal::Sockets);
        }
        e.tokens -= 1.0;
        e.sockets += 1;
        Ok(())
    }

    /// A phone socket of `ip` closed.
    pub fn release(&mut self, ip: IpAddr) {
        if let Some(e) = self.ips.get_mut(&ip) {
            e.sockets = e.sockets.saturating_sub(1);
        }
    }

    /// The host rejected a CH from `ip`.
    pub fn strike(&mut self, ip: IpAddr, now: Instant) {
        let max = self.limits.rejects_per_min as usize;
        let ban = self.limits.ban;
        let e = self.entry(ip, now);
        e.strikes
            .retain(|t| now.saturating_duration_since(*t) < Duration::from_mins(1));
        e.strikes.push(now);
        if e.strikes.len() > max {
            e.banned_until = Some(now + ban);
            e.strikes.clear();
        }
    }
}

/// The phone's IP: the TCP peer, or with `trust_proxy` the rightmost `X-Forwarded-For` hop
/// that is not loopback (the proxy itself runs on loopback).
pub fn client_ip(peer: IpAddr, headers: &HeaderMap, trust_proxy: bool) -> IpAddr {
    if !trust_proxy {
        return peer;
    }
    let hops: Vec<IpAddr> = headers
        .get_all("x-forwarded-for")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|s| parse_hop(s.trim()))
        .collect();
    hops.into_iter()
        .rev()
        .find(|ip| !ip.is_loopback())
        .unwrap_or(peer)
}

fn parse_hop(s: &str) -> Option<IpAddr> {
    if let Ok(ip) = s.parse() {
        return Some(ip);
    }
    if let Ok(sa) = s.parse::<std::net::SocketAddr>() {
        return Some(sa.ip());
    }
    s.strip_prefix('[')
        .and_then(|r| r.split(']').next())
        .and_then(|h| h.parse().ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderValue;

    fn ip(s: &str) -> IpAddr {
        s.parse().expect("ip")
    }

    #[test]
    fn burst_then_refill() {
        let mut t = IpTable::new(IpLimits {
            sockets_per_ip: 100,
            ..IpLimits::default()
        });
        let now = Instant::now();
        let a = ip("192.0.2.1");
        for _ in 0..10 {
            t.admit(a, now).expect("burst");
        }
        assert_eq!(t.admit(a, now), Err(Refusal::Rate));
        assert!(t.admit(ip("192.0.2.2"), now).is_ok());
        t.admit(a, now + Duration::from_secs(4))
            .expect("refilled one");
        assert_eq!(t.admit(a, now + Duration::from_secs(4)), Err(Refusal::Rate));
    }

    #[test]
    fn sockets_cap_and_release() {
        let mut t = IpTable::new(IpLimits::default());
        let now = Instant::now();
        let a = ip("192.0.2.1");
        for i in 0..8 {
            t.admit(a, now + Duration::from_secs(i * 10))
                .expect("admit");
        }
        let later = now + Duration::from_secs(100);
        assert_eq!(t.admit(a, later), Err(Refusal::Sockets));
        t.release(a);
        assert!(t.admit(a, later).is_ok());
    }

    #[test]
    fn strikes_ban_for_ten_minutes() {
        let mut t = IpTable::new(IpLimits::default());
        let now = Instant::now();
        let a = ip("192.0.2.1");
        for _ in 0..5 {
            t.strike(a, now);
        }
        assert!(t.admit(a, now).is_ok());
        t.release(a);
        t.strike(a, now);
        assert_eq!(t.admit(a, now), Err(Refusal::Banned));
        assert_eq!(
            t.admit(a, now + Duration::from_secs(599)),
            Err(Refusal::Banned)
        );
        assert!(t.admit(a, now + Duration::from_secs(601)).is_ok());
    }

    #[test]
    fn lru_is_bounded() {
        let mut t = IpTable::new(IpLimits {
            max_ips: 3,
            ..IpLimits::default()
        });
        let now = Instant::now();
        for i in 0..10u8 {
            t.strike(
                IpAddr::from([10, 0, 0, i]),
                now + Duration::from_secs(u64::from(i)),
            );
        }
        assert_eq!(t.ips.len(), 3);
    }

    #[test]
    fn forwarded_for_only_with_trust_proxy() {
        let mut h = HeaderMap::new();
        h.append(
            "x-forwarded-for",
            HeaderValue::from_static("203.0.113.9, 198.51.100.7"),
        );
        h.append("x-forwarded-for", HeaderValue::from_static("127.0.0.1"));
        let peer = ip("127.0.0.1");
        assert_eq!(client_ip(peer, &h, false), peer);
        assert_eq!(client_ip(peer, &h, true), ip("198.51.100.7"));
        assert_eq!(client_ip(peer, &HeaderMap::new(), true), peer);
        let mut v6 = HeaderMap::new();
        v6.insert(
            "x-forwarded-for",
            HeaderValue::from_static("[2001:db8::1]:443"),
        );
        assert_eq!(client_ip(peer, &v6, true), ip("2001:db8::1"));
    }
}
