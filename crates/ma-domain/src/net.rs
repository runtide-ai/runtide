// SPDX-License-Identifier: Apache-2.0

//! Pure IP address classification used by outbound URL guards.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Returns whether `ip` is a globally routable unicast address.
///
/// Non-global IPv4 and IPv6 special-purpose ranges are rejected, including
/// private, loopback, link-local, multicast, documentation, benchmarking,
/// transition/NAT64/6to4/Teredo prefixes, and ORCHID ranges.
#[must_use]
pub fn is_global_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_global_ipv4(ip),
        IpAddr::V6(ip) => is_global_ipv6(ip),
    }
}

fn is_global_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    if ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_documentation()
    {
        return false;
    }
    // 0.0.0.0/8, 100.64.0.0/10 (CGNAT), 192.0.0.0/24, 192.88.99.0/24,
    // 198.18.0.0/15 (benchmarking), and 240.0.0.0/4 (reserved).
    if octets[0] == 0
        || (octets[0] == 100 && (octets[1] & 0b1100_0000) == 64)
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 0)
        || (octets[0] == 192 && octets[1] == 88 && octets[2] == 99)
        || (octets[0] == 198 && (octets[1] & 0b1111_1110) == 18)
        || octets[0] >= 240
    {
        return false;
    }
    true
}

fn is_global_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(mapped) = ip.to_ipv4_mapped() {
        return is_global_ipv4(mapped);
    }
    let segments = ip.segments();
    // ::/128 (unspecified), ::1/128 (loopback), and deprecated IPv4-compatible ::/96.
    if segments[..6].iter().all(|segment| *segment == 0) {
        return false;
    }
    // 100::/64 discard-only.
    if segments[0] == 0x0100 && segments[1] == 0 && segments[2] == 0 && segments[3] == 0 {
        return false;
    }
    // 64:ff9b::/96 well-known NAT64 and 64:ff9b:1::/48 local-use NAT64.
    if segments[0] == 0x0064
        && segments[1] == 0xff9b
        && segments[2..6].iter().all(|segment| *segment == 0)
    {
        return false;
    }
    if segments[0] == 0x0064 && segments[1] == 0xff9b && segments[2] == 0x0001 {
        return false;
    }
    // 2001::/32 Teredo.
    if segments[0] == 0x2001 && segments[1] == 0 {
        return false;
    }
    // 2001:2::/48 benchmarking.
    if segments[0] == 0x2001 && segments[1] == 0x0002 && segments[2] == 0 {
        return false;
    }
    // 2001:10::/28 ORCHID and 2001:20::/28 ORCHIDv2.
    if segments[0] == 0x2001 && matches!(segments[1] & 0xfff0, 0x0010 | 0x0020) {
        return false;
    }
    // 2001:db8::/32 documentation.
    if segments[0] == 0x2001 && segments[1] == 0x0db8 {
        return false;
    }
    // 2002::/16 6to4 (embeds an arbitrary IPv4 destination).
    if segments[0] == 0x2002 {
        return false;
    }
    // 3fff::/20 documentation.
    if segments[0] == 0x3fff && (segments[1] & 0xf000) == 0 {
        return false;
    }
    // fc00::/7 unique local.
    if (segments[0] & 0xfe00) == 0xfc00 {
        return false;
    }
    // fe80::/10 link-local and fec0::/10 site-local.
    if matches!(segments[0] & 0xffc0, 0xfe80 | 0xfec0) {
        return false;
    }
    // ff00::/8 multicast.
    if (segments[0] & 0xff00) == 0xff00 {
        return false;
    }
    true
}
