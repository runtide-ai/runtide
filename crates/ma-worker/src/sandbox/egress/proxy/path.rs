// SPDX-License-Identifier: Apache-2.0

//! Path ambiguity rejection for proxied request targets.
//!
//! Mirrors the Codex `network-proxy/authorization_path.rs` pattern: the proxy validates a
//! request before the upstream may decode or normalize it, so ambiguous paths (encoded slash,
//! backslash, percent, semicolon, or dot-segment forms) are rejected before credential injection
//! or forwarding.

/// Returns whether `path` has an unambiguous interpretation before upstream normalization.
pub(super) fn is_safe_authorization_path(path: &str) -> bool {
    path.split('/').all(is_safe_segment)
}

fn is_safe_segment(segment: &str) -> bool {
    let bytes = segment.as_bytes();
    let mut index = 0;
    let mut decoded_dots = 0;
    let mut has_non_dot = false;
    while index < bytes.len() {
        match bytes[index] {
            b'.' => {
                decoded_dots += 1;
                index += 1;
            }
            b'\\' | b';' => return false,
            b'%' => {
                let Some(high) = bytes.get(index + 1).and_then(|byte| decode_hex(*byte)) else {
                    return false;
                };
                let Some(low) = bytes.get(index + 2).and_then(|byte| decode_hex(*byte)) else {
                    return false;
                };
                let decoded = high << 4 | low;
                match decoded {
                    b'%' | b'/' | b'\\' | b';' => return false,
                    b'.' => decoded_dots += 1,
                    _ => has_non_dot = true,
                }
                index += 3;
            }
            _ => {
                has_non_dot = true;
                index += 1;
            }
        }
    }
    has_non_dot || !matches!(decoded_dots, 1 | 2)
}

fn decode_hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Rejects ambiguous raw path segments in an absolute-form plaintext HTTP target before URL
/// parsing can normalize dot segments.
pub(super) fn raw_http_path_is_safe(target: &str) -> bool {
    let rest = target.get(7..).unwrap_or(target);
    let path = match rest.find(['/', '?', '#']) {
        Some(index) if rest.as_bytes()[index] == b'/' => {
            rest[index..].split(['?', '#']).next().unwrap_or("/")
        }
        _ => "/",
    };
    is_safe_authorization_path(path)
}
