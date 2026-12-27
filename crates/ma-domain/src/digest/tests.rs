// SPDX-License-Identifier: Apache-2.0

#![cfg(test)]

//! Known-vector tests for shared digest helpers.

use super::*;

#[test]
fn sha256_hex_matches_known_vectors() {
    // Empty input and the canonical "abc" vector from FIPS 180-1.
    assert_eq!(
        sha256_hex(""),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        sha256_hex("abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn sha256_hex_accepts_str_and_byte_inputs() {
    assert_eq!(sha256_hex("abc"), sha256_hex(b"abc".as_slice()));
}
