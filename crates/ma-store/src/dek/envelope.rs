// SPDX-License-Identifier: Apache-2.0

//! Zeroizing DEK generation, KMS unwrapping, and encryption-format version guard.

use zeroize::Zeroizing;

use crate::StoreError;
use crate::kms::{Kms, random_bytes};

pub(super) fn generate_dek_zeroizing() -> Result<Zeroizing<[u8; 32]>, StoreError> {
    let raw = Zeroizing::new(random_bytes(32)?);
    let array: [u8; 32] = raw
        .as_slice()
        .try_into()
        .map_err(|_| StoreError::Crypto("generated DEK had unexpected length".to_owned()))?;
    Ok(Zeroizing::new(array))
}

pub(super) async fn unwrap_dek_zeroizing(
    kms: &dyn Kms,
    workspace_id: &str,
    wrapped: &[u8],
) -> Result<Zeroizing<[u8; 32]>, StoreError> {
    let bytes = Zeroizing::new(kms.unwrap_dek(workspace_id, wrapped).await?);
    let array: [u8; 32] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| StoreError::Crypto("unwrapped DEK had unexpected length".to_owned()))?;
    Ok(Zeroizing::new(array))
}

pub(crate) fn ensure_supported_encryption_version(version: i16) -> Result<(), StoreError> {
    if version == 1 {
        Ok(())
    } else {
        Err(StoreError::Crypto(format!(
            "unsupported encryption version {version}"
        )))
    }
}
