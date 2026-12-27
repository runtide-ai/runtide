// SPDX-License-Identifier: Apache-2.0

//! Presence wrapper distinguishing an omitted field from an explicit null.

use serde::Deserialize;

/// Distinguishes an omitted field from an explicitly provided value (possibly null).
#[derive(Debug, Clone)]
pub struct Present<T> {
    /// Whether the field was present in the JSON body.
    pub present: bool,
    /// Deserialized value; `None` when the field was explicitly null.
    pub value: Option<T>,
}

impl<T> Default for Present<T> {
    fn default() -> Self {
        Self {
            present: false,
            value: None,
        }
    }
}

impl<'de, T> Deserialize<'de> for Present<T>
where
    T: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = Option::<T>::deserialize(deserializer)?;
        Ok(Self {
            present: true,
            value,
        })
    }
}
