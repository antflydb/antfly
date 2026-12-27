// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::ProtectedTable;
use crate::{Error, Result};
use serde::Deserialize;
use std::collections::BTreeMap;
use zeroize::Zeroizing;

/// Public row JSON and the private bytea columns admitted by the read grant.
pub type ProtectedRow = (Vec<u8>, BTreeMap<String, Vec<u8>>);

const MAGIC: &[u8] = b"AFPC1";
const LIMIT: usize = 65536;

#[derive(Deserialize)]
struct Enrollment {
    relational_schema: Option<serde::de::IgnoredAny>,
    policy: Policy,
}

#[derive(Deserialize)]
struct Policy {
    field: Option<String>,
    fields: Option<Vec<String>>,
}

impl ProtectedTable<'_> {
    // Reload the authenticated column order on each operation. A reference
    // may outlive a change in the table's enrollment.
    fn columns(&self) -> Result<Policy> {
        let e: Enrollment =
            serde_json::from_slice(&self.policy_json()?).map_err(|_| Error::InvalidArgument)?;
        e.relational_schema.ok_or(Error::InvalidArgument)?;
        Ok(e.policy)
    }

    /// Write all enrolled columns atomically with the public row.
    pub fn put_columns(
        &self,
        proof: &[u8],
        key: &str,
        json: &[u8],
        columns: &[(&str, &[u8])],
    ) -> Result<()> {
        let p = self.columns()?;
        if let Some(names) = p.fields.filter(|v| !v.is_empty()) {
            let frame = encode(&names, columns)?;
            self.put(proof, key, json, &frame)
        } else {
            match columns {
                [(name, value)] if !name.is_empty() && Some(*name) == p.field.as_deref() => {
                    self.put(proof, key, json, value)
                }
                _ => Err(Error::InvalidArgument),
            }
        }
    }

    /// Read the granted subset. Erase owned plaintext when finished.
    pub fn get_columns(&self, proof: &[u8], key: &str, decrypt: bool) -> Result<ProtectedRow> {
        let p = self.columns()?;
        self.with_row(proof, key, decrypt, |row, private| {
            let values = if !decrypt && private.is_empty() {
                BTreeMap::new()
            } else if !decrypt {
                return Err(Error::InvalidArgument);
            } else if let Some(names) = p.fields.filter(|v| !v.is_empty()) {
                decode(&names, private)?
            } else {
                let name = p
                    .field
                    .filter(|s| !s.is_empty())
                    .ok_or(Error::InvalidArgument)?;
                BTreeMap::from([(name, private.to_vec())])
            };
            Ok((row.to_vec(), values))
        })?
    }
}

fn encode(names: &[String], columns: &[(&str, &[u8])]) -> Result<Zeroizing<Vec<u8>>> {
    if names.len() != columns.len() || names.is_empty() {
        return Err(Error::InvalidArgument);
    }
    let mut cells = columns.iter().copied().collect::<BTreeMap<_, _>>();
    let mut size = MAGIC.len();
    for (name, value) in columns {
        if name.is_empty() || name.len() > 255 || value.len() > u16::MAX as usize {
            return Err(Error::InvalidArgument);
        }
        size += 3 + name.len() + value.len();
        if size > LIMIT {
            return Err(Error::InvalidArgument);
        }
    }
    // Reserve exactly once so growth cannot leave plaintext in an old allocation.
    let mut frame = Zeroizing::new(Vec::with_capacity(size));
    frame.extend_from_slice(MAGIC);
    for name in names {
        let value = cells.remove(name.as_str()).ok_or(Error::InvalidArgument)?;
        frame.push(name.len() as u8);
        frame.extend_from_slice(&(value.len() as u16).to_be_bytes());
        frame.extend_from_slice(name.as_bytes());
        frame.extend_from_slice(value);
    }
    Ok(frame)
}

fn decode(names: &[String], frame: &[u8]) -> Result<BTreeMap<String, Vec<u8>>> {
    if frame.len() > LIMIT {
        return Err(Error::InvalidArgument);
    }
    let mut rest = frame.strip_prefix(MAGIC).ok_or(Error::InvalidArgument)?;
    let mut cells = Vec::new();
    for name in names {
        if rest.is_empty() {
            break;
        }
        let [len, hi, lo, data @ ..] = rest else {
            return Err(Error::InvalidArgument);
        };
        let (label, tail) = data
            .split_at_checked(*len as usize)
            .ok_or(Error::InvalidArgument)?;
        if label != name.as_bytes() {
            continue;
        }
        let (value, tail) = tail
            .split_at_checked(u16::from_be_bytes([*hi, *lo]) as usize)
            .ok_or(Error::InvalidArgument)?;
        cells.push((name, value));
        rest = tail;
    }
    if cells.is_empty() || !rest.is_empty() {
        return Err(Error::InvalidArgument);
    }
    Ok(cells
        .into_iter()
        .map(|(k, v)| (k.clone(), v.to_vec()))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_frame_checks_order_size_and_granted_subset() {
        let names = ["a".to_owned(), "b".to_owned()];
        let frame = encode(&names, &[("b", b"\xff"), ("a", b"")]).unwrap();
        assert_eq!(&**frame, b"AFPC1\x01\0\0a\x01\0\x01b\xff");
        assert_eq!(decode(&names, b"AFPC1\x01\0\x01b\xff").unwrap()["b"], [255]);
        assert!(encode(&names, &[("b", b""), ("b", b"")]).is_err());
        assert!(encode(&names, &[("a", &vec![0; LIMIT - 12]), ("b", b"")]).is_err());
        for invalid in [
            MAGIC,
            b"AFPC1\x01\0\0c",
            b"AFPC1\x01\0\0b\x01\0\0a",
            b"AFPC1\x01\0\0a\x01\0\0a",
            &frame[..frame.len() - 1],
        ] {
            assert!(decode(&names, invalid).is_err());
        }
    }
}
