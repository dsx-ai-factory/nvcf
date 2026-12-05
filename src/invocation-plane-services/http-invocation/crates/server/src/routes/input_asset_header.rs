// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

use headers::Header;
use http::{HeaderName, HeaderValue};
use uuid::Uuid;

static INPUT_ASSET_HEADER_NAME: HeaderName = HeaderName::from_static("nvcf-input-asset-references");

/// Maximum number of asset references accepted on one invocation. Each
/// reference triggers an object-store lookup and a presigned URL, so the
/// count is bounded to keep one request from fanning out without limit.
pub const MAX_INPUT_ASSET_REFERENCES: usize = 128;

pub struct InputAssetHeader(pub Vec<Uuid>);

impl Header for InputAssetHeader {
    fn name() -> &'static HeaderName {
        &INPUT_ASSET_HEADER_NAME
    }

    fn decode<'i, I>(values: &mut I) -> Result<Self, headers::Error>
    where
        Self: Sized,
        I: Iterator<Item = &'i HeaderValue>,
    {
        let mut asset_ids = Vec::new();
        for value in values
            .into_iter()
            .flat_map(HeaderValue::to_str)
            .flat_map(|value| value.split(','))
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            if asset_ids.len() == MAX_INPUT_ASSET_REFERENCES {
                return Err(headers::Error::invalid());
            }
            asset_ids.push(Uuid::try_parse(value).map_err(|_| headers::Error::invalid())?);
        }
        Ok(Self(asset_ids))
    }

    fn encode<E: Extend<HeaderValue>>(&self, values: &mut E) {
        values.extend(
            self.0
                .iter()
                .flat_map(|asset_id| HeaderValue::from_str(&asset_id.to_string()).ok()),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(values: &[String]) -> Result<InputAssetHeader, headers::Error> {
        let values: Vec<HeaderValue> = values
            .iter()
            .map(|value| HeaderValue::from_str(value).unwrap())
            .collect();
        InputAssetHeader::decode(&mut values.iter())
    }

    fn ids(count: usize) -> Vec<String> {
        (0..count).map(|_| Uuid::new_v4().to_string()).collect()
    }

    #[test]
    fn decode_accepts_comma_separated_and_repeated_values() {
        let ids = ids(3);
        let header = decode(&[format!("{}, {}", ids[0], ids[1]), ids[2].clone()]).unwrap();
        assert_eq!(header.0.len(), 3);
    }

    #[test]
    fn decode_ignores_empty_values() {
        let header = decode(&[String::new(), " , ".to_string()]).unwrap();
        assert!(header.0.is_empty());
    }

    #[test]
    fn decode_accepts_the_maximum_reference_count() {
        let header = decode(&[ids(MAX_INPUT_ASSET_REFERENCES).join(",")]).unwrap();
        assert_eq!(header.0.len(), MAX_INPUT_ASSET_REFERENCES);
    }

    #[test]
    fn decode_rejects_more_than_the_maximum_reference_count() {
        assert!(decode(&[ids(MAX_INPUT_ASSET_REFERENCES + 1).join(",")]).is_err());
    }

    #[test]
    fn decode_counts_references_across_repeated_headers() {
        let mut values = vec![ids(MAX_INPUT_ASSET_REFERENCES).join(",")];
        values.push(Uuid::new_v4().to_string());
        assert!(decode(&values).is_err());
    }

    #[test]
    fn decode_rejects_malformed_references() {
        assert!(decode(&["not-a-uuid".to_string()]).is_err());
    }
}
