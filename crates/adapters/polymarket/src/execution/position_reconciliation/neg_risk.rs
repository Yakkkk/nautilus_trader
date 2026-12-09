// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Negative-risk group identification and complementary leg discovery for conversions.

use ahash::AHashSet;
use alloy_primitives::{B256, FixedBytes, U256};
use nautilus_core::collections::AtomicMap;
use nautilus_model::{identifiers::InstrumentId, instruments::InstrumentAny};
use ustr::Ustr;

use super::TrackedPositionLeg;
use crate::{
    common::consts::{MARKET_VERSION_KEY, MARKET_VERSION_V2},
    execution::reconciliation::instrument_in_report_scope,
    http::query::AssetType,
    positions::calldata::parse_v2_neg_risk_condition,
    signing::eip712::parse_bytes32,
};

/// Identifies the negative-risk event group and burned conditions of a conversion operation.
#[derive(Debug)]
pub(crate) enum ConvertGroup {
    V1 {
        neg_risk_market_id: B256,
        burned_conditions: AHashSet<B256>,
    },
    V2 {
        event_id: FixedBytes<29>,
        burned_conditions: AHashSet<FixedBytes<31>>,
    },
}

impl ConvertGroup {
    pub(super) fn group_id(&self) -> String {
        match self {
            Self::V1 {
                neg_risk_market_id, ..
            } => format!("{neg_risk_market_id:#x}"),
            Self::V2 { event_id, .. } => format!("{event_id:#x}"),
        }
    }
}

/// Discovers loaded, in-scope complementary `Yes` legs minted by a negative-risk conversion.
pub(super) fn discover_convert_minted_legs(
    token_instruments: &AtomicMap<Ustr, InstrumentAny>,
    load_ids: Option<&[InstrumentId]>,
    group: &ConvertGroup,
) -> Vec<TrackedPositionLeg> {
    let instruments = token_instruments.load();
    let mut minted = Vec::new();

    for instrument in instruments.values() {
        let InstrumentAny::BinaryOption(bo) = instrument else {
            continue;
        };

        if !instrument_in_report_scope(bo.id, None, load_ids) {
            continue;
        }
        let Some(info) = bo.info.as_ref() else {
            continue;
        };

        match group {
            ConvertGroup::V1 {
                neg_risk_market_id,
                burned_conditions,
            } => {
                if info.get_str(MARKET_VERSION_KEY) == Some(MARKET_VERSION_V2) {
                    continue;
                }

                if !bo
                    .outcome
                    .is_some_and(|outcome| outcome.as_str().eq_ignore_ascii_case("yes"))
                {
                    continue;
                }
                let Some(condition_str) = info
                    .get_str("condition_id")
                    .or_else(|| bo.id.symbol.as_str().split_once('-').map(|(cid, _)| cid))
                else {
                    continue;
                };
                let Ok(condition_bytes) = parse_bytes32(condition_str, "condition_id") else {
                    continue;
                };

                if burned_conditions.contains(&condition_bytes) {
                    continue;
                }

                let matches_group = if let Some(qid) = info.get_str("question_id") {
                    parse_bytes32(qid, "question_id")
                        .is_ok_and(|qid_bytes| qid_bytes[..31] == neg_risk_market_id[..31])
                } else if let Some(nrm_id) = info.get_str("neg_risk_market_id") {
                    parse_bytes32(nrm_id, "neg_risk_market_id")
                        .is_ok_and(|id| id == *neg_risk_market_id)
                } else if let Some(raw_gamma) = info.get_str("gamma_market") {
                    serde_json::from_str::<serde_json::Value>(raw_gamma)
                        .ok()
                        .and_then(|value| {
                            value
                                .get("negRiskMarketID")
                                .or_else(|| value.get("neg_risk_market_id"))
                                .and_then(serde_json::Value::as_str)
                                .and_then(|id| parse_bytes32(id, "negRiskMarketID").ok())
                        })
                        .is_some_and(|id| id == *neg_risk_market_id)
                } else {
                    false
                };

                if !matches_group {
                    continue;
                }

                minted.push(TrackedPositionLeg {
                    instrument_id: bo.id,
                    token_id: bo.raw_symbol.to_string(),
                    asset_type: AssetType::Conditional,
                });
            }
            ConvertGroup::V2 {
                event_id,
                burned_conditions,
            } => {
                if info.get_str(MARKET_VERSION_KEY) != Some(MARKET_VERSION_V2) {
                    continue;
                }
                let Ok(position_id) = U256::from_str_radix(bo.raw_symbol.as_str(), 10) else {
                    continue;
                };

                if !(position_id & U256::from(0xff_u8)).is_zero() {
                    continue;
                }
                let Some(condition_str) = info
                    .get_str("condition_id")
                    .or_else(|| bo.id.symbol.as_str().split_once('-').map(|(cid, _)| cid))
                else {
                    continue;
                };
                let Ok(parsed) = parse_v2_neg_risk_condition(condition_str) else {
                    continue;
                };

                if parsed.is_synthetic_other()
                    || parsed.event_id != *event_id
                    || burned_conditions.contains(&parsed.condition_id)
                {
                    continue;
                }

                minted.push(TrackedPositionLeg {
                    instrument_id: bo.id,
                    token_id: bo.raw_symbol.to_string(),
                    asset_type: AssetType::ConditionalV2,
                });
            }
        }
    }

    minted.sort_by(|a, b| {
        a.instrument_id
            .to_string()
            .cmp(&b.instrument_id.to_string())
    });
    minted
}
