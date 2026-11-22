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

//! Validation and calldata preparation for NegRisk position conversion.

use std::collections::HashSet;

use alloy_primitives::{B256, FixedBytes, U256, hex};
use rust_decimal::Decimal;

use super::{
    PolymarketPositionClient, PositionMarket,
    amounts::pusd_to_base_units,
    calldata::{
        PositionCall, encode_convert_positions_ctf, encode_convert_positions_v2,
        parse_condition_id_v2,
    },
};
use crate::{
    common::parse::{validate_outcome_ids, validate_outcomes},
    http::{
        error::{Error, Result},
        models::ClobMarketResponse,
    },
    signing::eip712::parse_bytes32,
};

const NEG_RISK_MODULE_ID: u8 = 2;
const V2_EVENT_ID_LEN: usize = 29;
const V2_CONDITION_INDEX_OFFSET: usize = 29;
const V2_ARITY_OFFSET: usize = 17;

struct CtfCondition {
    condition_id: B256,
    market_id: B256,
    question_id: B256,
    question_index: u8,
    no_position_id: U256,
}

impl PolymarketPositionClient {
    pub(super) async fn prepare_conversion(
        &self,
        condition_ids: &[&str],
        amount: Decimal,
    ) -> Result<PositionCall> {
        if condition_ids.is_empty() {
            return Err(Error::bad_request(
                "convert_positions requires at least one condition",
            ));
        }

        let amount = pusd_to_base_units(amount)?;
        let mut seen = HashSet::with_capacity(condition_ids.len());
        let mut ctf_conditions: Vec<CtfCondition> = Vec::with_capacity(condition_ids.len());

        for condition_id in condition_ids {
            validate_condition_id_hex(condition_id)?;
            let (market, metadata) = self.market_with_metadata(condition_id).await?;

            match market {
                PositionMarket::Ctf { neg_risk } => {
                    if !neg_risk {
                        return Err(Error::bad_request(format!(
                            "convert_positions requires a NegRisk market, condition_id={condition_id}"
                        )));
                    }

                    let condition_id_value = parse_bytes32(condition_id, "condition_id")?;
                    if !seen.insert(condition_id_value) {
                        return Err(duplicate_condition(condition_id));
                    }

                    let (market_id, question_id, question_index) =
                        ctf_question(condition_id, &metadata)?;

                    if let Some(first) = ctf_conditions.first()
                        && first.market_id != market_id
                    {
                        return Err(Error::bad_request(
                            "convert_positions requires all CTF conditions to use the same Neg Risk market",
                        ));
                    }

                    if ctf_conditions
                        .iter()
                        .any(|condition| condition.question_index == question_index)
                    {
                        return Err(Error::bad_request(format!(
                            "convert_positions conditions must have distinct CTF question indices, index={question_index}",
                        )));
                    }

                    ctf_conditions.push(CtfCondition {
                        condition_id: condition_id_value,
                        market_id,
                        question_id,
                        question_index,
                        no_position_id: ctf_no_position_id(condition_id, &metadata)?,
                    });
                }
                PositionMarket::V2 { position_ids } => {
                    if !ctf_conditions.is_empty() {
                        return Err(Error::bad_request(
                            "convert_positions requires every condition to use the same market protocol",
                        ));
                    }

                    if condition_ids.len() != 1 {
                        return Err(Error::bad_request(
                            "V2 convert_positions accepts exactly one condition",
                        ));
                    }

                    let no_position_id = position_ids[1];
                    let clob_no_position_id = no_token_position_id(condition_id, &metadata)?;
                    if clob_no_position_id != no_position_id {
                        return Err(Error::bad_request(format!(
                            "CLOB NO token ID {clob_no_position_id} does not match V2 NO position {no_position_id}",
                        )));
                    }

                    return self
                        .prepare_v2_conversion(condition_id, no_position_id, amount)
                        .await;
                }
            }
        }

        self.prepare_ctf_conversion(&ctf_conditions, amount).await
    }

    async fn prepare_v2_conversion(
        &self,
        condition_id: &str,
        no_position_id: U256,
        amount: U256,
    ) -> Result<PositionCall> {
        let condition_id = parse_condition_id_v2(condition_id)?;
        if condition_id[0] != NEG_RISK_MODULE_ID {
            return Err(Error::bad_request(
                "V2 position conversion requires Neg Risk module 2",
            ));
        }

        let event_id = FixedBytes::<29>::from_slice(&condition_id[..V2_EVENT_ID_LEN]);
        let condition_index = u16::from_be_bytes([
            condition_id[V2_CONDITION_INDEX_OFFSET],
            condition_id[V2_CONDITION_INDEX_OFFSET + 1],
        ]);
        let arity = v2_event_arity(event_id);
        if arity < 2 {
            return Err(Error::bad_request(format!(
                "V2 Neg Risk event arity must be at least 2, was {arity}"
            )));
        }

        if condition_index > arity {
            return Err(Error::bad_request(format!(
                "V2 condition index {condition_index} exceeds event arity {arity}"
            )));
        }

        self.wallet
            .verify_v2_positions(self.deposit_wallet, &[no_position_id], amount)
            .await?;
        Ok(encode_convert_positions_v2(
            event_id,
            condition_index,
            amount,
        ))
    }

    async fn prepare_ctf_conversion(
        &self,
        conditions: &[CtfCondition],
        amount: U256,
    ) -> Result<PositionCall> {
        let Some(first_condition) = conditions.first() else {
            return Err(Error::decode(
                "CTF conversion preparation requires at least one condition",
            ));
        };
        let market_id = first_condition.market_id;
        let question_count = self.wallet.neg_risk_question_count(market_id).await?;
        if question_count < U256::from(2u8) {
            return Err(Error::bad_request(format!(
                "Neg Risk conversion requires at least two on-chain questions, was {question_count}"
            )));
        }

        let mut index_set = U256::ZERO;
        let mut no_position_ids = Vec::with_capacity(conditions.len());

        for condition in conditions {
            if U256::from(condition.question_index) >= question_count {
                return Err(Error::bad_request(format!(
                    "CTF question index {} is outside on-chain question count {question_count}",
                    condition.question_index,
                )));
            }

            let onchain_condition = self
                .wallet
                .neg_risk_condition_id(condition.question_id)
                .await?;

            if onchain_condition != condition.condition_id {
                return Err(Error::bad_request(format!(
                    "Neg Risk Adapter condition ID {onchain_condition:#x} does not match requested condition {:#x}",
                    condition.condition_id,
                )));
            }

            let no_position_id = self
                .wallet
                .neg_risk_no_position_id(condition.question_id)
                .await?;

            if no_position_id != condition.no_position_id {
                return Err(Error::bad_request(format!(
                    "Neg Risk Adapter NO position ID {no_position_id} does not match CLOB token {}",
                    condition.no_position_id,
                )));
            }

            index_set |= U256::from(1u8) << usize::from(condition.question_index);
            no_position_ids.push(no_position_id);
        }

        self.wallet
            .verify_ctf_conversion(self.deposit_wallet, &no_position_ids, amount)
            .await?;

        Ok(encode_convert_positions_ctf(market_id, index_set, amount))
    }
}

fn validate_condition_id_hex(condition_id: &str) -> Result<()> {
    let encoded = condition_id
        .strip_prefix("0x")
        .ok_or_else(|| Error::bad_request("condition_id must be 0x-prefixed hex"))?;
    let decoded =
        hex::decode(encoded).map_err(|_| Error::bad_request("condition_id must be valid hex"))?;

    if !matches!(decoded.len(), 31 | 32) {
        return Err(Error::bad_request(
            "condition_id must contain 31 or 32 bytes",
        ));
    }

    Ok(())
}

fn duplicate_condition(condition_id: &str) -> Error {
    Error::bad_request(format!(
        "convert_positions does not accept duplicate conditions, condition_id={condition_id}"
    ))
}

fn ctf_question(condition_id: &str, metadata: &ClobMarketResponse) -> Result<(B256, B256, u8)> {
    let market_id = metadata.neg_risk_market_id.as_deref().ok_or_else(|| {
        Error::bad_request(format!(
            "market metadata for {condition_id} is missing neg_risk_market_id"
        ))
    })?;
    let question_id = metadata.question_id.as_deref().ok_or_else(|| {
        Error::bad_request(format!(
            "market metadata for {condition_id} is missing question_id"
        ))
    })?;
    let market_id = parse_bytes32(market_id, "neg_risk_market_id")?;
    let question_id = parse_bytes32(question_id, "question_id")?;

    if market_id[31] != 0 {
        return Err(Error::bad_request(format!(
            "neg_risk_market_id must have a zero final byte, condition_id={condition_id}"
        )));
    }

    if question_id.as_slice()[..31] != market_id.as_slice()[..31] {
        return Err(Error::bad_request(format!(
            "question_id event prefix does not match neg_risk_market_id, condition_id={condition_id}"
        )));
    }

    Ok((market_id, question_id, question_id[31]))
}

fn ctf_no_position_id(condition_id: &str, metadata: &ClobMarketResponse) -> Result<U256> {
    let ids = metadata
        .tokens
        .iter()
        .map(|token| token.token_id.clone())
        .collect::<Vec<_>>();
    let outcomes = metadata
        .tokens
        .iter()
        .map(|token| token.outcome.clone())
        .collect::<Vec<_>>();
    validate_outcome_ids(&ids)
        .and_then(|()| validate_outcomes(&outcomes))
        .map_err(|e| Error::bad_request(e.to_string()))?;

    no_token_position_id(condition_id, metadata)
}

fn no_token_position_id(condition_id: &str, metadata: &ClobMarketResponse) -> Result<U256> {
    let no_token = metadata
        .tokens
        .iter()
        .find(|token| token.outcome.eq_ignore_ascii_case("No"))
        .ok_or_else(|| {
            Error::bad_request(format!(
                "market metadata for {condition_id} is missing the NO outcome token"
            ))
        })?;

    if !metadata
        .tokens
        .iter()
        .any(|token| token.outcome.eq_ignore_ascii_case("Yes"))
    {
        return Err(Error::bad_request(format!(
            "market metadata for {condition_id} is missing the YES outcome token"
        )));
    }

    U256::from_str_radix(&no_token.token_id, 10)
        .map_err(|e| Error::bad_request(format!("invalid NO token ID: {e}")))
}

fn v2_event_arity(event_id: FixedBytes<29>) -> u16 {
    u16::from_be_bytes([event_id[V2_ARITY_OFFSET], event_id[V2_ARITY_OFFSET + 1]])
}
