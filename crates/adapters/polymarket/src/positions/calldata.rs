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

//! ABI encoding for Polymarket CTF and Protocol V2 position operations.

use alloy::{primitives::Bytes, sol, sol_types::SolCall};
use alloy_primitives::{Address, B256, FixedBytes, U256, hex};
use rust_decimal::Decimal;

use super::amounts::pusd_to_base_units;
use crate::{
    http::error::{Error, Result},
    signing::eip712::{
        CTF_COLLATERAL_ADAPTER, NEG_RISK_CTF_COLLATERAL_ADAPTER, POLYMARKET_COLLATERAL_TOKEN,
        PolymarketApproval, ROUTER, parse_bytes32,
    },
};

sol! {
    function approve(address spender, uint256 amount);
    function setApprovalForAll(address operator, bool approved);
    function split(bytes31 conditionId, uint256 amount);
    function merge(bytes31 conditionId, uint256 amount);
    function redeem(bytes31 conditionId, uint256 outcomeIndex, uint256 amount);
    function convert(bytes29 eventId, uint16 conditionIndex, uint256 amount);
    function horizontalMerge(bytes29 eventId, uint256 amount);

    function splitPosition(
        address collateralToken,
        bytes32 parentCollectionId,
        bytes32 conditionId,
        uint256[] partition,
        uint256 amount
    );

    function mergePositions(
        address collateralToken,
        bytes32 parentCollectionId,
        bytes32 conditionId,
        uint256[] partition,
        uint256 amount
    );

    function redeemPositions(
        address collateralToken,
        bytes32 parentCollectionId,
        bytes32 conditionId,
        uint256[] indexSets
    );

    function convertPositions(
        bytes32 marketId,
        uint256 indexSet,
        uint256 amount
    );
}

const PARENT_COLLECTION_ID: B256 = B256::ZERO;
const BINARY_INDEX_SETS: [U256; 2] = [
    U256::from_limbs([1, 0, 0, 0]),
    U256::from_limbs([2, 0, 0, 0]),
];

/// Encoded contract call for a position operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PositionCall {
    /// Contract that receives the call.
    pub target: Address,
    /// ABI-encoded function call.
    pub data: Bytes,
}

/// Encodes one approval for submission by the asset holder.
#[must_use]
pub fn encode_approval(approval: PolymarketApproval) -> PositionCall {
    match approval {
        PolymarketApproval::Collateral {
            contract,
            spender,
            amount,
        } => PositionCall {
            target: contract,
            data: Bytes::from(approveCall { spender, amount }.abi_encode()),
        },
        PolymarketApproval::ConditionalTokens {
            contract,
            operator,
            approved,
        } => PositionCall {
            target: contract,
            data: Bytes::from(setApprovalForAllCall { operator, approved }.abi_encode()),
        },
    }
}

/// Returns the canonical collateral adapter for a standard or negative-risk market.
#[must_use]
pub const fn collateral_adapter(neg_risk: bool) -> Address {
    if neg_risk {
        NEG_RISK_CTF_COLLATERAL_ADAPTER
    } else {
        CTF_COLLATERAL_ADAPTER
    }
}

/// Encodes a `splitPosition` call for `amount` pUSD.
///
/// # Errors
///
/// Returns an error if `condition_id` is not a 32-byte hex value or `amount`
/// is not an exact positive six-decimal pUSD quantity.
pub fn encode_split_position(
    condition_id: &str,
    amount: Decimal,
    neg_risk: bool,
) -> Result<PositionCall> {
    let condition_id = parse_condition_id(condition_id)?;
    let amount = pusd_to_base_units(amount)?;
    Ok(PositionCall {
        target: collateral_adapter(neg_risk),
        data: Bytes::from(
            splitPositionCall {
                collateralToken: POLYMARKET_COLLATERAL_TOKEN,
                parentCollectionId: PARENT_COLLECTION_ID,
                conditionId: condition_id,
                partition: BINARY_INDEX_SETS.to_vec(),
                amount,
            }
            .abi_encode(),
        ),
    })
}

/// Encodes a `mergePositions` call for `amount` pUSD of complete sets.
///
/// # Errors
///
/// Returns an error if `condition_id` is not a 32-byte hex value or `amount`
/// is not an exact positive six-decimal pUSD quantity.
pub fn encode_merge_positions(
    condition_id: &str,
    amount: Decimal,
    neg_risk: bool,
) -> Result<PositionCall> {
    let condition_id = parse_condition_id(condition_id)?;
    let amount = pusd_to_base_units(amount)?;
    Ok(PositionCall {
        target: collateral_adapter(neg_risk),
        data: Bytes::from(
            mergePositionsCall {
                collateralToken: POLYMARKET_COLLATERAL_TOKEN,
                parentCollectionId: PARENT_COLLECTION_ID,
                conditionId: condition_id,
                partition: BINARY_INDEX_SETS.to_vec(),
                amount,
            }
            .abi_encode(),
        ),
    })
}

/// Encodes a `redeemPositions` call for both binary index sets.
///
/// # Errors
///
/// Returns an error if `condition_id` is not a 32-byte hex value.
pub fn encode_redeem_positions(condition_id: &str, neg_risk: bool) -> Result<PositionCall> {
    let condition_id = parse_condition_id(condition_id)?;
    Ok(PositionCall {
        target: collateral_adapter(neg_risk),
        data: Bytes::from(
            redeemPositionsCall {
                collateralToken: POLYMARKET_COLLATERAL_TOKEN,
                parentCollectionId: PARENT_COLLECTION_ID,
                conditionId: condition_id,
                indexSets: BINARY_INDEX_SETS.to_vec(),
            }
            .abi_encode(),
        ),
    })
}

/// Encodes a V1 `convertPositions` call for a negative-risk market.
///
/// # Errors
///
/// Returns an error if `neg_risk_market_id` is not a 32-byte hex value with a zero final byte,
/// `index_set` is zero, or `amount` is not an exact positive six-decimal pUSD quantity.
pub fn encode_convert_positions(
    neg_risk_market_id: &str,
    index_set: U256,
    amount: Decimal,
) -> Result<PositionCall> {
    let market_id = parse_bytes32(neg_risk_market_id, "neg_risk_market_id")?;
    if market_id[31] != 0 {
        return Err(Error::bad_request(
            "V1 neg_risk_market_id must have a zero final byte",
        ));
    }

    if index_set.is_zero() {
        return Err(Error::bad_request(
            "convertPositions requires a non-zero index_set",
        ));
    }

    let amount = pusd_to_base_units(amount)?;
    Ok(PositionCall {
        target: NEG_RISK_CTF_COLLATERAL_ADAPTER,
        data: Bytes::from(
            convertPositionsCall {
                marketId: market_id,
                indexSet: index_set,
                amount,
            }
            .abi_encode(),
        ),
    })
}

/// Encodes a V2 Router split for an exact six-decimal pUSD amount.
///
/// # Errors
///
/// Returns an error if the V2 condition ID is invalid, or the amount is nonpositive or inexact.
pub fn encode_split_position_v2(condition_id: &str, amount: Decimal) -> Result<PositionCall> {
    let condition_id = parse_condition_id_v2(condition_id)?;
    let amount = pusd_to_base_units(amount)?;
    Ok(PositionCall {
        target: ROUTER,
        data: Bytes::from(
            splitCall {
                conditionId: condition_id,
                amount,
            }
            .abi_encode(),
        ),
    })
}

/// Encodes a V2 Router merge that consumes `amount` shares of each outcome.
///
/// # Errors
///
/// Returns an error if the V2 condition ID is invalid, or the amount is nonpositive or inexact.
pub fn encode_merge_positions_v2(condition_id: &str, amount: Decimal) -> Result<PositionCall> {
    let condition_id = parse_condition_id_v2(condition_id)?;
    let amount = pusd_to_base_units(amount)?;
    Ok(PositionCall {
        target: ROUTER,
        data: Bytes::from(
            mergeCall {
                conditionId: condition_id,
                amount,
            }
            .abi_encode(),
        ),
    })
}

/// Encodes a V2 Router redemption of `amount` shares of outcome `0` or `1`.
///
/// # Errors
///
/// Returns an error if the condition ID or outcome index is invalid, or the amount is nonpositive
/// or inexact.
pub fn encode_redeem_position_v2(
    condition_id: &str,
    outcome_index: u8,
    amount: Decimal,
) -> Result<PositionCall> {
    if outcome_index > 1 {
        return Err(Error::bad_request("V2 outcome_index must be 0 or 1"));
    }

    let condition_id = parse_condition_id_v2(condition_id)?;
    let amount = pusd_to_base_units(amount)?;
    Ok(PositionCall {
        target: ROUTER,
        data: Bytes::from(
            redeemCall {
                conditionId: condition_id,
                outcomeIndex: U256::from(outcome_index),
                amount,
            }
            .abi_encode(),
        ),
    })
}

/// Parsed fields of a Protocol V2 `NegRiskModule` condition identifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct V2NegRiskCondition {
    pub(crate) condition_id: FixedBytes<31>,
    pub(crate) event_id: FixedBytes<29>,
    pub(crate) arity: u16,
    pub(crate) condition_index: u16,
}

impl V2NegRiskCondition {
    pub(crate) const fn is_synthetic_other(&self) -> bool {
        self.condition_index == self.arity
    }
}

/// Encodes a V2 Router `convert` call for a single negative-risk condition.
///
/// # Errors
///
/// Returns an error if the condition ID is not a valid V2 `NegRiskModule` condition, or the
/// amount is nonpositive or inexact.
pub fn encode_convert_position_v2(condition_id: &str, amount: Decimal) -> Result<PositionCall> {
    let parsed = parse_v2_neg_risk_condition(condition_id)?;
    let amount = pusd_to_base_units(amount)?;
    Ok(PositionCall {
        target: ROUTER,
        data: Bytes::from(
            convertCall {
                eventId: parsed.event_id,
                conditionIndex: parsed.condition_index,
                amount,
            }
            .abi_encode(),
        ),
    })
}

/// Encodes a V2 Router `horizontalMerge` call for a negative-risk event in six-decimal base units.
///
/// # Errors
///
/// Returns an error if `event_id` is not a valid V2 `NegRiskModule` event ID or `base_amount` is
/// zero.
pub fn encode_horizontal_merge_v2(
    event_id: FixedBytes<29>,
    base_amount: U256,
) -> Result<PositionCall> {
    if event_id[0] != 2 {
        return Err(Error::bad_request(
            "V2 horizontalMerge requires a NegRiskModule event_id",
        ));
    }

    let arity = u16::from_be_bytes([event_id[17], event_id[18]]);
    if arity == 0 {
        return Err(Error::bad_request(
            "V2 NegRisk event arity must be positive",
        ));
    }

    if base_amount.is_zero() {
        return Err(Error::bad_request(
            "V2 horizontalMerge requires a positive amount",
        ));
    }

    Ok(PositionCall {
        target: ROUTER,
        data: Bytes::from(
            horizontalMergeCall {
                eventId: event_id,
                amount: base_amount,
            }
            .abi_encode(),
        ),
    })
}

pub(crate) fn parse_v2_neg_risk_condition(condition_id: &str) -> Result<V2NegRiskCondition> {
    let bytes = parse_condition_id_v2(condition_id)?;
    if bytes[0] != 2 {
        return Err(Error::bad_request(
            "V2 convert requires a NegRiskModule condition",
        ));
    }

    let event_id = FixedBytes::<29>::from_slice(&bytes[..29]);
    let arity = u16::from_be_bytes([bytes[17], bytes[18]]);
    let condition_index = u16::from_be_bytes([bytes[29], bytes[30]]);

    if arity == 0 {
        return Err(Error::bad_request(
            "V2 NegRisk condition arity must be positive",
        ));
    }

    if condition_index > arity {
        return Err(Error::bad_request(
            "V2 NegRisk condition index exceeds arity",
        ));
    }

    Ok(V2NegRiskCondition {
        condition_id: bytes,
        event_id,
        arity,
        condition_index,
    })
}

pub(crate) fn parse_condition_id_v2(condition_id: &str) -> Result<FixedBytes<31>> {
    let value = condition_id
        .strip_prefix("0x")
        .ok_or_else(|| Error::bad_request("V2 condition_id must be 0x-prefixed hex"))?;
    let bytes =
        hex::decode(value).map_err(|_| Error::bad_request("V2 condition_id must be valid hex"))?;

    if bytes.len() != 31 && bytes.len() != 32 {
        return Err(Error::bad_request(
            "V2 condition_id must contain 31 or 32 bytes",
        ));
    }

    if bytes.len() == 32 && bytes[31] != 0 {
        return Err(Error::bad_request(
            "V2 padded condition_id must have a zero final byte",
        ));
    }

    if !matches!(bytes[0], 1 | 2) {
        return Err(Error::bad_request(
            "V2 position operations require BinaryModule or NegRiskModule",
        ));
    }

    Ok(FixedBytes::from_slice(&bytes[..31]))
}

fn parse_condition_id(condition_id: &str) -> Result<B256> {
    parse_bytes32(condition_id, "condition_id")
}

#[cfg(test)]
mod tests {
    use alloy_primitives::keccak256;
    use rstest::rstest;
    use rust_decimal_macros::dec;

    use super::*;

    const CONDITION_ID: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";

    fn selector(signature: &str) -> [u8; 4] {
        let hash = keccak256(signature.as_bytes());
        [hash[0], hash[1], hash[2], hash[3]]
    }

    #[rstest]
    fn test_collateral_adapter_targets() {
        assert_eq!(collateral_adapter(false), CTF_COLLATERAL_ADAPTER);
        assert_eq!(collateral_adapter(true), NEG_RISK_CTF_COLLATERAL_ADAPTER);
        assert_ne!(CTF_COLLATERAL_ADAPTER, NEG_RISK_CTF_COLLATERAL_ADAPTER);
    }

    #[rstest]
    fn test_encode_split_standard_fixture() {
        let call = encode_split_position(CONDITION_ID, dec!(1), false).unwrap();
        assert_eq!(call.target, CTF_COLLATERAL_ADAPTER);
        assert_eq!(
            &call.data[..4],
            selector("splitPosition(address,bytes32,bytes32,uint256[],uint256)")
        );
        assert_eq!(
            format!("0x{}", alloy_primitives::hex::encode(&call.data)),
            concat!(
                "0x72ce4275",
                "000000000000000000000000c011a7e12a19f7b1f670d46f03b03f3342e82dfb",
                "0000000000000000000000000000000000000000000000000000000000000000",
                "1111111111111111111111111111111111111111111111111111111111111111",
                "00000000000000000000000000000000000000000000000000000000000000a0",
                "00000000000000000000000000000000000000000000000000000000000f4240",
                "0000000000000000000000000000000000000000000000000000000000000002",
                "0000000000000000000000000000000000000000000000000000000000000001",
                "0000000000000000000000000000000000000000000000000000000000000002",
            )
        );
    }

    #[rstest]
    fn test_encode_merge_neg_risk_fixture() {
        let call = encode_merge_positions(CONDITION_ID, dec!(1), true).unwrap();
        assert_eq!(call.target, NEG_RISK_CTF_COLLATERAL_ADAPTER);
        assert_eq!(
            &call.data[..4],
            selector("mergePositions(address,bytes32,bytes32,uint256[],uint256)")
        );
        assert_eq!(
            format!("0x{}", alloy_primitives::hex::encode(&call.data)),
            concat!(
                "0x9e7212ad",
                "000000000000000000000000c011a7e12a19f7b1f670d46f03b03f3342e82dfb",
                "0000000000000000000000000000000000000000000000000000000000000000",
                "1111111111111111111111111111111111111111111111111111111111111111",
                "00000000000000000000000000000000000000000000000000000000000000a0",
                "00000000000000000000000000000000000000000000000000000000000f4240",
                "0000000000000000000000000000000000000000000000000000000000000002",
                "0000000000000000000000000000000000000000000000000000000000000001",
                "0000000000000000000000000000000000000000000000000000000000000002",
            )
        );
    }

    #[rstest]
    fn test_encode_redeem_standard_and_neg_risk_share_calldata() {
        let standard = encode_redeem_positions(CONDITION_ID, false).unwrap();
        let neg_risk = encode_redeem_positions(CONDITION_ID, true).unwrap();
        assert_eq!(standard.target, CTF_COLLATERAL_ADAPTER);
        assert_eq!(neg_risk.target, NEG_RISK_CTF_COLLATERAL_ADAPTER);
        assert_eq!(standard.data, neg_risk.data);
        assert_eq!(
            &standard.data[..4],
            selector("redeemPositions(address,bytes32,bytes32,uint256[])")
        );
        assert_eq!(
            format!("0x{}", alloy_primitives::hex::encode(&standard.data)),
            concat!(
                "0x01b7037c",
                "000000000000000000000000c011a7e12a19f7b1f670d46f03b03f3342e82dfb",
                "0000000000000000000000000000000000000000000000000000000000000000",
                "1111111111111111111111111111111111111111111111111111111111111111",
                "0000000000000000000000000000000000000000000000000000000000000080",
                "0000000000000000000000000000000000000000000000000000000000000002",
                "0000000000000000000000000000000000000000000000000000000000000001",
                "0000000000000000000000000000000000000000000000000000000000000002",
            )
        );
    }

    #[rstest]
    fn test_encode_rejects_invalid_condition_id() {
        let err = encode_split_position("not-a-condition", dec!(1), false).unwrap_err();
        assert!(err.to_string().contains("Invalid condition_id"));
    }

    #[rstest]
    #[case("split", "split(bytes31,uint256)")]
    #[case("merge", "merge(bytes31,uint256)")]
    #[case("redeem_yes", "redeem(bytes31,uint256,uint256)")]
    #[case("redeem_no", "redeem(bytes31,uint256,uint256)")]
    fn test_encode_v2_router_fixture(
        #[case] operation: &str,
        #[case] signature: &str,
        #[values(false, true)] padded: bool,
        #[values(1_u8, 2_u8)] module: u8,
    ) {
        let native = format!("0x{module:02x}{}", "23".repeat(30));

        let condition_id = if padded {
            format!("{native}00")
        } else {
            native
        };

        let call = match operation {
            "split" => encode_split_position_v2(&condition_id, dec!(1.234567)),
            "merge" => encode_merge_positions_v2(&condition_id, dec!(1.234567)),
            "redeem_yes" => encode_redeem_position_v2(&condition_id, 0, dec!(1.234567)),
            "redeem_no" => encode_redeem_position_v2(&condition_id, 1, dec!(1.234567)),
            _ => unreachable!(),
        }
        .unwrap();

        assert_eq!(
            format!("{:#x}", call.target),
            "0x12121212006e4cd160d18e3f00711da5c3372600"
        );
        assert_eq!(&call.data[..4], selector(signature));
        let mut expected = format!("{module:02x}{}00", "23".repeat(30));
        if operation.starts_with("redeem") {
            expected.push_str(&format!("{:064x}", u8::from(operation == "redeem_no")));
        }

        expected.push_str("000000000000000000000000000000000000000000000000000000000012d687");
        assert_eq!(hex::encode(&call.data[4..]), expected);
    }

    #[rstest]
    #[case("0x01")]
    #[case("01")]
    #[case("0xzz")]
    #[case("0x0111111111111111111111111111111111111111111111111111111111111101")]
    #[case("0x0311111111111111111111111111111111111111111111111111111111111100")]
    fn test_encode_v2_rejects_invalid_condition(#[case] condition_id: &str) {
        assert!(encode_split_position_v2(condition_id, dec!(1)).is_err());
        assert!(encode_merge_positions_v2(condition_id, dec!(1)).is_err());
        assert!(encode_redeem_position_v2(condition_id, 0, dec!(1)).is_err());
    }

    #[rstest]
    #[case(dec!(0))]
    #[case(dec!(-1))]
    #[case(dec!(0.0000001))]
    #[case(Decimal::MAX)]
    fn test_encode_v2_rejects_invalid_amount(#[case] amount: Decimal) {
        let condition_id = format!("0x01{}", "23".repeat(30));
        assert!(encode_split_position_v2(&condition_id, amount).is_err());
        assert!(encode_merge_positions_v2(&condition_id, amount).is_err());
        assert!(encode_redeem_position_v2(&condition_id, 1, amount).is_err());
    }

    #[rstest]
    #[case(2)]
    #[case(255)]
    fn test_encode_v2_rejects_invalid_outcome(#[case] outcome_index: u8) {
        let condition_id = format!("0x01{}", "23".repeat(30));
        assert_eq!(
            encode_redeem_position_v2(&condition_id, outcome_index, dec!(1))
                .unwrap_err()
                .to_string(),
            "bad request: V2 outcome_index must be 0 or 1"
        );
    }

    fn v2_neg_risk_condition(arity: u16, condition_index: u16, padded: bool) -> String {
        let mut bytes = [0x23_u8; 31];
        bytes[0] = 2;
        bytes[17..19].copy_from_slice(&arity.to_be_bytes());
        bytes[29..31].copy_from_slice(&condition_index.to_be_bytes());
        if padded {
            format!("0x{}00", hex::encode(bytes))
        } else {
            format!("0x{}", hex::encode(bytes))
        }
    }

    #[rstest]
    fn test_encode_convert_positions_v1_fixture() {
        let neg_risk_market_id = format!("0x{}00", "ab".repeat(31));
        let index_set = U256::from(0b101_u8);
        let call =
            encode_convert_positions(&neg_risk_market_id, index_set, dec!(1.234567)).unwrap();
        assert_eq!(call.target, NEG_RISK_CTF_COLLATERAL_ADAPTER);
        assert_eq!(
            &call.data[..4],
            selector("convertPositions(bytes32,uint256,uint256)")
        );
        assert_eq!(&call.data[..4], [0xc6, 0x47, 0x48, 0xc4]);
        assert_eq!(
            hex::encode(&call.data[4..]),
            format!("{}00{:064x}{:064x}", "ab".repeat(31), 5_u64, 1_234_567_u64)
        );
    }

    #[rstest]
    fn test_encode_convert_positions_v1_rejects_invalid_inputs() {
        let non_zero_tail = format!("0x{}01", "ab".repeat(31));
        assert!(encode_convert_positions(&non_zero_tail, U256::from(1_u8), dec!(1)).is_err());

        let valid_market = format!("0x{}00", "ab".repeat(31));
        assert!(encode_convert_positions(&valid_market, U256::ZERO, dec!(1)).is_err());
        assert!(encode_convert_positions(&valid_market, U256::from(1_u8), dec!(0)).is_err());
        assert!(
            encode_convert_positions(&valid_market, U256::from(1_u8), dec!(0.0000001)).is_err()
        );
    }

    #[rstest]
    #[case(0, false)]
    #[case(1, true)]
    #[case(3, true)]
    fn test_encode_convert_position_v2_fixture(#[case] index: u16, #[case] padded: bool) {
        let condition_id = v2_neg_risk_condition(3, index, padded);
        let parsed = parse_v2_neg_risk_condition(&condition_id).unwrap();
        assert_eq!(parsed.arity, 3);
        assert_eq!(parsed.condition_index, index);

        let call = encode_convert_position_v2(&condition_id, dec!(1.234567)).unwrap();
        assert_eq!(call.target, ROUTER);
        assert_eq!(&call.data[..4], selector("convert(bytes29,uint16,uint256)"));
        assert_eq!(&call.data[..4], [0x93, 0x80, 0xf1, 0xc8]);
        assert_eq!(
            hex::encode(&call.data[4..]),
            format!(
                "{}000000{:064x}{:064x}",
                hex::encode(parsed.event_id),
                index,
                1_234_567_u64
            )
        );
    }

    #[rstest]
    fn test_encode_horizontal_merge_v2_fixture() {
        let condition_id = v2_neg_risk_condition(3, 1, false);
        let parsed = parse_v2_neg_risk_condition(&condition_id).unwrap();
        let call = encode_horizontal_merge_v2(parsed.event_id, U256::from(2_469_134_u64)).unwrap();
        assert_eq!(call.target, ROUTER);
        assert_eq!(
            &call.data[..4],
            selector("horizontalMerge(bytes29,uint256)")
        );
        assert_eq!(&call.data[..4], [0x24, 0xf2, 0x49, 0x44]);
        assert_eq!(
            hex::encode(&call.data[4..]),
            format!(
                "{}000000{:064x}",
                hex::encode(parsed.event_id),
                2_469_134_u64
            )
        );

        assert!(encode_horizontal_merge_v2(parsed.event_id, U256::ZERO).is_err());

        let mut binary_event = parsed.event_id;
        binary_event[0] = 1;
        assert!(encode_horizontal_merge_v2(binary_event, U256::from(1_u8)).is_err());

        let mut zero_arity_event = parsed.event_id;
        zero_arity_event[17] = 0;
        zero_arity_event[18] = 0;
        assert!(encode_horizontal_merge_v2(zero_arity_event, U256::from(1_u8)).is_err());
    }

    #[rstest]
    fn test_encode_convert_v2_rejects_invalid_conditions() {
        // BinaryModule (0x01)
        let binary = format!("0x01{}", "23".repeat(30));
        assert!(encode_convert_position_v2(&binary, dec!(1)).is_err());

        // Zero arity
        let zero_arity = v2_neg_risk_condition(0, 0, false);
        assert!(encode_convert_position_v2(&zero_arity, dec!(1)).is_err());

        // conditionIndex > arity
        let out_of_range = v2_neg_risk_condition(3, 4, true);
        assert!(encode_convert_position_v2(&out_of_range, dec!(1)).is_err());

        // Non-zero 32nd byte padding
        let mut bad_padding = v2_neg_risk_condition(3, 1, false);
        bad_padding.push_str("01");
        assert!(encode_convert_position_v2(&bad_padding, dec!(1)).is_err());
    }
}
