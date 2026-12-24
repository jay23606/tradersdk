//! Actions of `/exchange` and their signature.
//!
//! The exchange hashes the MessagePack form of an action, so the fields are
//! typed structs: their order is part of the signature.

use k256::ecdsa::SigningKey;
use serde::Serialize;
use sha3::{Digest, Keccak256};
use tradersdk_core::exchange::{ErrorKind, ExchangeError, ExchangeResult};

use crate::config::NAME;

#[derive(Serialize, Clone, Debug)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum Action {
    Order {
        orders: Vec<OrderWire>,
        grouping: &'static str,
    },
    Cancel {
        cancels: Vec<CancelWire>,
    },
    CancelByCloid {
        cancels: Vec<CloidWire>,
    },
    BatchModify {
        modifies: Vec<ModifyWire>,
    },
    #[serde(rename_all = "camelCase")]
    UpdateLeverage {
        asset: u32,
        is_cross: bool,
        leverage: u32,
    },
    /// Only in the test vectors of the official SDK.
    #[cfg(test)]
    ScheduleCancel {},
}

#[derive(Serialize, Clone, Debug)]
pub(crate) struct OrderWire {
    pub a: u32,
    pub b: bool,
    pub p: String,
    pub s: String,
    pub r: bool,
    pub t: TypeWire,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub c: Option<String>,
}

#[derive(Serialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) enum TypeWire {
    Limit {
        tif: &'static str,
    },
    #[serde(rename_all = "camelCase")]
    Trigger {
        is_market: bool,
        trigger_px: String,
        tpsl: &'static str,
    },
}

#[derive(Serialize, Clone, Debug)]
pub(crate) struct CancelWire {
    pub a: u32,
    pub o: u64,
}

#[derive(Serialize, Clone, Debug)]
pub(crate) struct CloidWire {
    pub asset: u32,
    pub cloid: String,
}

#[derive(Serialize, Clone, Debug)]
pub(crate) struct ModifyWire {
    pub oid: u64,
    pub order: OrderWire,
}

/// The signature as the exchange takes it.
#[derive(Serialize, Debug, PartialEq)]
pub(crate) struct Signature {
    pub r: String,
    pub s: String,
    pub v: u8,
}

fn keccak(parts: &[&[u8]]) -> [u8; 32] {
    let mut hash = Keccak256::new();
    for part in parts {
        hash.update(part);
    }
    hash.finalize().into()
}

fn word(number: u64) -> [u8; 32] {
    let mut word = [0; 32];
    word[24..].copy_from_slice(&number.to_be_bytes());
    word
}

/// The hash of an action with its nonce. The last byte says that the action is
/// for the account itself, not for a vault.
pub(crate) fn action_hash(action: &Action, nonce: u64) -> ExchangeResult<[u8; 32]> {
    let packed = rmp_serde::to_vec_named(action)
        .map_err(|error| ExchangeError::new(ErrorKind::Other, NAME, error.to_string()))?;
    Ok(keccak(&[&packed, &nonce.to_be_bytes(), &[0]]))
}

/// What is signed: the hash of an action inside an EIP-712 "phantom agent".
fn agent_digest(connection_id: &[u8; 32], testnet: bool) -> [u8; 32] {
    let domain = keccak(&[
        &keccak(&[
            b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
        ]),
        &keccak(&[b"Exchange"]),
        &keccak(&[b"1"]),
        &word(1337),
        &[0; 32],
    ]);
    let source: &[u8] = if testnet { b"b" } else { b"a" };
    let agent = keccak(&[
        &keccak(&[b"Agent(string source,bytes32 connectionId)"]),
        &keccak(&[source]),
        connection_id,
    ]);
    keccak(&[&[0x19, 0x01], &domain, &agent])
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    let text = text.trim();
    let text = text.strip_prefix("0x").unwrap_or(text);
    if !text.len().is_multiple_of(2) || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).ok())
        .collect()
}

/// A number as hexadecimal without leading zeros, as the official SDK writes it.
fn hex_number(bytes: &[u8]) -> String {
    let digits: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("0x{}", digits.trim_start_matches('0'))
}

/// Sign an action with a private key. The key is never part of an error.
pub(crate) fn sign(
    action: &Action,
    nonce: u64,
    private_key: &str,
    testnet: bool,
) -> ExchangeResult<Signature> {
    let bad = || {
        ExchangeError::new(
            ErrorKind::Authentication,
            NAME,
            "the API secret is not a private key of 32 bytes in hexadecimal",
        )
    };
    let key = unhex(private_key).ok_or_else(bad)?;
    let key = SigningKey::from_slice(&key).map_err(|_| bad())?;
    let digest = agent_digest(&action_hash(action, nonce)?, testnet);
    let (signature, recovery) = key.sign_prehash_recoverable(&digest).map_err(|_| bad())?;
    let bytes = signature.to_bytes();
    Ok(Signature {
        r: hex_number(&bytes[..32]),
        s: hex_number(&bytes[32..]),
        v: 27 + recovery.to_byte(),
    })
}

#[cfg(test)]
mod tests {
    //! The vectors are those of `tests/signing_test.py` of the official Python
    //! SDK, hyperliquid-dex/hyperliquid-python-sdk (MIT).

    use super::*;

    const KEY: &str = "0x0123456789012345678901234567890123456789012345678901234567890123";

    fn order(asset: u32, price: &str, size: &str, tif: &'static str) -> OrderWire {
        OrderWire {
            a: asset,
            b: true,
            p: price.into(),
            s: size.into(),
            r: false,
            t: TypeWire::Limit { tif },
            c: None,
        }
    }

    fn action(order: OrderWire) -> Action {
        Action::Order {
            orders: vec![order],
            grouping: "na",
        }
    }

    fn check(action: &Action, testnet: bool, r: &str, s: &str, v: u8) {
        let signed = sign(action, 0, KEY, testnet).unwrap();
        let number = |text: &str| format!("0x{}", text[2..].trim_start_matches('0'));
        assert_eq!((signed.r, signed.s, signed.v), (number(r), number(s), v));
    }

    #[test]
    fn the_hash_of_an_action_is_that_of_the_sdk() {
        let hash = action_hash(
            &action(order(4, "1670.1", "0.0147", "Ioc")),
            1_677_777_606_040,
        );
        assert_eq!(
            hex_number(&hash.unwrap()),
            "0xfcbeda5ae3c4950a548021552a4fea2226858c4453571bf3f24ba017eac2908"
        );
    }

    #[test]
    fn an_order_is_signed_as_the_sdk_signs_it() {
        let plain = action(order(1, "100", "100", "Gtc"));
        check(
            &plain,
            false,
            "0xd65369825a9df5d80099e513cce430311d7d26ddf477f5b3a33d2806b100d78e",
            "0x2b54116ff64054968aa237c20ca9ff68000f977c93289157748a3162b6ea940e",
            28,
        );
        check(
            &plain,
            true,
            "0x82b2ba28e76b3d761093aaded1b1cdad4960b3af30212b343fb2e6cdfa4e3d54",
            "0x6b53878fc99d26047f4d7e8c90eb98955a109f44209163f52d8dc4278cbbd9f5",
            27,
        );
    }

    #[test]
    fn a_client_id_is_part_of_the_signature() {
        let mut with_id = order(1, "100", "100", "Gtc");
        with_id.c = Some("0x00000000000000000000000000000001".into());
        let with_id = action(with_id);
        check(
            &with_id,
            false,
            "0x41ae18e8239a56cacbc5dad94d45d0b747e5da11ad564077fcac71277a946e3",
            "0x3c61f667e747404fe7eea8f90ab0e76cc12ce60270438b2058324681a00116da",
            27,
        );
        check(
            &with_id,
            true,
            "0xeba0664bed2676fc4e5a743bf89e5c7501aa6d870bdb9446e122c9466c5cd16d",
            "0x7f3e74825c9114bc59086f1eebea2928c190fdfbfde144827cb02b85bbe90988",
            28,
        );
    }

    #[test]
    fn a_trigger_order_is_signed_as_the_sdk_signs_it() {
        let mut stop = order(1, "100", "100", "Gtc");
        stop.t = TypeWire::Trigger {
            is_market: true,
            trigger_px: "103".into(),
            tpsl: "sl",
        };
        let stop = action(stop);
        check(
            &stop,
            false,
            "0x98343f2b5ae8e26bb2587daad3863bc70d8792b09af1841b6fdd530a2065a3f9",
            "0x6b5bb6bb0633b710aa22b721dd9dee6d083646a5f8e581a20b545be6c1feb405",
            27,
        );
        check(
            &stop,
            true,
            "0x971c554d917c44e0e1b6cc45d8f9404f32172a9d3b3566262347d0302896a2e4",
            "0x206257b104788f80450f8e786c329daa589aa0b32ba96948201ae556d5637eac",
            28,
        );
    }

    #[test]
    fn an_action_without_fields_is_signed_as_the_sdk_signs_it() {
        check(
            &Action::ScheduleCancel {},
            false,
            "0x6cdfb286702f5917e76cd9b3b8bf678fcc49aec194c02a73e6d4f16891195df9",
            "0x6557ac307fa05d25b8d61f21fb8a938e703b3d9bf575f6717ba21ec61261b2a0",
            27,
        );
    }

    #[test]
    fn a_bad_key_is_refused_without_being_shown() {
        for key in ["", "0x12", "not a key at all", &KEY[..40]] {
            let error = sign(&Action::ScheduleCancel {}, 1, key, false).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Authentication);
            assert!(key.is_empty() || !format!("{error:?}").contains(key));
        }
    }
}
