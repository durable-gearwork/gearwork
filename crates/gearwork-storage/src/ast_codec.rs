//! Encode and decode the residual AST.
//!
//! The partial evaluator hands us a residual `Expr` each cycle; we persist it as
//! JSON in the execution's state record. JSON over a binary format mirrors the
//! event log's reasoning: the AST is written once per residualization cycle (not
//! per tick), so readability beats the marginal size saving.

use trongoscript_parser::Expr;

use crate::error::StorageError;

/// Serializes a residual `Expr` to JSON bytes for storage.
pub fn encode_expr(expr: &Expr) -> Result<Vec<u8>, StorageError> {
    serde_json::to_vec(expr).map_err(StorageError::Serialize)
}

/// Deserializes a residual `Expr` from JSON bytes read from storage.
pub fn decode_expr(bytes: &[u8]) -> Result<Expr, StorageError> {
    serde_json::from_slice(bytes).map_err(StorageError::Deserialize)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(expr: Expr) {
        let bytes = encode_expr(&expr).expect("encode");
        let back = decode_expr(&bytes).expect("decode");
        assert_eq!(expr, back, "round-trip must preserve the AST exactly");
    }

    #[test]
    fn every_variant_round_trips() {
        round_trip(Expr::Nil);
        round_trip(Expr::Bool(true));
        round_trip(Expr::Bool(false));
        round_trip(Expr::Number(2.5));
        round_trip(Expr::Number(-7.0));
        round_trip(Expr::String("hello \"world\"\n".into()));
        round_trip(Expr::Keyword("to".into()));
        round_trip(Expr::Symbol("my/fn".into()));
        round_trip(Expr::List(vec![
            Expr::Symbol("+".into()),
            Expr::Number(1.0),
            Expr::Number(2.0),
        ]));
        round_trip(Expr::Vector(vec![Expr::Number(1.0), Expr::Bool(false)]));
        round_trip(Expr::Map(vec![(
            Expr::Keyword("k".into()),
            Expr::String("v".into()),
        )]));
    }

    #[test]
    fn list_and_vector_stay_distinct() {
        // Both hold Vec<Expr>; the externally-tagged encoding must not collapse
        // them. This is the bug `#[serde(untagged)]` would have introduced.
        let list = Expr::List(vec![Expr::Number(1.0)]);
        let vector = Expr::Vector(vec![Expr::Number(1.0)]);
        let list_bytes = encode_expr(&list).expect("encode list");
        let vec_bytes = encode_expr(&vector).expect("encode vector");
        assert_ne!(list_bytes, vec_bytes);
        assert_eq!(decode_expr(&list_bytes).expect("decode"), list);
        assert_eq!(decode_expr(&vec_bytes).expect("decode"), vector);
    }

    #[test]
    fn deeply_nested_mixed_tree_round_trips() {
        // A List containing every other variant, nested three levels deep.
        let level3 = Expr::Map(vec![
            (Expr::Keyword("nested".into()), Expr::Symbol("x".into())),
            (Expr::String("k".into()), Expr::Nil),
        ]);
        let level2 = Expr::Vector(vec![
            Expr::Number(42.0),
            Expr::Bool(true),
            level3,
            Expr::List(vec![Expr::Symbol("inner".into())]),
        ]);
        let level1 = Expr::List(vec![
            Expr::Symbol("if".into()),
            Expr::Bool(false),
            level2,
            Expr::Keyword("else".into()),
        ]);
        round_trip(level1);
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
