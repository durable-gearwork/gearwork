//! Property-based tests for the partial evaluator.
//!
//! Hand-written tests cover the cases we thought of; these cover the ones we did
//! not. We generate random depth-limited `Expr` trees and assert structural
//! invariants that must hold for *every* tree, not just the examples.

use std::collections::HashSet;

use proptest::prelude::*;
use trongoscript::eval::{Context, EvalConfig};
use trongoscript::{partial_eval, Partial};
use trongoscript_parser::Expr;

/// The opaque form set Gearwork registers.
fn opaque() -> HashSet<String> {
    ["run-activity", "run-subprocess", "sleep-until"]
        .iter()
        .map(|s| s.to_string())
        .collect()
}

/// Generates a depth-limited atomic (no opaque forms) `Expr`.
///
/// Atoms and pure arithmetic over them. Kept shallow to avoid combinatorial
/// blow-up; depth is the recursion budget.
fn arb_pure_expr(depth: u32) -> BoxedStrategy<Expr> {
    let leaf = prop_oneof![
        Just(Expr::Nil),
        any::<bool>().prop_map(Expr::Bool),
        (-1000i64..1000).prop_map(|n| Expr::Number(n as f64)),
        "[a-z]{1,4}".prop_map(Expr::String),
    ];
    if depth == 0 {
        return leaf.boxed();
    }
    let inner = arb_pure_expr(depth - 1);
    prop_oneof![
        leaf.clone(),
        // (+ a b) over numbers
        (
            prop::collection::vec((-100i64..100).prop_map(|n| Expr::Number(n as f64)), 0..4)
        )
            .prop_map(|mut args| {
                let mut items = vec![Expr::Symbol("+".into())];
                items.append(&mut args);
                Expr::List(items)
            }),
        // [a b c]
        prop::collection::vec(inner.clone(), 0..3).prop_map(Expr::Vector),
    ]
    .boxed()
}

/// Wraps a pure tree so it definitely contains an opaque form somewhere.
fn with_opaque(pure: Expr) -> Expr {
    // (do (run-activity :name "X") pure) — guaranteed to contain an opaque form.
    Expr::List(vec![
        Expr::Symbol("do".into()),
        Expr::List(vec![
            Expr::Symbol("run-activity".into()),
            Expr::Keyword("name".into()),
            Expr::String("X".into()),
        ]),
        pure,
    ])
}

fn fresh_ctx() -> Context {
    Context::new(EvalConfig::new())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    /// A fully-atomic (no opaque forms) tree never suspends and produces no
    /// suspended residual.
    #[test]
    fn pure_trees_reduce_to_done(expr in arb_pure_expr(3)) {
        let mut ctx = fresh_ctx();
        // A pure tree may still be an evaluation error (e.g. type misuse), but it
        // must never *suspend*.
        if let Ok(p) = partial_eval(&expr, &mut ctx, &opaque()) {
            prop_assert!(matches!(p, Partial::Done(_)), "pure tree suspended: {expr:?}");
        }
    }

    /// A tree that contains an opaque form suspends (never silently reduces away
    /// the side effect).
    #[test]
    fn trees_with_opaque_forms_suspend(pure in arb_pure_expr(2)) {
        let expr = with_opaque(pure);
        let mut ctx = fresh_ctx();
        let p = partial_eval(&expr, &mut ctx, &opaque()).expect("partial_eval");
        prop_assert!(matches!(p, Partial::Suspended(_)), "opaque tree reduced to Done: {expr:?}");
    }

    /// Partial evaluation of a pure tree is idempotent: reducing it, turning the
    /// result back into an expression, and reducing again yields the same value.
    #[test]
    fn pure_reduction_is_idempotent(expr in arb_pure_expr(3)) {
        let mut ctx1 = fresh_ctx();
        let first = partial_eval(&expr, &mut ctx1, &opaque());
        if let Ok(Partial::Done(v1)) = first {
            let lit = trongoscript::value_to_expr(&v1);
            let mut ctx2 = fresh_ctx();
            let second = partial_eval(&lit, &mut ctx2, &opaque()).expect("second pass");
            match second {
                Partial::Done(v2) => prop_assert_eq!(v1, v2),
                Partial::Suspended(_) => prop_assert!(false, "literal suspended"),
            }
        }
    }
}

/// A non-proptest sanity check that the opaque set is honored for each form.
#[test]
fn each_opaque_form_suspends() {
    for form in ["run-activity", "run-subprocess", "sleep-until"] {
        let expr = Expr::List(vec![Expr::Symbol(form.into())]);
        let mut ctx = fresh_ctx();
        let p = partial_eval(&expr, &mut ctx, &opaque()).expect("partial_eval");
        assert!(matches!(p, Partial::Suspended(_)), "{form} did not suspend");
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
