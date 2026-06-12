//! Pure AST rewrites that run before partial evaluation.
//!
//! Two pre-passes prepare a residual AST for a reduction cycle:
//!
//! - [`assign_activity_ids`] stamps every opaque form with a stable
//!   `:activity-id` so the same logical activity is identifiable across replays.
//! - [`inject_results`] replaces opaque forms whose id already has a known
//!   result with that result as a literal, turning them static for reduction.
//!
//! Both are deterministic tree walks. Neither evaluates anything.

use std::collections::HashMap;

use trongoscript::value_to_expr;
use trongoscript_parser::Expr;
use uuid::Uuid;

/// The set of list-head symbols treated as opaque suspending forms.
///
/// `pmap` is included so partial-eval suspends it while its `items` argument is
/// still unresolved. Once `items` is a literal vector, [`expand_pmap`] replaces
/// the whole form with a vector of `run-activity` forms before re-entering
/// partial eval.
pub const OPAQUE_FORMS: [&str; 8] = [
    "run-activity",
    "run-subprocess",
    "sleep-until",
    "save-result",
    "run-workflow",
    "report-progress",
    "append-result",
    "pmap",
];

/// Returns true if `items` is a list whose head is an opaque form symbol.
fn is_opaque_form(items: &[Expr]) -> bool {
    matches!(items.first(), Some(Expr::Symbol(s)) if OPAQUE_FORMS.contains(&s.as_str()))
}

/// Reads the `:activity-id` string out of an opaque form's argument list, if
/// present.
fn read_activity_id(items: &[Expr]) -> Option<Uuid> {
    let mut i = 1;
    while i + 1 < items.len() {
        if let Expr::Keyword(k) = &items[i] {
            if k == "activity-id" {
                if let Expr::String(s) = &items[i + 1] {
                    return Uuid::parse_str(s).ok();
                }
            }
        }
        i += 2;
    }
    None
}

/// Walks `expr`, assigning a fresh `:activity-id` to every opaque form that does
/// not already carry one.
///
/// Existing ids are preserved — that is the whole point: across replays, a form
/// keeps the id it was first given, so completed results match back to it. New
/// ids come from `mint`, which the caller supplies (production passes
/// `Uuid::new_v4`; tests pass a deterministic generator).
pub fn assign_activity_ids(expr: &Expr, mint: &mut dyn FnMut() -> Uuid) -> Expr {
    match expr {
        Expr::List(items) => {
            // Recurse into children first.
            let mut rewritten: Vec<Expr> =
                items.iter().map(|e| assign_activity_ids(e, mint)).collect();
            if is_opaque_form(&rewritten) && read_activity_id(&rewritten).is_none() {
                let id = mint();
                rewritten.push(Expr::Keyword("activity-id".into()));
                rewritten.push(Expr::String(id.to_string()));
            }
            Expr::List(rewritten)
        }
        Expr::Vector(items) => {
            Expr::Vector(items.iter().map(|e| assign_activity_ids(e, mint)).collect())
        }
        Expr::Map(pairs) => Expr::Map(
            pairs
                .iter()
                .map(|(k, v)| {
                    (
                        assign_activity_ids(k, mint),
                        assign_activity_ids(v, mint),
                    )
                })
                .collect(),
        ),
        atom => atom.clone(),
    }
}

/// Walks `expr` and expands every `(pmap "activity-name" [...items...])` form
/// whose second argument is already a literal `Expr::Vector`.
///
/// Each item in the vector becomes a `(run-activity :name "activity-name" :args
/// item)` form. The resulting `Expr::Vector` of opaque forms is then handled by
/// the normal `assign_activity_ids` + `ts_partial_eval` pipeline: all forms get
/// stable ids and are dispatched concurrently in the same cycle.
///
/// When the items argument is not yet a literal (still an unresolved opaque form
/// or expression), the `pmap` form is left in place — it is listed in
/// `OPAQUE_FORMS` so `ts_partial_eval` suspends it rather than erroring.
pub fn expand_pmap(expr: &Expr) -> Expr {
    match expr {
        Expr::List(items) => {
            // Recurse first so nested pmap forms also expand.
            let items: Vec<Expr> = items.iter().map(expand_pmap).collect();
            if let Some(Expr::Symbol(head)) = items.first() {
                if head == "pmap" && items.len() >= 3 {
                    let activity_name = &items[1];
                    let collection = &items[2];
                    if let Expr::Vector(elems) = collection {
                        let run_activities: Vec<Expr> = elems
                            .iter()
                            .map(|item| {
                                Expr::List(vec![
                                    Expr::Symbol("run-activity".into()),
                                    Expr::Keyword("name".into()),
                                    activity_name.clone(),
                                    Expr::Keyword("args".into()),
                                    item.clone(),
                                ])
                            })
                            .collect();
                        return Expr::Vector(run_activities);
                    }
                }
            }
            Expr::List(items)
        }
        Expr::Vector(items) => Expr::Vector(items.iter().map(expand_pmap).collect()),
        Expr::Map(pairs) => Expr::Map(
            pairs
                .iter()
                .map(|(k, v)| (expand_pmap(k), expand_pmap(v)))
                .collect(),
        ),
        atom => atom.clone(),
    }
}

/// Walks `expr`, replacing every opaque form whose `:activity-id` is a key in
/// `known_results` with that result value as a literal `Expr`.
///
/// After this pass the replaced nodes are ordinary literals, so the subsequent
/// partial-evaluation pass folds them into the surrounding computation.
pub fn inject_results(expr: &Expr, known_results: &HashMap<Uuid, serde_json::Value>) -> Expr {
    match expr {
        Expr::List(items) => {
            if is_opaque_form(items) {
                if let Some(id) = read_activity_id(items) {
                    if let Some(value) = known_results.get(&id) {
                        return value_to_expr(value);
                    }
                }
            }
            Expr::List(items.iter().map(|e| inject_results(e, known_results)).collect())
        }
        Expr::Vector(items) => {
            Expr::Vector(items.iter().map(|e| inject_results(e, known_results)).collect())
        }
        Expr::Map(pairs) => Expr::Map(
            pairs
                .iter()
                .map(|(k, v)| {
                    (
                        inject_results(k, known_results),
                        inject_results(v, known_results),
                    )
                })
                .collect(),
        ),
        atom => atom.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A deterministic id generator for tests.
    fn seq_minter() -> impl FnMut() -> Uuid {
        let mut n = 0u128;
        move || {
            n += 1;
            Uuid::from_u128(n)
        }
    }

    fn run_activity(name: &str) -> Expr {
        Expr::List(vec![
            Expr::Symbol("run-activity".into()),
            Expr::Keyword("name".into()),
            Expr::String(name.into()),
        ])
    }

    #[test]
    fn assigns_ids_to_bare_forms() {
        let mut mint = seq_minter();
        let assigned = assign_activity_ids(&run_activity("Foo"), &mut mint);
        let id = read_activity_id(match &assigned {
            Expr::List(items) => items,
            _ => panic!("expected list"),
        });
        assert_eq!(id, Some(Uuid::from_u128(1)));
    }

    #[test]
    fn preserves_existing_ids_across_passes() {
        let mut mint = seq_minter();
        let once = assign_activity_ids(&run_activity("Foo"), &mut mint);
        // A second pass with a fresh minter must not change the id.
        let mut mint2 = seq_minter();
        let twice = assign_activity_ids(&once, &mut mint2);
        assert_eq!(once, twice);
    }

    #[test]
    fn injects_known_results() {
        let mut mint = seq_minter();
        let assigned = assign_activity_ids(&run_activity("Foo"), &mut mint);
        let id = Uuid::from_u128(1);
        let mut known = HashMap::new();
        known.insert(id, serde_json::json!(42));
        let injected = inject_results(&assigned, &known);
        assert_eq!(injected, Expr::Number(42.0));
    }

    #[test]
    fn leaves_unknown_forms_untouched() {
        let mut mint = seq_minter();
        let assigned = assign_activity_ids(&run_activity("Foo"), &mut mint);
        let injected = inject_results(&assigned, &HashMap::new());
        // No result known yet — the form stays put.
        assert_eq!(injected, assigned);
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
