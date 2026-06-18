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
                .map(|(k, v)| (assign_activity_ids(k, mint), assign_activity_ids(v, mint)))
                .collect(),
        ),
        atom => atom.clone(),
    }
}

/// Walks `expr` and expands every `(pmap "activity-name" [...items...] :kw val …)`
/// form whose collection argument is already a literal.
///
/// **When the collection is a vector**: each element becomes a `(run-activity
/// :name "activity-name" :args item :kw val …)` form, preserving any keyword
/// arguments that follow the collection (e.g. `:retry-policy`, `:timeout-seconds`).
/// The resulting `Expr::Vector` of opaque forms is handled by the normal
/// `assign_activity_ids` + `ts_partial_eval` pipeline.
///
/// **When the collection is a fully-reduced non-vector literal** (e.g. an error
/// map injected by a failed upstream activity): the pmap expands to an empty
/// vector. The workflow loop will reduce the empty vector to `[]` on the next
/// pass rather than hanging on an opaque pmap form forever.
///
/// When the collection is still an unresolved opaque form or symbol, the pmap
/// form is left in place — it is in `OPAQUE_FORMS` so `ts_partial_eval`
/// suspends it rather than erroring.
pub fn expand_pmap(expr: &Expr) -> Expr {
    match expr {
        Expr::List(items) => {
            // Recurse first so nested pmap forms also expand.
            let items: Vec<Expr> = items.iter().map(expand_pmap).collect();
            if let Some(Expr::Symbol(head)) = items.first() {
                if head == "pmap" && items.len() >= 3 {
                    let activity_name = &items[1];
                    let collection = &items[2];
                    // Keyword args after the collection, e.g. :retry-policy {...}.
                    let extra_kwargs = &items[3..];

                    // The pmap's own id, if it has been assigned one. It becomes
                    // each child's `:parent-id` so the expanded run-activities
                    // can be grouped back to the originating pmap for progress.
                    let pmap_id: Option<Expr> =
                        extra_kwargs.chunks(2).find_map(|pair| match pair {
                            [Expr::Keyword(k), v] if k == "activity-id" => Some(v.clone()),
                            _ => None,
                        });

                    // Collect pmap-level kwargs to forward, skipping the
                    // pmap's own `:activity-id` (which must not be cloned
                    // onto every expanded form — each gets a fresh id later).
                    let forwarded: Vec<Expr> = extra_kwargs
                        .chunks(2)
                        .filter(|pair| {
                            !matches!(pair.first(), Some(Expr::Keyword(k)) if k == "activity-id")
                        })
                        .flat_map(|pair| pair.iter().cloned())
                        .collect();

                    match collection {
                        Expr::Vector(elems) => {
                            let run_activities: Vec<Expr> = elems
                                .iter()
                                .map(|item| {
                                    let mut form = vec![
                                        Expr::Symbol("run-activity".into()),
                                        Expr::Keyword("name".into()),
                                        activity_name.clone(),
                                        Expr::Keyword("args".into()),
                                        item.clone(),
                                    ];
                                    if let Some(pid) = &pmap_id {
                                        form.push(Expr::Keyword("parent-id".into()));
                                        form.push(pid.clone());
                                    }
                                    form.extend_from_slice(&forwarded);
                                    Expr::List(form)
                                })
                                .collect();
                            return Expr::Vector(run_activities);
                        }
                        // A non-vector fully-reduced literal (e.g. an error map
                        // from a failed upstream activity) — expand to empty so
                        // the next reduction pass completes rather than hanging.
                        Expr::Map(_)
                        | Expr::Nil
                        | Expr::Bool(_)
                        | Expr::Number(_)
                        | Expr::String(_)
                        | Expr::Keyword(_) => {
                            return Expr::Vector(vec![]);
                        }
                        // Collection is still opaque (Symbol or unresolved List) —
                        // leave the whole pmap in place.
                        _ => {}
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
            Expr::List(
                items
                    .iter()
                    .map(|e| inject_results(e, known_results))
                    .collect(),
            )
        }
        Expr::Vector(items) => Expr::Vector(
            items
                .iter()
                .map(|e| inject_results(e, known_results))
                .collect(),
        ),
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

    // ── expand_pmap tests ────────────────────────────────────────────────────

    fn pmap_form(activity: &str, items: Vec<Expr>) -> Expr {
        Expr::List(vec![
            Expr::Symbol("pmap".into()),
            Expr::String(activity.into()),
            Expr::Vector(items),
        ])
    }

    fn chunk(prompt: &str) -> Expr {
        Expr::Map(vec![(
            Expr::Keyword("prompt".into()),
            Expr::String(prompt.into()),
        )])
    }

    #[test]
    fn pmap_with_resolved_vector_expands_to_run_activity_forms() {
        let form = pmap_form("llm-direct", vec![chunk("a"), chunk("b"), chunk("c")]);
        let result = expand_pmap(&form);
        match result {
            Expr::Vector(items) => {
                assert_eq!(items.len(), 3);
                for item in &items {
                    match item {
                        Expr::List(parts) => {
                            assert_eq!(parts[0], Expr::Symbol("run-activity".into()));
                            assert_eq!(parts[1], Expr::Keyword("name".into()));
                            assert_eq!(parts[2], Expr::String("llm-direct".into()));
                            assert_eq!(parts[3], Expr::Keyword("args".into()));
                        }
                        _ => panic!("expected run-activity list"),
                    }
                }
            }
            _ => panic!("expected vector of run-activity forms"),
        }
    }

    #[test]
    fn pmap_stamps_its_id_as_each_childs_parent_id() {
        // A pmap that already carries an :activity-id (as it would after
        // assign_activity_ids runs pre-reduction) must forward that id to every
        // expanded run-activity as :parent-id, so the children group back to it.
        let pmap_id = "11111111-1111-1111-1111-111111111111";
        let form = Expr::List(vec![
            Expr::Symbol("pmap".into()),
            Expr::String("llm-direct".into()),
            Expr::Vector(vec![chunk("a"), chunk("b")]),
            Expr::Keyword("activity-id".into()),
            Expr::String(pmap_id.into()),
        ]);
        let result = expand_pmap(&form);
        let items = match result {
            Expr::Vector(items) => items,
            _ => panic!("expected vector"),
        };
        assert_eq!(items.len(), 2);
        for item in &items {
            let parts = match item {
                Expr::List(p) => p,
                _ => panic!("expected run-activity list"),
            };
            // The pmap's own activity-id must NOT be cloned onto the child as an
            // activity-id (each child gets a fresh one later), but it MUST appear
            // as the child's parent-id.
            let mut saw_parent = false;
            let mut i = 0;
            while i + 1 < parts.len() {
                if parts[i] == Expr::Keyword("parent-id".into()) {
                    assert_eq!(parts[i + 1], Expr::String(pmap_id.into()));
                    saw_parent = true;
                }
                assert_ne!(
                    parts[i],
                    Expr::Keyword("activity-id".into()),
                    "child must not inherit the pmap's activity-id"
                );
                i += 1;
            }
            assert!(saw_parent, "child is missing :parent-id");
        }
    }

    #[test]
    fn pmap_with_unresolved_collection_is_left_in_place() {
        // The collection is an opaque run-activity form, not yet a literal vector.
        let form = Expr::List(vec![
            Expr::Symbol("pmap".into()),
            Expr::String("llm-direct".into()),
            Expr::List(vec![
                Expr::Symbol("run-activity".into()),
                Expr::Keyword("name".into()),
                Expr::String("build-params".into()),
            ]),
        ]);
        let result = expand_pmap(&form);
        // Must come back unchanged — the pmap is still opaque.
        assert_eq!(result, form);
    }

    #[test]
    fn pmap_empty_vector_produces_empty_vector() {
        let form = pmap_form("llm-direct", vec![]);
        let result = expand_pmap(&form);
        assert_eq!(result, Expr::Vector(vec![]));
    }

    #[test]
    fn inject_results_then_expand_pmap_leaves_symbol_in_opaque_form_args() {
        // This is the *old* (wrong) ordering: inject before expand.
        // A pmap whose collection is still a run-activity form gets an
        // activity-id stamped on the run-activity, but expand_pmap still
        // correctly leaves the whole pmap in place because its collection
        // is not a literal vector. We confirm no panic and the form survives.
        let inner = Expr::List(vec![
            Expr::Symbol("run-activity".into()),
            Expr::Keyword("name".into()),
            Expr::String("build-params".into()),
        ]);
        let form = Expr::List(vec![
            Expr::Symbol("pmap".into()),
            Expr::String("llm-direct".into()),
            inner.clone(),
        ]);
        // Old order: inject (no-op here) then expand.
        let injected = inject_results(&form, &HashMap::new());
        let expanded = expand_pmap(&injected);
        // pmap collection is still a run-activity, so pmap survives.
        assert!(
            matches!(&expanded, Expr::List(items) if matches!(items.first(), Some(Expr::Symbol(s)) if s == "pmap"))
        );
    }

    #[test]
    fn expand_pmap_before_inject_resolves_correctly() {
        // Correct ordering: expand first. When the run-activity inside pmap
        // has a known result injected, the pmap expands in the same pass.
        //
        // Set up: pmap over a run-activity whose result is already known.
        // After expand_pmap the run-activity becomes the collection arg only
        // if it was already a vector — here it is not, so the pmap stays.
        // This test verifies the *correct* path: once the collection IS a
        // vector, expand runs first and injects into the individual
        // run-activity forms, not into a dangling symbol.
        let chunks = vec![chunk("x"), chunk("y")];
        let form = pmap_form("llm-direct", chunks.clone());

        // expand_pmap first — the collection is already a vector, so it expands.
        let expanded = expand_pmap(&form);
        // Now inject into the expanded forms (no known results, so no-op here).
        let injected = inject_results(&expanded, &HashMap::new());

        // The result must be a vector of run-activity forms, not a pmap.
        assert!(
            matches!(&injected, Expr::Vector(items) if items.len() == 2),
            "expanded pmap should be a vector after correct-order passes"
        );
    }

    // ── assign_activity_ids tests ─────────────────────────────────────────────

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
