//! The Gearwork partial-evaluation wrapper.
//!
//! Trongoscript provides the generic reduction pass ([`trongoscript::partial_eval`]).
//! This module wraps it with the Gearwork-specific concerns: injecting known
//! results, assigning activity ids, turning the suspended residual into a set of
//! dispatchable [`ActivityTask`]s, and snapshotting the context.
//!
//! The division of labour matters. The *binding-time analysis* — what is pure,
//! what suspends — lives in Trongoscript. The *activity semantics* — what a
//! suspended form means and what to do with it — lives here.

use std::collections::{HashMap, HashSet};

use trongoscript::eval::Context;
use trongoscript::{partial_eval as ts_partial_eval, value_to_expr, Partial};
use trongoscript_parser::Expr;
use uuid::Uuid;

use gearwork_storage::ExecutionId;

use crate::activity::{parse_activity_form, ActivityTask};
use crate::context::{extract_context, PersistedContext};
use crate::error::EngineError;
use crate::inject::{assign_activity_ids, expand_pmap, inject_results, OPAQUE_FORMS};

/// The outcome of one partial-evaluation pass.
pub struct PartialEvalResult {
    /// The residual AST to persist for the next cycle. For a completed workflow
    /// this is the final value as a literal `Expr`.
    pub residual: Expr,
    /// `true` when the workflow reduced fully to a value (no suspensions left).
    pub completed: bool,
    /// The value the workflow reduced to, when `completed` is true.
    pub result: Option<serde_json::Value>,
    /// Activity tasks newly ready to dispatch this cycle.
    pub dispatched: Vec<ActivityTask>,
    /// A snapshot of the evaluator context after the pass.
    pub context: PersistedContext,
}

/// Builds the opaque-form set Gearwork registers with the reducer.
fn opaque_set() -> HashSet<String> {
    OPAQUE_FORMS.iter().map(|s| s.to_string()).collect()
}

/// Runs one partial-evaluation pass over `expr`.
///
/// Steps, in order:
/// 1. Inject any `known_results` into matching opaque forms (makes them static).
/// 2. Assign fresh ids to any still-bare opaque forms.
/// 3. Hand the prepared AST to Trongoscript's generic reducer.
/// 4. On suspension: expand any `pmap` forms whose collection is now a resolved
///    literal vector (the reducer just substituted the `let` bindings that held
///    the collection result). Stamp ids on the new `run-activity` forms.
/// 5. Collect each surviving opaque form as an [`ActivityTask`].
/// 6. Snapshot the context.
///
/// `pmap` expansion happens *after* reduction (step 4) rather than before,
/// because the collection expression is typically a `let`-bound symbol that
/// the reducer must substitute before the vector is visible in the AST.
pub fn partial_eval(
    expr: &Expr,
    ctx: &mut Context,
    execution_id: ExecutionId,
    known_results: &HashMap<Uuid, serde_json::Value>,
    mint: &mut dyn FnMut() -> Uuid,
) -> Result<PartialEvalResult, EngineError> {
    // Prepare: inject known results then stamp fresh ids on bare opaque forms.
    let injected = inject_results(expr, known_results);
    let prepared = assign_activity_ids(&injected, mint);

    // Reduce. The reducer suspends at opaque forms (including `pmap`).
    let opaque = opaque_set();
    let partial =
        ts_partial_eval(&prepared, ctx, &opaque).map_err(|e| EngineError::Eval(e.to_string()))?;

    let context = extract_context(ctx);

    match partial {
        Partial::Done(value) => Ok(PartialEvalResult {
            residual: value_to_expr(&value),
            completed: true,
            result: Some(value),
            dispatched: Vec::new(),
            context,
        }),
        Partial::Suspended(raw_residual) => {
            // Post-reduce: expand any `pmap` forms whose collection is now a
            // resolved literal vector (the reducer just substituted the let
            // bindings that reference it). Stamp ids on the newly created
            // run-activity forms so they can be tracked across replays.
            let expanded = expand_pmap(&raw_residual);
            let residual = assign_activity_ids(&expanded, mint);

            // If pmap expansion produced a residual with no remaining opaque
            // forms (e.g. an empty-collection pmap or an error-literal
            // collection that expanded to []), run one more reduction pass so
            // the workflow completes rather than suspending indefinitely on a
            // zero-task cycle.
            //
            // The gate checks for dispatchable opaque *forms* only, not bare
            // symbols: a residual like `(let [items []] [])` carries the binding
            // name `items` as a symbol but has nothing to dispatch, and the
            // reducer resolves the binding on the second pass. If that pass still
            // suspends (a genuine unresolved reference), we fall through below.
            if !contains_opaque_form(&residual) {
                let second = ts_partial_eval(&residual, ctx, &opaque)
                    .map_err(|e| EngineError::Eval(e.to_string()))?;
                let context2 = extract_context(ctx);
                match second {
                    Partial::Done(value) => {
                        return Ok(PartialEvalResult {
                            residual: value_to_expr(&value),
                            completed: true,
                            result: Some(value),
                            dispatched: Vec::new(),
                            context: context2,
                        });
                    }
                    Partial::Suspended(s) => {
                        // Second pass still suspended — this shouldn't happen
                        // for a residual with no opaque forms, but fall through
                        // to collect what tasks remain (likely none).
                        tracing::debug!("post-expand second pass still suspended: {:?}", s);
                    }
                }
            }

            let mut dispatched = Vec::new();
            collect_tasks(&residual, execution_id, &mut dispatched)?;
            Ok(PartialEvalResult {
                residual,
                completed: false,
                result: None,
                dispatched,
                context,
            })
        }
    }
}

/// Walks a residual AST collecting every opaque form into `out` as an
/// [`ActivityTask`]. Forms are left in place in the AST.
///
/// Only forms whose arguments are fully reduced (no nested unresolved opaque
/// forms in their args) are collected — a form waiting on a *nested* activity is
/// not yet dispatchable. In practice the reducer folds independent siblings, so
/// the ready forms surface naturally.
fn collect_tasks(
    expr: &Expr,
    execution_id: ExecutionId,
    out: &mut Vec<ActivityTask>,
) -> Result<(), EngineError> {
    match expr {
        Expr::List(items) => {
            if is_opaque_head(items) {
                if args_contain_opaque(items) {
                    // Not yet dispatchable: a nested activity in its args must
                    // resolve first. Descend into the args (without parsing this
                    // form, whose args are not yet reduced) to surface the inner
                    // activity, which may itself be ready.
                    for item in &items[1..] {
                        collect_tasks(item, execution_id, out)?;
                    }
                } else if let Some(task) = parse_activity_form(items, execution_id)? {
                    out.push(task);
                }
                return Ok(());
            }
            for item in items {
                collect_tasks(item, execution_id, out)?;
            }
            Ok(())
        }
        Expr::Vector(items) => {
            for item in items {
                collect_tasks(item, execution_id, out)?;
            }
            Ok(())
        }
        Expr::Map(pairs) => {
            for (k, v) in pairs {
                collect_tasks(k, execution_id, out)?;
                collect_tasks(v, execution_id, out)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Returns true if `items` is a list whose head symbol is an opaque form.
pub fn is_opaque_head(items: &[Expr]) -> bool {
    matches!(items.first(), Some(Expr::Symbol(s)) if OPAQUE_FORMS.contains(&s.as_str()))
}

/// Returns true if any element of an opaque form's argument list is itself an
/// unresolved opaque form or unresolved symbol (meaning this form is not yet
/// ready to dispatch).
pub fn args_contain_opaque(items: &[Expr]) -> bool {
    items[1..].iter().any(contains_opaque)
}

/// Returns true if `expr` contains an opaque form or an unresolved symbol
/// anywhere in its tree.
///
/// Symbols in an activity's argument tree are `let`-bound names that the
/// reducer has not yet substituted — the form is not dispatchable until they
/// are replaced with literal values.
fn contains_opaque(expr: &Expr) -> bool {
    match expr {
        // A bare symbol is an unresolved let binding — not a literal value.
        Expr::Symbol(_) => true,
        Expr::List(items) => {
            // Check if this is an opaque suspension form.
            let head_opaque = matches!(
                items.first(),
                Some(Expr::Symbol(s)) if OPAQUE_FORMS.contains(&s.as_str())
            );
            if head_opaque {
                return true;
            }
            // For other lists (function calls whose arguments are partially
            // reduced), skip the head symbol — it's a function name, not a
            // variable — and check only the argument positions.
            let args_start = if matches!(items.first(), Some(Expr::Symbol(_))) {
                1
            } else {
                0
            };
            items[args_start..].iter().any(contains_opaque)
        }
        Expr::Vector(items) => items.iter().any(contains_opaque),
        Expr::Map(pairs) => pairs
            .iter()
            .any(|(k, v)| contains_opaque(k) || contains_opaque(v)),
        _ => false,
    }
}

/// Returns true if `expr` contains an opaque suspension form (an activity,
/// `pmap`, etc.) anywhere in its tree.
///
/// Unlike [`contains_opaque`], a bare symbol does *not* count: this answers the
/// narrower question "is there still something to dispatch?" rather than "is
/// this fully reduced?". Used to decide whether a post-expansion residual can be
/// driven to completion with one more reduction pass.
fn contains_opaque_form(expr: &Expr) -> bool {
    match expr {
        Expr::List(items) => {
            if matches!(
                items.first(),
                Some(Expr::Symbol(s)) if OPAQUE_FORMS.contains(&s.as_str())
            ) {
                return true;
            }
            items.iter().any(contains_opaque_form)
        }
        Expr::Vector(items) => items.iter().any(contains_opaque_form),
        Expr::Map(pairs) => pairs
            .iter()
            .any(|(k, v)| contains_opaque_form(k) || contains_opaque_form(v)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use trongoscript::eval::{Context, EvalConfig};
    use trongoscript_parser::parse_expr;
    use uuid::Uuid;

    use gearwork_storage::ExecutionId;

    use super::partial_eval;

    fn ctx() -> Context {
        Context::new(EvalConfig::new())
    }

    fn seq_minter() -> impl FnMut() -> Uuid {
        let mut n = 0u128;
        move || {
            n += 1;
            Uuid::from_u128(n)
        }
    }

    fn exec_id() -> ExecutionId {
        ExecutionId(Uuid::from_u128(0xdead))
    }

    fn expr(src: &str) -> trongoscript_parser::Expr {
        parse_expr(src).expect("parse")
    }

    /// Regression: when `pmap`'s collection is still an unresolved activity the
    /// engine must suspend (not error) on the first cycle, then on the second
    /// cycle — after the collection result is injected — it must expand the pmap
    /// and dispatch one `run-activity` form per element without producing an
    /// "unresolved symbol" error.
    ///
    /// The bug was that `inject_results` ran before `expand_pmap`. On the second
    /// cycle the injected result landed in the `pmap` form's args, but the pmap
    /// was still opaque, so `collect_tasks` tried to parse it as an activity form
    /// and choked on the still-symbolic binding name `partials`.
    #[test]
    fn pmap_over_activity_result_dispatches_on_second_cycle() {
        // Workflow: (let [chunks (run-activity :name "build") ]
        //             (pmap "work" chunks))
        // Cycle 1: "build" is unknown, so it suspends with one task.
        // Cycle 2: inject the result of "build" as a vector of two items,
        //          then pmap must expand to two run-activity forms without error.
        let src = r#"(let [chunks (run-activity :name "build" :args {})]
                       (pmap "work" chunks))"#;
        let e = expr(src);
        let mut ctx = ctx();
        let eid = exec_id();

        // Cycle 1 — build is not yet complete.
        let r1 = partial_eval(&e, &mut ctx, eid, &HashMap::new(), &mut seq_minter())
            .expect("cycle 1 must not error");
        assert!(!r1.completed, "should be suspended after cycle 1");
        assert_eq!(r1.dispatched.len(), 1, "one task dispatched: build");
        let build_id = r1.dispatched[0].activity_id;

        // Cycle 2 — inject the build result: two chunks as a JSON array.
        let mut known = HashMap::new();
        known.insert(
            build_id,
            serde_json::json!([{"prompt": "a"}, {"prompt": "b"}]),
        );
        let r2 = partial_eval(&r1.residual, &mut ctx, eid, &known, &mut seq_minter())
            .expect("cycle 2 must not produce unresolved-symbol error");

        // The pmap should have expanded: two work activities dispatched.
        assert!(
            !r2.completed,
            "two work activities still pending — not yet complete"
        );
        assert_eq!(
            r2.dispatched.len(),
            2,
            "pmap over 2 chunks must produce 2 dispatched tasks"
        );
        let names: Vec<&str> = r2.dispatched.iter().map(|t| t.name.as_str()).collect();
        assert!(
            names.iter().all(|n| *n == "work"),
            "both tasks must be 'work'"
        );
    }

    /// Regression: pmap results (a vector) passed as a value inside :args to a
    /// downstream run-activity must serialize without error.
    ///
    /// Three-cycle path: cycle 1 dispatches "build", cycle 2 expands pmap and
    /// dispatches N "work" activities, cycle 3 the "work" results are collected
    /// into `partials` and passed to "merge" via :args {:partials partials}.
    #[test]
    fn pmap_result_vector_passable_as_downstream_activity_args() {
        // Workflow mirrors llm-map-reduce:
        //   (let [chunks   (run-activity :name "build" :args {})
        //         partials (pmap "work" chunks)
        //         merged   (run-activity :name "merge" :args {:partials partials})]
        //     merged)
        let src = r#"(let [chunks   (run-activity :name "build" :args {})
                          partials (pmap "work" chunks)
                          merged   (run-activity :name "merge"
                                                 :args {:partials partials})]
                      merged)"#;
        let e = expr(src);
        let mut ctx = ctx();
        let eid = exec_id();

        // Cycle 1: "build" dispatched.
        let r1 =
            partial_eval(&e, &mut ctx, eid, &HashMap::new(), &mut seq_minter()).expect("cycle 1");
        assert!(!r1.completed);
        assert_eq!(r1.dispatched.len(), 1);
        let build_id = r1.dispatched[0].activity_id;

        // Cycle 2: inject build result — a two-element vector.
        let mut known = HashMap::new();
        known.insert(build_id, serde_json::json!([{"v": 1}, {"v": 2}]));
        let r2 =
            partial_eval(&r1.residual, &mut ctx, eid, &known, &mut seq_minter()).expect("cycle 2");
        assert!(!r2.completed);
        assert_eq!(r2.dispatched.len(), 2, "pmap expanded to 2 work tasks");
        let work_ids: Vec<_> = r2.dispatched.iter().map(|t| t.activity_id).collect();

        // Cycle 3: inject work results; the pmap vector lands in :args for "merge".
        let mut known3 = HashMap::new();
        known3.insert(work_ids[0], serde_json::json!({"result": "a"}));
        known3.insert(work_ids[1], serde_json::json!({"result": "b"}));
        let r3 = partial_eval(&r2.residual, &mut ctx, eid, &known3, &mut seq_minter())
            .expect("cycle 3 must not error: pmap vector must be serializable as :args");
        assert!(!r3.completed);
        assert_eq!(r3.dispatched.len(), 1, "merge task dispatched");
        assert_eq!(r3.dispatched[0].name, "merge");
        // The merge task must carry the two work results as partials.
        let partials = &r3.dispatched[0].args["args"]["partials"];
        assert!(partials.is_array(), "partials must be a JSON array");
        assert_eq!(partials.as_array().unwrap().len(), 2);
    }

    /// Regression: scalar extracted from pmap result via (nth ...) must be
    /// passable as an :args value.
    #[test]
    fn pmap_nth_result_passable_as_downstream_activity_args() {
        let src = r#"(let [chunks        (run-activity :name "build" :args {})
                          partials      (pmap "work" chunks)
                          first-partial (nth partials 0)
                          merged        (run-activity :name "merge"
                                                      :args {:schema_ref first-partial})]
                      merged)"#;
        let e = expr(src);
        let mut ctx = ctx();
        let eid = exec_id();

        let r1 =
            partial_eval(&e, &mut ctx, eid, &HashMap::new(), &mut seq_minter()).expect("cycle 1");
        let build_id = r1.dispatched[0].activity_id;

        let mut known = HashMap::new();
        known.insert(build_id, serde_json::json!([{"v": 10}]));
        let r2 =
            partial_eval(&r1.residual, &mut ctx, eid, &known, &mut seq_minter()).expect("cycle 2");
        assert_eq!(r2.dispatched.len(), 1);
        let work_id = r2.dispatched[0].activity_id;

        let mut known3 = HashMap::new();
        known3.insert(work_id, serde_json::json!({"schema": "s1"}));
        let r3 = partial_eval(&r2.residual, &mut ctx, eid, &known3, &mut seq_minter())
            .expect("cycle 3 must not error: nth-of-pmap-result must be serializable as :args");
        assert_eq!(r3.dispatched.len(), 1);
        assert_eq!(r3.dispatched[0].name, "merge");
        assert_eq!(
            r3.dispatched[0].args["args"]["schema_ref"],
            serde_json::json!({"schema": "s1"})
        );
    }

    /// Regression: a let-bound variable passed through run-workflow :args must
    /// resolve to its literal value, not remain as a symbol.
    #[test]
    fn let_bound_param_resolves_in_run_workflow_args() {
        let src = r#"(let [x "hello"]
                       (run-workflow :name "child"
                                     :args {:x x :y "world"}))"#;
        let e = expr(src);
        let mut ctx = ctx();
        let eid = exec_id();

        let r = partial_eval(&e, &mut ctx, eid, &HashMap::new(), &mut seq_minter())
            .expect("must not error");
        assert!(!r.completed);
        assert_eq!(r.dispatched.len(), 1);
        let task = &r.dispatched[0];
        assert_eq!(task.name, "child");
        // run-workflow task.args is always {"args": {...}, "deadline_seconds": ...}
        // so that advance.rs can extract the workflow args with .get("args").
        let wf_args = &task.args["args"];
        assert_eq!(
            wf_args["x"],
            serde_json::json!("hello"),
            "let-bound value must resolve"
        );
        assert_eq!(wf_args["y"], serde_json::json!("world"));
    }

    /// Confirm that a pmap whose collection is already a literal vector at parse
    /// time (no prior activity) expands and dispatches in a single cycle.
    #[test]
    fn pmap_with_literal_vector_dispatches_in_one_cycle() {
        let src = r#"(pmap "work" [{:prompt "x"} {:prompt "y"} {:prompt "z"}])"#;
        let e = expr(src);
        let mut ctx = ctx();
        let eid = exec_id();

        let r = partial_eval(&e, &mut ctx, eid, &HashMap::new(), &mut seq_minter())
            .expect("must not error");
        assert!(!r.completed);
        assert_eq!(r.dispatched.len(), 3, "three tasks from literal pmap");
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
