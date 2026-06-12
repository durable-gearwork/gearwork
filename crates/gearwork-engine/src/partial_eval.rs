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
/// 4. If it reduced fully, return the value. Otherwise walk the suspended
///    residual, collect each surviving opaque form as an [`ActivityTask`], and
///    keep the forms in the residual for the next cycle.
/// 5. Snapshot the context.
pub fn partial_eval(
    expr: &Expr,
    ctx: &mut Context,
    execution_id: ExecutionId,
    known_results: &HashMap<Uuid, serde_json::Value>,
    mint: &mut dyn FnMut() -> Uuid,
) -> Result<PartialEvalResult, EngineError> {
    // 1 + 2 + 2b: prepare the AST.
    let injected = inject_results(expr, known_results);
    let expanded = expand_pmap(&injected);
    let prepared = assign_activity_ids(&expanded, mint);

    // 3: reduce.
    let opaque = opaque_set();
    let partial = ts_partial_eval(&prepared, ctx, &opaque)
        .map_err(|e| EngineError::Eval(e.to_string()))?;

    let context = extract_context(ctx);

    match partial {
        Partial::Done(value) => Ok(PartialEvalResult {
            residual: value_to_expr(&value),
            completed: true,
            result: Some(value),
            dispatched: Vec::new(),
            context,
        }),
        Partial::Suspended(residual) => {
            // 4: collect the surviving opaque forms as tasks.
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
/// unresolved opaque form (meaning this form is not yet ready to dispatch).
pub fn args_contain_opaque(items: &[Expr]) -> bool {
    items[1..].iter().any(contains_opaque)
}

/// Returns true if `expr` contains an opaque form anywhere in its tree.
fn contains_opaque(expr: &Expr) -> bool {
    match expr {
        Expr::List(items) => {
            let head_opaque = matches!(
                items.first(),
                Some(Expr::Symbol(s)) if OPAQUE_FORMS.contains(&s.as_str())
            );
            head_opaque || items.iter().any(contains_opaque)
        }
        Expr::Vector(items) => items.iter().any(contains_opaque),
        Expr::Map(pairs) => pairs
            .iter()
            .any(|(k, v)| contains_opaque(k) || contains_opaque(v)),
        _ => false,
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
