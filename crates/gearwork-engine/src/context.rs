//! Persisting and restoring Trongoscript evaluator state.
//!
//! A suspended workflow is more than its residual AST: it also carries the
//! evaluator's globals, its closure registry, the set of enabled modules, and
//! the RNG state. All of that must round-trip perfectly, because a workflow that
//! replays with a different context produces a different result — exactly the
//! bug durable execution exists to prevent.
//!
//! What is *not* persisted: the sandbox and host builtins. Those are host
//! configuration, re-provided via [`EvalConfig`] on restore, not workflow state.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use trongoscript::eval::{Closure, Context, EvalConfig};
use trongoscript::Value;

/// The serializable snapshot of a Trongoscript [`Context`].
///
/// Closures serialize directly — Trongoscript derives serde on [`Closure`], so
/// Gearwork needs no parallel struct. `globals` and `closures` are the live
/// bindings and first-class-function registry; `enabled_modules` and
/// `rng_state` complete the deterministic-replay contract.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PersistedContext {
    /// Top-level (`scopes[0]`) variable bindings.
    pub globals: HashMap<String, Value>,
    /// The first-class function registry (`Context::fns`).
    pub closures: Vec<Closure>,
    /// Modules unlocked via `(use ...)`.
    pub enabled_modules: Vec<String>,
    /// SplitMix64 RNG state, so `rng`-module calls replay identically.
    pub rng_state: u64,
}

/// Reads the persistable state out of a live [`Context`].
///
/// Called when a workflow suspends. The returned snapshot is serialized into the
/// execution's state record alongside the residual AST.
pub fn extract_context(ctx: &Context) -> PersistedContext {
    PersistedContext {
        globals: ctx.globals().clone(),
        closures: ctx.fns.clone(),
        enabled_modules: ctx.enabled_modules.iter().cloned().collect(),
        rng_state: ctx.rng_state,
    }
}

/// Rebuilds a live [`Context`] from a snapshot plus host configuration.
///
/// Called when a workflow resumes. `config` re-supplies the sandbox and host
/// builtins, which are not part of the snapshot.
pub fn restore_context(p: PersistedContext, config: EvalConfig) -> Context {
    let enabled: HashSet<String> = p.enabled_modules.into_iter().collect();
    Context::from_persisted(p.globals, p.closures, enabled, p.rng_state, config)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_closure(param: &str) -> Closure {
        Closure {
            params: vec![param.to_string()],
            rest_param: None,
            body: vec![trongoscript_parser::Expr::Symbol(param.to_string())],
            captured_lexical: vec![{
                let mut m = HashMap::new();
                m.insert("captured".to_string(), serde_json::json!(7));
                m
            }],
        }
    }

    #[test]
    fn persisted_context_round_trips_through_json() {
        let mut globals = HashMap::new();
        globals.insert("count".to_string(), serde_json::json!(3));
        globals.insert("name".to_string(), serde_json::json!("ada"));
        let p = PersistedContext {
            globals,
            closures: vec![sample_closure("x"), sample_closure("y")],
            enabled_modules: vec!["math".to_string(), "string".to_string()],
            rng_state: 0xDEAD_BEEF,
        };
        let bytes = serde_json::to_vec(&p).expect("serialize");
        let back: PersistedContext = serde_json::from_slice(&bytes).expect("deserialize");
        // Closure has no PartialEq; compare via canonical JSON instead.
        assert_eq!(
            serde_json::to_value(&p).expect("to_value"),
            serde_json::to_value(&back).expect("to_value")
        );
    }

    #[test]
    fn extract_then_restore_preserves_state() {
        // Build a context, set globals and rng, install a closure and a module.
        let mut ctx = Context::new(EvalConfig::new());
        ctx.globals_mut()
            .insert("total".to_string(), serde_json::json!(99));
        ctx.rng_state = 12345;
        ctx.fns.push(sample_closure("z"));
        ctx.enabled_modules.insert("math".to_string());

        let snapshot = extract_context(&ctx);
        let restored = restore_context(snapshot.clone(), EvalConfig::new());

        assert_eq!(
            restored.globals().get("total"),
            Some(&serde_json::json!(99))
        );
        assert_eq!(restored.rng_state, 12345);
        assert_eq!(restored.fns.len(), 1);
        assert!(restored.enabled_modules.contains("math"));
        // And the snapshot of the restored context equals the original snapshot.
        assert_eq!(
            serde_json::to_value(extract_context(&restored)).expect("to_value"),
            serde_json::to_value(&snapshot).expect("to_value")
        );
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
