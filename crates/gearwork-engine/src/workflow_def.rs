//! Workflow definitions: parsing `defworkflow`, binding arguments.
//!
//! A workflow is declared with `(defworkflow name [param ...] body ...)`. The
//! form parses as an ordinary s-expression; Gearwork extracts the name, the
//! parameter list, and the body. At start time the caller supplies an argument
//! map, each parameter is bound as a global, and the body runs as the workflow.
//!
//! Keeping the binding here (rather than as a Trongoscript special form) means
//! the durable-execution concern — what a workflow *is* and how its inputs enter
//! scope — stays in Gearwork, while Trongoscript stays a general evaluator.

use serde::{Deserialize, Serialize};
use trongoscript_parser::Expr;

use crate::error::EngineError;

/// A parsed workflow definition: a name, its parameters, and its body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowDef {
    /// The workflow's name, used to start runs of it.
    pub name: String,
    /// The parameter names, bound from the argument map at start time.
    pub params: Vec<String>,
    /// The body source, re-serialized so it can be persisted and re-parsed.
    pub source: String,
    /// The end-to-end deadline from `:deadline-seconds`, when declared. A run
    /// still in flight this long after it starts is failed with a
    /// `deadline-exceeded` error.
    #[serde(default)]
    pub deadline_seconds: Option<f64>,
}

/// Extracts every `(defworkflow ...)` definition from parsed source.
///
/// Source may contain multiple definitions plus top-level helper `defn`s; only
/// the `defworkflow` forms are returned. A malformed `defworkflow` (missing
/// name, non-vector params, a non-symbol parameter) is an error.
pub fn extract_definitions(source: &str) -> Result<Vec<WorkflowDef>, EngineError> {
    let module = trongoscript_parser::parse_module(source)
        .map_err(|e| EngineError::Parse(e.to_string()))?;

    let mut defs = Vec::new();
    for form in &module.forms {
        if let Expr::List(items) = form {
            if matches!(items.first(), Some(Expr::Symbol(s)) if s == "defworkflow") {
                defs.push(parse_one(items)?);
            }
        }
    }
    Ok(defs)
}

/// Parses a single `(defworkflow name [params] :option value ... body...)`
/// list into a [`WorkflowDef`].
///
/// Keyword options may appear between the parameter vector and the body. The
/// only recognized option is `:deadline-seconds`; an unrecognized keyword is
/// an error, so a typo fails registration instead of silently becoming part
/// of the body.
fn parse_one(items: &[Expr]) -> Result<WorkflowDef, EngineError> {
    // items[0] is the `defworkflow` symbol.
    let name = match items.get(1) {
        Some(Expr::Symbol(s)) => s.clone(),
        _ => {
            return Err(EngineError::Parse(
                "defworkflow needs a name symbol".into(),
            ))
        }
    };
    let params = match items.get(2) {
        Some(Expr::Vector(ps)) => {
            let mut names = Vec::with_capacity(ps.len());
            for p in ps {
                match p {
                    Expr::Symbol(s) => names.push(s.clone()),
                    other => {
                        return Err(EngineError::Parse(format!(
                            "defworkflow parameter must be a symbol, got {other}"
                        )))
                    }
                }
            }
            names
        }
        _ => {
            return Err(EngineError::Parse(
                "defworkflow needs a parameter vector".into(),
            ))
        }
    };

    // Keyword options before the body.
    let mut deadline_seconds = None;
    let mut body_start = 3;
    while let Some(Expr::Keyword(k)) = items.get(body_start) {
        let value = items.get(body_start + 1).ok_or_else(|| {
            EngineError::Parse(format!("defworkflow option :{k} has no value"))
        })?;
        match k.as_str() {
            "deadline-seconds" => match value {
                Expr::Number(n) if *n > 0.0 => deadline_seconds = Some(*n),
                other => {
                    return Err(EngineError::Parse(format!(
                        ":deadline-seconds must be a positive number, got {other}"
                    )))
                }
            },
            other => {
                return Err(EngineError::Parse(format!(
                    "unknown defworkflow option :{other}"
                )))
            }
        }
        body_start += 2;
    }

    if items.len() <= body_start {
        return Err(EngineError::Parse(
            "defworkflow needs a body".into(),
        ));
    }

    // Wrap the body forms in a `(do ...)` so the whole body reduces as one
    // expression, then re-serialize it as the runnable source.
    let mut body = vec![Expr::Symbol("do".into())];
    body.extend(items[body_start..].iter().cloned());
    let source = Expr::List(body).to_string();

    Ok(WorkflowDef {
        name,
        params,
        source,
        deadline_seconds,
    })
}

/// Produces the runnable source for a workflow run: the body wrapped in a `let`
/// that binds each parameter to its argument value.
///
/// Missing arguments bind to `nil`; extra arguments are ignored. The argument
/// values are spliced in as Trongoscript literals via [`trongoscript::value_to_expr`].
pub fn bind_args(def: &WorkflowDef, args: &serde_json::Value) -> Result<String, EngineError> {
    let body = trongoscript_parser::parse_expr(&def.source)
        .map_err(|e| EngineError::Parse(e.to_string()))?;

    if def.params.is_empty() {
        return Ok(def.source.clone());
    }

    let empty = serde_json::Map::new();
    let obj = args.as_object().unwrap_or(&empty);

    let mut bindings = Vec::with_capacity(def.params.len() * 2);
    for param in &def.params {
        bindings.push(Expr::Symbol(param.clone()));
        let value = obj.get(param).cloned().unwrap_or(serde_json::Value::Null);
        bindings.push(trongoscript::value_to_expr(&value));
    }

    let let_form = Expr::List(vec![
        Expr::Symbol("let".into()),
        Expr::Vector(bindings),
        body,
    ]);
    Ok(let_form.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_a_named_definition() {
        let src = r#"(defworkflow greet [name] (run-activity :name "hello" :args {:to name}))"#;
        let defs = extract_definitions(src).expect("extract");
        assert_eq!(defs.len(), 1);
        assert_eq!(defs[0].name, "greet");
        assert_eq!(defs[0].params, vec!["name".to_string()]);
    }

    #[test]
    fn parses_a_deadline_option() {
        let src = r#"(defworkflow slow [x] :deadline-seconds 90 (run-activity :name "a" :args {:x x}))"#;
        let defs = extract_definitions(src).expect("extract");
        assert_eq!(defs[0].deadline_seconds, Some(90.0));
        // The option is not part of the body.
        assert!(!defs[0].source.contains("deadline-seconds"));
    }

    #[test]
    fn rejects_unknown_options_and_bad_deadlines() {
        let unknown = r#"(defworkflow w [] :dedline-seconds 90 1)"#;
        assert!(extract_definitions(unknown).is_err(), "typo must not parse");
        let negative = r#"(defworkflow w [] :deadline-seconds -5 1)"#;
        assert!(extract_definitions(negative).is_err());
        let missing_body = r#"(defworkflow w [] :deadline-seconds 90)"#;
        assert!(extract_definitions(missing_body).is_err());
    }

    #[test]
    fn extracts_multiple_definitions() {
        let src = r#"
            (defworkflow a [] 1)
            (defworkflow b [x] x)
        "#;
        let defs = extract_definitions(src).expect("extract");
        assert_eq!(defs.len(), 2);
        assert_eq!(defs[1].params, vec!["x".to_string()]);
    }

    #[test]
    fn binds_arguments_into_a_let() {
        let def = WorkflowDef {
            name: "sum".into(),
            params: vec!["a".into(), "b".into()],
            source: "(do (+ a b))".into(),
            deadline_seconds: None,
        };
        let bound = bind_args(&def, &serde_json::json!({"a": 2, "b": 3})).expect("bind");
        // The bound source must parse and contain the literal values.
        let parsed = trongoscript_parser::parse_expr(&bound).expect("parse bound");
        assert!(matches!(parsed, Expr::List(_)));
        assert!(bound.contains('2') && bound.contains('3'));
    }

    #[test]
    fn missing_arg_binds_nil() {
        let def = WorkflowDef {
            name: "w".into(),
            params: vec!["x".into()],
            source: "(do x)".into(),
            deadline_seconds: None,
        };
        let bound = bind_args(&def, &serde_json::json!({})).expect("bind");
        assert!(bound.contains("nil"));
    }

    #[test]
    fn no_params_returns_body_unchanged() {
        let def = WorkflowDef {
            name: "w".into(),
            params: vec![],
            source: "(do 42)".into(),
            deadline_seconds: None,
        };
        let bound = bind_args(&def, &serde_json::json!({})).expect("bind");
        assert_eq!(bound, "(do 42)");
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
