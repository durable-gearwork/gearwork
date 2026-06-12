//! Cron schedule definitions and next-fire computation.
//!
//! A `CronDef` describes a recurring workflow run: a schedule expression
//! (standard 5-field cron), the workflow to invoke, the args to pass, and
//! whether the schedule is enabled. Definitions are stored in the `cron_schedules`
//! Fjall partition (via `Store::put_cron` / `get_cron` / `list_crons`) and loaded
//! at startup to prime the timer wheel.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A registered cron schedule.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CronDef {
    /// Unique name for this schedule.
    pub name: String,
    /// The registered workflow definition to invoke when the schedule fires.
    pub workflow_name: String,
    /// Standard 5-field cron expression, e.g. `"0 2 * * *"` (2 AM every day).
    pub schedule: String,
    /// Args passed to the workflow at each firing.
    #[serde(default)]
    pub args: serde_json::Value,
    /// Whether this schedule should fire. `false` suppresses timer inserts
    /// without deleting the definition.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Optional per-run deadline override for executions started by this cron.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_seconds: Option<f64>,
}

fn default_enabled() -> bool {
    true
}

/// Parses the schedule expression and returns the next fire time after `after`.
///
/// Uses the 7-field format required by the `cron` crate: `sec min hour dom month
/// dow year`. The common 5-field form (`min hour dom month dow`) is automatically
/// promoted by prepending `0 ` (fire at second 0) and appending ` *` (any year).
///
/// Returns `None` if the expression is invalid.
pub fn next_fire_after(schedule: &str, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let expr = normalize_schedule(schedule);
    let sched: cron::Schedule = expr.parse().ok()?;
    sched.after(&after).next()
}

/// Promotes a 5-field cron expression to the 7-field format the `cron` crate
/// requires. 6- and 7-field expressions pass through unchanged.
pub fn normalize_schedule(expr: &str) -> String {
    let fields = expr.split_whitespace().count();
    match fields {
        5 => format!("0 {expr} *"),
        6 => format!("{expr} *"),
        _ => expr.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_expression_and_finds_next_fire() {
        // Every minute.
        let after = Utc::now();
        let next = next_fire_after("* * * * *", after);
        assert!(next.is_some());
        assert!(next.unwrap() > after);
    }

    #[test]
    fn invalid_expression_returns_none() {
        assert!(next_fire_after("not a cron expression", Utc::now()).is_none());
    }

    #[test]
    fn cron_def_serializes_round_trip() {
        let def = CronDef {
            name: "nightly".into(),
            workflow_name: "backup".into(),
            schedule: "0 2 * * *".into(),
            args: serde_json::json!({"env": "prod"}),
            enabled: true,
            deadline_seconds: Some(3600.0),
        };
        let json = serde_json::to_string(&def).expect("serialize");
        let back: CronDef = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(def, back);
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
