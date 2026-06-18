//! Cron schedule definitions and next-fire computation.
//!
//! A `CronDef` describes a recurring workflow run: a schedule expression
//! (standard 5-field cron), the workflow to invoke, the args to pass, and
//! whether the schedule is enabled. Definitions are stored in the `cron_schedules`
//! Fjall partition (via `Store::put_cron` / `get_cron` / `list_crons`) and loaded
//! at startup to prime the timer wheel.

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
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
    /// IANA timezone name (e.g. `"America/New_York"`) the cron expression is
    /// interpreted in. When absent, the expression is evaluated in UTC. Using a
    /// zone keeps a "9am" schedule pinned to local wall-clock across DST shifts;
    /// the timer wheel still stores the resulting instant in UTC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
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

/// Like [`next_fire_after`], but interprets the schedule in `timezone` (an IANA
/// name such as `"America/Chicago"`). The wall-clock fields of the cron
/// expression are matched against local time in that zone, so a `"0 9 * * *"`
/// schedule fires at 9am local even across daylight-saving transitions. The
/// returned instant is converted back to UTC for the timer wheel.
///
/// Returns `None` if the schedule is invalid or the timezone name is unknown.
pub fn next_fire_after_tz(
    schedule: &str,
    after: DateTime<Utc>,
    timezone: &str,
) -> Option<DateTime<Utc>> {
    let tz: Tz = timezone.parse().ok()?;
    let expr = normalize_schedule(schedule);
    let sched: cron::Schedule = expr.parse().ok()?;
    let after_local = after.with_timezone(&tz);
    sched
        .after(&after_local)
        .next()
        .map(|t| t.with_timezone(&Utc))
}

/// Computes the next fire time for a `CronDef`, honoring its optional timezone.
/// Falls back to UTC evaluation when no timezone is set.
pub fn next_fire_for(def: &CronDef, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
    match &def.timezone {
        Some(tz) => next_fire_after_tz(&def.schedule, after, tz),
        None => next_fire_after(&def.schedule, after),
    }
}

/// Validates an IANA timezone name. Used at config/registration time to reject
/// bad zones up front instead of silently never firing.
pub fn is_valid_timezone(name: &str) -> bool {
    name.parse::<Tz>().is_ok()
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
            timezone: Some("America/New_York".into()),
        };
        let json = serde_json::to_string(&def).expect("serialize");
        let back: CronDef = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(def, back);
    }

    #[test]
    fn timezone_omitted_serializes_clean_and_defaults_to_utc() {
        // A def without a timezone should not emit the field, and should parse
        // back identically (timezone None).
        let def = CronDef {
            name: "n".into(),
            workflow_name: "w".into(),
            schedule: "0 9 * * *".into(),
            args: serde_json::json!({}),
            enabled: true,
            deadline_seconds: None,
            timezone: None,
        };
        let json = serde_json::to_string(&def).expect("serialize");
        assert!(!json.contains("timezone"), "got: {json}");
        let back: CronDef = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(def, back);
    }

    #[test]
    fn tz_fire_differs_from_utc_for_a_local_hour() {
        // "9am every day". In UTC vs a US zone these land on different instants,
        // which is the whole point of the timezone field.
        let after = "2026-06-01T00:00:00Z"
            .parse::<DateTime<Utc>>()
            .expect("parse ts");
        let utc = next_fire_after("0 9 * * *", after).expect("utc fire");
        let chicago =
            next_fire_after_tz("0 9 * * *", after, "America/Chicago").expect("chicago fire");
        // 9am UTC vs 9am Chicago (CDT, UTC-5 in June) => 14:00 UTC.
        assert_eq!(utc.format("%H:%M").to_string(), "09:00");
        assert_eq!(chicago.format("%H:%M").to_string(), "14:00");
    }

    #[test]
    fn unknown_timezone_returns_none() {
        let after = Utc::now();
        assert!(next_fire_after_tz("0 9 * * *", after, "Mars/Olympus_Mons").is_none());
        assert!(!is_valid_timezone("Mars/Olympus_Mons"));
        assert!(is_valid_timezone("America/New_York"));
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
