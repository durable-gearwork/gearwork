//! The Gearwork engine: partial evaluation, activity dispatch, timers, and the
//! workflow runtime. Built out across plan phases 3 through 8.
//!
//! The engine's job is everything around the Trongoscript evaluator: deciding
//! which sub-expressions are pure (and reducing them now) versus side-effectful
//! (and suspending them for dispatch), persisting the partially-evaluated state,
//! and resuming it when results arrive.

#![deny(clippy::unwrap_used)]

pub mod activity;
pub mod context;
pub mod cron;
pub mod definition;
pub mod dispatcher;
pub mod engine;
pub mod error;
pub mod events;
pub mod executor;
pub mod failure;
pub mod http;
pub mod inject;
pub mod memo;
pub mod partial_eval;
pub mod rate_limit;
pub mod retry;
pub mod runtime;
pub mod subprocess;
pub mod timer;
pub mod timer_store;
pub mod workflow_def;

pub use activity::{ActivityError, ActivityKind, ActivityTask, DEFAULT_LEASE_SECONDS};
pub use context::{extract_context, restore_context, PersistedContext};
pub use cron::{
    is_valid_timezone, next_fire_after, next_fire_after_tz, next_fire_for, normalize_schedule,
    CronDef,
};
pub use definition::{
    ActivityDefinition, ActivityRegistry, ActivitySpec, DefinitionError, RESERVED_QUEUE_PREFIX,
};
pub use definition::{AutoCacheConfig, AUTO_CACHE_DEFAULT_TTL};
pub use dispatcher::{derive_cache_key, ActivityDispatchOutcome, ActivityDispatcher, ERROR_QUEUE};
pub use engine::{residualize, ResidualizeOutcome, RetryRequest};
pub use error::EngineError;
pub use events::EngineEvent;
pub use executor::{ActivityExecutor, BuiltinExecutor, BuiltinFn};
pub use failure::{decide, FailureDecision};
pub use http::HttpExecutor;
pub use inject::{assign_activity_ids, inject_results, OPAQUE_FORMS};
pub use memo::{build_operator, CacheBackend, CacheConfig, MemoError, MemoStore};
pub use partial_eval::{partial_eval, PartialEvalResult};
pub use rate_limit::{
    ConcurrencyGuard, ConcurrencyLimiter, ConcurrencyPolicy, RateLimitPolicy, RateLimiter,
};
pub use retry::{error_literal, is_retryable, next_interval, RetryPolicy};
pub use runtime::{ConfigFactory, WorkflowRuntime};
pub use subprocess::{ActivityLogger, SubprocessExecutor};
pub use timer::{TimerCallback, TimerEntry, TimerError, TimerWheel};
pub use timer_store::{
    rebuild_wheel, record_timer_fired, record_timer_started, sleep_deadline, RebuiltWheel,
};
pub use workflow_def::{bind_args, extract_definitions, WorkflowDef};

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
