mod digest;
mod failures;
mod history;
mod residual;
mod residualize;
mod types;

pub(crate) use digest::HistoryDigest;
pub use failures::policy_for;
pub use residual::task_from_residual;
pub use residualize::residualize;
pub(crate) use residualize::residualize_with_digest;
pub use types::{ResidualizeOutcome, RetryRequest};

#[cfg(test)]
mod tests;
