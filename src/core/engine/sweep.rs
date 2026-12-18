use std::time::Duration;

use tokio::time::MissedTickBehavior;

use crate::core::decisions::Decisions;
use crate::core::queue::{Queue, ScoreJob};
use crate::error::AppError;

const SWEEP_EVERY: Duration = Duration::from_secs(10);
const PURGE_EVERY: Duration = Duration::from_secs(600);
const PENDING_AFTER: i64 = 30;
const SWEEP_LIMIT: i64 = 100;
const DEFAULT_RETENTION_DAYS: i64 = 30;

/// Republishes decisions that are still pending after the provider should have finished.
pub(super) async fn watch_pending(decisions: Decisions, queue: Queue) {
    let retained = decisions.clone();
    tokio::spawn(async move { purge_retained(retained).await });
    loop {
        if let Err(err) = republish(&decisions, &queue).await {
            tracing::error!(error = %err, "background work failed");
        }
        tokio::time::sleep(SWEEP_EVERY).await;
    }
}

async fn republish(decisions: &Decisions, queue: &Queue) -> Result<(), AppError> {
    let ids = decisions.claim_stale(PENDING_AFTER, SWEEP_LIMIT).await?;
    if ids.is_empty() {
        return Ok(());
    }
    tracing::info!(count = ids.len(), "republishing pending decisions");
    for id in ids {
        if let Err(err) = queue.publish(&ScoreJob { decision_id: id }).await {
            tracing::error!(error = %err, decision_id = id, "score job was not republished");
            break;
        }
    }
    Ok(())
}

async fn purge_retained(decisions: Decisions) {
    let days = retention_days(std::env::var("SHERIFF_RETENTION_DAYS").ok().as_deref());
    if days == 0 {
        return;
    }
    let mut tick = tokio::time::interval(PURGE_EVERY);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        if let Err(err) = decisions.purge_retained(days).await {
            tracing::error!(error = %err, "background work failed");
        }
    }
}

/// Days of retained messages to keep. Zero keeps every row.
fn retention_days(raw: Option<&str>) -> i64 {
    let Some(text) = raw.map(str::trim).filter(|text| !text.is_empty()) else {
        return DEFAULT_RETENTION_DAYS;
    };
    let Ok(days) = text.parse::<i64>() else {
        return DEFAULT_RETENTION_DAYS;
    };
    if days < 0 {
        return DEFAULT_RETENTION_DAYS;
    }
    days
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retention_keeps_thirty_days_unless_the_setting_says_otherwise() {
        assert_eq!(retention_days(None), 30);
        assert_eq!(retention_days(Some("")), 30);
        assert_eq!(retention_days(Some("  ")), 30);
        assert_eq!(retention_days(Some("nope")), 30);
        assert_eq!(retention_days(Some("-3")), 30);
        assert_eq!(retention_days(Some("0")), 0);
        assert_eq!(retention_days(Some("14")), 14);
        assert_eq!(retention_days(Some(" 7 ")), 7);
    }
}
