//! Tells every instance that a score job finished.
//!
//! The queue hands the job to one worker. The HTTP call or websocket waiting
//! for that decision stays on the instance that accepted it. Every instance
//! reads this stream and delivers the waiter it holds. A consumer group would
//! give each id to only one instance.

use redis::aio::ConnectionManager;
use redis::streams::StreamMaxlen;
use tokio::sync::mpsc;

use crate::error::{AppError, cache as failed};

mod reader;

const READY: &str = "sheriff.ready";
const CLAIM_TTL_SECS: u64 = 86_400;

/// One decision the worker has finished.
#[derive(Clone, Copy)]
pub(crate) struct ReadyDecision {
    pub(crate) decision_id: i64,
    /// True only for the worker that just finished the row.
    pub(crate) completed_now: bool,
}

/// Records ready decision ids and reads them on every instance.
///
/// The writer reconnects after the connection drops. The write in flight
/// still fails, and the worker requeues it. The reader keeps its own
/// connection so a blocking read does not stall writes.
#[derive(Clone)]
pub(crate) struct Cache {
    client: redis::Client,
    connection: ConnectionManager,
    limit: usize,
}

impl Cache {
    pub(crate) async fn connect(url: &str, limit: usize) -> Result<Self, AppError> {
        let client =
            redis::Client::open(url).map_err(|err| failed("connecting to the cache", err))?;
        let mut connection = ConnectionManager::new(client.clone())
            .await
            .map_err(|err| failed("connecting to the cache", err))?;
        let _: String = redis::cmd("PING")
            .query_async(&mut connection)
            .await
            .map_err(|err| failed("connecting to the cache", err))?;
        tracing::info!("connected to the cache");
        Ok(Self {
            client,
            connection,
            limit,
        })
    }

    pub(crate) async fn ready_decision(
        &self,
        decision_id: i64,
        completed_now: bool,
    ) -> Result<(), AppError> {
        let completed_now = i64::from(u8::from(completed_now));
        let mut connection = self.connection.clone();
        let _: Option<String> = redis::AsyncCommands::xadd_maxlen(
            &mut connection,
            READY,
            StreamMaxlen::Approx(self.limit),
            "*",
            &[
                ("decision_id", decision_id),
                ("completed_now", completed_now),
            ],
        )
        .await
        .map_err(|err| failed("recording a ready decision", err))?;
        Ok(())
    }

    /// True when this instance may post the webhook. Other instances lose.
    pub(crate) async fn claim_webhook(&self, decision_id: i64) -> Result<bool, AppError> {
        let mut connection = self.connection.clone();
        let claimed: Option<String> = redis::cmd("SET")
            .arg(format!("sheriff.hook.{decision_id}"))
            .arg(1)
            .arg("NX")
            .arg("EX")
            .arg(CLAIM_TTL_SECS)
            .query_async(&mut connection)
            .await
            .map_err(|err| failed("claiming a webhook", err))?;
        Ok(claimed.is_some())
    }

    /// Resolves after the read cursor is set, so a job cannot finish unseen.
    pub(crate) async fn listen_decisions(&self) -> mpsc::UnboundedReceiver<ReadyDecision> {
        reader::listen_decisions(self.client.clone()).await
    }

    pub(crate) async fn ping(&self) -> Result<(), AppError> {
        let mut connection = self.connection.clone();
        let _: String = redis::cmd("PING")
            .query_async(&mut connection)
            .await
            .map_err(|err| failed("pinging the cache", err))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    #[ignore = "needs a disposable cache at CACHE_URL"]
    async fn a_ready_decision_reaches_a_subscriber() {
        let url = std::env::var("CACHE_URL").unwrap();
        assert!(
            url.contains("localhost") || url.contains("127.0.0.1"),
            "refusing to write on a non-local cache"
        );
        let cache = Cache::connect(&url, 100_000).await.unwrap();
        let mut incoming = cache.listen_decisions().await;
        let decision_id = uuid::Uuid::new_v4().as_u128() as i64;
        cache.ready_decision(decision_id, true).await.unwrap();
        let found = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(ready) = incoming.recv().await {
                if ready.decision_id == decision_id && ready.completed_now {
                    return true;
                }
            }
            false
        })
        .await;
        assert_eq!(found, Ok(true));
    }
}
