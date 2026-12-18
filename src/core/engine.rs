use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlx::PgPool;
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::sync::futures::Notified;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::{SendError, TrySendError};
use tokio::time::MissedTickBehavior;

use super::cache::{Cache, ReadyDecision};
use super::decisions::{Decision, Decisions};
use super::messages::{IncomingMessage, Message, Messages};
use super::provider::Provider;
use super::queue::{Queue, ScoreJob};
use super::webhooks::Webhooks;
use crate::error::{AppError, database, queue};
use crate::metrics::Metrics;

mod plan;
mod sweep;
mod wait;
mod worker;

use plan::{BatchConfig, plan_windows};
use wait::{ScoreWait, WaitList, Waiter};

/// What a websocket hears for one decision id.
///
/// `Unreadable` means the ready signal arrived and the row could not be loaded.
/// The socket has no second read of its own, so silence would leave it waiting.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SocketNotice {
    Decision(Decision),
    Unreadable,
}

/// One websocket's notices. The buffer holds 64. A full `send` completes
/// `close_requested`, and the session returns. That drops the receiver.
/// Clones share the notify, including the copies on the wait list.
const SOCKET_BUFFER: usize = 64;

#[derive(Clone)]
pub(crate) struct SocketSender {
    tx: mpsc::Sender<SocketNotice>,
    close: Arc<Notify>,
}

impl SocketSender {
    pub(crate) fn channel() -> (Self, mpsc::Receiver<SocketNotice>) {
        let (tx, rx) = mpsc::channel(SOCKET_BUFFER);
        let sender = Self {
            tx,
            close: Arc::new(Notify::new()),
        };
        (sender, rx)
    }

    pub(crate) fn send(&self, notice: SocketNotice) -> Result<(), SendError<SocketNotice>> {
        match self.tx.try_send(notice) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(notice)) => {
                self.close.notify_one();
                Err(SendError(notice))
            }
            Err(TrySendError::Closed(notice)) => Err(SendError(notice)),
        }
    }

    pub(crate) fn close_requested(&self) -> Notified<'_> {
        self.close.notified()
    }
}

const SCORE_WAIT: Duration = Duration::from_secs(5);
const QUEUE_DEPTH_EVERY: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub(crate) struct Engine {
    pool: PgPool,
    pub(crate) messages: Messages,
    pub(crate) decisions: Decisions,
    pub(crate) webhooks: Webhooks,
    queue: Queue,
    cache: Cache,
    waiting: WaitList,
    metrics: Metrics,
    batch: BatchConfig,
}

impl Engine {
    pub(crate) fn new(
        pool: PgPool,
        provider: Provider,
        window: i64,
        overlap: i64,
        threshold: f64,
        queue: Queue,
        cache: Cache,
        metrics: Metrics,
    ) -> Result<Self, reqwest::Error> {
        Ok(Self {
            pool: pool.clone(),
            messages: Messages::new(pool.clone(), window),
            decisions: Decisions::new(pool.clone(), provider, threshold, metrics.clone()),
            webhooks: Webhooks::new(pool, metrics.clone())?,
            queue,
            cache,
            waiting: WaitList::default(),
            metrics,
            batch: BatchConfig {
                window: window as usize,
                overlap: overlap as usize,
            },
        })
    }

    /// Workers score jobs. The observer delivers sockets and webhooks.
    /// The sweeper republishes pending decisions left behind by a crash.
    pub(crate) async fn serve(&self, workers: usize) {
        watch_queue_depth(self.queue.clone(), self.metrics.clone());
        let ready_decisions = self.cache.listen_decisions().await;
        let observer = self.clone();
        tokio::spawn(async move { observer.observe(ready_decisions).await });
        let jobs = self.queue.clone().listen(workers);
        let sweep_decisions = self.decisions.clone();
        let sweep_queue = self.queue.clone();
        tokio::spawn(async move { sweep::watch_pending(sweep_decisions, sweep_queue).await });
        for _ in 0..workers {
            let jobs = jobs.clone();
            let decisions = self.decisions.clone();
            let messages = self.messages.clone();
            let cache = self.cache.clone();
            let metrics = self.metrics.clone();
            tokio::spawn(
                async move { worker::work(jobs, decisions, messages, cache, metrics).await },
            );
        }
    }

    async fn observe(&self, mut incoming: mpsc::UnboundedReceiver<ReadyDecision>) {
        while let Some(finished) = incoming.recv().await {
            let waiter = self.waiting.take(finished.decision_id);
            let decision = match self.decisions.get(finished.decision_id).await {
                Ok(decision) => decision,
                Err(err) => {
                    tracing::error!(error = %err, "background work failed");
                    fail_wait(waiter);
                    continue;
                }
            };
            deliver(waiter, decision.clone());
            if finished.completed_now
                && let Some(decision) = decision
                && self.claim_webhook(finished.decision_id).await
            {
                self.post_webhook(decision);
            }
        }
    }

    /// The claim already won. The HTTP post must not hold the next decision.
    fn post_webhook(&self, decision: Decision) {
        let engine = self.clone();
        tokio::spawn(async move {
            if let Err(err) = engine.webhook(&decision).await {
                tracing::error!(error = %err, "background work failed");
            }
        });
    }

    async fn claim_webhook(&self, decision_id: i64) -> bool {
        let claimed = self.cache.claim_webhook(decision_id).await;
        if let Err(err) = &claimed {
            tracing::error!(error = %err, "background work failed");
        }
        let outcome = webhook_claim(match claimed {
            Ok(won) => Ok(won),
            Err(_) => Err(()),
        });
        if outcome.retry {
            if let Err(err) = self.cache.ready_decision(decision_id, true).await {
                tracing::error!(error = %err, "background work failed");
            }
        }
        outcome.post
    }

    async fn webhook(&self, decision: &Decision) -> Result<(), AppError> {
        if self.messages.is_retained(decision.message_row_id).await? {
            self.webhooks
                .deliver_decision(&decision.tenant, decision)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn score(
        &self,
        tenant: &str,
        messages: Vec<IncomingMessage>,
    ) -> Result<Vec<Decision>, AppError> {
        let ids = self.create_decisions(tenant, &messages, false).await?;
        self.finish_ephemeral(ids).await
    }

    async fn finish_ephemeral(&self, ids: Vec<i64>) -> Result<Vec<Decision>, AppError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let held = UnretainedDecisions::new(self.decisions.clone(), ids);
        let waits = self.reply_waits(held.ids());
        let published = self.enqueue(held.ids()).await;
        let finished = self.ephemeral_result(published, waits, held.ids()).await;
        held.release().await;
        finished
    }

    fn reply_waits(&self, ids: &[i64]) -> Vec<ScoreWait> {
        ids.iter()
            .copied()
            .map(|id| self.waiting.reply(id))
            .collect()
    }

    async fn ephemeral_result(
        &self,
        published: usize,
        waits: Vec<ScoreWait>,
        ids: &[i64],
    ) -> Result<Vec<Decision>, AppError> {
        if published == 0 {
            drop(waits);
            return Err(queue(
                "publishing a score job",
                "the broker did not accept the job",
            ));
        }
        self.wait_for(waits).await?;
        self.decisions.get_many(ids).await
    }

    /// Stores the batch as retained and publishes one job for the group. Returns before the worker finishes.
    /// `reply`, when set, receives each decision as it is written.
    pub(crate) async fn submit(
        &self,
        tenant: &str,
        messages: Vec<IncomingMessage>,
        reply: Option<SocketSender>,
    ) -> Result<(), AppError> {
        let ids = self.create_decisions(tenant, &messages, true).await?;
        if ids.is_empty() {
            return Ok(());
        }
        if let Some(reply) = &reply {
            for id in &ids {
                self.waiting.socket(*id, reply.clone());
            }
        }
        self.enqueue(&ids).await;
        Ok(())
    }

    async fn create_decisions(
        &self,
        tenant: &str,
        messages: &[IncomingMessage],
        retained: bool,
    ) -> Result<Vec<i64>, AppError> {
        let now = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(elapsed) => elapsed.as_secs() as i64,
            Err(_) => 0,
        };
        validate(messages, now)?;
        if messages.is_empty() {
            return Ok(Vec::new());
        }
        let priors = room_history(&self.messages, tenant, messages).await?;
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|err| database("saving a batch", err))?;
        let stored = super::messages::insert_new(&mut tx, tenant, messages, retained).await?;
        if stored.is_empty() {
            return Ok(Vec::new());
        }
        let windows = planned(&priors, &stored, self.batch);
        let group_id = uuid::Uuid::new_v4().to_string();
        let row_ids: Vec<i64> = stored.iter().map(|message| message.row_id).collect();
        let ids = super::decisions::insert_pending(&mut tx, tenant, &group_id, &row_ids).await?;
        super::decisions::insert_windows(&mut tx, &group_id, &windows).await?;
        tx.commit()
            .await
            .map_err(|err| database("saving a batch", err))?;
        Ok(ids)
    }

    /// Publishes the group's job, keyed by the minimum decision id.
    /// A job that does not reach the broker stays pending for the sweeper.
    /// Returns 1 when the job was published and 0 when it was not.
    async fn enqueue(&self, ids: &[i64]) -> usize {
        let Some(decision_id) = ids.iter().copied().min() else {
            return 0;
        };
        match self.queue.publish(&ScoreJob { decision_id }).await {
            Ok(()) => 1,
            Err(err) => {
                tracing::error!(error = %err, decision_id, "score job was not published");
                0
            }
        }
    }

    async fn wait_for(&self, waits: Vec<ScoreWait>) -> Result<(), AppError> {
        let finished = async {
            for wait in waits {
                wait.finished()
                    .await
                    .map_err(|err| queue("waiting for a score", err))?;
            }
            Ok(())
        };
        match tokio::time::timeout(SCORE_WAIT, finished).await {
            Ok(result) => result,
            Err(_) => Err(AppError::ScoreTimeout),
        }
    }

    /// Postgres `SELECT 1` and Redis `PING`. Each flag is true when that store answers.
    pub(crate) async fn probe(&self) -> (bool, bool) {
        let postgres = sqlx::query("SELECT 1")
            .fetch_one(&self.pool)
            .await
            .map(|_| ())
            .map_err(|err| database("probing", err))
            .is_ok();
        let redis = self.cache.ping().await.is_ok();
        (postgres, redis)
    }
}

struct WebhookClaim {
    post: bool,
    retry: bool,
}

/// Post when this instance won the claim.
/// Retry only when the cache call failed. A lost reply leaves the key, and the next claim does not post.
fn webhook_claim(claimed: Result<bool, ()>) -> WebhookClaim {
    match claimed {
        Ok(won) => WebhookClaim {
            post: won,
            retry: false,
        },
        Err(()) => WebhookClaim {
            post: false,
            retry: true,
        },
    }
}

fn fail_wait(waiter: Option<Waiter>) {
    match waiter {
        Some(Waiter::Reply(done)) => {
            let _ = done.send(());
        }
        Some(Waiter::Socket(socket)) => {
            let _ = socket.send(SocketNotice::Unreadable);
        }
        None => {}
    }
}

struct UnretainedDecisions {
    decisions: Decisions,
    ids: Vec<i64>,
    armed: bool,
}

impl UnretainedDecisions {
    fn new(decisions: Decisions, ids: Vec<i64>) -> Self {
        Self {
            decisions,
            ids,
            armed: true,
        }
    }

    fn ids(&self) -> &[i64] {
        &self.ids
    }

    async fn release(mut self) {
        let deleted = self.decisions.delete(&self.ids).await;
        self.armed = false;
        if let Err(err) = deleted {
            tracing::error!(error = %err, "background work failed");
        }
    }
}

impl Drop for UnretainedDecisions {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let decisions = self.decisions.clone();
        let ids = std::mem::take(&mut self.ids);
        if let Ok(runtime) = Handle::try_current() {
            runtime.spawn(async move { delete_held(decisions, ids).await });
        }
    }
}

async fn delete_held(decisions: Decisions, ids: Vec<i64>) {
    if let Err(err) = decisions.delete(&ids).await {
        tracing::error!(error = %err, "background work failed");
    }
}

fn deliver(waiter: Option<Waiter>, decision: Option<Decision>) {
    match waiter {
        Some(Waiter::Reply(done)) => {
            let _ = done.send(());
        }
        Some(Waiter::Socket(socket)) => {
            if let Some(decision) = decision {
                let _ = socket.send(SocketNotice::Decision(decision));
            } else {
                tracing::error!("a socket decision was not in the database");
            }
        }
        None => {}
    }
}

fn watch_queue_depth(queue: Queue, metrics: Metrics) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(QUEUE_DEPTH_EVERY);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if let Ok(depth) = queue.depth().await {
                metrics.set_queue_depth(depth);
            }
        }
    });
}

async fn room_history(
    messages: &Messages,
    tenant: &str,
    batch: &[IncomingMessage],
) -> Result<BTreeMap<String, Vec<Message>>, AppError> {
    let mut priors = BTreeMap::new();
    for message in batch {
        if priors.contains_key(&message.room_id) {
            continue;
        }
        let history = messages.room(tenant, &message.room_id).await?;
        priors.insert(message.room_id.clone(), history);
    }
    Ok(priors)
}

fn planned(
    priors: &BTreeMap<String, Vec<Message>>,
    stored: &[Message],
    config: BatchConfig,
) -> Vec<Vec<i64>> {
    let mut windows = Vec::new();
    for (room, incoming) in incoming_by_room(stored) {
        let prior = priors.get(&room).map(Vec::as_slice).unwrap_or(&[]);
        for window in plan_windows(prior, &incoming, config) {
            windows.push(
                window
                    .iter()
                    .map(|message| message.row_id)
                    .collect::<Vec<_>>(),
            );
        }
    }
    windows
}

fn incoming_by_room(stored: &[Message]) -> Vec<(String, Vec<Message>)> {
    let mut rooms: Vec<(String, Vec<Message>)> = Vec::new();
    for message in stored {
        if let Some((_, messages)) = rooms.iter_mut().find(|(room, _)| room == &message.room_id) {
            messages.push(message.clone());
        } else {
            rooms.push((message.room_id.clone(), vec![message.clone()]));
        }
    }
    rooms
}

fn validate(messages: &[IncomingMessage], now: i64) -> Result<(), AppError> {
    if messages.len() > 100 {
        return Err(AppError::TooManyMessages);
    }
    for message in messages {
        for (field, value) in [
            ("message_id", message.client_message_id.as_str()),
            ("room_id", message.room_id.as_str()),
            ("user_id", message.user_id.as_str()),
            ("text", message.text.as_str()),
        ] {
            if value.trim().is_empty() {
                return Err(AppError::MessageIncomplete { field });
            }
        }
        if message.text.chars().count() > 4000 {
            return Err(AppError::MessageTooLong);
        }
        if message.timestamp.abs_diff(now) > 86400 {
            return Err(AppError::TimestampOutOfRange);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::task::{Context, Waker};
    use std::time::Duration;

    use super::*;
    use crate::core::cache::Cache;
    use crate::core::category::Action;
    use crate::core::decisions::Status;
    use crate::core::provider::{Provider, ProviderConfig};
    use crate::core::queue::Queue;
    use crate::error::AppError;
    use crate::metrics::Metrics;
    use tokio::sync::mpsc::error::SendError;
    use tokio::sync::oneshot;

    fn incoming(message_id: &str, room_id: &str, user_id: &str, text: &str) -> IncomingMessage {
        IncomingMessage {
            client_message_id: message_id.to_owned(),
            room_id: room_id.to_owned(),
            user_id: user_id.to_owned(),
            text: text.to_owned(),
            timestamp: unix_seconds(),
        }
    }

    fn unix_seconds() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs() as i64)
            .unwrap_or(0)
    }

    fn message(row_id: i64, room_id: &str, user_id: &str, text: &str) -> Message {
        Message {
            row_id,
            room_id: room_id.to_owned(),
            user_id: user_id.to_owned(),
            text: text.to_owned(),
        }
    }

    #[test]
    fn empty_ids_and_text_are_incomplete() {
        for (field, message) in [
            ("message_id", incoming("  ", "r", "u", "hi")),
            ("room_id", incoming("m", "", "u", "hi")),
            ("user_id", incoming("m", "r", " ", "hi")),
            ("text", incoming("m", "r", "u", "   ")),
        ] {
            let now = message.timestamp;
            assert!(matches!(
                validate(&[message], now),
                Err(AppError::MessageIncomplete { field: got }) if got == field
            ));
        }
        let message = incoming("m", "r", "u", "hi");
        assert!(validate(&[message.clone()], message.timestamp).is_ok());
    }

    #[test]
    fn a_batch_over_100_messages_is_rejected() {
        let now = 1_700_000_000;
        let mut message = incoming("m", "r", "u", "hi");
        message.timestamp = now;
        assert!(matches!(
            validate(&vec![message.clone(); 101], now),
            Err(AppError::TooManyMessages)
        ));
        assert!(validate(&vec![message; 100], now).is_ok());
    }

    #[test]
    fn text_over_4000_characters_is_rejected() {
        let now = 1_700_000_000;
        let mut over = incoming("m", "r", "u", &"á".repeat(4001));
        over.timestamp = now;
        assert!(matches!(
            validate(&[over], now),
            Err(AppError::MessageTooLong)
        ));
        let mut fit = incoming("m", "r", "u", &"á".repeat(4000));
        fit.timestamp = now;
        assert!(validate(&[fit], now).is_ok());
    }

    #[test]
    fn a_timestamp_over_a_day_from_now_is_rejected() {
        let now = 1_700_000_000;
        for timestamp in [now + 86401, now - 86401] {
            let mut message = incoming("m", "r", "u", "hi");
            message.timestamp = timestamp;
            assert!(matches!(
                validate(&[message], now),
                Err(AppError::TimestampOutOfRange)
            ));
        }
        for timestamp in [now + 86400, now - 86400] {
            let mut message = incoming("m", "r", "u", "hi");
            message.timestamp = timestamp;
            assert!(validate(&[message], now).is_ok());
        }
    }

    #[test]
    fn state_marks_only_the_message_being_judged() {
        let messages = [
            message(1, "r", "u1", "you're an idiot"),
            message(2, "r", "u2", "hello"),
            message(3, "r", "u3", "ok"),
        ];
        assert_eq!(
            worker::lines(&messages.iter().collect::<Vec<_>>(), 2),
            "u1: you're an idiot\n[this] u2: hello\nu3: ok"
        );
    }

    fn sample_decision() -> Decision {
        Decision {
            id: 1,
            group_id: "g".to_owned(),
            tenant: "local".to_owned(),
            message_row_id: 1,
            client_message_id: "m1".to_owned(),
            status: Status::Ready,
            action: Some(Action::Allow),
            categories: None,
            error: None,
        }
    }

    #[test]
    fn a_loaded_decision_is_sent_on_the_socket() {
        let (socket, mut incoming) = SocketSender::channel();
        deliver(Some(Waiter::Socket(socket)), Some(sample_decision()));
        assert!(matches!(
            incoming.try_recv().ok(),
            Some(SocketNotice::Decision(decision)) if decision.client_message_id == "m1"
        ));
    }

    #[test]
    fn a_missing_row_sends_nothing_on_the_socket() {
        let (socket, mut incoming) = SocketSender::channel();
        deliver(Some(Waiter::Socket(socket)), None);
        assert!(incoming.try_recv().is_err());
    }

    #[test]
    fn a_failed_read_tells_the_socket() {
        let (socket, mut incoming) = SocketSender::channel();
        fail_wait(Some(Waiter::Socket(socket)));
        assert_eq!(incoming.try_recv().ok(), Some(SocketNotice::Unreadable));
    }

    #[tokio::test]
    async fn a_full_buffer_reports_closed() {
        let (socket, _incoming) = SocketSender::channel();
        let held = socket.clone();
        for _ in 0..64 {
            socket.send(SocketNotice::Unreadable).unwrap();
        }
        assert!(matches!(
            held.send(SocketNotice::Unreadable),
            Err(SendError(_))
        ));
        tokio::time::timeout(Duration::from_secs(1), socket.close_requested())
            .await
            .expect("full buffer wakes the session");
    }

    #[test]
    fn a_buffer_with_room_accepts_one_more_notice() {
        let (socket, mut incoming) = SocketSender::channel();
        for _ in 0..63 {
            socket.send(SocketNotice::Unreadable).unwrap();
        }
        socket.send(SocketNotice::Unreadable).unwrap();
        let waiting = std::pin::pin!(socket.close_requested());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(waiting.poll(&mut cx).is_pending());
        for _ in 0..64 {
            assert_eq!(incoming.try_recv().ok(), Some(SocketNotice::Unreadable));
        }
    }

    #[test]
    fn a_cache_error_retries_the_webhook_and_a_lost_claim_does_not() {
        let won = webhook_claim(Ok(true));
        assert!(won.post);
        assert!(!won.retry);
        let lost = webhook_claim(Ok(false));
        assert!(!lost.post);
        assert!(!lost.retry);
        let failed = webhook_claim(Err(()));
        assert!(!failed.post);
        assert!(failed.retry);
    }

    #[test]
    fn a_failed_read_releases_a_score_reply() {
        let (done, mut receiver) = oneshot::channel();
        fail_wait(Some(Waiter::Reply(done)));
        assert!(receiver.try_recv().is_ok());
    }

    #[tokio::test]
    #[ignore = "needs disposable postgres, redis, and rabbit at DATABASE_URL, CACHE_URL, and QUEUE_URL"]
    async fn a_finished_score_leaves_no_rows() {
        let engine = disposable_engine().await;
        engine.serve(1).await;
        let tenant = unique_tenant();
        let decisions = engine
            .score(&tenant, vec![incoming("m-done", "room-done", "u", "hello")])
            .await
            .unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0].action, Some(Action::Allow));
        assert_eq!(stored_rows(&engine, &tenant).await, (0, 0));
    }

    #[tokio::test]
    #[ignore = "needs disposable postgres, redis, and rabbit at DATABASE_URL, CACHE_URL, and QUEUE_URL"]
    async fn a_timed_out_score_leaves_no_rows() {
        let engine = disposable_engine().await;
        let tenant = unique_tenant();
        let result = engine
            .score(
                &tenant,
                vec![incoming("m-timeout", "room-timeout", "u", "hello")],
            )
            .await;
        assert!(matches!(result, Err(AppError::ScoreTimeout)));
        assert_eq!(stored_rows(&engine, &tenant).await, (0, 0));
    }

    #[tokio::test]
    #[ignore = "needs disposable postgres, redis, and rabbit at DATABASE_URL, CACHE_URL, and QUEUE_URL"]
    async fn a_cancelled_score_leaves_no_rows() {
        let engine = disposable_engine().await;
        let tenant = unique_tenant();
        let scoring = engine.clone();
        let tenant_id = tenant.clone();
        let task = tokio::spawn(async move {
            scoring
                .score(
                    &tenant_id,
                    vec![incoming("m-cancel", "room-cancel", "u", "hello")],
                )
                .await
        });
        wait_until(
            || stored_rows(&engine, &tenant),
            |(messages, _)| messages > 0,
        )
        .await;
        task.abort();
        wait_until(
            || stored_rows(&engine, &tenant),
            |(messages, decisions)| messages == 0 && decisions == 0,
        )
        .await;
    }

    async fn disposable_engine() -> Engine {
        let pool = crate::core::local_db::pool().await;
        let queue = Queue::connect(&required_local("QUEUE_URL")).await.unwrap();
        let cache = Cache::connect(&required_local("CACHE_URL"), 1000)
            .await
            .unwrap();
        let provider = Provider::from_config(ProviderConfig::Mock {
            latency: Duration::ZERO,
        })
        .unwrap();
        Engine::new(
            pool,
            provider,
            30,
            15,
            0.8,
            queue,
            cache,
            Metrics::new().unwrap(),
        )
        .unwrap()
    }

    fn required_local(name: &str) -> String {
        let url = std::env::var(name).unwrap();
        assert!(
            url.contains("localhost") || url.contains("127.0.0.1"),
            "{name} must point at this machine"
        );
        url
    }

    fn unique_tenant() -> String {
        format!("score-{}", uuid::Uuid::new_v4().simple())
    }

    async fn stored_rows(engine: &Engine, tenant: &str) -> (i64, i64) {
        let messages: i64 =
            sqlx::query_scalar("SELECT count(*) FROM messages WHERE tenant_id = $1")
                .bind(tenant)
                .fetch_one(&engine.pool)
                .await
                .unwrap();
        let decisions: i64 =
            sqlx::query_scalar("SELECT count(*) FROM decisions WHERE tenant_id = $1")
                .bind(tenant)
                .fetch_one(&engine.pool)
                .await
                .unwrap();
        (messages, decisions)
    }

    async fn wait_until<F, Fut, T>(mut read: F, done: impl Fn(T) -> bool)
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = T>,
    {
        for _ in 0..50 {
            let value = read().await;
            if done(value) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("rows did not reach the expected state");
    }
}
