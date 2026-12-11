//! A caching, publishing client for the whole topic tree.
//!
//! [`TreeClient`] holds one connection. It caches the latest message on every
//! topic its `filters` subscribe, the usage tree and the agent tree's account
//! records alike, and answers [`TreeClient::usage`] and
//! [`TreeClient::accounts`] from that cache without touching the network.
//! [`TreeClient::ready`] says when the cache holds the broker's whole retained
//! view, with no quiet period.
//!
//! It also publishes one publisher-and-host's sessions and account levels
//! into the agent tree, `<prefix>/agents/`. It keeps each live session alive
//! on the broker by itself: a session record is retained with an MQTT 5
//! message-expiry interval of `session_ttl_s` and republished every third of
//! that until [`TreeClient::end_session`], so a publisher that dies leaves
//! nothing behind for longer than the TTL. A client that never calls a
//! publishing method publishes nothing except, with `sync`, its marker.
//!
//! The wire format is specified in the README ("The agent tree"); this module
//! is one implementation of it.
//!
//! TODO(agent-tree-second-publisher-and-reader): `ccc` is the only publisher
//! and nothing reads `session/` or `ended`; the contract is unproven against a
//! second implementation.
//!
//! TODO(usage-events-over-mqtt): no token usage is published here; the token
//! series is only in each host's Claude Code transcripts.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use claude_usage_mqtt_core::{
    AccountSpend, AgentTopics, ParsedAgentTopic, ParsedTopic, SessionRecord, Topics,
    check_keep_alive, is_topic_safe,
};
use jiff::Timestamp;
use rumqttc::v5::mqttbytes::v5::{PubAckReason, PublishProperties};
use rumqttc::v5::mqttbytes::{self, QoS};
use rumqttc::v5::{AsyncClient, Event as MqttEvent, Incoming, Request};
use tokio::sync::{Notify, watch};

use crate::{ClientConfig, ClientError, Event, decode_usage, open, skip_undecodable};

/// The session TTL a publisher gets unless it chooses another.
pub const DEFAULT_SESSION_TTL_S: u32 = 90;

/// The shortest session TTL `connect` accepts: the heartbeat runs every third
/// of it, and two seconds is the shortest period worth a broker round trip.
pub const MIN_SESSION_TTL_S: u32 = 6;

/// How to reach the broker, who is publishing, and what to cache.
#[derive(Debug, Clone)]
pub struct TreeClientConfig {
    /// Host, port, TLS, credentials, `topic_prefix`, `client_id`, keep-alive.
    pub broker: ClientConfig,
    /// The `<pub>` segment: the publishing tool's name. Topic-safe.
    pub publisher: String,
    /// The `<h>` segment. Topic-safe.
    pub host: String,
    /// Message-expiry interval of a session record, in seconds; the heartbeat
    /// period is a third of it. At least [`MIN_SESSION_TTL_S`].
    pub session_ttl_s: u32,
    /// The filters whose messages the client caches, subscribed in this order
    /// at connect and again on every reconnect.
    pub filters: Vec<String>,
    /// Topics whose arrival completes the first view. Each must match the
    /// last filter and no earlier one.
    pub ready_topics: Vec<String>,
    /// Publish a marker to `<p>/agents/<publisher>/<host>/sync` after
    /// subscribing, whose echo also completes the first view. Needs write
    /// access under `<p>/agents/<publisher>/<host>/`.
    pub sync: bool,
}

impl TreeClientConfig {
    /// A config with the default session TTL, no filters, no ready topics and
    /// no sync marker.
    pub fn new(
        broker: ClientConfig,
        publisher: impl Into<String>,
        host: impl Into<String>,
    ) -> Self {
        Self {
            broker,
            publisher: publisher.into(),
            host: host.into(),
            session_ttl_s: DEFAULT_SESSION_TTL_S,
            filters: Vec::new(),
            ready_topics: Vec::new(),
            sync: false,
        }
    }

    fn validate(&self) -> Result<(), ClientError> {
        check_keep_alive(self.broker.keep_alive_s).map_err(ClientError::InvalidConfig)?;
        if !is_topic_safe(&self.publisher) {
            return Err(ClientError::InvalidConfig(format!(
                "publisher {:?} is not topic-safe ([A-Za-z0-9._-]+)",
                self.publisher
            )));
        }
        if !is_topic_safe(&self.host) {
            return Err(ClientError::InvalidConfig(format!(
                "host {:?} is not topic-safe ([A-Za-z0-9._-]+)",
                self.host
            )));
        }
        if self.session_ttl_s < MIN_SESSION_TTL_S {
            return Err(ClientError::InvalidConfig(format!(
                "session_ttl_s = {} is below the minimum of {MIN_SESSION_TTL_S}",
                self.session_ttl_s
            )));
        }
        for topic in &self.ready_topics {
            let only_last = match self.filters.split_last() {
                Some((last, earlier)) => {
                    mqttbytes::matches(topic, last)
                        && !earlier.iter().any(|f| mqttbytes::matches(topic, f))
                }
                None => false,
            };
            if !only_last {
                return Err(ClientError::InvalidConfig(format!(
                    "ready topic {topic:?} must match the last filter and no earlier one"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TreeError {
    /// Anything `UsageClient` can also report: connect, config, transport.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// The broker acknowledged a publish with a failure reason code — in
    /// practice "Not authorized": an ACL does not let this client write under
    /// `<p>/agents/<publisher>/`. `reason` is the code's name.
    #[error("the broker refused a publish ({reason})")]
    Refused { reason: String },
    /// `flush` ran out of time with publishes still unacknowledged.
    #[error("publishes still unacknowledged at the flush deadline")]
    Timeout,
    /// The connection dropped with `count` publishes unacknowledged, and the
    /// reconnect started a new session, which discards them: they never
    /// reached the broker and are not re-sent. Live sessions are republished
    /// on the reconnect; anything else is the caller's to publish again.
    #[error("{count} publish(es) lost with the connection to the broker")]
    Lost { count: u64 },
}

fn invalid(msg: String) -> TreeError {
    TreeError::Client(ClientError::InvalidConfig(msg))
}

/// Publish accounting shared by the caller's side and the event-loop task.
#[derive(Default)]
struct Acks {
    queued: u64,
    acked: u64,
    /// The first failure reason since the last `flush`.
    refused: Option<String>,
    /// Publishes discarded by a reconnect since the last `flush` reported
    /// them. Each is also counted in `acked`, since no PUBACK will come.
    lost: u64,
}

struct Shared {
    topics: AgentTopics,
    usage_topics: Topics,
    ttl_s: u32,
    /// Live sessions by id. A tokio mutex: it is held across the publishes of
    /// a heartbeat and of `end_session`, so a withdrawal is never followed by
    /// a heartbeat that re-creates the record.
    sessions: tokio::sync::Mutex<BTreeMap<String, SessionRecord>>,
    acks: Mutex<Acks>,
    acked: Notify,
    /// Topic → latest payload of everything the filters delivered.
    cache: Mutex<BTreeMap<String, Vec<u8>>>,
    /// True once the first view is complete.
    ready: watch::Sender<bool>,
    /// The `sync` topic, when the client publishes a marker.
    sync_topic: Option<String>,
    /// The payload of the marker published last; its echo completes the view.
    marker: Mutex<Option<Vec<u8>>>,
    /// Numbers each marker, so every one is unique to this client.
    marker_seq: AtomicU64,
    ready_topics: Vec<String>,
}

impl Shared {
    async fn publish(
        &self,
        client: &AsyncClient,
        topic: String,
        retain: bool,
        payload: Vec<u8>,
        expiry_s: Option<u32>,
    ) -> Result<(), TreeError> {
        let props = PublishProperties {
            message_expiry_interval: expiry_s,
            ..Default::default()
        };
        // Counted before it is enqueued, so an acknowledgement can never be
        // seen ahead of its own publish.
        self.acks.lock().unwrap().queued += 1;
        let sent = client
            .publish_with_properties(topic, QoS::AtLeastOnce, retain, payload, props)
            .await;
        if let Err(e) = sent {
            self.acks.lock().unwrap().queued -= 1;
            return Err(TreeError::Client(e.into()));
        }
        Ok(())
    }

    async fn publish_session(
        &self,
        client: &AsyncClient,
        record: &SessionRecord,
    ) -> Result<(), TreeError> {
        let topic = self
            .topics
            .session(&record.publisher, &record.host, &record.id);
        let body = serde_json::to_vec(record).expect("a SessionRecord always serialises");
        self.publish(client, topic, true, body, Some(self.ttl_s))
            .await
    }

    /// Subscribe to the sync topic and publish a fresh marker there. QoS 1,
    /// like the retained data ahead of it: a broker may send a QoS 0 message
    /// ahead of queued QoS 1 ones.
    async fn send_marker(&self, client: &AsyncClient, client_id: &str) -> Result<(), TreeError> {
        let Some(topic) = &self.sync_topic else {
            return Ok(());
        };
        client
            .subscribe(topic.clone(), QoS::AtLeastOnce)
            .await
            .map_err(|e| TreeError::Client(e.into()))?;
        let payload = self.next_marker(client_id);
        self.publish(client, topic.clone(), false, payload, None)
            .await
    }

    /// A marker unique to this client, which from now on is the only one
    /// whose echo completes the view.
    fn next_marker(&self, client_id: &str) -> Vec<u8> {
        let seq = self.marker_seq.fetch_add(1, Ordering::Relaxed);
        let payload = format!("{client_id}:{seq}").into_bytes();
        *self.marker.lock().unwrap() = Some(payload.clone());
        payload
    }

    fn set_ready(&self) {
        self.ready.send_replace(true);
    }

    fn on_publish(&self, topic: String, payload: Vec<u8>) {
        if matches!(
            self.topics.parse(&topic),
            Some(ParsedAgentTopic::Sync { .. })
        ) {
            // Another process of the same publisher and host publishes its
            // own marker here; only this client's latest one counts.
            if self.marker.lock().unwrap().as_deref() == Some(payload.as_slice()) {
                self.set_ready();
            }
            return;
        }
        let is_ready_topic = self.ready_topics.contains(&topic);
        {
            let mut cache = self.cache.lock().unwrap();
            if payload.is_empty() {
                cache.remove(&topic);
            } else {
                cache.insert(topic, payload);
            }
        }
        if is_ready_topic {
            self.set_ready();
        }
    }

    /// [`TreeClient::usage`].
    fn usage(&self) -> Vec<Event> {
        let cache = self.cache.lock().unwrap();
        let mut out = Vec::new();
        for (topic, payload) in cache.iter() {
            if matches!(
                self.usage_topics.parse(topic),
                Some(ParsedTopic::ResetPing { .. })
            ) {
                continue;
            }
            match decode_usage(&self.usage_topics, topic, payload) {
                Ok(Some(ev)) => out.push(ev),
                Ok(None) => {}
                Err(e) => skip_undecodable(&e),
            }
        }
        out
    }

    fn on_puback(&self, reason: PubAckReason) {
        let mut acks = self.acks.lock().unwrap();
        acks.acked += 1;
        if !matches!(
            reason,
            PubAckReason::Success | PubAckReason::NoMatchingSubscribers
        ) && acks.refused.is_none()
        {
            acks.refused = Some(format!("{reason:?}"));
        }
        drop(acks);
        self.acked.notify_waiters();
    }

    fn on_lost(&self, count: u64) {
        let mut acks = self.acks.lock().unwrap();
        acks.acked += count;
        acks.lost += count;
        drop(acks);
        self.acked.notify_waiters();
    }
}

/// The publishes rumqttc holds from a dropped connection. A reconnect whose
/// `ConnAck` has no session present (always, under `clean_start`) discards
/// them unsent.
fn pending_publishes(eventloop: &rumqttc::v5::EventLoop) -> u64 {
    eventloop
        .pending
        .iter()
        .filter(|r| matches!(r, Request::Publish(_)))
        .count() as u64
}

/// One connection to the broker: a cache of everything its filters subscribe,
/// and a publisher into the agent tree as one publisher on one host. Every
/// publish is QoS 1. `put_*` and `end_session` only enqueue; a broker's
/// refusal surfaces from the next [`TreeClient::flush`].
pub struct TreeClient {
    client: AsyncClient,
    shared: Arc<Shared>,
    publisher: String,
    host: String,
    eventloop: tokio::task::JoinHandle<()>,
    heartbeat: tokio::task::JoinHandle<()>,
}

impl Drop for TreeClient {
    fn drop(&mut self) {
        self.eventloop.abort();
        self.heartbeat.abort();
    }
}

impl TreeClient {
    /// Validate the config, connect, and wait for the first `ConnAck`. Then
    /// subscribe to every filter in order, and with `sync` publish the
    /// marker. After that the client reconnects on its own and, on each new
    /// `ConnAck`, re-subscribes every filter, keeping its cache for the
    /// broker's re-delivered retained messages to overwrite, and republishes
    /// every live session.
    pub async fn connect(cfg: TreeClientConfig) -> Result<Self, TreeError> {
        cfg.validate()?;
        let b = &cfg.broker;
        let (client, mut eventloop) = open(b).await?;

        let topics = AgentTopics::new(b.topic_prefix.clone());
        let sync_topic = cfg.sync.then(|| topics.sync(&cfg.publisher, &cfg.host));
        let (ready, _) = watch::channel(false);
        let shared = Arc::new(Shared {
            topics,
            usage_topics: Topics::new(b.topic_prefix.clone()),
            ttl_s: cfg.session_ttl_s,
            sessions: tokio::sync::Mutex::new(BTreeMap::new()),
            acks: Mutex::new(Acks::default()),
            acked: Notify::new(),
            cache: Mutex::new(BTreeMap::new()),
            ready,
            sync_topic,
            marker: Mutex::new(None),
            marker_seq: AtomicU64::new(0),
            ready_topics: cfg.ready_topics.clone(),
        });

        // One SUBSCRIBE per filter, in order: the broker queues each one's
        // retained messages as it handles it, so a later filter's arrive
        // after every earlier one's.
        for f in &cfg.filters {
            client
                .subscribe(f.clone(), QoS::AtLeastOnce)
                .await
                .map_err(|e| TreeError::Client(e.into()))?;
        }
        shared.send_marker(&client, &b.client_id).await?;

        let reconnected = Arc::new(Notify::new());
        let loop_shared = shared.clone();
        let loop_reconnected = reconnected.clone();
        let eventloop = tokio::spawn(async move {
            loop {
                // `pending` changes only inside `poll`, so this is what a
                // new session's `ConnAck` from this poll has discarded.
                let pending = pending_publishes(&eventloop);
                match eventloop.poll().await {
                    Ok(MqttEvent::Incoming(Incoming::PubAck(ack))) => {
                        loop_shared.on_puback(ack.reason);
                    }
                    Ok(MqttEvent::Incoming(Incoming::Publish(p))) => {
                        let topic = String::from_utf8_lossy(&p.topic).to_string();
                        loop_shared.on_publish(topic, p.payload.to_vec());
                    }
                    // Re-subscribing and republishing are the heartbeat
                    // task's: a request from this task could wait on the
                    // request queue only this task drains.
                    Ok(MqttEvent::Incoming(Incoming::ConnAck(ack))) => {
                        if !ack.session_present && pending > 0 {
                            loop_shared.on_lost(pending);
                        }
                        loop_reconnected.notify_one();
                    }
                    Ok(_) => {}
                    // A refused first connection is `connect`'s error. A later
                    // loss reaches the caller as `flush`'s `Lost`; nothing is
                    // printed, since the next poll retries every 200 ms for
                    // as long as the broker is away. Reads keep answering
                    // from the cache meanwhile.
                    Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
                }
            }
        });

        let hb_shared = shared.clone();
        let hb_client = client.clone();
        let filters = cfg.filters.clone();
        let client_id = b.client_id.clone();
        let period = Duration::from_millis(u64::from(cfg.session_ttl_s) * 1000 / 3);
        let heartbeat = tokio::spawn(async move {
            let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            loop {
                let reconnect = tokio::select! {
                    _ = tick.tick() => false,
                    _ = reconnected.notified() => true,
                };
                // Enqueueing fails only for an invalid topic, which
                // validation and topic-safe names rule out, or once the event
                // loop is gone, which only `Drop` does, aborting this task
                // with it.
                if reconnect {
                    for f in &filters {
                        let _ = hb_client.subscribe(f.clone(), QoS::AtLeastOnce).await;
                    }
                    if !*hb_shared.ready.borrow() {
                        let _ = hb_shared.send_marker(&hb_client, &client_id).await;
                    }
                }
                let mut sessions = hb_shared.sessions.lock().await;
                let now = Timestamp::now();
                for record in sessions.values_mut() {
                    record.updated_at = now;
                    let _ = hb_shared.publish_session(&hb_client, record).await;
                }
            }
        });

        Ok(Self {
            client,
            shared,
            publisher: cfg.publisher,
            host: cfg.host,
            eventloop,
            heartbeat,
        })
    }

    /// Resolves once the first view is complete: the client's sync marker has
    /// come back, or a topic of `ready_topics` has arrived. A broker queues a
    /// subscription's retained messages when it handles the SUBSCRIBE, and
    /// delivers a client's messages in the order it queued them, so by then
    /// every retained message of every filter subscribed before the one that
    /// delivered it has arrived. Never resolves when neither signal arrives:
    /// the caller bounds it.
    pub async fn ready(&self) {
        let mut rx = self.shared.ready.subscribe();
        // The sender lives as long as `self`, so the wait ends only on `true`.
        let _ = rx.wait_for(|r| *r).await;
    }

    /// Whether the first view is complete; see [`TreeClient::ready`].
    pub fn is_ready(&self) -> bool {
        *self.shared.ready.borrow()
    }

    /// Every cached usage-tree value, decoded. Never touches the network. An
    /// undecodable payload is skipped with a line on stderr.
    ///
    /// State only: a reset ping is a one-shot event, not retained, and is
    /// never in the result. A consumer that acts on pings reads them as they
    /// arrive, from [`crate::UsageClient::next_event`].
    pub fn usage(&self) -> Vec<Event> {
        self.shared.usage()
    }

    /// Every cached account record of every publisher and host, decoded.
    /// Never touches the network. An undecodable payload is skipped with a
    /// line on stderr.
    pub fn accounts(&self) -> Vec<AccountSpend> {
        let cache = self.shared.cache.lock().unwrap();
        decode_accounts(
            cache
                .iter()
                .filter(|(t, _)| {
                    matches!(
                        self.shared.topics.parse(t),
                        Some(ParsedAgentTopic::Account { .. })
                    )
                })
                .map(|(t, p)| (t.as_str(), p.as_slice())),
        )
    }

    fn check_owner(&self, publisher: &str, host: &str) -> Result<(), TreeError> {
        if publisher != self.publisher || host != self.host {
            return Err(invalid(format!(
                "record is for {publisher}/{host}; this client publishes as {}/{}",
                self.publisher, self.host
            )));
        }
        Ok(())
    }

    fn check_session(&self, record: &SessionRecord) -> Result<(), TreeError> {
        self.check_owner(&record.publisher, &record.host)?;
        if !is_topic_safe(&record.id) {
            return Err(invalid(format!(
                "session id {:?} is not topic-safe ([A-Za-z0-9._-]+)",
                record.id
            )));
        }
        Ok(())
    }

    /// Publish or update a running session: retained, with the expiry
    /// interval. The client republishes it, with a fresh `updated_at`, every
    /// `session_ttl_s / 3` until it is ended.
    pub async fn put_session(&self, record: SessionRecord) -> Result<(), TreeError> {
        self.check_session(&record)?;
        let mut sessions = self.shared.sessions.lock().await;
        self.shared.publish_session(&self.client, &record).await?;
        sessions.insert(record.id.clone(), record);
        Ok(())
    }

    /// Publish the final record on `ended`, withdraw the retained record with
    /// an empty retained payload, and stop its heartbeat. A session never put
    /// gets the `ended` event and the (no-op) withdrawal.
    pub async fn end_session(&self, record: SessionRecord) -> Result<(), TreeError> {
        self.check_session(&record)?;
        let mut sessions = self.shared.sessions.lock().await;
        sessions.remove(&record.id);
        let topics = &self.shared.topics;
        let body = serde_json::to_vec(&record).expect("a SessionRecord always serialises");
        self.shared
            .publish(
                &self.client,
                topics.ended(&self.publisher, &self.host),
                false,
                body,
                None,
            )
            .await?;
        self.shared
            .publish(
                &self.client,
                topics.session(&self.publisher, &self.host, &record.id),
                true,
                Vec::new(),
                None,
            )
            .await
    }

    /// Publish this publisher-and-host's level for one account: retained, no
    /// expiry.
    pub async fn put_account(&self, spend: AccountSpend) -> Result<(), TreeError> {
        self.check_owner(&spend.publisher, &spend.host)?;
        if !is_topic_safe(&spend.account) {
            return Err(invalid(format!(
                "account {:?} is not topic-safe ([A-Za-z0-9._-]+)",
                spend.account
            )));
        }
        let topic = self
            .shared
            .topics
            .account(&self.publisher, &self.host, &spend.account);
        let body = serde_json::to_vec(&spend).expect("an AccountSpend always serialises");
        self.shared
            .publish(&self.client, topic, true, body, None)
            .await
    }

    /// Wait until every publish so far is acknowledged or lost, or `timeout`.
    /// `Err(Refused)` when the broker refused any publish since the last
    /// flush, which this call then forgets; otherwise `Err(Lost)` when a
    /// reconnect discarded publishes since the last flush that reported a
    /// loss, which this call then forgets; otherwise `Err(Timeout)` when
    /// publishes are still unacknowledged at the deadline.
    pub async fn flush(&self, timeout: Duration) -> Result<(), TreeError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.shared.acked.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let acks = self.shared.acks.lock().unwrap();
                if acks.acked >= acks.queued {
                    break;
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                break;
            }
        }
        let mut acks = self.shared.acks.lock().unwrap();
        if let Some(reason) = acks.refused.take() {
            return Err(TreeError::Refused { reason });
        }
        if acks.lost > 0 {
            let count = std::mem::take(&mut acks.lost);
            return Err(TreeError::Lost { count });
        }
        if acks.acked < acks.queued {
            return Err(TreeError::Timeout);
        }
        Ok(())
    }

    /// The publisher this client writes as.
    pub fn publisher(&self) -> &str {
        &self.publisher
    }

    /// The host this client writes as.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Explicit disconnect. Dropping the client also severs the connection
    /// and stops every heartbeat.
    pub async fn disconnect(&self) {
        // Fails only once the event loop is gone, when there is nothing left
        // to disconnect.
        let _ = self.client.disconnect().await;
    }
}

/// Decode account payloads. An empty payload is a retained delete and is not
/// a record; an undecodable one is skipped with a line on stderr.
fn decode_accounts<'a>(latest: impl IntoIterator<Item = (&'a str, &'a [u8])>) -> Vec<AccountSpend> {
    let mut out = Vec::new();
    for (topic, payload) in latest {
        if payload.is_empty() {
            continue;
        }
        match serde_json::from_slice::<AccountSpend>(payload) {
            Ok(spend) => out.push(spend),
            Err(source) => skip_undecodable(&ClientError::BadPayload {
                topic: topic.to_string(),
                source,
            }),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use claude_usage_mqtt_core::AccountKind;

    fn cfg() -> TreeClientConfig {
        TreeClientConfig::new(
            ClientConfig {
                host: "127.0.0.1".into(),
                // Never reached: every case is refused before the connect.
                port: 1,
                tls: false,
                ..ClientConfig::default()
            },
            "ccc",
            "atlas",
        )
    }

    fn rejects(c: TreeClientConfig, needle: &str) {
        match c.validate() {
            Err(ClientError::InvalidConfig(m)) => assert!(m.contains(needle), "{m}"),
            other => panic!("expected InvalidConfig mentioning {needle:?}, got {other:?}"),
        }
    }

    #[test]
    fn config_defaults_and_accepts_the_minimum_ttl() {
        let c = cfg();
        assert_eq!(c.session_ttl_s, DEFAULT_SESSION_TTL_S);
        assert!(c.filters.is_empty());
        assert!(c.ready_topics.is_empty());
        assert!(!c.sync);
        c.validate().unwrap();
        let mut c = cfg();
        c.session_ttl_s = MIN_SESSION_TTL_S;
        c.validate().unwrap();
    }

    #[test]
    fn config_rejects_unsafe_names_short_ttl_and_bad_keep_alive() {
        let mut c = cfg();
        c.publisher = "a/b".into();
        rejects(c, "publisher");
        let mut c = cfg();
        c.publisher = String::new();
        rejects(c, "publisher");
        let mut c = cfg();
        c.host = "my host".into();
        rejects(c, "host");
        let mut c = cfg();
        c.session_ttl_s = MIN_SESSION_TTL_S - 1;
        rejects(c, "session_ttl_s");
        let mut c = cfg();
        c.broker.keep_alive_s = 0;
        assert!(matches!(c.validate(), Err(ClientError::InvalidConfig(_))));
    }

    #[test]
    fn config_accepts_a_ready_topic_only_under_the_last_filter_alone() {
        let a = AgentTopics::new("claude/usage");
        let u = Topics::new("claude/usage");
        let mut filters = vec![a.accounts_filter()];
        filters.extend(u.usage_filters());

        let mut c = cfg();
        c.filters = filters.clone();
        c.ready_topics = vec![u.daemon_status()];
        c.validate().unwrap();

        // Under an earlier filter only.
        let mut c = cfg();
        c.filters = filters.clone();
        c.ready_topics = vec![u.daemon_throttle()];
        rejects(c, "ready topic");

        // Under the last filter, but an earlier one also matches it.
        let mut c = cfg();
        c.filters = vec!["claude/usage/daemon/#".into(), u.daemon_status()];
        c.ready_topics = vec![u.daemon_status()];
        rejects(c, "ready topic");

        // No filters at all.
        let mut c = cfg();
        c.ready_topics = vec![u.daemon_status()];
        rejects(c, "ready topic");
    }

    #[tokio::test]
    async fn connect_refuses_bad_config_before_touching_the_network() {
        let mut c = cfg();
        c.host = "+".into();
        match TreeClient::connect(c).await {
            Err(TreeError::Client(ClientError::InvalidConfig(m))) => assert!(m.contains("host")),
            Err(e) => panic!("expected InvalidConfig, got {e}"),
            Ok(_) => panic!("expected InvalidConfig, got a client"),
        }
    }

    #[test]
    fn decode_accounts_skips_deletes_and_junk() {
        let spend = AccountSpend::new(
            "team",
            AccountKind::ApiKey,
            "ccc",
            "atlas",
            "2026-11",
            1.5,
            Timestamp::from_second(1000).unwrap(),
        );
        let body = serde_json::to_vec(&spend).unwrap();
        let got = decode_accounts([
            (
                "claude/usage/agents/ccc/atlas/account/team",
                body.as_slice(),
            ),
            ("claude/usage/agents/ccc/b/account/team", &[][..]),
            ("claude/usage/agents/ccc/c/account/team", &b"not json"[..]),
        ]);
        assert_eq!(got, vec![spend]);
    }

    fn shared(sync: bool) -> Shared {
        let topics = AgentTopics::new("claude/usage");
        let sync_topic = sync.then(|| topics.sync("ccc", "atlas"));
        Shared {
            topics,
            usage_topics: Topics::new("claude/usage"),
            ttl_s: DEFAULT_SESSION_TTL_S,
            sessions: tokio::sync::Mutex::new(BTreeMap::new()),
            acks: Mutex::new(Acks::default()),
            acked: Notify::new(),
            cache: Mutex::new(BTreeMap::new()),
            ready: watch::channel(false).0,
            sync_topic,
            marker: Mutex::new(Some(b"me:0".to_vec())),
            marker_seq: AtomicU64::new(1),
            ready_topics: vec![Topics::new("claude/usage").daemon_status()],
        }
    }

    #[test]
    fn the_cache_keeps_the_latest_payload_and_drops_a_retained_delete() {
        let s = shared(false);
        let t = "claude/usage/agents/ccc/atlas/account/team".to_string();
        s.on_publish(t.clone(), b"1".to_vec());
        s.on_publish(t.clone(), b"2".to_vec());
        assert_eq!(s.cache.lock().unwrap().get(&t), Some(&b"2".to_vec()));
        s.on_publish(t.clone(), Vec::new());
        assert!(s.cache.lock().unwrap().is_empty());
        assert!(!*s.ready.borrow());
    }

    #[test]
    fn a_ready_topic_completes_the_view() {
        let s = shared(false);
        s.on_publish("claude/usage/daemon/status".into(), b"online".to_vec());
        assert!(*s.ready.borrow());
        assert_eq!(s.cache.lock().unwrap().len(), 1);
    }

    #[test]
    fn only_this_clients_marker_completes_the_view_and_no_marker_is_cached() {
        let s = shared(true);
        let sync = "claude/usage/agents/ccc/atlas/sync".to_string();
        s.on_publish(sync.clone(), b"someone-else:0".to_vec());
        assert!(!*s.ready.borrow());
        s.on_publish(sync, b"me:0".to_vec());
        assert!(*s.ready.borrow());
        assert!(s.cache.lock().unwrap().is_empty());
    }

    #[test]
    fn only_the_latest_marker_completes_the_view() {
        let s = shared(true);
        let sync = "claude/usage/agents/ccc/atlas/sync".to_string();
        let newer = s.next_marker("me");
        assert_eq!(newer, b"me:1");
        s.on_publish(sync.clone(), b"me:0".to_vec());
        assert!(!*s.ready.borrow());
        s.on_publish(sync, newer);
        assert!(*s.ready.borrow());
    }

    #[test]
    fn usage_reads_state_and_never_a_reset_ping() {
        use claude_usage_mqtt_core::{ResetPingPayload, Source};
        let s = shared(false);
        let t = Topics::new("claude/usage");
        let ping = ResetPingPayload {
            profile: "work".into(),
            boundary: Timestamp::from_second(5000).unwrap(),
            fired_at: Timestamp::from_second(5060).unwrap(),
            source: Source::Api,
        };
        s.on_publish(t.reset_ping("work"), serde_json::to_vec(&ping).unwrap());
        s.on_publish(t.daemon_status(), b"online".to_vec());
        let got = s.usage();
        assert_eq!(got.len(), 1, "{got:?}");
        assert!(matches!(&got[0], Event::DaemonStatus(s) if s == "online"));
    }
}
