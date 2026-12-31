//! The messages the stream sends, typed. Decimals are strings, as in the REST API, and times are strings (UTC, RFC 3339).
//!
//! The server may add fields and message types; a field this version does not know is ignored, a message it does not know (or cannot
//! read) is [`Message::Unrecognized`] with what its envelope says and the JSON as it came, so a stream never stops for one. A frame that repeats a JSON key of
//! a type it reads (two `symbol` in one quote) is one it cannot read: which value is meant is not for the SDK to guess, so it is
//! `Unrecognized` too, with the last value of the repeated key in the JSON. An enum answers `Unrecognized(raw)` for a value it
//! does not know.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::models;

/// An enum of the protocol that keeps a value this version does not know, with the text as it came.
macro_rules! open_enum {
    ($(#[$meta:meta])* $name:ident { $($(#[$vmeta:meta])* $variant:ident => $wire:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
        #[non_exhaustive]
        pub enum $name {
            $($(#[$vmeta])* $variant,)+
            /// A value this version of the SDK does not know: the text is kept as it came.
            Unrecognized(String),
        }

        impl $name {
            /// The value as the protocol spells it.
            pub fn as_str(&self) -> &str {
                match self {
                    $(Self::$variant => $wire,)+
                    Self::Unrecognized(value) => value,
                }
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.pad(self.as_str())
            }
        }

        impl Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let value = String::deserialize(deserializer)?;

                Ok(match value.as_str() {
                    $($wire => Self::$variant,)+
                    _ => Self::Unrecognized(value),
                })
            }
        }
    };
}

open_enum! {
    /// The state of one upstream connection of the server (a broker's, or a market data feed's).
    StreamState {
        /// The upstream is being opened.
        Connecting => "connecting",
        /// The upstream works.
        Open => "open",
        /// The upstream dropped and is being opened again.
        Reconnecting => "reconnecting",
        /// The upstream will not come back without a change on your side.
        Closed => "closed",
    }
}

open_enum! {
    /// Why an account or a source is not working.
    FailureReason {
        /// The broker refused the credentials.
        AuthFailed => "auth_failed",
        /// The broker's own connection limit was reached.
        ConnectionLimit => "connection_limit",
        /// The broker's data subscription does not cover it.
        InsufficientSubscription => "insufficient_subscription",
        /// The broker's symbol limit was reached.
        SymbolLimit => "symbol_limit",
        /// The connection is not set up for streaming.
        Misconfigured => "misconfigured",
        /// The broker did not accept a message.
        InvalidMessage => "invalid_message",
        /// The broker's stream failed.
        Upstream => "upstream",
        /// The broker's session is not available.
        SessionUnavailable => "session_unavailable",
        /// Access to the account was revoked.
        AccessRevoked => "access_revoked",
    }
}

open_enum! {
    /// What happened to an order, from its status transition.
    OrderEvent {
        /// The order was created.
        Created => "created",
        /// The order changed.
        Updated => "updated",
        /// The order filled in part.
        PartiallyFilled => "partially_filled",
        /// The order filled completely.
        Filled => "filled",
        /// The order was canceled.
        Canceled => "canceled",
        /// The broker rejected the order.
        Rejected => "rejected",
        /// The order expired.
        Expired => "expired",
        /// Another order replaced it.
        Replaced => "replaced",
    }
}

open_enum! {
    /// Why a snapshot was sent.
    SnapshotReason {
        /// You subscribed.
        Subscribe => "subscribe",
        /// The broker's stream reconnected.
        UpstreamReconnected => "upstream_reconnected",
        /// You sent a resync.
        ClientRequested => "client_requested",
        /// What the credential may stream changed.
        AccessChanged => "access_changed",
    }
}

open_enum! {
    /// Why the server is closing the stream, from a [`Goodbye`].
    GoodbyeReason {
        /// A restart or a deploy: wait `reconnect_after_ms`, then reconnect.
        GoingAway => "going_away",
        /// A newer connection took over.
        Replaced => "replaced",
        /// The session ended: renew sooner next time.
        SessionExpired => "session_expired",
        /// Access was removed: do not reconnect.
        AccessRemoved => "access_removed",
        /// A silent or idle connection: connect again when there is something to watch.
        Idle => "idle",
    }
}

open_enum! {
    /// Whether an account or a source of a subscription can stream now.
    SubscriptionState {
        /// It streams.
        Active => "active",
        /// It cannot stream now; see `reason`.
        Unavailable => "unavailable",
    }
}

open_enum! {
    /// Whether a position is long or short.
    Side {
        /// Profits when the price rises.
        Long => "long",
        /// Profits when the price falls.
        Short => "short",
    }
}

/// What this session may hold open.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Limits {
    /// Subscriptions open at once.
    pub max_subscriptions: u64,
    /// Symbols across all subscriptions (the market endpoint only).
    pub max_symbols: u64,
    /// The largest message a client may send.
    pub max_message_bytes: u64,
}

/// One connection account the credential may stream, with the channels this endpoint carries for it.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StreamAccount {
    /// The `id` of the connection account.
    pub connection_account_id: String,
    /// `paper` or `live`.
    pub mode: models::TradingMode,
    /// The broker the user sees, such as `topstep`.
    pub broker_slug: String,
    /// The platform that carries the stream, such as `projectx` for `topstep`.
    pub platform_broker_slug: String,
    /// What the credential may stream on this account, as this endpoint carries it.
    #[serde(default)]
    pub channels: Vec<models::StreamChannel>,
}

/// A market data feed TradersPost streams itself.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StreamSource {
    /// Its id, such as `massive`.
    pub source: String,
    /// What the credential may stream from it.
    #[serde(default)]
    pub channels: Vec<models::StreamChannel>,
}

/// The first message of every connection.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Hello {
    /// When the server sent it.
    pub ts: String,
    /// Always `traderspost.stream.v1`.
    #[serde(default)]
    pub protocol: String,
    /// Identifies the session: quote it in a support request.
    pub session_id: String,
    /// When the session ends unless it is renewed (the client renews it by itself).
    pub expires_at: String,
    /// The pace of the heartbeat, in milliseconds.
    #[serde(default)]
    pub heartbeat_interval_ms: u64,
    /// What this session may hold open.
    pub limits: Limits,
    /// The accounts the credential may stream.
    #[serde(default)]
    pub accounts: Vec<StreamAccount>,
    /// The market data feeds the credential may take quotes and bars from.
    #[serde(default)]
    pub sources: Vec<StreamSource>,
}

/// A symbol the server did not subscribe.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct RejectedSymbol {
    /// The symbol as it was sent.
    pub symbol: String,
    /// Why, such as `invalid_symbol`.
    pub code: String,
}

/// One account of a subscription, with its state.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct SubscribedAccount {
    /// The `id` of the connection account.
    pub connection_account_id: String,
    /// `paper` or `live`.
    pub mode: models::TradingMode,
    /// The broker the user sees.
    pub broker_slug: String,
    /// The platform that carries the stream.
    pub platform_broker_slug: String,
    /// Whether the account can stream now.
    pub state: SubscriptionState,
    /// Why it cannot.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<FailureReason>,
}

/// One source of a subscription, with its state.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct SubscribedSource {
    /// The source's id.
    pub source: String,
    /// Whether the source can stream now.
    pub state: SubscriptionState,
    /// Why it cannot.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<FailureReason>,
}

/// The answer to a subscribe.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Subscribed {
    /// When the server sent it.
    pub ts: String,
    /// The `id` of the subscribe this answers (the id [`StreamControl::subscribe`](super::StreamControl::subscribe) returned).
    pub id: String,
    /// The server's id of the subscription, listed in `subscriptions` of its events.
    pub subscription_id: String,
    /// The channels the subscription covers.
    #[serde(default)]
    pub channels: Vec<models::StreamChannel>,
    /// The accounts, each with its state.
    #[serde(default)]
    pub accounts: Vec<SubscribedAccount>,
    /// Symbols that were not subscribed.
    #[serde(default)]
    pub rejected_symbols: Vec<RejectedSymbol>,
    /// The pacing of the quotes, when one was asked for.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_interval_ms: Option<u64>,
    /// The sources, each with its state.
    #[serde(default)]
    pub sources: Vec<SubscribedSource>,
}

/// A subscription ended.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Unsubscribed {
    /// When the server sent it.
    pub ts: String,
    /// The `id` of the unsubscribe this answers; absent when the server ended the subscription itself.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// The subscription that ended.
    pub subscription_id: String,
}

/// The answer to a modify.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Modified {
    /// When the server sent it.
    pub ts: String,
    /// The `id` of the modify this answers.
    pub id: String,
    /// The subscription that changed.
    pub subscription_id: String,
    /// Symbols that were not subscribed.
    #[serde(default)]
    pub rejected_symbols: Vec<RejectedSymbol>,
    /// Accounts that were added, with their state.
    #[serde(default)]
    pub accounts: Vec<SubscribedAccount>,
}

/// The session was renewed.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Reauthorized {
    /// When the server sent it.
    pub ts: String,
    /// The new end of the session.
    pub expires_at: String,
}

/// The answer to a ping.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Pong {
    /// When the server sent it; absent when the edge answered.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
    /// The `id` of the ping.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

/// Whose a message is: a connection account in one mode (`connection_account_id`, `mode` and the broker slugs are set), a market data
/// source (`source` is set) or your TradersPost account (`account_id` is set).
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StreamContext {
    /// The `id` of the connection account.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection_account_id: Option<String>,
    /// `paper` or `live`.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<models::TradingMode>,
    /// The broker the user sees.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub broker_slug: Option<String>,
    /// The platform that carries the stream.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub platform_broker_slug: Option<String>,
    /// The market data source, such as `massive`.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// The id of your TradersPost account.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
}

/// The data of a quote event.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct QuoteData {
    /// The quote.
    pub quote: models::Quote,
}

/// The latest quote of a symbol (conflated).
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct QuoteEvent {
    /// When the server sent it.
    pub ts: String,
    /// The subscriptions this frame is for.
    #[serde(default)]
    pub subscriptions: Vec<String>,
    /// The account the quote is for, or the market data source.
    pub context: StreamContext,
    /// Always `quotes`.
    pub channel: models::StreamChannel,
    /// What happened, when the server names it: always `None` today.
    pub event: Option<String>,
    /// When the source says it happened; `None` when it does not say.
    pub occurred_at: Option<String>,
    /// The quote, in `quote`.
    pub data: QuoteData,
}

/// A bar of the stream: the REST bar, the series it belongs to and whether it is over.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StreamBar {
    /// The symbol as TradersPost reads it.
    pub symbol: String,
    /// How long the bar is.
    pub timeframe: models::BarTimeframe,
    /// The hours the series covers: `Regular` or `Extended` for stocks, `Continuous` for every other market.
    pub session: models::bar_list::Session,
    /// The bar, as `client.bars().list(..)` answers it.
    #[serde(flatten)]
    pub bar: models::Bar,
    /// False while the bar is forming.
    pub closed: bool,
}

/// The data of a bar event.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct BarData {
    /// The bar and its series.
    pub bar: StreamBar,
}

/// A candlestick bar, forming or closed. It is the whole bar: replace the one you hold with the same `time`. A closed bar can be sent
/// again, corrected. Bars missed while disconnected are not sent again: read them with `client.bars()` after the next [`Hello`].
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct BarEvent {
    /// When the server sent it.
    pub ts: String,
    /// The subscriptions this frame is for.
    #[serde(default)]
    pub subscriptions: Vec<String>,
    /// The account whose broker the bar came from, or the market data source.
    pub context: StreamContext,
    /// Always `bars`.
    pub channel: models::StreamChannel,
    /// What happened, when the server names it: always `None` today.
    pub event: Option<String>,
    /// When the source says it happened; `None` when it does not say.
    pub occurred_at: Option<String>,
    /// The bar and its series, in `bar`.
    pub data: BarData,
}

/// How the upstream of a channel stands.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StreamStatus {
    /// Its state.
    pub state: StreamState,
    /// Why it is not open; `None` when it is, and when no reason is known.
    pub reason: Option<FailureReason>,
    /// When it entered this state.
    pub since: String,
}

/// The data of a status event.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StatusData {
    /// How the channel stands.
    pub status: StreamStatus,
}

/// The health of the upstream of one channel, for whoever `context` names: a connection account, a market data source
/// (`context.source`) or, for a channel of app events, your TradersPost account (`context.account_id`). While a channel of app events is
/// not open, events are not being received, and none of them is sent later.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StatusEvent {
    /// When the server sent it.
    pub ts: String,
    /// The subscriptions this frame is for.
    #[serde(default)]
    pub subscriptions: Vec<String>,
    /// Whose upstream it is.
    pub context: StreamContext,
    /// The channel whose upstream this is.
    pub channel: models::StreamChannel,
    /// What happened, when the server names it: always `None` today.
    pub event: Option<String>,
    /// When it entered this state, the same as `data.status.since`.
    pub occurred_at: Option<String>,
    /// How the channel stands, in `status`.
    pub data: StatusData,
}

/// An account whose access ended.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct AccessRemoved {
    /// The `id` of the connection account.
    pub connection_account_id: String,
    /// `paper` or `live`.
    pub mode: models::TradingMode,
    /// Why, such as `access_removed`.
    pub reason: String,
}

/// What changed in what the credential may stream.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StreamAccess {
    /// Accounts the credential may now stream.
    #[serde(default)]
    pub added: Vec<StreamAccount>,
    /// Accounts it may no longer stream.
    #[serde(default)]
    pub removed: Vec<AccessRemoved>,
    /// A hash of what the credential may stream: compare it for equality only.
    #[serde(default)]
    pub grant_version: u64,
}

/// The data of an access change.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct AccessData {
    /// What changed.
    pub access: StreamAccess,
}

/// The accounts the credential may stream changed. It is about the whole connection: `subscriptions` is empty, and `context`, `channel`,
/// `event` and `occurred_at` are `None`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct AccessChanged {
    /// When the server sent it.
    pub ts: String,
    /// Empty: it is for no subscription in particular.
    #[serde(default)]
    pub subscriptions: Vec<String>,
    /// Always `None` today: it is about the credential.
    pub context: Option<StreamContext>,
    /// Always `None` today.
    pub channel: Option<models::StreamChannel>,
    /// What happened, when the server names it: always `None` today.
    pub event: Option<String>,
    /// When it happened; `None` when the server does not say.
    pub occurred_at: Option<String>,
    /// What changed, in `access`.
    pub data: AccessData,
}

/// One field a command was refused for.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct ErrorDetail {
    /// The field at fault.
    pub field: String,
    /// What is wrong with it.
    pub message: String,
}

/// A command was refused. The stream stays open.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct ServerError {
    /// When the server sent it.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
    /// The `id` of the command that was refused.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// What to branch on, such as `validation_failed` or `wrong_endpoint`; ignore a code you do not know.
    pub code: String,
    /// A sentence for a person.
    pub message: String,
    /// The fields at fault.
    #[serde(default)]
    pub errors: Vec<ErrorDetail>,
}

/// The server is closing the stream. The client reconnects by itself unless the reason says not to.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Goodbye {
    /// When the server sent it.
    pub ts: String,
    /// Why.
    pub reason: GoodbyeReason,
    /// How long to wait before reconnecting, when the server says.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reconnect_after_ms: Option<u64>,
}

/// The execution that caused an order change.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Fill {
    /// The broker's id of the execution, when it gives one.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    /// How much this fill filled.
    pub quantity: String,
    /// The price of this fill.
    pub price: String,
}

/// The order after a change, and the fill that caused it.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct OrderUpdate {
    /// The complete order, as REST shows it. For an order sized in money `quantity` is `"0"` until it fills.
    pub order: Box<models::Order>,
    /// The execution that caused the change; `None` when nothing filled.
    pub fill: Option<Fill>,
}

/// An order changed: the complete order after the change, and the fill that caused it.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct OrderMessage {
    /// When the server sent it.
    pub ts: String,
    /// The subscriptions this frame is for.
    #[serde(default)]
    pub subscriptions: Vec<String>,
    /// The connection account the order is on.
    pub context: StreamContext,
    /// Always `orders`.
    pub channel: models::StreamChannel,
    /// What happened to the order.
    pub event: OrderEvent,
    /// When the broker says it happened; `None` when it does not say.
    pub occurred_at: Option<String>,
    /// Strictly increasing per stream (account, mode, channel): a gap means a missed event, so send a resync.
    pub seq: u64,
    /// The order after the change, and the fill that caused it.
    pub data: OrderUpdate,
}

/// What changed about one position.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct PositionChange {
    /// The symbol as TradersPost reads it.
    pub symbol: String,
    /// The asset class, such as `us_equity`.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_class: Option<String>,
    /// `long` or `short`.
    pub side: Side,
    /// The size, negative for a short. A decimal string.
    pub quantity: String,
    /// True when the position is closed.
    pub closed: bool,
    /// The average price it was entered at, when the broker says.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub average_entry_price: Option<String>,
}

/// The data of a position event.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct PositionData {
    /// The position after the change.
    pub position: PositionChange,
}

/// A position changed.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct PositionMessage {
    /// When the server sent it.
    pub ts: String,
    /// The subscriptions this frame is for.
    #[serde(default)]
    pub subscriptions: Vec<String>,
    /// The connection account the position is on.
    pub context: StreamContext,
    /// Always `positions`.
    pub channel: models::StreamChannel,
    /// What happened, when the server names it: always `None` today.
    pub event: Option<String>,
    /// When the broker says it happened; `None` when it does not say.
    pub occurred_at: Option<String>,
    /// Strictly increasing per stream: a gap means a missed event.
    pub seq: u64,
    /// The position after the change, in `position`.
    pub data: PositionData,
}

/// The items of a snapshot: the list that `data` holds under the name of the channel.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum SnapshotData {
    /// The orders of the account (`channel` is `orders`).
    Orders(Vec<models::Order>),
    /// The positions of the account (`channel` is `positions`); a short has a negative quantity.
    Positions(Vec<models::Position>),
    /// The data of a channel this version does not know, as it came.
    Unrecognized(serde_json::Map<String, Value>),
}

impl Serialize for SnapshotData {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            SnapshotData::Orders(orders) => serializer.collect_map([("orders", orders)]),
            SnapshotData::Positions(positions) => serializer.collect_map([("positions", positions)]),
            SnapshotData::Unrecognized(data) => data.serialize(serializer),
        }
    }
}

/// The full state of the orders or the positions of one account. Replace what you hold with it; a large state comes in `parts` that
/// share one `seq` and are whole when all have arrived.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Snapshot {
    /// When the server sent it.
    pub ts: String,
    /// The subscription it is for (one id).
    pub subscriptions: Vec<String>,
    /// The connection account the state is of.
    pub context: StreamContext,
    /// Which channel this is the state of: `orders` or `positions`.
    pub channel: models::StreamChannel,
    /// What happened, when the server names it: always `None` today.
    pub event: Option<String>,
    /// When the source says it happened: always `None` today (`as_of` says when the state was read).
    pub occurred_at: Option<String>,
    /// Events continue from this `seq`.
    pub seq: u64,
    /// When the state was read.
    pub as_of: String,
    /// Why it was sent.
    pub reason: SnapshotReason,
    /// Which chunk this is, from 1.
    pub part: u32,
    /// How many chunks there are.
    pub parts: u32,
    /// The items of this chunk.
    pub data: SnapshotData,
}

impl Serialize for Snapshot {
    /// The message as the protocol sends it (`type` and the items in `data`), so what is read can be forwarded as it is.
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;

        let mut map = serializer.serialize_map(Some(13))?;
        map.serialize_entry("type", "snapshot")?;
        map.serialize_entry("ts", &self.ts)?;
        map.serialize_entry("subscriptions", &self.subscriptions)?;
        map.serialize_entry("context", &self.context)?;
        map.serialize_entry("channel", &self.channel)?;
        map.serialize_entry("event", &self.event)?;
        map.serialize_entry("occurred_at", &self.occurred_at)?;
        map.serialize_entry("seq", &self.seq)?;
        map.serialize_entry("as_of", &self.as_of)?;
        map.serialize_entry("reason", &self.reason)?;
        map.serialize_entry("part", &self.part)?;
        map.serialize_entry("parts", &self.parts)?;
        map.serialize_entry("data", &self.data)?;
        map.end()
    }
}

#[derive(Deserialize)]
struct RawSnapshot<T> {
    ts: String,
    #[serde(default)]
    subscriptions: Vec<String>,
    context: StreamContext,
    channel: models::StreamChannel,
    event: Option<String>,
    occurred_at: Option<String>,
    seq: u64,
    as_of: String,
    reason: SnapshotReason,
    part: u32,
    parts: u32,
    data: T,
}

#[derive(Deserialize)]
struct RawOrders {
    orders: Vec<models::Order>,
}

#[derive(Deserialize)]
struct RawPositions {
    positions: Vec<models::Position>,
}

impl Snapshot {
    /// Reads a snapshot of the given `channel` (the frame names it, `peek` reads it first), the items straight into their types.
    fn from_str(text: &str, channel: &str) -> Result<Snapshot, serde_json::Error> {
        match channel {
            "orders" => {
                let raw: RawSnapshot<RawOrders> = serde_json::from_str(text)?;
                Ok(raw.into_snapshot(|data| SnapshotData::Orders(data.orders)))
            }
            "positions" => {
                let raw: RawSnapshot<RawPositions> = serde_json::from_str(text)?;
                Ok(raw.into_snapshot(|data| SnapshotData::Positions(data.positions)))
            }
            _ => {
                let raw: RawSnapshot<serde_json::Map<String, Value>> = serde_json::from_str(text)?;
                Ok(raw.into_snapshot(SnapshotData::Unrecognized))
            }
        }
    }
}

impl<T> RawSnapshot<T> {
    fn into_snapshot(self, data: impl FnOnce(T) -> SnapshotData) -> Snapshot {
        Snapshot {
            ts: self.ts,
            subscriptions: self.subscriptions,
            context: self.context,
            channel: self.channel,
            event: self.event,
            occurred_at: self.occurred_at,
            seq: self.seq,
            as_of: self.as_of,
            reason: self.reason,
            part: self.part,
            parts: self.parts,
            data: data(self.data),
        }
    }
}

/// The ids of a signal, to read it from REST.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StreamSignal {
    /// The id of the signal.
    pub id: String,
    /// The id of the webhook that received it.
    pub webhook_id: String,
}

/// The ids and the status of a trade, to read it from REST.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StreamTrade {
    /// The id of the trade.
    pub id: String,
    /// The id of the strategy subscription the trade is of.
    pub subscription_id: String,
    /// The id of the strategy.
    pub strategy_id: String,
    /// The status of the trade.
    pub status: String,
}

/// What changed in the saved Analytics results.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StreamAnalytics {
    /// The id of your TradersPost account: the event is about all its results.
    pub id: String,
}

/// The data of an app event: the object its type names. One of a kind added later is in `raw`, under its own name.
#[derive(Clone, Debug, Deserialize)]
#[serde(from = "serde_json::Map<String, Value>")]
#[non_exhaustive]
pub struct AppEventData {
    /// The signal of a `signal` event.
    pub signal: Option<StreamSignal>,
    /// The trade of a `trade` event.
    pub trade: Option<StreamTrade>,
    /// What an `analytics` event is about.
    pub analytics: Option<StreamAnalytics>,
    /// The data as it came, with every member and field.
    pub raw: serde_json::Map<String, Value>,
}

impl From<serde_json::Map<String, Value>> for AppEventData {
    fn from(raw: serde_json::Map<String, Value>) -> Self {
        AppEventData { signal: member(&raw, "signal"), trade: member(&raw, "trade"), analytics: member(&raw, "analytics"), raw }
    }
}

impl Serialize for AppEventData {
    /// The data as it came.
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.raw.serialize(serializer)
    }
}

/// A member of an object as its type, `None` when it is missing, null or of another shape.
fn member<T: serde::de::DeserializeOwned>(object: &serde_json::Map<String, Value>, name: &str) -> Option<T> {
    object.get(name).and_then(|value| T::deserialize(value).ok())
}

/// Something that happened on your TradersPost account, such as a signal or a trade (the events endpoint, `stream:events`).
///
/// A kind of event added later is read the same way, so `kind`, `channel` and `event` are text. `data` holds the ids of what the
/// event is about (`data.signal`, `data.trade`, or `data.raw` for any kind): read the object from REST when you need more. Missed events are not replayed, and one can arrive twice: drop a
/// repeat by its `event_id`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct AppEvent {
    /// The `type` of the protocol: what the event is about, such as `signal` or `trade`.
    #[serde(rename = "type")]
    pub kind: String,
    /// When the server sent it.
    #[serde(default)]
    pub ts: String,
    /// The subscriptions this frame is for.
    #[serde(default)]
    pub subscriptions: Vec<String>,
    /// Your TradersPost account (`context.account_id`).
    pub context: StreamContext,
    /// The channel it came on, such as `signals` or `trades`.
    pub channel: String,
    /// What happened, such as `created` or `submitted`.
    pub event: String,
    /// The id of this event, the same if it arrives again.
    pub event_id: String,
    /// When it happened; `None` when the server does not say.
    pub occurred_at: Option<String>,
    /// What the event is about.
    pub data: AppEventData,
}

/// A message this version does not know, or cannot read. What it says of the envelope every event has is here; each field is `None` when
/// the message has none, as one that is not an event.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct UnrecognizedMessage {
    /// The `type` of the protocol.
    pub kind: Option<String>,
    /// When the server sent it.
    pub ts: Option<String>,
    /// The subscriptions it is for; empty when it is about the whole connection.
    pub subscriptions: Option<Vec<String>>,
    /// Whose it is.
    pub context: Option<StreamContext>,
    /// The channel it came on.
    pub channel: Option<String>,
    /// What happened.
    pub event: Option<String>,
    /// When the source says it happened.
    pub occurred_at: Option<String>,
    /// What it is about: an object of named objects or lists.
    pub data: Option<Value>,
    /// The whole message as it came; the text itself when it is not JSON.
    pub raw: Value,
}

impl From<Value> for UnrecognizedMessage {
    fn from(raw: Value) -> Self {
        fn read<T: serde::de::DeserializeOwned>(raw: &Value, name: &str) -> Option<T> {
            raw.as_object().and_then(|object| member(object, name))
        }

        UnrecognizedMessage {
            kind: read(&raw, "type"),
            ts: read(&raw, "ts"),
            subscriptions: read(&raw, "subscriptions"),
            context: read(&raw, "context"),
            channel: read(&raw, "channel"),
            event: read(&raw, "event"),
            occurred_at: read(&raw, "occurred_at"),
            data: raw.get("data").filter(|data| !data.is_null()).cloned(),
            raw,
        }
    }
}

/// A message of the stream.
///
/// Match the ones you use and leave the rest to `_`: the enum is `#[non_exhaustive]`, so a message type added later is not a breaking
/// change, and one this version does not know arrives as [`Message::Unrecognized`] with its envelope and its JSON.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Message {
    /// The first message of every connection (the client subscribes after it, by itself).
    Hello(Hello),
    /// A subscription was accepted.
    Subscribed(Subscribed),
    /// A subscription ended.
    Unsubscribed(Unsubscribed),
    /// A subscription changed.
    Modified(Modified),
    /// The session was renewed (the client does it by itself).
    Reauthorized(Reauthorized),
    /// The answer to a heartbeat.
    Pong(Pong),
    /// A quote.
    Quote(QuoteEvent),
    /// A candlestick bar, forming or closed.
    Bar(BarEvent),
    /// The upstream of an account, a market data source or your app events changed state.
    Status(StatusEvent),
    /// The accounts the credential may stream changed.
    AccessChanged(AccessChanged),
    /// A command was refused.
    Error(ServerError),
    /// The server is closing the stream.
    Goodbye(Goodbye),
    /// An order changed.
    Order(OrderMessage),
    /// A position changed.
    Position(PositionMessage),
    /// The full state of the orders or the positions of an account.
    Snapshot(Snapshot),
    /// Something that happened on your TradersPost account: a signal, a trade, or a kind added later.
    AppEvent(AppEvent),
    /// A message this version does not know, or cannot read (a frame that repeats a JSON key of its type included), as it came.
    Unrecognized(UnrecognizedMessage),
}

impl Message {
    /// The `type` of the protocol: `quote`, `bar`, `order`, `status`, `trade`, ... (what an unrecognized message says, or empty).
    pub fn kind(&self) -> &str {
        match self {
            Message::Hello(_) => "hello",
            Message::Subscribed(_) => "subscribed",
            Message::Unsubscribed(_) => "unsubscribed",
            Message::Modified(_) => "modified",
            Message::Reauthorized(_) => "reauthorized",
            Message::Pong(_) => "pong",
            Message::Quote(_) => "quote",
            Message::Bar(_) => "bar",
            Message::Status(_) => "status",
            Message::AccessChanged(_) => "access.changed",
            Message::Error(_) => "error",
            Message::Goodbye(_) => "goodbye",
            Message::Order(_) => "order",
            Message::Position(_) => "position",
            Message::Snapshot(_) => "snapshot",
            Message::AppEvent(event) => &event.kind,
            Message::Unrecognized(message) => message.kind.as_deref().unwrap_or_default(),
        }
    }

    /// Reads a text frame. Never fails: what is not a message this version knows is [`Message::Unrecognized`].
    ///
    /// The frame is parsed once, straight into its type: only the `type` (and a snapshot's `channel`) is read first, borrowed from the text.
    /// The generic JSON of [`Message::Unrecognized`] is built only when the frame is not a known message.
    pub(crate) fn parse(text: &str) -> Message {
        Message::read(text).unwrap_or_else(|| Message::unrecognized(text))
    }

    fn read(text: &str) -> Option<Message> {
        fn typed<'a, T: Deserialize<'a>>(text: &'a str, wrap: fn(T) -> Message) -> Option<Message> {
            serde_json::from_str(text).ok().map(wrap)
        }

        let head: Head = serde_json::from_str(text).ok()?;

        match head.kind.as_ref() {
            "hello" => typed(text, Message::Hello),
            "subscribed" => typed(text, Message::Subscribed),
            "unsubscribed" => typed(text, Message::Unsubscribed),
            "modified" => typed(text, Message::Modified),
            "reauthorized" => typed(text, Message::Reauthorized),
            "pong" => typed(text, Message::Pong),
            "quote" => typed(text, Message::Quote),
            "bar" => typed(text, Message::Bar),
            "status" => typed(text, Message::Status),
            "access.changed" => typed(text, Message::AccessChanged),
            "error" => typed(text, Message::Error),
            "goodbye" => typed(text, Message::Goodbye),
            "order" => typed(text, Message::Order),
            "position" => typed(text, Message::Position),
            "snapshot" => Snapshot::from_str(text, head.channel.as_ref()?).ok().map(Message::Snapshot),
            // No other message claims the frame: it is an app event when it has the fields of one, whatever its type.
            _ => serde_json::from_str::<AppEvent>(text).ok().filter(|event| event.context.account_id.is_some()).map(Message::AppEvent),
        }
    }

    fn unrecognized(text: &str) -> Message {
        Message::Unrecognized(serde_json::from_str::<Value>(text).unwrap_or_else(|_| Value::String(text.to_owned())).into())
    }
}

/// What is read of a frame before its type: the `type`, and the `channel` a snapshot is of. Anything else is skipped, not built.
#[derive(Deserialize)]
struct Head<'a> {
    #[serde(rename = "type", borrow, default, deserialize_with = "text_or_nothing")]
    kind: std::borrow::Cow<'a, str>,
    #[serde(borrow, default, deserialize_with = "text_or_none")]
    channel: Option<std::borrow::Cow<'a, str>>,
}

/// A `type` that is not text reads as no type (the frame is then unrecognized, as before).
fn text_or_nothing<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<std::borrow::Cow<'de, str>, D::Error> {
    Ok(text_or_none(deserializer)?.unwrap_or_default())
}

/// A `channel` that is not text reads as none.
fn text_or_none<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<std::borrow::Cow<'de, str>>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Text<'a> {
        #[serde(borrow)]
        Text(std::borrow::Cow<'a, str>),
        Other(serde::de::IgnoredAny),
    }

    Ok(match Text::deserialize(deserializer)? {
        Text::Text(text) => Some(text),
        Text::Other(_) => None,
    })
}

impl Serialize for Message {
    /// The message as the protocol sends it, `type` included, so a relay can forward what it reads without converting it. A message
    /// this version does not know is written as it came.
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::Error;

        fn tagged<T: Serialize, E: Error>(kind: &str, inner: &T) -> Result<Value, E> {
            let mut value = serde_json::to_value(inner).map_err(E::custom)?;

            if let Value::Object(map) = &mut value {
                map.insert("type".to_owned(), Value::String(kind.to_owned()));
            }

            Ok(value)
        }

        let value = match self {
            Message::Hello(inner) => tagged("hello", inner)?,
            Message::Subscribed(inner) => tagged("subscribed", inner)?,
            Message::Unsubscribed(inner) => tagged("unsubscribed", inner)?,
            Message::Modified(inner) => tagged("modified", inner)?,
            Message::Reauthorized(inner) => tagged("reauthorized", inner)?,
            Message::Pong(inner) => tagged("pong", inner)?,
            Message::Quote(inner) => tagged("quote", inner)?,
            Message::Bar(inner) => tagged("bar", inner)?,
            Message::Status(inner) => tagged("status", inner)?,
            Message::AccessChanged(inner) => tagged("access.changed", inner)?,
            Message::Error(inner) => tagged("error", inner)?,
            Message::Goodbye(inner) => tagged("goodbye", inner)?,
            Message::Order(inner) => tagged("order", inner)?,
            Message::Position(inner) => tagged("position", inner)?,
            Message::Snapshot(inner) => return inner.serialize(serializer),
            Message::AppEvent(inner) => return inner.serialize(serializer),
            Message::Unrecognized(message) => return message.raw.serialize(serializer),
        };

        value.serialize(serializer)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::{FailureReason, Message, SnapshotData, StreamState};

    // Frames of the real gateway (the contract tests replay the whole set through a stream).
    const HELLO: &str = r#"{"type":"hello","protocol":"traderspost.stream.v1","session_id":"ses_00000000000000000001","expires_at":"2026-12-20T13:18:37.178Z","heartbeat_interval_ms":25000,"limits":{"max_connections":2,"max_subscriptions":25,"max_symbols":100,"max_message_bytes":16384},"accounts":[{"connection_account_id":"00000000-0000-4000-8000-000000000001","mode":"paper","broker_slug":"alpaca","platform_broker_slug":"alpaca","channels":["orders","positions"]}],"sources":[],"ts":"2026-12-20T13:03:37.178Z"}"#;
    const ORDERS: &str = r#"{"type":"snapshot","subscriptions":["sub_1"],"context":{"connection_account_id":"00000000-0000-4000-8000-000000000001","mode":"paper","broker_slug":"alpaca","platform_broker_slug":"alpaca"},"channel":"orders","event":null,"occurred_at":null,"seq":1,"as_of":"2026-12-20T13:03:37.398Z","reason":"subscribe","part":1,"parts":1,"data":{"orders":[{"id":"00000000-0000-4000-8000-000000000003","symbol":"BTC-USD","asset_class":"crypto","side":"buy","instruction":"buy","type":"limit","status":"new","quantity":"0.001","filled_quantity":"0","notional":null,"estimated_quantity":null,"limit_price":"46472.3","stop_price":null,"trail_type":null,"trail_price":null,"trail_percent":null,"time_in_force":"gtc","good_until_date":null,"extended_hours":false,"client_order_id":"00000000-0000-4000-8000-000000000004","order_class":"simple","underlying_symbol":null,"strike_price":null,"option_type":null,"expiration_date":null,"average_fill_price":null,"fees":null,"fee_currency":null,"reject_reason":null,"parent_order_id":null,"replaces":"00000000-0000-4000-8000-000000000005","replaced_by":null,"created_at":"2026-12-20T13:02:29.162Z","submitted_at":"2026-12-20T13:02:29.215Z","filled_at":null,"expired_at":null,"canceled_at":null,"failed_at":null,"replaced_at":null,"legs":[]}]},"ts":"2026-12-20T13:03:37.398Z"}"#;
    const POSITIONS: &str = r#"{"type":"snapshot","subscriptions":["sub_1"],"context":{"connection_account_id":"00000000-0000-4000-8000-000000000001","mode":"paper","broker_slug":"alpaca","platform_broker_slug":"alpaca"},"channel":"positions","event":null,"occurred_at":null,"seq":1,"as_of":"2026-12-20T13:03:37.398Z","reason":"subscribe","part":1,"parts":1,"data":{"positions":[{"symbol":"BTC-USD","asset_class":"crypto","side":"long","quantity":"0.001995","average_entry_price":"46533.561","current_price":null,"underlying_symbol":null,"strike_price":null,"option_type":null,"expiration_date":null,"unrealized_pl":"-0.021268","market_value":"92.813186","cost_basis":"92.834454","lastday_price":null,"unrealized_intraday_pl":null,"value_currency":"USD","point_value":"1","min_move":"0.01","asset_id":"BTC-USD","ticker_id":null}]},"ts":"2026-12-20T13:03:37.398Z"}"#;
    const QUOTE: &str = r#"{"type":"quote","subscriptions":["sub_1"],"context":{"connection_account_id":"00000000-0000-4000-8000-000000000002","mode":"live","broker_slug":"crypto-com","platform_broker_slug":"crypto-com"},"channel":"quotes","event":null,"occurred_at":"2026-12-20T13:03:38.060Z","data":{"quote":{"symbol":"BTC-USD","asset_class":"crypto","bid":"46523.05","ask":"46523.06","last":"46527","mark":null,"quoted_at":"2026-12-20T13:03:38.060Z","status":"realtime","source":"Crypto.com","point_value":"1","min_move":"0.01","base_min_move":null,"account_conversion":null}},"ts":"2026-12-20T13:03:38.175Z"}"#;
    const BAR: &str = r#"{"type":"bar","subscriptions":["sub_1"],"context":{"connection_account_id":"00000000-0000-4000-8000-000000000002","mode":"live","broker_slug":"crypto-com","platform_broker_slug":"crypto-com"},"channel":"bars","event":null,"occurred_at":null,"data":{"bar":{"symbol":"BTC-USD","timeframe":"1m","session":"continuous","time":"2026-12-28T07:15:00Z","open":"47949.68","high":"47949.68","low":"47888","close":"47891.28","volume":"3.0495","closed":false}},"ts":"2026-12-28T07:15:22.431Z"}"#;
    const STATUS: &str = r#"{"type":"status","ts":"2026-12-20T07:35:41.227Z","subscriptions":["sub_1"],"context":{"connection_account_id":"00000000-0000-4000-8000-000000000001","mode":"paper","broker_slug":"alpaca","platform_broker_slug":"alpaca"},"channel":"orders","event":null,"occurred_at":"2026-12-20T07:35:41.227Z","data":{"status":{"state":"open","reason":null,"since":"2026-12-20T07:35:41.227Z"}}}"#;
    const ACCESS: &str = r#"{"type":"access.changed","ts":"2026-12-20T07:35:41.227Z","subscriptions":[],"context":null,"channel":null,"event":null,"occurred_at":null,"data":{"access":{"added":[],"removed":[{"connection_account_id":"00000000-0000-4000-8000-000000000001","mode":"paper","reason":"access_removed"}],"grant_version":7}}}"#;
    const ERROR: &str = r#"{"type":"error","ts":"2026-12-20T13:03:37.180Z","id":"s1","code":"not_found","message":"Unknown account."}"#;

    fn frames() -> Vec<Value> {
        [HELLO, ORDERS, POSITIONS, QUOTE, BAR, STATUS, ACCESS, ERROR].iter().map(|frame| serde_json::from_str(frame).unwrap()).collect()
    }

    #[test]
    fn every_real_frame_is_read_as_its_own_type() {
        let mut kinds = std::collections::BTreeSet::new();

        for frame in frames() {
            let message = Message::parse(&frame.to_string());

            assert!(!matches!(message, Message::Unrecognized(_)), "not read: {frame}");
            assert_eq!(message.kind(), frame["type"].as_str().unwrap());
            kinds.insert(message.kind().to_owned());
        }

        assert_eq!(kinds.len(), 7);
    }

    #[test]
    fn snapshots_carry_typed_items_of_a_known_channel_and_json_of_an_unknown_one() {
        let snapshots: Vec<Message> = frames().iter().filter(|frame| frame["type"] == "snapshot").map(|frame| Message::parse(&frame.to_string())).collect();

        assert!(snapshots.iter().any(|message| matches!(message, Message::Snapshot(snapshot) if matches!(snapshot.data, SnapshotData::Orders(_)))));
        assert!(snapshots.iter().any(|message| matches!(message, Message::Snapshot(snapshot) if matches!(snapshot.data, SnapshotData::Positions(_)))));

        let mut frame = frames().into_iter().find(|frame| frame["type"] == "snapshot").unwrap();
        frame["channel"] = json!("futures");
        frame["data"] = json!({ "futures": [{ "anything": 1 }] });

        let message = Message::parse(&frame.to_string());
        let Message::Snapshot(snapshot) = &message else { panic!("not a snapshot: {message:?}") };
        assert_eq!(snapshot.channel.as_str(), "futures");
        assert!(matches!(&snapshot.data, SnapshotData::Unrecognized(data) if data["futures"] == json!([{ "anything": 1 }])), "{:?}", snapshot.data);
        assert_eq!(serde_json::to_value(&message).unwrap(), frame);
    }

    #[test]
    fn a_snapshot_with_a_bad_item_or_no_text_channel_is_unrecognized_as_it_came() {
        let frame = frames().into_iter().find(|frame| frame["type"] == "snapshot" && frame["channel"] == "orders").unwrap();

        let mut bad_item = frame.clone();
        bad_item["data"] = json!({ "orders": [{ "id": [] }] });
        assert!(matches!(Message::parse(&bad_item.to_string()), Message::Unrecognized(message) if message.raw == bad_item));

        let mut bad_channel = frame;
        bad_channel["channel"] = json!(7);
        assert!(matches!(Message::parse(&bad_channel.to_string()), Message::Unrecognized(message) if message.raw == bad_channel));
    }

    #[test]
    fn the_envelope_is_read_for_each_kind_and_written_as_it_came() {
        let account = json!({ "connection_account_id": "acc-1", "mode": "paper", "broker_slug": "topstep", "platform_broker_slug": "projectx" });
        let order = serde_json::from_str::<Value>(ORDERS).unwrap()["data"]["orders"][0].clone();
        let position = json!({ "symbol": "AAPL", "side": "long", "quantity": "1", "closed": false });
        let envelope = |kind: &str, channel: &str, event: Value, occurred_at: Value, data: Value| {
            json!({
                "type": kind, "ts": "2026-01-02T15:04:05.482Z", "subscriptions": ["sub_2"], "context": account, "channel": channel, "event": event,
                "occurred_at": occurred_at, "seq": 4, "data": data,
            })
        };

        for fill in [Value::Null, json!({ "execution_id": "exe-1", "quantity": "1", "price": "2" })] {
            for occurred_at in [Value::Null, json!("2026-01-02T15:04:05Z")] {
                let frame = envelope("order", "orders", json!("updated"), occurred_at.clone(), json!({ "order": order, "fill": fill }));
                let Message::Order(message) = Message::parse(&frame.to_string()) else { panic!("not an order: {frame}") };

                assert_eq!(message.context.platform_broker_slug.as_deref(), Some("projectx"));
                assert_eq!((message.channel.as_str(), message.event.as_str(), message.subscriptions.as_slice()), ("orders", "updated", ["sub_2".to_owned()].as_slice()));
                assert_eq!(message.occurred_at.as_deref(), occurred_at.as_str());
                assert_eq!(message.data.order.symbol, "BTC-USD");
                assert_eq!(message.data.fill.as_ref().map(|fill| fill.price.as_str()), fill["price"].as_str());

                let written = serde_json::to_value(Message::Order(message)).unwrap();
                assert_eq!((&written["occurred_at"], &written["data"]["fill"]), (&occurred_at, &fill));
                assert!(written["data"].as_object().unwrap().contains_key("fill"));
            }
        }

        let frame = envelope("position", "positions", Value::Null, Value::Null, json!({ "position": position }));
        let message = Message::parse(&frame.to_string());
        let Message::Position(read) = &message else { panic!("not a position: {frame}") };
        assert_eq!((read.channel.as_str(), &read.event, &read.occurred_at), ("positions", &None, &None));
        assert_eq!(read.context.connection_account_id.as_deref(), Some("acc-1"));
        assert_eq!((read.data.position.symbol.as_str(), read.data.position.quantity.as_str()), ("AAPL", "1"));
        assert_eq!(serde_json::to_value(&message).unwrap(), frame);

        let Message::Quote(quote) = Message::parse(QUOTE) else { panic!("not a quote") };
        assert_eq!((quote.channel.as_str(), &quote.event, quote.occurred_at.as_deref()), ("quotes", &None, Some("2026-12-20T13:03:38.060Z")));
        assert_eq!((quote.context.broker_slug.as_deref(), quote.data.quote.bid.as_deref()), (Some("crypto-com"), Some("46523.05")));

        let Message::Bar(bar) = Message::parse(BAR) else { panic!("not a bar") };
        assert_eq!((bar.channel.as_str(), &bar.event, &bar.occurred_at), ("bars", &None, &None));
        assert_eq!((bar.data.bar.symbol.as_str(), bar.data.bar.bar.close.as_str(), bar.data.bar.closed), ("BTC-USD", "47891.28", false));

        let Message::Snapshot(snapshot) = Message::parse(ORDERS) else { panic!("not a snapshot") };
        assert_eq!((snapshot.channel.as_str(), snapshot.subscriptions.as_slice()), ("orders", ["sub_1".to_owned()].as_slice()));
        assert_eq!(snapshot.context.connection_account_id.as_deref(), Some("00000000-0000-4000-8000-000000000001"));
        assert_eq!((&snapshot.event, &snapshot.occurred_at), (&None, &None));

        for text in [ORDERS, POSITIONS] {
            let written = serde_json::to_value(Message::parse(text)).unwrap();
            let frame: Value = serde_json::from_str(text).unwrap();
            assert_eq!(written.as_object().unwrap().keys().collect::<Vec<_>>(), frame.as_object().unwrap().keys().collect::<Vec<_>>());
            assert_eq!(written["data"].as_object().unwrap().keys().collect::<Vec<_>>(), frame["data"].as_object().unwrap().keys().collect::<Vec<_>>());
        }
    }

    #[test]
    fn a_status_says_whose_stream_it_is() {
        let account = json!({ "connection_account_id": "acc-1", "mode": "live", "broker_slug": "topstep", "platform_broker_slug": "projectx" });

        for (context, channel) in [(account, "orders"), (json!({ "source": "massive" }), "quotes"), (json!({ "account_id": "a-1" }), "trades")] {
            for reason in [Value::Null, json!("upstream")] {
                let frame = json!({
                    "type": "status", "ts": "2026-01-02T15:04:05.482Z", "subscriptions": ["sub_1", "sub_2"], "context": context, "channel": channel,
                    "event": null, "occurred_at": "2026-01-02T15:04:05Z",
                    "data": { "status": { "state": "reconnecting", "reason": reason, "since": "2026-01-02T15:04:05Z" } },
                });
                let message = Message::parse(&frame.to_string());
                let Message::Status(status) = &message else { panic!("not a status: {message:?}") };

                assert_eq!(status.context.connection_account_id.as_deref(), context["connection_account_id"].as_str());
                assert_eq!(status.context.source.as_deref(), context["source"].as_str());
                assert_eq!(status.context.account_id.as_deref(), context["account_id"].as_str());
                assert_eq!((status.channel.as_str(), status.subscriptions.len(), &status.event), (channel, 2, &None));
                assert_eq!(status.data.status.state, StreamState::Reconnecting);
                assert_eq!(status.data.status.reason.as_ref().map(FailureReason::as_str), reason.as_str());
                assert_eq!(status.occurred_at.as_deref(), Some(status.data.status.since.as_str()));
                assert_eq!(serde_json::to_value(&message).unwrap(), frame);
            }
        }
    }

    #[test]
    fn an_access_change_is_about_the_whole_connection() {
        let message = Message::parse(ACCESS);
        let Message::AccessChanged(changed) = &message else { panic!("not an access change: {message:?}") };

        assert!(changed.subscriptions.is_empty() && changed.context.is_none() && changed.channel.is_none() && changed.event.is_none() && changed.occurred_at.is_none());
        assert_eq!((changed.data.access.added.len(), changed.data.access.removed[0].reason.as_str(), changed.data.access.grant_version), (0, "access_removed", 7));
        assert_eq!(serde_json::to_value(&message).unwrap(), serde_json::from_str::<Value>(ACCESS).unwrap());
    }

    #[test]
    fn an_event_of_an_unknown_type_keeps_its_envelope() {
        let frame = json!({
            "type": "margin", "ts": "2026-01-02T15:04:05.482Z", "subscriptions": ["sub_1"], "context": { "connection_account_id": "acc-1", "added_later": 1 },
            "channel": "margins", "event": "called", "occurred_at": "2026-01-02T15:04:05Z", "data": { "margin": { "ratio": "0.4" } },
        });
        let message = Message::parse(&frame.to_string());
        let Message::Unrecognized(read) = &message else { panic!("read as {message:?}") };

        assert_eq!((message.kind(), read.kind.as_deref(), read.ts.as_deref()), ("margin", Some("margin"), Some("2026-01-02T15:04:05.482Z")));
        assert_eq!(read.subscriptions.as_deref(), Some(["sub_1".to_owned()].as_slice()));
        assert_eq!(read.context.as_ref().and_then(|context| context.connection_account_id.as_deref()), Some("acc-1"));
        assert_eq!((read.channel.as_deref(), read.event.as_deref(), read.occurred_at.as_deref()), (Some("margins"), Some("called"), Some("2026-01-02T15:04:05Z")));
        assert_eq!(read.data.as_ref().unwrap()["margin"]["ratio"], "0.4");
        assert_eq!(serde_json::to_value(&message).unwrap(), frame);

        // What is not an event has none of it.
        let Message::Unrecognized(read) = Message::parse(r#"{"type":"future.thing","context":null,"data":null}"#) else { panic!("read") };
        assert!(read.ts.is_none() && read.subscriptions.is_none() && read.context.is_none() && read.channel.is_none() && read.event.is_none());
        assert!(read.occurred_at.is_none() && read.data.is_none());
    }

    #[test]
    fn unknown_values_and_fields_never_make_a_known_event_unknown() {
        let mut order = serde_json::from_str::<Value>(ORDERS).unwrap();
        order["type"] = json!("order");
        order["event"] = json!("paused");
        order["data"] = json!({ "order": order["data"]["orders"][0], "fill": null });
        order["data"]["order"]["status"] = json!("on_hold");

        let mut status = serde_json::from_str::<Value>(STATUS).unwrap();
        status["data"]["status"]["state"] = json!("sleeping");
        status["data"]["status"]["reason"] = json!("maintenance");

        let mut frames = vec![order, status];
        frames.extend([ORDERS, POSITIONS, QUOTE, BAR, ACCESS, SIGNAL_EVENT, TRADE_EVENT].iter().map(|text| serde_json::from_str::<Value>(text).unwrap()));

        for frame in &mut frames {
            // A snapshot's channel names the list of its data.
            if frame["channel"].is_string() && frame["type"] != "snapshot" {
                frame["channel"] = json!("added_channel");
            }

            if frame["context"].is_object() {
                frame["context"]["added_later"] = json!({ "a": 1 });
                frame["context"]["mode"] = json!("simulated");
            }

            frame["added_later"] = json!([1]);
            frame["data"]["added_later"] = json!({ "a": 1 });

            for member in frame["data"].as_object_mut().unwrap().values_mut() {
                match member {
                    Value::Object(fields) => drop(fields.insert("added_later".to_owned(), json!([1]))),
                    Value::Array(items) => items.iter_mut().for_each(|item| item["added_later"] = json!([1])),
                    _ => {}
                }
            }

            let message = Message::parse(&frame.to_string());
            assert!(!matches!(message, Message::Unrecognized(_)), "not read: {frame}");
            assert_eq!(message.kind(), frame["type"].as_str().unwrap());

            match message {
                Message::Order(read) => {
                    assert_eq!((read.event.as_str(), read.data.order.status.as_str(), read.channel.as_str()), ("paused", "on_hold", "added_channel"));
                }
                Message::Status(read) => {
                    assert_eq!((read.data.status.state.as_str(), read.channel.as_str()), ("sleeping", "added_channel"));
                    assert_eq!(read.data.status.reason.unwrap().as_str(), "maintenance");
                }
                _ => {}
            }
        }
    }

    const SIGNAL_EVENT: &str = r#"{"type":"signal","ts":"2026-01-02T15:04:05.482Z","subscriptions":["s1"],"context":{"account_id":"0b9f3c1e-2a54-4c6d-8f10-7a3e5d9c4b21"},"channel":"signals","event":"created","event_id":"01948a2e-7c31-7d5a-9b64-2f1e8c0a9d36","occurred_at":"2026-01-02T15:04:05Z","data":{"signal":{"id":"8c2f1f4e-6a1d-4b7a-9a43-0f6b9d2c7e15","webhook_id":"5d1a7c93-0b8e-4a26-b7f4-6e3c9d02a148"}}}"#;
    const TRADE_EVENT: &str = r#"{"type":"trade","ts":"2026-01-02T15:04:05.482Z","subscriptions":["s1"],"context":{"account_id":"0b9f3c1e-2a54-4c6d-8f10-7a3e5d9c4b21"},"channel":"trades","event":"submitted","event_id":"01948a2e-7c31-7d5a-9b64-2f1e8c0a9d37","occurred_at":"2026-01-02T15:04:05Z","data":{"trade":{"id":"8c2f1f4e-6a1d-4b7a-9a43-0f6b9d2c7e15","subscription_id":"5d1a7c93-0b8e-4a26-b7f4-6e3c9d02a148","strategy_id":"2e7b4a90-1c35-4f82-9d6a-b08c5e13f7a2","status":"submitted"}}}"#;

    #[test]
    fn signal_and_trade_events_are_app_events_and_are_written_as_they_came() {
        for text in [SIGNAL_EVENT, TRADE_EVENT] {
            let frame: Value = serde_json::from_str(text).unwrap();
            let message = Message::parse(text);

            assert_eq!(message.kind(), frame["type"].as_str().unwrap());
            assert_eq!(serde_json::to_value(&message).unwrap(), frame);

            let Message::AppEvent(event) = message else { panic!("not an app event: {text}") };
            assert_eq!((event.channel.as_str(), event.event.as_str()), (frame["channel"].as_str().unwrap(), frame["event"].as_str().unwrap()));
            assert_eq!(event.context.account_id.as_deref(), frame["context"]["account_id"].as_str());
            assert_eq!(event.occurred_at.as_deref(), frame["occurred_at"].as_str());
            assert_eq!(event.data.signal.map(|signal| signal.webhook_id).as_deref(), frame["data"]["signal"]["webhook_id"].as_str());
            assert_eq!(event.data.trade.map(|trade| (trade.subscription_id, trade.status)).as_ref().map(|(id, status)| (id.as_str(), status.as_str())),
                frame["data"]["trade"]["subscription_id"].as_str().map(|id| (id, "submitted")));
            assert!(event.data.analytics.is_none());
            assert_eq!(Value::Object(event.data.raw), frame["data"]);
        }

        let mut frame: Value = serde_json::from_str(SIGNAL_EVENT).unwrap();
        frame["type"] = json!("analytics");
        frame["data"] = json!({ "analytics": { "id": "a-1" } });
        let Message::AppEvent(event) = Message::parse(&frame.to_string()) else { panic!("not an app event: {frame}") };
        assert_eq!(event.data.analytics.unwrap().id, "a-1");
    }

    #[test]
    fn a_new_kind_of_app_event_is_read_by_its_shape() {
        let mut frame: Value = serde_json::from_str(TRADE_EVENT).unwrap();
        frame["type"] = json!("strategy");
        frame["channel"] = json!("strategies");
        frame["event"] = json!("disabled");
        frame["occurred_at"] = Value::Null;
        frame["data"] = json!({ "strategy": { "id": "strategy-1", "added_later": [1] } });

        let Message::AppEvent(event) = Message::parse(&frame.to_string()) else { panic!("not an app event: {frame}") };

        assert_eq!((event.kind.as_str(), event.channel.as_str()), ("strategy", "strategies"));
        assert_eq!(event.occurred_at, None);
        assert_eq!(event.data.raw["strategy"]["added_later"], json!([1]));
    }

    #[test]
    fn a_frame_without_the_shape_of_an_app_event_stays_unrecognized() {
        let frame: Value = serde_json::from_str(TRADE_EVENT).unwrap();

        for field in ["type", "channel", "event", "event_id", "context", "data"] {
            let mut lacking = frame.clone();
            lacking.as_object_mut().unwrap().remove(field);

            assert!(matches!(Message::parse(&lacking.to_string()), Message::Unrecognized(message) if message.raw == lacking), "{field}");
        }

        let mut of_a_source = frame.clone();
        of_a_source["context"] = json!({ "source": "massive" });
        assert!(matches!(Message::parse(&of_a_source.to_string()), Message::Unrecognized(message) if message.raw == of_a_source));

        let mut not_an_object = frame;
        not_an_object["data"] = json!([1]);
        assert!(matches!(Message::parse(&not_an_object.to_string()), Message::Unrecognized(_)));
    }

    #[test]
    fn what_is_not_a_known_message_is_unrecognized_as_it_came() {
        let unknown = r#"{"type":"future.thing","extra":[1,2]}"#;
        assert!(matches!(Message::parse(unknown), Message::Unrecognized(message) if message.raw == json!({ "type": "future.thing", "extra": [1, 2] })));
        assert_eq!(Message::parse(unknown).kind(), "future.thing");

        // A known type whose fields do not read, a type that is not text, no type, and what is not an object.
        for text in [r#"{"type":"quote"}"#, r#"{"type":"bar"}"#, r#"{"type":7}"#, r#"{"a":1}"#, "[1]", "null", "7"] {
            let expected: Value = serde_json::from_str(text).unwrap();

            assert!(matches!(Message::parse(text), Message::Unrecognized(message) if message.raw == expected), "{text}");
        }

        // Not JSON at all: the text itself.
        for text in ["", "{\"type\":", "not json"] {
            assert!(matches!(Message::parse(text), Message::Unrecognized(message) if message.raw == text), "{text}");
        }
    }

    #[test]
    fn a_frame_that_repeats_a_json_key_it_reads_is_unrecognized_as_it_came_never_guessed() {
        // The repeated key is in the frame, in a nested object, and in an item of a snapshot: the frame is not read as its type,
        // because which value a repeated key means is not for the SDK to choose. It is `Unrecognized`, with the JSON as a parser
        // that keeps the last value of a key reads it.
        let repeated = [
            QUOTE.replacen(r#"{"type":"quote","#, r#"{"type":"quote","type":"quote","#, 1),
            QUOTE.replacen(r#""quote":{"symbol":"BTC-USD","#, r#""quote":{"symbol":"BTC-USD","symbol":"ETH-USD","#, 1),
            QUOTE.replacen(r#""subscriptions":["sub_1"],"#, r#""subscriptions":["sub_1"],"subscriptions":["sub_2"],"#, 1),
            BAR.replacen(r#""open":"47949.68","#, r#""open":"47949.68","open":"1","#, 1),
            ORDERS.replacen(r#""channel":"orders","#, r#""channel":"orders","channel":"positions","#, 1),
            ORDERS.replacen(r#""symbol":"BTC-USD","#, r#""symbol":"BTC-USD","symbol":"ETH-USD","#, 1),
        ];

        for text in repeated {
            let Message::Unrecognized(message) = Message::parse(&text) else { panic!("read as a message: {text}") };

            assert_eq!(message.raw, serde_json::from_str::<Value>(&text).unwrap(), "{text}");
        }
    }

    #[test]
    fn a_bar_keeps_a_timeframe_and_a_session_it_does_not_know_and_is_written_as_it_came() {
        let mut frame: Value = serde_json::from_str(BAR).unwrap();
        frame["data"]["bar"]["timeframe"] = json!("2h");
        frame["data"]["bar"]["session"] = json!("overnight");
        frame["data"]["bar"]["volume"] = Value::Null;

        let message = Message::parse(&frame.to_string());
        let Message::Bar(bar) = &message else { panic!("not a bar: {message:?}") };

        assert_eq!((bar.data.bar.timeframe.as_str(), bar.data.bar.session.as_str(), &bar.data.bar.bar.volume), ("2h", "overnight", &None));
        assert_eq!(serde_json::to_value(&message).unwrap(), frame);
    }

    #[test]
    fn unknown_fields_and_an_escaped_type_do_not_stop_a_known_message() {
        let mut frame = frames().into_iter().find(|frame| frame["type"] == "quote").unwrap();
        frame["added_later"] = json!({ "nested": [1, 2, 3] });
        let text = frame.to_string().replace("\"type\":\"quote\"", "\"type\":\"qu\\u006fte\"");

        assert!(matches!(Message::parse(&text), Message::Quote(_)), "{text}");
    }
}
