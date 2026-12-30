//! What to ask the stream for: [`Endpoint`] and [`Subscription`].

use std::collections::HashSet;

use serde_json::{json, Value};

use super::message::OrderEvent;
use crate::models;
use crate::Error;

/// The endpoints of the streaming API. A stream is one socket on one of them: open several to follow, say, quotes and orders.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum Endpoint {
    /// `quotes` and `bars`, from your broker accounts and TradersPost's market data sources. Needs the `stream:market` scope.
    Market,
    /// `orders` and `positions` of your broker accounts. Needs the `stream:trading` scope.
    Trading,
    /// The app events of your TradersPost account, such as `signals` and `trades`. Needs the `stream:events` scope.
    Events,
}

impl Endpoint {
    /// The name the API uses for it.
    pub fn as_str(self) -> &'static str {
        match self {
            Endpoint::Market => "market",
            Endpoint::Trading => "trading",
            Endpoint::Events => "events",
        }
    }
}

/// What [`Subscription::without_accounts`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Narrowed {
    Unchanged,
    Changed,
    Nothing,
}

/// One subscription: the channels, and what narrows them. It is sent after every `hello`, so it survives a reconnect.
///
/// ```
/// use traderspost::models::BarTimeframe;
/// use traderspost::streaming::Subscription;
///
/// let quotes = Subscription::quotes(["AAPL", "MSFT"]).min_interval_ms(250);
/// let bars = Subscription::bars(["AAPL"], BarTimeframe::Variant5m);
/// let trading = Subscription::orders_and_positions();
/// let events = Subscription::app_events();
/// ```
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Subscription {
    channels: Vec<models::StreamChannel>,
    symbols: Vec<String>,
    accounts: Option<Vec<String>>,
    sources: Option<Vec<String>>,
    asset_classes: Option<Vec<String>>,
    events: Option<Vec<OrderEvent>>,
    min_interval_ms: Option<u32>,
    timeframe: Option<models::BarTimeframe>,
    session: Option<models::BarSessionChoice>,
    /// Its channels are of the events endpoint: their names are open, so the names alone cannot tell.
    app_events: bool,
}

impl Subscription {
    /// Quotes of these symbols (the market endpoint), in the spellings of the REST routes (`AAPL`, `BTC-USD`, `ESZ2026`). The accounts
    /// default to every account of the credential; narrow them with [`accounts`](Self::accounts) or take quotes from market data
    /// feeds with [`sources`](Self::sources).
    pub fn quotes<I, S>(symbols: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Subscription {
            channels: vec![models::StreamChannel::Quotes],
            symbols: symbols.into_iter().map(Into::into).collect(),
            ..Subscription::default()
        }
    }

    /// Candlestick bars of these symbols (the market endpoint), each as long as `timeframe`: the one that is forming as it changes,
    /// then closed. Subscribe once for each chart. Accounts and [`sources`](Self::sources) work as for [`quotes`](Self::quotes).
    pub fn bars<I, S>(symbols: I, timeframe: models::BarTimeframe) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Subscription {
            channels: vec![models::StreamChannel::Bars],
            symbols: symbols.into_iter().map(Into::into).collect(),
            timeframe: Some(timeframe),
            ..Subscription::default()
        }
    }

    /// The orders of every account (the trading endpoint).
    pub fn orders() -> Self {
        Subscription { channels: vec![models::StreamChannel::Orders], ..Subscription::default() }
    }

    /// The positions of every account (the trading endpoint).
    pub fn positions() -> Self {
        Subscription { channels: vec![models::StreamChannel::Positions], ..Subscription::default() }
    }

    /// The orders and the positions of every account (the trading endpoint).
    pub fn orders_and_positions() -> Self {
        Subscription { channels: vec![models::StreamChannel::Orders, models::StreamChannel::Positions], ..Subscription::default() }
    }

    /// The app events of your TradersPost account (the events endpoint): `signals` and `trades`. Each arrives as a
    /// [`Message::AppEvent`](super::Message::AppEvent). They belong to the account, not to a broker connection, so the subscription
    /// takes no accounts, symbols or sources. Not the [`events`](Self::events) filter, which narrows the order events of `orders`.
    pub fn app_events() -> Self {
        Self::app_events_on(["signals", "trades"])
    }

    /// The app events of these channels (the events endpoint). The names are sent as given, so a channel added after this version
    /// of the SDK works by naming it; the server refuses one it does not know.
    pub fn app_events_on<I, S>(channels: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Subscription {
            channels: channels.into_iter().map(|channel| models::StreamChannel::Unrecognized(channel.into())).collect(),
            app_events: true,
            ..Subscription::default()
        }
    }

    /// Only these connection accounts (their ids). Every account of the credential when not set; an empty list
    /// is sent, and the gateway refuses it, as it does an empty list of [`sources`](Self::sources).
    pub fn accounts<I, S>(mut self, accounts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        // The gateway matches ids in lower case, the REST calls take either.
        self.accounts = Some(accounts.into_iter().map(|account| account.into().to_lowercase()).collect());
        self
    }

    /// Take quotes or bars from these named market data feeds of TradersPost (the ids are in `hello.sources`, such as `massive` and `traderspost`).
    /// They are not accounts and need none: with only sources named, `accounts` is left out of the subscribe.
    pub fn sources<I, S>(mut self, sources: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.sources = Some(sources.into_iter().map(Into::into).collect());
        self
    }

    /// Only these asset classes (`orders` and `positions`). All of them when not set; an empty list is sent, and the gateway refuses it.
    pub fn asset_classes<I, S>(mut self, asset_classes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.asset_classes = Some(asset_classes.into_iter().map(Into::into).collect());
        self
    }

    /// Only these order events (`orders`). All of them when not set; an empty list is sent, and the gateway refuses it.
    pub fn events<I>(mut self, events: I) -> Self
    where
        I: IntoIterator<Item = OrderEvent>,
    {
        self.events = Some(events.into_iter().collect());
        self
    }

    /// The most often a quote of one symbol is sent, in milliseconds (0 to 60000). The latest quote of each symbol is kept while it waits.
    pub fn min_interval_ms(mut self, milliseconds: u32) -> Self {
        self.min_interval_ms = Some(milliseconds);
        self
    }

    /// The hours the `bars` of a stock cover: regular when not set. Other markets have one session.
    pub fn session(mut self, session: models::BarSessionChoice) -> Self {
        self.session = Some(session);
        self
    }

    /// The endpoint that carries the channels of the subscription, or an error when they are split over both.
    pub(crate) fn endpoint(&self) -> Result<Endpoint, Error> {
        if self.app_events {
            return Ok(Endpoint::Events);
        }

        let market = self.channels.iter().any(is_market);
        let trading = !self.channels.iter().all(is_market);

        match (market, trading) {
            (true, false) => Ok(Endpoint::Market),
            (false, true) => Ok(Endpoint::Trading),
            _ => Err(Error::Config("a subscription takes the channels of one endpoint: quotes and bars on the market endpoint, orders and positions on the trading endpoint".to_owned())),
        }
    }

    /// Refuses quotes or bars without symbols, and bars without a timeframe, before they are kept or sent: the gateway refuses them,
    /// sources or not.
    pub(crate) fn check(&self) -> Result<(), Error> {
        if self.waits_for_symbols() {
            return Err(Error::Config(format!("a {} subscription needs symbols", self.channels[0])));
        }

        // The default of the enum is no timeframe at all.
        if self.timeframe.as_ref().is_some_and(|timeframe| timeframe.as_str().is_empty()) {
            return Err(Error::Config("a bars subscription needs a timeframe".to_owned()));
        }

        Ok(())
    }

    pub(crate) fn symbols(&self) -> &[String] {
        &self.symbols
    }

    pub(crate) fn add_symbols(&mut self, add: &[String], remove: &[String]) {
        self.symbols.retain(|symbol| !remove.contains(symbol));

        for symbol in add {
            if !self.symbols.contains(symbol) {
                self.symbols.push(symbol.clone());
            }
        }
    }

    /// Takes these accounts out of the subscription: an empty list is refused by the gateway and no list means every account, so
    /// with neither an account nor a source left it stays as it was and the answer is [`Narrowed::Nothing`].
    pub(crate) fn without_accounts(&mut self, gone: &HashSet<String>) -> Narrowed {
        let Some(accounts) = &self.accounts else { return Narrowed::Unchanged };
        let kept: Vec<String> = accounts.iter().filter(|account| !gone.contains(*account)).cloned().collect();

        if kept.len() == accounts.len() {
            return Narrowed::Unchanged;
        }

        if !kept.is_empty() {
            self.accounts = Some(kept);
        } else if self.sources.as_ref().is_some_and(|sources| !sources.is_empty()) {
            self.accounts = None;
        } else {
            return Narrowed::Nothing;
        }

        Narrowed::Changed
    }

    /// Quotes or bars with every symbol removed: the gateway refuses such a subscribe, so none is sent until there is a symbol.
    pub(crate) fn waits_for_symbols(&self) -> bool {
        self.symbols.is_empty() && self.channels.iter().any(is_market)
    }

    /// The `subscribe` command, with the client's `id`.
    pub(crate) fn command(&self, id: &str) -> Value {
        let mut command = json!({ "op": "subscribe", "id": id, "channels": self.channels });

        if !self.symbols.is_empty() {
            command["symbols"] = json!(self.symbols);
        }

        if let Some(accounts) = &self.accounts {
            command["accounts"] = json!(accounts);
        }

        if let Some(sources) = &self.sources {
            command["sources"] = json!(sources);
        }

        if let Some(asset_classes) = &self.asset_classes {
            command["asset_classes"] = json!(asset_classes);
        }

        if let Some(events) = &self.events {
            command["events"] = json!(events);
        }

        if let Some(milliseconds) = self.min_interval_ms {
            command["min_interval_ms"] = json!(milliseconds);
        }

        if let Some(timeframe) = &self.timeframe {
            command["timeframe"] = json!(timeframe);

            if let Some(session) = &self.session {
                command["session"] = json!(session);
            }
        }

        command
    }
}

fn is_market(channel: &models::StreamChannel) -> bool {
    matches!(channel, models::StreamChannel::Quotes | models::StreamChannel::Bars)
}

#[cfg(test)]
mod empty_list_tests {
    use super::*;

    #[test]
    fn an_empty_list_is_sent_so_that_it_is_never_read_as_all() {
        let none: [&str; 0] = [];
        let command = Subscription::orders().accounts(none).asset_classes(none).events([]).command("s1");

        for field in ["accounts", "asset_classes", "events"] {
            assert_eq!(command[field], json!([]), "{command}");
        }

        assert_eq!(Subscription::quotes(["AAPL"]).sources(none).command("s2")["sources"], json!([]));
        assert_eq!(Subscription::orders().command("s3").as_object().map(serde_json::Map::len), Some(3));
    }

    #[test]
    fn a_session_is_sent_with_bars_only() {
        let session = models::BarSessionChoice::Extended;
        let bars = Subscription::bars(["AAPL"], models::BarTimeframe::Variant5m).session(session.clone()).command("s1");

        assert_eq!(bars, json!({ "op": "subscribe", "id": "s1", "channels": ["bars"], "symbols": ["AAPL"], "timeframe": "5m", "session": "extended" }));
        assert!(Subscription::quotes(["AAPL"]).session(session).command("s2").get("session").is_none());
    }

    #[test]
    fn an_account_id_is_subscribed_in_lower_case() {
        let command = Subscription::orders().accounts(["ACC-9A4C"]).command("s1");

        assert_eq!(command["accounts"], json!(["acc-9a4c"]), "{command}");
    }

    #[test]
    fn app_events_ask_for_their_channels_and_no_accounts() {
        let subscription = Subscription::app_events();

        assert_eq!(subscription.command("s1"), json!({ "op": "subscribe", "id": "s1", "channels": ["signals", "trades"] }));
        assert_eq!(subscription.endpoint().unwrap(), Endpoint::Events);
    }

    #[test]
    fn a_new_app_event_channel_is_asked_for_by_name() {
        let subscription = Subscription::app_events_on(["strategies"]);

        assert_eq!(subscription.command("s1"), json!({ "op": "subscribe", "id": "s1", "channels": ["strategies"] }));
        assert_eq!(subscription.endpoint().unwrap(), Endpoint::Events);
    }
}
