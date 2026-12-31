//! The frames of the real gateway every SDK is tested against (`fixtures/real_frames.json`, the same file in each, from `contract/real-frames.json`):
//! each is replayed through a stream and must be read as its own type, with the facts every SDK asserts about it. A frame that is not read as
//! its type is a fixture or a reader that is wrong, so the typed fields are asserted, not only the variant.

use serde_json::{json, Value};
use traderspost::streaming::testing::FakeGateway;
use traderspost::streaming::{Endpoint, Event, Message, SnapshotData, Subscription};
use traderspost::Client;

struct Shared {
    name: String,
    frame: Value,
    expect: Value,
}

fn shared() -> Vec<Shared> {
    let document: Value = serde_json::from_str(include_str!("fixtures/real_frames.json")).unwrap();
    document["frames"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| Shared { name: entry["name"].as_str().unwrap().to_owned(), frame: entry["frame"].clone(), expect: entry["expect"].clone() })
        .collect()
}

/// The wire's text of an enum of the SDK (the value it was read from).
macro_rules! text {
    ($value:expr) => {
        serde_json::to_value(&$value).unwrap()
    };
}

/// What a message says, in the words of the shared expectations (the wire's names, the same list in every SDK).
fn facts_of(message: &Message) -> Value {
    match message {
        Message::Hello(hello) => json!({"type": "hello", "heartbeat_interval_ms": hello.heartbeat_interval_ms, "accounts": hello.accounts.len()}),
        Message::Subscribed(subscribed) => json!({"type": "subscribed", "subscription_id": subscribed.subscription_id}),
        Message::Snapshot(snapshot) => {
            let (items, symbol) = match &snapshot.data {
                SnapshotData::Orders(orders) => (orders.len(), orders[0].symbol.clone()),
                SnapshotData::Positions(positions) => (positions.len(), positions[0].symbol.clone()),
                other => panic!("a snapshot was read as {other:?}"),
            };
            json!({
                "type": "snapshot", "channel": text!(snapshot.channel), "seq": snapshot.seq, "reason": text!(snapshot.reason), "part": snapshot.part,
                "parts": snapshot.parts, "items": items, "symbol": symbol,
            })
        }
        Message::Order(order) => json!({
            "type": "order", "event": text!(order.event), "seq": order.seq, "id": order.data.order.id, "status": text!(order.data.order.status), "symbol": order.data.order.symbol,
            "quantity": order.data.order.quantity, "filled_quantity": order.data.order.filled_quantity,
            "fill_price": order.data.fill.as_ref().map(|fill| fill.price.clone()), "occurred_at": order.occurred_at,
        }),
        Message::Position(position) => json!({
            "type": "position", "seq": position.seq, "symbol": position.data.position.symbol, "side": text!(position.data.position.side), "closed": position.data.position.closed,
            "quantity": position.data.position.quantity, "average_entry_price": position.data.position.average_entry_price,
        }),
        Message::Quote(quote) => json!({
            "type": "quote", "symbol": quote.data.quote.symbol, "bid": quote.data.quote.bid, "ask": quote.data.quote.ask, "broker_slug": quote.context.broker_slug,
            "occurred_at": quote.occurred_at,
        }),
        Message::Bar(bar) => json!({
            "type": "bar", "symbol": bar.data.bar.symbol, "timeframe": text!(bar.data.bar.timeframe), "session": text!(bar.data.bar.session), "time": bar.data.bar.bar.time,
            "open": bar.data.bar.bar.open, "high": bar.data.bar.bar.high, "low": bar.data.bar.bar.low, "close": bar.data.bar.bar.close, "volume": bar.data.bar.bar.volume,
            "closed": bar.data.bar.closed, "broker_slug": bar.context.broker_slug,
        }),
        Message::Status(status) => json!({
            "type": "status", "state": text!(status.data.status.state), "reason": status.data.status.reason, "channel": text!(status.channel),
            "connection_account_id": status.context.connection_account_id, "occurred_at": status.occurred_at,
        }),
        Message::Error(error) => json!({"type": "error", "code": error.code, "message": error.message}),
        other => panic!("a real frame was read as {other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn every_real_frame_is_read_as_its_type_with_the_facts_every_sdk_asserts() {
    let gateway = FakeGateway::new();
    let client = Client::builder().token("test-token").base_url("http://127.0.0.1:9").build().unwrap();
    let mut stream = gateway.apply(client.stream(Endpoint::Trading)).subscribe(Subscription::orders_and_positions()).connect().unwrap();
    let peer = gateway.peer().await;

    let frames = shared();
    for entry in &frames {
        peer.send(&entry.frame);
    }

    let mut read = Vec::new();
    while read.len() < frames.len() {
        if let Event::Message(message) = stream.next().await.unwrap().unwrap() {
            read.push(message);
        }
    }

    for (entry, message) in frames.iter().zip(&read) {
        assert!(!matches!(message, Message::Unrecognized(_)), "{} was not read: {}", entry.name, entry.frame);
        assert_eq!(message.kind(), entry.frame["type"].as_str().unwrap(), "{}", entry.name);
        assert_eq!(facts_of(message), entry.expect, "{}", entry.name);
    }

    stream.close().await;
}
