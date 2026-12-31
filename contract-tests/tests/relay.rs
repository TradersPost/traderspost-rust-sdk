//! A relay forwards what it reads: every message is `Serialize` and writes the JSON of the protocol, and the fake gateway of the
//! crate runs it with no network.

use serde_json::{json, Value};
use traderspost::models::StreamChannel;
use traderspost::streaming::testing::FakeGateway;
use traderspost::streaming::{Endpoint, Event, Message, SnapshotData, Subscription};
use traderspost::Client;

fn with(mut message: Value) -> Value {
    message["context"] = json!({ "connection_account_id": "acc-1", "mode": "paper", "broker_slug": "alpaca", "platform_broker_slug": "alpaca" });
    message
}

#[tokio::test(start_paused = true)]
async fn what_the_stream_reads_serializes_back_to_the_wire_json() {
    let gateway = FakeGateway::new();
    let client = Client::builder().token("test-token").base_url("http://127.0.0.1:9").build().unwrap();
    let mut stream = gateway.apply(client.stream(Endpoint::Trading)).subscribe(Subscription::orders_and_positions()).connect().unwrap();
    let mut peer = gateway.peer().await;
    peer.hello();
    peer.command("subscribe").await;

    let position = json!({ "symbol": "AAPL", "asset_class": "us_equity", "side": "long", "quantity": "5", "average_entry_price": "100", "unrealized_pl": "0", "market_value": "500", "cost_basis": "500", "lastday_price": "100", "unrealized_intraday_pl": "0", "value_currency": "USD", "point_value": "1", "min_move": "0.01", "asset_id": "AAPL", "ticker_id": "ticker-1" });
    let sent = vec![
        with(json!({ "type": "snapshot", "ts": "2026-01-02T15:04:06Z", "subscriptions": ["sub_2"], "channel": "positions", "event": null, "occurred_at": null, "seq": 4, "as_of": "2026-01-02T15:04:06Z", "reason": "subscribe", "part": 1, "parts": 2, "data": { "positions": [position] } })),
        with(json!({ "type": "position", "ts": "2026-01-02T15:04:07Z", "subscriptions": ["sub_2"], "channel": "positions", "event": null, "occurred_at": null, "seq": 5, "data": { "position": { "symbol": "AAPL", "side": "short", "quantity": "-5", "closed": false } } })),
        json!({ "type": "tick.v2", "ts": "2026-01-02T15:04:08Z", "x": [1, 2] }),
    ];

    for message in &sent {
        peer.send(message);
    }

    let mut forwarded = Vec::new();
    while forwarded.len() < sent.len() {
        if let Event::Message(message) = stream.next().await.unwrap().unwrap() {
            if matches!(message, Message::Hello(_)) {
                continue;
            }

            if let Message::Snapshot(snapshot) = &message {
                assert!(matches!(snapshot.data, SnapshotData::Positions(_)) && snapshot.channel == StreamChannel::Positions && (snapshot.part, snapshot.parts, snapshot.seq) == (1, 2, 4));
            }

            forwarded.push((message.kind().to_owned(), serde_json::to_value(&message).unwrap()));
        }
    }

    assert_eq!(forwarded.iter().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(), ["snapshot", "position", "tick.v2"]);
    // Everything the server sent is in what a relay forwards, with the nulls of the envelope and without those of `data`.
    for ((_, value), original) in forwarded.iter().zip(&sent) {
        for (key, expected) in original.as_object().unwrap() {
            assert_eq!(value.get(key), Some(&without_nulls(expected)), "{key}");
        }
    }

    stream.close().await;
}

/// A message without its nulls: the typed form leaves out what is `None`.
fn without_nulls(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(map.iter().filter(|(_, v)| !v.is_null()).map(|(k, v)| (k.clone(), without_nulls(v))).collect()),
        Value::Array(items) => Value::Array(items.iter().map(without_nulls).collect()),
        other => other.clone(),
    }
}
