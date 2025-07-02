use servidor::redis_commands::pubsub::{PubSubRegistry, matches_simple_pattern};
use std::sync::mpsc;
use std::time::Duration;

#[test]
fn test_matches_simple_pattern() {
    assert!(matches_simple_pattern("doc:*", "doc:123"));
    assert!(matches_simple_pattern("user:*:edit", "user:456:edit"));
    assert!(matches_simple_pattern("*", "anything"));
    assert!(matches_simple_pattern(
        "prefix*mid*suffix",
        "prefixXXmidYYsuffix"
    ));
    assert!(!matches_simple_pattern("doc:*", "user:123"));
    assert!(!matches_simple_pattern("prefix*suffix", "prefix_only"));
}

#[test]
fn test_subscribe_and_dispatch() {
    let registry = PubSubRegistry::new();
    let (tx, rx) = mpsc::channel();
    let channel = "test_channel";

    let sub_count = registry.subscribe(channel, 1, tx);
    assert_eq!(sub_count, 1);

    let dispatch_count = registry.dispatch(channel, "hello");
    assert_eq!(dispatch_count, 1);

    let received = rx
        .recv_timeout(Duration::from_secs(1))
        .expect("No message received");
    assert!(received.contains("hello"));
}

#[test]
fn test_unsubscribe() {
    let registry = PubSubRegistry::new();
    let (tx, _rx) = mpsc::channel();
    let channel = "ch1";

    registry.subscribe(channel, 42, tx);
    let remaining = registry.unsubscribe(channel, 42);
    assert_eq!(remaining, 0);
}

#[test]
fn test_psubscribe_and_pattern_match() {
    let registry = PubSubRegistry::new();
    let (tx, rx) = mpsc::channel();
    let pattern = "data:*";

    registry.psubscribe(pattern, 7, tx);
    let dispatched = registry.dispatch("data:alpha", "payload");
    assert_eq!(dispatched, 1);

    let received = rx
        .recv_timeout(Duration::from_secs(1))
        .expect("No message received");
    assert!(received.contains("payload"));
}

#[test]
fn test_punsubscribe() {
    let registry = PubSubRegistry::new();
    let (tx, _rx) = mpsc::channel();
    let pattern = "abc:*";

    registry.psubscribe(pattern, 999, tx);
    let remaining = registry.punsubscribe(pattern, 999);
    assert_eq!(remaining, 0);
}
