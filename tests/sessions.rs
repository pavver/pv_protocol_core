mod common;

use common::*;
use pv_link::client::{Endpoint, EndpointId, EndpointKind, ServerProfile};
use pv_protocol_core::server::{HubConfig, Server, ServerOptions, SubscriptionHub};
use pv_protocol_core::{ItemChange, Subscription, SubscriptionUpdate};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

type Update = SubscriptionUpdate<Note>;

async fn next_update(
    sub: &mut Subscription<Notes>,
) -> Result<Update, Box<dyn std::error::Error + Send + Sync>> {
    Ok(tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await?
        .ok_or("subscription ended")?)
}

fn ids(sub: &Subscription<Notes>) -> Vec<u32> {
    sub.items().iter().map(|n| n.id).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnect_with_live_session_replays_buffered_events_without_fetch() -> TestResult {
    let server = start_server(HubConfig::default()).await?;
    server.handler.put(note(1, 1, 10));
    server.handler.put(note(2, 1, 20));

    let c = connect(&server, 1, false).await?;
    let query = NotesQuery {
        owner: None,
        descending: false,
    };
    let mut sub = c.client.watch::<Notes>(query, 10)?;

    let _init = next_update(&mut sub).await?;
    assert_eq!(ids(&sub), vec![1, 2]);

    server.handler.put(note(3, 1, 30));
    let _update = next_update(&mut sub).await?;
    assert_eq!(ids(&sub), vec![1, 2, 3]);

    let fetches_before = server.handler.db.fetches.load(Ordering::SeqCst);

    let mut state = c.transport.state();
    server.drop_connections();
    wait_offline(&mut state).await?;

    // While the client is offline publish more changes
    server.handler.put(note(4, 1, 40));
    server.handler.delete(1);

    // Client reconnects by itself (backoff 100 ms)
    wait_online(&mut state).await?;

    let expected = vec![note(2, 1, 20), note(3, 1, 30), note(4, 1, 40)];
    while sub.items().as_slice() != expected.as_slice() {
        next_update(&mut sub).await?;
    }

    assert_eq!(sub.items().as_slice(), expected.as_slice());
    assert_eq!(sub.total_count(), 3);

    // Assert that fetches did not grow because of the reconnect (no snapshot fetch)
    let fetches_after = server.handler.db.fetches.load(Ordering::SeqCst);
    assert_eq!(fetches_after, fetches_before);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_session_gets_new_session_snapshot_with_only_differences() -> TestResult {
    let hub_config = HubConfig {
        session_ttl: Duration::from_millis(200),
        ..HubConfig::default()
    };
    let server = start_server(hub_config).await?;
    server.handler.put(note(1, 1, 10));
    server.handler.put(note(2, 1, 20));

    let c = connect(&server, 1, false).await?;
    let query = NotesQuery {
        owner: None,
        descending: false,
    };
    let mut sub = c.client.watch::<Notes>(query, 10)?;
    let _init = next_update(&mut sub).await?;
    assert_eq!(ids(&sub), vec![1, 2]);

    let closed_port = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        listener.local_addr()?.port()
    };

    let mut state = c.transport.state();
    c.transport.set_profile(ServerProfile {
        id: "blocked".into(),
        endpoints: vec![Endpoint {
            id: EndpointId::new("blocked"),
            url: format!("ws://127.0.0.1:{closed_port}"),
            kind: EndpointKind::Remote,
            enabled: true,
        }],
        server_key: Some(server.key),
        forced_endpoint: None,
    })?;
    server.drop_connections();
    wait_offline(&mut state).await?;

    // Block reconnecting long enough for the 200 ms TTL to pass
    tokio::time::sleep(Duration::from_millis(450)).await;

    // Change data meanwhile
    server.handler.delete(1);
    server.handler.put(note(3, 1, 30));

    // Restore real profile and reconnect
    c.transport.set_profile(ServerProfile {
        id: "p1".into(),
        endpoints: vec![Endpoint {
            id: EndpointId::new("remote"),
            url: format!("ws://{}", server.addr),
            kind: EndpointKind::Remote,
            enabled: true,
        }],
        server_key: Some(server.key),
        forced_endpoint: None,
    })?;
    wait_online(&mut state).await?;

    // Update after reconnect
    let update = next_update(&mut sub).await?;
    let SubscriptionUpdate::Changes {
        changes,
        total_count,
        ..
    } = update
    else {
        return Err("expected Changes update after reconnect".into());
    };

    assert_eq!(sub.items().as_slice(), &[note(2, 1, 20), note(3, 1, 30)]);
    assert_eq!(total_count, 2);

    // Assert update contains only real differences (one Removed and one Inserted)
    assert_eq!(changes.len(), 2);
    assert!(
        changes
            .iter()
            .any(|c| matches!(c, ItemChange::Removed { key: 1, .. })),
        "missing Removed for key 1"
    );
    assert!(
        changes
            .iter()
            .any(|c| matches!(c, ItemChange::Inserted { key: 3, .. })),
        "missing Inserted for key 3"
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extend_window_fetches_more_and_reports_as_inserted() -> TestResult {
    let server = start_server(HubConfig::default()).await?;
    for i in 1..=5 {
        server.handler.put(note(i, 1, i * 10));
    }

    let c = connect(&server, 1, false).await?;
    let query = NotesQuery {
        owner: None,
        descending: false,
    };
    let mut sub = c.client.watch::<Notes>(query, 2)?;

    let _init = next_update(&mut sub).await?;
    assert_eq!(ids(&sub), vec![1, 2]);
    assert_eq!(sub.total_count(), 5);

    // sub.extend(2) -> window 4
    sub.extend(2);

    let update = next_update(&mut sub).await?;
    let SubscriptionUpdate::Changes {
        changes,
        total_count,
        ..
    } = update
    else {
        return Err("expected Changes update on extend".into());
    };

    assert_eq!(ids(&sub), vec![1, 2, 3, 4]);
    assert_eq!(total_count, 5);
    assert_eq!(sub.total_count(), 5);

    assert_eq!(
        changes,
        vec![
            ItemChange::Inserted { index: 2, key: 3 },
            ItemChange::Inserted { index: 3, key: 4 },
        ]
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_window_maintains_size_by_refilling_from_storage() -> TestResult {
    let server = start_server(HubConfig::default()).await?;
    for i in 1..=6 {
        server.handler.put(note(i, 1, i * 10));
    }

    let c = connect(&server, 1, false).await?;
    let query = NotesQuery {
        owner: None,
        descending: false,
    };
    let mut sub = c.client.watch::<Notes>(query, 3)?;

    let _init = next_update(&mut sub).await?;
    assert_eq!(ids(&sub), vec![1, 2, 3]);
    assert_eq!(sub.total_count(), 6);

    // Delete a note inside the window
    server.handler.delete(2);

    let update = next_update(&mut sub).await?;
    let SubscriptionUpdate::Changes { total_count, .. } = update else {
        return Err("expected Changes update on delete".into());
    };

    // The window is refilled from storage (3 items again, correct order, total 5)
    assert_eq!(ids(&sub), vec![1, 3, 4]);
    assert_eq!(total_count, 5);
    assert_eq!(sub.total_count(), 5);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unwatch_drops_subscription_while_other_subscriptions_continue() -> TestResult {
    let server = start_server(HubConfig::default()).await?;
    server.handler.put(note(1, 1, 10));
    server.handler.put(note(2, 1, 20));

    let c = connect(&server, 1, false).await?;
    let query1 = NotesQuery {
        owner: None,
        descending: false,
    };
    let query2 = NotesQuery {
        owner: None,
        descending: true,
    };

    let mut sub1 = c.client.watch::<Notes>(query1, 10)?;
    let mut sub2 = c.client.watch::<Notes>(query2, 10)?;

    let _init1 = next_update(&mut sub1).await?;
    let _init2 = next_update(&mut sub2).await?;
    assert_eq!(ids(&sub1), vec![1, 2]);
    assert_eq!(ids(&sub2), vec![2, 1]);

    // Drop sub1
    drop(sub1);

    // Change data
    server.handler.put(note(3, 1, 30));

    // A second still-live subscription on the same client keeps working
    let update2 = next_update(&mut sub2).await?;
    let SubscriptionUpdate::Changes { .. } = update2 else {
        return Err("expected Changes on sub2".into());
    };
    assert_eq!(ids(&sub2), vec![3, 2, 1]);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permissions_isolate_changes_between_users() -> TestResult {
    let server = start_server(HubConfig::default()).await?;
    server.handler.put(note(1, 1, 10));
    server.handler.put(note(2, 2, 10));

    let c1 = connect(&server, 1, false).await?;
    let c2 = connect(&server, 2, false).await?;

    let query = NotesQuery {
        owner: None,
        descending: false,
    };
    let mut sub1 = c1.client.watch::<Notes>(query.clone(), 10)?;
    let mut sub2 = c2.client.watch::<Notes>(query, 10)?;

    let _init1 = next_update(&mut sub1).await?;
    let _init2 = next_update(&mut sub2).await?;
    assert_eq!(ids(&sub1), vec![1]);
    assert_eq!(ids(&sub2), vec![2]);

    // Changes of user 1's notes
    server.handler.put(note(3, 1, 20));

    // User 1 sees the change
    let _u1 = next_update(&mut sub1).await?;
    assert_eq!(ids(&sub1), vec![1, 3]);

    // User 2: items() unchanged and no update arrives within 300 ms
    let timeout_res = tokio::time::timeout(Duration::from_millis(300), sub2.next()).await;
    assert!(timeout_res.is_err(), "no update should arrive for user 2");
    assert_eq!(ids(&sub2), vec![2]);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn send_queue_overflow_triggers_snapshot_later_to_resync() -> TestResult {
    let hub_config = HubConfig {
        lost_retry: Duration::from_millis(50),
        coalesce: Duration::from_millis(5),
        ..HubConfig::default()
    };
    let server = start_server_with(hub_config, |cfg| {
        cfg.queue_capacity = 2;
    })
    .await?;

    let c = connect(&server, 1, false).await?;
    let query = NotesQuery {
        owner: None,
        descending: false,
    };
    let mut sub = c.client.watch::<Notes>(query, 250)?;
    let _init = next_update(&mut sub).await?;

    // Publish many changes quickly
    for i in 1..=200 {
        server.handler.put(note(i, 1, i * 10));
        tokio::task::yield_now().await;
    }

    // In the end the client's items() must equal the server data
    let expected: Vec<Note> = (1..=200).map(|i| note(i, 1, i * 10)).collect();
    tokio::time::timeout(Duration::from_secs(5), async {
        while sub.items().len() < 200 {
            next_update(&mut sub).await?;
        }
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await??;

    assert_eq!(sub.items().as_slice(), expected.as_slice());
    assert_eq!(sub.total_count(), 200);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_collection_source_fails_server_setup() -> TestResult {
    let hub = SubscriptionHub::<UserCtx>::new(HubConfig::default());
    let db = Arc::new(Db::default());
    let handler = Arc::new(TestHandler {
        db,
        hub: hub.clone(),
        log: parking_lot::Mutex::new(Vec::new()),
        cancelled: parking_lot::Mutex::new(Vec::new()),
    });
    let result =
        Server::<TestProtocol, TestHandler, UserCtx>::new(handler, hub, ServerOptions::default());
    assert_eq!(
        result.err(),
        Some(pv_protocol_core::server::ServerSetupError::MissingCollection("notes"))
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refresh_rereads_changes_that_were_never_published() -> TestResult {
    let server = start_server(HubConfig::default()).await?;
    server.handler.put(note(1, 1, 10));

    let c = connect(&server, 1, false).await?;
    let query = NotesQuery {
        owner: None,
        descending: false,
    };
    let mut sub = c.client.watch::<Notes>(query, 10)?;
    let _init = next_update(&mut sub).await?;
    assert_eq!(ids(&sub), vec![1]);

    // A producer that lost its change feed: storage changed, nothing published.
    let silent = note(2, 1, 20);
    server.handler.db.notes.lock().insert(silent.id, silent);
    server.hub.refresh::<Notes>();

    let update = next_update(&mut sub).await?;
    let SubscriptionUpdate::Changes { changes, .. } = update else {
        return Err("expected Changes after refresh".into());
    };
    assert_eq!(changes.len(), 1, "only the difference reaches the app");
    assert_eq!(ids(&sub), vec![1, 2]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extend_right_after_watch_is_not_lost() -> TestResult {
    let server = start_server(HubConfig::default()).await?;
    for i in 1..=12 {
        server.handler.put(note(i, 1, i * 10));
    }
    let c = connect(&server, 1, false).await?;
    // Repeat: a single run rarely hits an unlucky interleaving.
    for _ in 0..20 {
        let query = NotesQuery {
            owner: None,
            descending: false,
        };
        let mut sub = c.client.watch::<Notes>(query, 1)?;
        // Issued before the initial snapshot arrives.
        for _ in 0..11 {
            sub.extend(1);
        }
        while ids(&sub).len() < 12 {
            next_update(&mut sub).await?;
        }
        assert_eq!(ids(&sub), (1..=12).collect::<Vec<u32>>());
    }
    Ok(())
}

#[tokio::test]
async fn hub_rejects_window_and_subscription_count_over_limits() -> TestResult {
    let cfg = HubConfig {
        max_window: 5,
        max_subs_per_session: 1,
        ..HubConfig::default()
    };
    let server = start_server(cfg).await?;
    server.handler.put(note(1, 1, 1));
    let c = connect(&server, 1, false).await?;

    let query = NotesQuery {
        owner: None,
        descending: false,
    };

    // Exceeding max_window resets with InvalidQuery.
    let mut over_window = c.client.watch::<Notes>(query.clone(), 10)?;
    assert!(matches!(
        next_update(&mut over_window).await?,
        SubscriptionUpdate::Reset(pv_protocol_core::ResetReason::InvalidQuery)
    ));

    // First valid subscription succeeds.
    let mut sub1 = c.client.watch::<Notes>(query.clone(), 2)?;
    assert!(matches!(
        next_update(&mut sub1).await?,
        SubscriptionUpdate::Changes { .. }
    ));

    // Second subscription exceeds max_subs_per_session = 1.
    let mut sub2 = c.client.watch::<Notes>(query, 2)?;
    assert!(matches!(
        next_update(&mut sub2).await?,
        SubscriptionUpdate::Reset(pv_protocol_core::ResetReason::InvalidQuery)
    ));

    Ok(())
}
