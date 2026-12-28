//! Client ↔ server over a real transport connection.

mod common;

use common::*;
use pv_protocol_core::server::HubConfig;
use pv_protocol_core::{CallError, CoreError, ItemChange, SubscriptionUpdate};
use std::time::Duration;

type Update = SubscriptionUpdate<Note>;

async fn next_update(
    sub: &mut pv_protocol_core::Subscription<Notes>,
) -> Result<Update, Box<dyn std::error::Error + Send + Sync>> {
    Ok(tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await?
        .ok_or("subscription ended")?)
}

fn ids(sub: &pv_protocol_core::Subscription<Notes>) -> Vec<u32> {
    sub.items().iter().map(|n| n.id).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_calls_and_errors() -> TestResult {
    let server = start_server(HubConfig::default()).await?;
    let c = connect(&server, 1, false).await?;

    assert_eq!(c.client.call(Echo("hi".into())).await?, "hi");
    assert_eq!(
        c.client.call(Echo("far too long".into())).await,
        Err(CallError::Domain(NoteError::TooLong))
    );
    assert_eq!(
        c.client.call(Echo("denied".into())).await,
        Err(CallError::Core(CoreError::AccessDenied))
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordered_lane_keeps_order_and_parallel_lane_overtakes() -> TestResult {
    let server = start_server(HubConfig::default()).await?;
    let c = connect(&server, 1, false).await?;

    // Ordered: a slow request is not overtaken by a fast one sent after it.
    let slow = c.client.call(Step { tag: 1, ms: 200 });
    let fast = c.client.call(Step { tag: 2, ms: 0 });
    // A concurrent request does not wait for the ordered lane.
    let parallel = c.client.call(SlowStep { tag: 3, ms: 50 });
    let (a, b, p) = tokio::join!(slow, fast, parallel);
    a?;
    b?;
    p?;
    assert_eq!(*server.handler.log.lock(), vec![3, 1, 2]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_a_call_cancels_it_on_the_server() -> TestResult {
    let server = start_server(HubConfig::default()).await?;
    let c = connect(&server, 1, false).await?;

    let call = c.client.call(SlowStep { tag: 7, ms: 5000 });
    assert!(
        tokio::time::timeout(Duration::from_millis(200), call)
            .await
            .is_err()
    );
    eventually(|| server.handler.cancelled.lock().contains(&7)).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streams_deliver_items_and_typed_errors() -> TestResult {
    let server = start_server(HubConfig::default()).await?;
    let c = connect(&server, 1, false).await?;

    let mut ok = c.client.call_stream(Count {
        n: 5,
        fail_at: None,
        delay_ms: 0,
    })?;
    let mut got = Vec::new();
    while let Some(item) = ok.next().await {
        got.push(item?);
    }
    assert_eq!(got, vec![0, 1, 2, 3, 4]);

    let mut failing = c.client.call_stream(Count {
        n: 5,
        fail_at: Some(2),
        delay_ms: 0,
    })?;
    assert_eq!(failing.next().await, Some(Ok(0)));
    assert_eq!(failing.next().await, Some(Ok(1)));
    assert_eq!(
        failing.next().await,
        Some(Err(CallError::Domain(NoteError::TooLong)))
    );
    assert_eq!(failing.next().await, None);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscription_follows_filter_permissions_and_order() -> TestResult {
    let server = start_server(HubConfig::default()).await?;
    let h = &server.handler;
    h.put(note(1, 1, 10));
    h.put(note(2, 1, 20));
    h.put(note(3, 2, 15)); // someone else's note: invisible for user 1

    let c = connect(&server, 1, false).await?;
    let query = NotesQuery {
        owner: None,
        descending: false,
    };
    let mut sub = c.client.watch::<Notes>(query, 10)?;

    // Initial content arrives as inserts.
    let Update::Changes {
        changes,
        total_count,
        ..
    } = next_update(&mut sub).await?
    else {
        return Err("unexpected reset".into());
    };
    assert_eq!(ids(&sub), vec![1, 2]);
    assert_eq!(total_count, 2);
    assert_eq!(changes.len(), 2);

    // New own note sorting first → inserted at index 0.
    h.put(note(4, 1, 5));
    next_update(&mut sub).await?;
    assert_eq!(ids(&sub), vec![4, 1, 2]);

    // Rank change → moved, text change → updated.
    let mut moved = note(1, 1, 30);
    moved.text = "changed".into();
    h.put(moved);
    let Update::Changes { changes, .. } = next_update(&mut sub).await? else {
        return Err("unexpected reset".into());
    };
    assert_eq!(ids(&sub), vec![4, 2, 1]);
    assert!(
        changes
            .iter()
            .any(|c| matches!(c, ItemChange::Updated { key: 1, .. }))
    );
    assert!(
        changes
            .iter()
            .any(|c| matches!(c, ItemChange::Moved { .. }))
    );
    assert_eq!(sub.items()[2].text, "changed");

    // Another user's note becomes ours → enters; ours given away → leaves.
    h.put(note(3, 1, 15));
    next_update(&mut sub).await?;
    assert_eq!(ids(&sub), vec![4, 3, 2, 1]);
    h.put(note(2, 2, 20));
    let Update::Changes { total_count, .. } = next_update(&mut sub).await? else {
        return Err("unexpected reset".into());
    };
    assert_eq!(ids(&sub), vec![4, 3, 1]);
    assert_eq!(total_count, 3);

    // Changes invisible to the user produce no update.
    h.put(note(9, 2, 1));
    h.delete(4);
    next_update(&mut sub).await?;
    assert_eq!(ids(&sub), vec![3, 1]);
    Ok(())
}
