//! End-to-end test harness: a notes protocol served over a real transport connection.

#![allow(dead_code)]

use async_trait::async_trait;
use futures_util::StreamExt;
use parking_lot::Mutex;
use pv_link::auth::{AuthDecision, ClientAuth, ServerAuth};
use pv_link::client::{ConstantBackoff, Endpoint, EndpointId, EndpointKind, ServerProfile};
use pv_link::crypto::{Keypair, MemoryKeyStore, PublicKey};
use pv_link::{ClientConfig, ConnectionHandle, ServerConfig, TransportClient, TransportState};
use pv_protocol_core::server::{
    BodyStream, Change, CollectionSource, Handler, HubConfig, ItemStream, RequestContext, Server,
    ServerOptions, StreamHandler, SubscriptionHub, UploadHandler, Window,
};
use pv_protocol_core::{
    Collection, CoreError, Diffable, Fault, ProtocolClient, Request, ServerEvent, StreamRequest,
    UploadRequest, protocol, service,
};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::time::Duration;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

pub type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

// ---------------------------------------------------------------- protocol

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Diffable)]
pub struct Note {
    #[diff(key)]
    pub id: u32,
    pub owner: u32,
    pub rank: u32,
    pub text: String,
}

pub fn note(id: u32, owner: u32, rank: u32) -> Note {
    Note {
        id,
        owner,
        rank,
        text: format!("note {id}"),
    }
}

/// Notes visible to the user, optionally only of one owner, ordered by `rank` then `id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NotesQuery {
    pub owner: Option<u32>,
    pub descending: bool,
}

pub struct Notes;

impl Collection for Notes {
    const NAME: &'static str = "notes";
    type Item = Note;
    type Query = NotesQuery;
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum NoteError {
    TooLong,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Echo(pub String);
impl Request for Echo {
    type Response = String;
    type Error = NoteError;
}

/// Ordered lane: sleeps `ms`, then records `tag` in the server's order log.
#[derive(Debug, Serialize, Deserialize)]
pub struct Step {
    pub tag: u32,
    pub ms: u64,
}
impl Request for Step {
    type Response = ();
    type Error = ();
}

/// Parallel lane: sleeps `ms`, records `tag`; also observes cancellation.
#[derive(Debug, Serialize, Deserialize)]
pub struct SlowStep {
    pub tag: u32,
    pub ms: u64,
}
impl Request for SlowStep {
    type Response = ();
    type Error = ();
    const CONCURRENT: bool = true;
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PutNote(pub Note);
impl Request for PutNote {
    type Response = ();
    type Error = NoteError;
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DeleteNote(pub u32);
impl Request for DeleteNote {
    type Response = ();
    type Error = NoteError;
}

/// Streams `0..n`; fails with `TooLong` after `fail_at` items if set.
#[derive(Debug, Serialize, Deserialize)]
pub struct Count {
    pub n: u32,
    pub fail_at: Option<u32>,
    pub delay_ms: u64,
}
impl StreamRequest for Count {
    type Item = u32;
    type Error = NoteError;
}

/// Uploads a stream of `u32` chunks and returns their sum plus `initial`.
#[derive(Debug, Serialize, Deserialize)]
pub struct UploadSum {
    pub initial: u32,
}
impl UploadRequest for UploadSum {
    type BodyItem = u32;
    type Response = u32;
    type Error = NoteError;
}

/// Typed one-way server push event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoticeEvent {
    pub message: String,
}
impl ServerEvent for NoticeEvent {
    const NAME: &'static str = "notice";
}

service! {
    pub NotesService => NotesRequest {
        requests: [Echo, Step, SlowStep, PutNote, DeleteNote],
        streams: [Count],
        uploads: [UploadSum],
        collections: [Notes],
        events: [NoticeEvent],
    }
}

protocol! {
    pub TestProtocol => TestRequest {
        name: "TEST",
        services: [Notes(NotesService)],
    }
}

// ---------------------------------------------------------------- server side

#[derive(Debug, Clone)]
pub struct UserCtx {
    pub user: u32,
    pub admin: bool,
}

impl UserCtx {
    fn sees(&self, note: &Note) -> bool {
        self.admin || note.owner == self.user
    }
}

#[derive(Default)]
pub struct Db {
    pub notes: Mutex<BTreeMap<u32, Note>>,
    /// Number of `fetch` calls (storage reads by the subscription engine).
    pub fetches: AtomicUsize,
}

pub struct NotesSource {
    pub db: Arc<Db>,
}

fn order(query: &NotesQuery, a: &Note, b: &Note) -> Ordering {
    let o = a.rank.cmp(&b.rank).then(a.id.cmp(&b.id));
    if query.descending { o.reverse() } else { o }
}

fn matches(ctx: &UserCtx, query: &NotesQuery, note: &Note) -> bool {
    ctx.sees(note) && query.owner.is_none_or(|o| o == note.owner)
}

#[async_trait]
impl CollectionSource<Notes, UserCtx> for NotesSource {
    async fn fetch(
        &self,
        ctx: &UserCtx,
        query: &NotesQuery,
        after: Option<&Note>,
        limit: u32,
    ) -> Result<Window<Note>, CoreError> {
        self.db.fetches.fetch_add(1, AtomicOrdering::SeqCst);
        let mut rows: Vec<Note> = self
            .db
            .notes
            .lock()
            .values()
            .filter(|n| matches(ctx, query, n))
            .cloned()
            .collect();
        rows.sort_by(|a, b| order(query, a, b));
        let total_count = rows.len() as u64;
        let start = match after {
            Some(last) => rows.partition_point(|r| order(query, r, last) != Ordering::Greater),
            None => 0,
        };
        let items = rows.into_iter().skip(start).take(limit as usize).collect();
        Ok(Window { items, total_count })
    }

    fn admit(&self, ctx: &UserCtx, query: &NotesQuery, item: &Note) -> Option<Note> {
        matches(ctx, query, item).then(|| item.clone())
    }

    fn compare(&self, query: &NotesQuery, a: &Note, b: &Note) -> Ordering {
        order(query, a, b)
    }
}

pub struct TestHandler {
    pub db: Arc<Db>,
    pub hub: SubscriptionHub<UserCtx>,
    /// Tags of completed `Step` / `SlowStep` requests in completion order.
    pub log: Mutex<Vec<u32>>,
    /// Tags of `SlowStep` requests that observed cancellation.
    pub cancelled: Mutex<Vec<u32>>,
}

#[async_trait]
impl UploadHandler<UploadSum, UserCtx> for TestHandler {
    async fn handle_upload(
        &self,
        _cx: &RequestContext<UserCtx>,
        r: UploadSum,
        mut body: BodyStream<UploadSum>,
    ) -> Result<u32, Fault<NoteError>> {
        let mut total = r.initial;
        while let Some(item) = body.next().await {
            total += item?;
        }
        Ok(total)
    }
}

#[async_trait]
impl Handler<Echo, UserCtx> for TestHandler {
    async fn handle(
        &self,
        _cx: &RequestContext<UserCtx>,
        r: Echo,
    ) -> Result<String, Fault<NoteError>> {
        if r.0.len() > 10 {
            return Err(Fault::Domain(NoteError::TooLong));
        }
        if r.0 == "denied" {
            return Err(CoreError::AccessDenied.into());
        }
        Ok(r.0)
    }
}

#[async_trait]
impl Handler<Step, UserCtx> for TestHandler {
    async fn handle(&self, _cx: &RequestContext<UserCtx>, r: Step) -> Result<(), Fault<()>> {
        tokio::time::sleep(Duration::from_millis(r.ms)).await;
        self.log.lock().push(r.tag);
        Ok(())
    }
}

struct DropGuard<'a> {
    tag: u32,
    log: &'a Mutex<Vec<u32>>,
    armed: bool,
}

impl Drop for DropGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.log.lock().push(self.tag);
        }
    }
}

#[async_trait]
impl Handler<SlowStep, UserCtx> for TestHandler {
    async fn handle(&self, _cx: &RequestContext<UserCtx>, r: SlowStep) -> Result<(), Fault<()>> {
        // The server drops the handler future on cancel; the guard records that.
        let mut guard = DropGuard {
            tag: r.tag,
            log: &self.cancelled,
            armed: true,
        };
        tokio::time::sleep(Duration::from_millis(r.ms)).await;
        guard.armed = false;
        self.log.lock().push(r.tag);
        Ok(())
    }
}

#[async_trait]
impl Handler<PutNote, UserCtx> for TestHandler {
    async fn handle(
        &self,
        _cx: &RequestContext<UserCtx>,
        r: PutNote,
    ) -> Result<(), Fault<NoteError>> {
        self.put(r.0);
        Ok(())
    }
}

#[async_trait]
impl Handler<DeleteNote, UserCtx> for TestHandler {
    async fn handle(
        &self,
        _cx: &RequestContext<UserCtx>,
        r: DeleteNote,
    ) -> Result<(), Fault<NoteError>> {
        self.delete(r.0);
        Ok(())
    }
}

#[async_trait]
impl StreamHandler<Count, UserCtx> for TestHandler {
    async fn handle_stream(
        &self,
        _cx: &RequestContext<UserCtx>,
        r: Count,
    ) -> Result<ItemStream<Count>, Fault<NoteError>> {
        let delay = Duration::from_millis(r.delay_ms);
        let fail_at = r.fail_at;
        let stream = futures_util::stream::iter(0..r.n).then(move |i| async move {
            tokio::time::sleep(delay).await;
            if Some(i) == fail_at {
                Err(Fault::Domain(NoteError::TooLong))
            } else {
                Ok(i)
            }
        });
        Ok(stream.boxed())
    }
}

impl TestHandler {
    /// Store a note and publish the change (as domain code would).
    pub fn put(&self, note: Note) {
        let created = self.db.notes.lock().insert(note.id, note.clone()).is_none();
        let change = if created {
            Change::Created(note)
        } else {
            Change::Updated(note)
        };
        self.hub.publish::<Notes>(change);
    }

    pub fn delete(&self, id: u32) {
        if self.db.notes.lock().remove(&id).is_some() {
            self.hub.publish::<Notes>(Change::Removed(id));
        }
    }
}

/// Accepts every device; the auth hello payload is `[user, admin]`.
struct HelloAuth;

#[async_trait]
impl ServerAuth for HelloAuth {
    async fn on_hello(&self, _peer: &PublicKey, hello: &[u8]) -> AuthDecision {
        AuthDecision::Accepted {
            payload: hello.to_vec(),
        }
    }

    async fn on_credentials(&self, _peer: &PublicKey, _credentials: &[u8]) -> AuthDecision {
        AuthDecision::Rejected { reason: Vec::new() }
    }
}

pub struct TestServer {
    pub addr: SocketAddr,
    pub key: PublicKey,
    pub handler: Arc<TestHandler>,
    pub hub: SubscriptionHub<UserCtx>,
    /// Transport handles of accepted connections (to drop them from tests).
    pub connections: Arc<Mutex<Vec<ConnectionHandle>>>,
    stop: CancellationToken,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.stop.cancel();
        self.hub.shutdown();
    }
}

impl TestServer {
    /// Abort every live transport connection (the client reconnects by itself).
    pub fn drop_connections(&self) {
        for handle in self.connections.lock().drain(..) {
            handle.close(pv_link::CloseReason::Shutdown);
        }
    }
}

/// Application handler that embeds `TestHandler` as a service implemented elsewhere.
pub struct Host {
    inner: Arc<TestHandler>,
}

pv_protocol_core::delegate_handlers!(Host, UserCtx, |h| &*h.inner,
    requests: [Echo, Step, SlowStep, PutNote, DeleteNote],
    streams: [Count],
    uploads: [UploadSum],
);

pub async fn start_server_with(
    hub_config: HubConfig,
    tweak_config: impl FnOnce(&mut ServerConfig),
) -> Result<TestServer, Box<dyn std::error::Error + Send + Sync>> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let keypair = Keypair::generate()?;
    let key = keypair.public;
    let mut config = ServerConfig::new("TEST", "1", keypair)?;
    tweak_config(&mut config);
    let config = Arc::new(config);

    let db = Arc::new(Db::default());
    let hub = SubscriptionHub::new(hub_config);
    hub.register::<Notes, _>(NotesSource {
        db: Arc::clone(&db),
    });
    let handler = Arc::new(TestHandler {
        db,
        hub: hub.clone(),
        log: Mutex::new(Vec::new()),
        cancelled: Mutex::new(Vec::new()),
    });
    // The server runs through a forwarding host to cover `delegate_handlers!`.
    let host = Arc::new(Host {
        inner: Arc::clone(&handler),
    });
    let server = Arc::new(Server::<TestProtocol, Host, UserCtx>::new(
        host,
        hub.clone(),
        ServerOptions::default(),
    )?);
    let connections = Arc::new(Mutex::new(Vec::new()));
    let stop = CancellationToken::new();

    let conns = Arc::clone(&connections);
    let stop_accept = stop.clone();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = tokio::select! {
                _ = stop_accept.cancelled() => break,
                res = listener.accept() => match res {
                    Ok(c) => c,
                    Err(_) => break,
                },
            };
            let _ = tcp.set_nodelay(true);
            let config = Arc::clone(&config);
            let server = Arc::clone(&server);
            let conns = Arc::clone(&conns);
            tokio::spawn(async move {
                let Ok(ws) = tokio_tungstenite::accept_async(tcp).await else {
                    return;
                };
                let Ok(conn) = pv_link::accept(ws, config, Arc::new(HelloAuth)).await else {
                    return;
                };
                let ctx = UserCtx {
                    user: u32::from(conn.auth_payload.first().copied().unwrap_or(0)),
                    admin: conn.auth_payload.get(1).copied().unwrap_or(0) != 0,
                };
                conns.lock().push(conn.handle.clone());
                server.serve(conn, ctx).await;
            });
        }
    });

    Ok(TestServer {
        addr,
        key,
        handler,
        hub,
        connections,
        stop,
    })
}

pub async fn start_server(
    hub_config: HubConfig,
) -> Result<TestServer, Box<dyn std::error::Error + Send + Sync>> {
    start_server_with(hub_config, |_| {}).await
}

// ---------------------------------------------------------------- client side

struct UserAuth {
    user: u8,
    admin: bool,
}

#[async_trait]
impl ClientAuth for UserAuth {
    async fn hello(&self) -> Vec<u8> {
        vec![self.user, u8::from(self.admin)]
    }
    async fn credentials(&self) -> Option<Vec<u8>> {
        None
    }
    async fn on_accepted(&self, _payload: &[u8]) {}
    async fn on_rejected(&self, _reason: &[u8]) {}
}

pub struct TestClient {
    pub client: ProtocolClient<TestProtocol>,
    pub transport: Arc<TransportClient>,
}

pub async fn connect(
    server: &TestServer,
    user: u8,
    admin: bool,
) -> Result<TestClient, Box<dyn std::error::Error + Send + Sync>> {
    let mut config = ClientConfig::new("TEST", "1")?;
    config.backoff = Arc::new(ConstantBackoff::new(Duration::from_millis(100)));
    config.request_timeout = Duration::from_secs(5);
    let transport = Arc::new(TransportClient::new(
        config,
        Arc::new(UserAuth { user, admin }),
        Arc::new(MemoryKeyStore::new()),
    ));
    let client = ProtocolClient::<TestProtocol>::new(Arc::clone(&transport));
    transport.set_profile(ServerProfile {
        id: format!("p{user}"),
        endpoints: vec![Endpoint {
            id: EndpointId::new("remote"),
            url: format!("ws://{}", server.addr),
            kind: EndpointKind::Remote,
            enabled: true,
        }],
        server_key: Some(server.key),
        forced_endpoint: None,
    })?;
    wait_online(&mut transport.state()).await?;
    Ok(TestClient { client, transport })
}

pub async fn wait_online(rx: &mut watch::Receiver<TransportState>) -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if rx.borrow_and_update().is_online() {
                return Ok::<(), watch::error::RecvError>(());
            }
            rx.changed().await?;
        }
    })
    .await??;
    Ok(())
}

pub async fn wait_offline(rx: &mut watch::Receiver<TransportState>) -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if !rx.borrow_and_update().is_online() {
                return Ok::<(), watch::error::RecvError>(());
            }
            rx.changed().await?;
        }
    })
    .await??;
    Ok(())
}

/// Wait up to 5 s for `cond`.
pub async fn eventually(mut cond: impl FnMut() -> bool) -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !cond() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(())
}
